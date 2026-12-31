//! Foreground owner lifetime, including bootstrap and its authenticated lease.

use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use process_wrap::tokio::{ChildWrapper, CommandWrap};
use reiny_launch::{
    ApplyEvent, ApplyStatus, DeploymentClient, DeploymentPhase, DeploymentStatus,
    PreparedDeployment, TerminalSubscription,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

mod notice;
mod running;
mod spare;
mod stopped;
use running::{Running, find_owner, name_check, old_root, says_version};
use spare::Plan;
use stopped::StopWatch;

use crate::control::Control;
use crate::modulecmd::{OwnerReady, Rendezvous};
use crate::preparecmd::{self, BuildOptions, Protocol};

const STOP_DEADLINE: Duration = Duration::from_secs(30);
/// Added to `STOP_DEADLINE` for every module. An owner whose modules miss their start
/// deadline stops them one after another and answers nobody until it has: for each, up to
/// 3 s for the stop request (2 s unless the bus hangs), 2 s of grace, then the kill.
const STOP_PER_MODULE: Duration = Duration::from_secs(5);
/// A stop that takes longer than this says what it is waiting for.
const STOP_NOTICE: Duration = Duration::from_secs(5);

pub(crate) fn apply_path(
    path: &Path,
    detach: bool,
    bin_dir: Option<PathBuf>,
    ready_timeout: f64,
) -> Result<()> {
    apply_args(crate::StartArgs {
        path: Some(path.to_owned()),
        prepared: None,
        detach,
        build: BuildOptions {
            bin_dir,
            ..Default::default()
        },
        events: None,
        control_stdin: false,
        log_level: "info".into(),
        ready_timeout,
    })
}

pub(crate) fn apply_args(args: crate::StartArgs) -> Result<()> {
    let began = SystemTime::now();
    let control = Control::install_for_apply(args.control_stdin)?;
    let result = start(args, &control, began);
    crate::signals::note_end(control.ended_by());
    result
}

fn start(args: crate::StartArgs, control: &Control, began: SystemTime) -> Result<()> {
    let protocol = Protocol::new(args.events);
    let timeout = Duration::try_from_secs_f64(args.ready_timeout)
        .context("invalid readiness deadline")
        .and_then(|timeout| {
            anyhow::ensure!(!timeout.is_zero(), "managed readiness cannot be disabled");
            Ok(timeout)
        });
    let timeout = match timeout {
        Ok(timeout) => timeout,
        Err(error) => return failed(&protocol, error),
    };
    // A prepared plan file names no deployment to look for when it cannot be loaded.
    let described = args
        .prepared
        .is_none()
        .then(|| args.path.clone().unwrap_or_else(|| PathBuf::from(".")));
    // Read once: a pipe gives its bytes only once.
    let loading = args
        .prepared
        .as_ref()
        .map(|path| format!("loading the prepared file {}", path.display()))
        .unwrap_or_default();
    let load = |bytes: Result<Vec<u8>>| {
        // Named in front of what its content is refused for; a failed read names it itself.
        bytes.and_then(|bytes| PreparedDeployment::from_slice(&bytes).context(loading.clone()))
    };
    let file = args.prepared.map(|path| {
        control
            .unless_cancelled(move || {
                std::fs::read(&path)
                    .with_context(|| format!("reading prepared file {}", path.display()))
            })
            .and_then(|read| read)
    });
    let root = match &file {
        Some(Ok(bytes)) => stopped::root(None, Some(bytes)),
        Some(Err(_)) => None,
        None => stopped::root(args.path.as_deref(), None),
    };
    // Before any owner is asked anything, so that no `stop` goes unnoticed. A plan file may
    // have taken long to name the deployment, so a stop since this command began counts.
    let watch = StopWatch::start(root.as_deref(), control, file.is_some().then_some(began))?;
    let running = match Running::at(root.as_deref(), control) {
        Ok(running) => running,
        // The owner is of an older reiny. Whoever is told only to stop it finds out
        // afterwards that the files are refused: say that first where the root alone shows
        // it. Nothing is resolved, built, sent or written for that.
        Err(older) => {
            let error = if let Some(bytes) = file {
                // `reiny check` looks at the source files, so it is not named here.
                bytes
                    .ok()
                    .filter(|bytes| says_version(bytes, [1, 2]))
                    .and_then(|bytes| load(Ok(bytes)).err())
                    .unwrap_or(older)
            } else {
                let path = args.path.as_deref().unwrap_or(Path::new("."));
                // Such a root is refused at its first read.
                old_root(path)
                    .then(|| preparecmd::load(path, &args.build, control).err())
                    .flatten()
                    .unwrap_or_else(|| name_check(&older, path))
            };
            return failed(&protocol, error);
        }
    };
    let prepared = (|| {
        if let Some(bytes) = file {
            load(bytes)
        } else {
            let path = args.path.as_deref().unwrap_or(Path::new("."));
            let plan = preparecmd::load(path, &args.build, control)?;
            preparecmd::materialize(&plan, &args.build, control, &Protocol::new(None))
        }
    })();
    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            let error = control.failure(error);
            // A prepared plan that has arrived names its deployment too.
            let looked = described.as_deref().or(root.as_deref());
            // A stopped deployment is not one that this apply leaves running.
            let spared = (!watch.stopped())
                .then(|| spare::unsent(looked, control))
                .flatten();
            let error = match spared {
                Some(spared) => spared.annotate(error),
                None if looked.is_none() && is_cancellation(&error) => error.context(
                    "whether a deployment is running cannot be told: the prepared file, which \
                     names it, had not arrived; see `reiny status` in its directory",
                ),
                None => watch.annotate(error),
            };
            return failed(&protocol, error);
        }
    };
    notice::full_restart(&prepared, control);
    apply(
        &prepared,
        args.detach,
        args.control_stdin,
        timeout,
        &watch,
        &running,
        &protocol,
    )
}

fn failed(protocol: &Protocol, error: anyhow::Error) -> Result<()> {
    protocol.emit(&ApplyEvent::ApplyStarted {
        deployment: String::new(),
    })?;
    finish(protocol, Err(error))
}

fn apply(
    prepared: &PreparedDeployment,
    detach: bool,
    controlled: bool,
    timeout: Duration,
    watch: &StopWatch,
    running: &Running,
    protocol: &Protocol,
) -> Result<()> {
    let control = watch.control();
    protocol.emit(&ApplyEvent::ApplyStarted {
        deployment: prepared.deployment.clone(),
    })?;
    let mut owner = None;
    let mut client = None;
    let mut stopped = false;
    let mut plan = Plan::NotSent;
    let result = (|| {
        control.check()?;
        prepared.verify()?;
        crate::control::ensure_watchable(prepared.engine.as_deref())?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let existing = find_owner(&prepared.root, || control.check().is_err())?;
        if controlled {
            anyhow::ensure!(
                existing.is_none(),
                "controlled apply requires a new owner; stop the existing deployment first"
            );
        }
        watch.check()?;
        // Before it is held as `client`, so that nothing of this failure stops it.
        if let Some(existing) = &existing {
            existing.require_current()?;
        }
        running.check(&prepared.root, existing.as_ref())?;
        client = existing;
        if let Some(existing) = &client {
            let ran_at = running.revision(existing);
            let send = || match ran_at {
                Some(revision) => existing.apply_since(prepared, revision),
                None => existing.apply(prepared),
            };
            send_plan(existing, send, &mut plan, &runtime, control, protocol)?;
        } else {
            owner = Some(Owner::start(prepared, !detach, timeout, control, protocol)?);
            // Not abandoned on cancellation: without this endpoint the owner could only
            // be killed, which leaves its modules running.
            client = DeploymentClient::find(&prepared.root)?;
            control.check()?;
        }
        let client = client
            .as_ref()
            .context("owner rendezvous completed without a control endpoint")?;
        let (ready, terminal) = observe_ready(
            client,
            owner.as_ref(),
            detach,
            timeout,
            &runtime,
            watch,
            protocol,
        )?;
        if detach {
            control.publish(|| {
                if let Some(owner) = &mut owner {
                    owner.detach();
                }
                Ok(())
            })?;
            return Ok(());
        }
        let final_state = follow(
            client,
            ready,
            terminal,
            owner.as_ref(),
            &runtime,
            control,
            protocol,
        )?;
        stopped = final_state.phase == DeploymentPhase::Stopped;
        Ok(())
    })();
    watch.settle();
    // The cleanup below stops the deployment itself.
    watch.hand_over();
    // A controlled owner never survives any return path, even natural task completion.
    let mut result = result.map_err(|error| control.failure(error));
    // A deployment this apply did not start can outlive its failure or cancellation.
    // `owner` is set only when this process started it, under the owner's exclusive lock.
    let spared = match &client {
        Some(client) if owner.is_none() && result.is_err() && !watch.stopped() => {
            let read = || spare::settled(|| client.status(), control, STOP_DEADLINE);
            spare::spare(read, control, &prepared.root, &plan)
        }
        // Cancelled before it looked for an owner: the plan says where to look.
        None if owner.is_none() && result.is_err() && !watch.stopped() => {
            spare::unsent(Some(&prepared.root), control)
        }
        _ => None,
    };
    // `reiny stop` is already stopping a deployment that this apply did not start.
    let stopped_elsewhere = watch.stopped() && owner.is_none();
    if spared.is_none() && !stopped_elsewhere && (!detach || result.is_err()) {
        let running = client.as_ref().filter(|_| !stopped);
        result = stop_and_reap(result, running, owner.as_mut(), control);
    }
    // A failure stays one, whatever asks the command to stop after it.
    result = result.and_then(|()| control.check());
    // Last, as `failure` replaces the error of a cancelled apply.
    if let Some(spared) = &spared {
        result = result.map_err(|error| spared.annotate(error));
    }
    result = result.map_err(|error| watch.annotate(error));
    finish(protocol, result)
}

/// Have a running owner take over `prepared`, noting what became of it in `plan`.
fn send_plan(
    existing: &DeploymentClient,
    send: impl FnOnce() -> Result<DeploymentStatus> + Send,
    plan: &mut Plan,
    runtime: &tokio::runtime::Runtime,
    control: &Control,
    protocol: &Protocol,
) -> Result<()> {
    // Not abandoned on cancellation: the reply says what became of the plan, and the
    // request is bounded.
    let reply = std::thread::scope(|scope| {
        let (sender, mut receiver) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("reiny-apply".into())
            .spawn_scoped(scope, move || {
                if sender.send(send()).is_err() {
                    tracing::debug!("apply reply was not awaited");
                }
            })?;
        runtime
            .block_on(async {
                tokio::select! {
                    biased;
                    reply = &mut receiver => reply,
                    () = control.cancelled() => {
                        err!(
                            "apply was cancelled; waiting for the owner to answer"
                        );
                        receiver.await
                    }
                }
            })
            .context("owner request thread exited")
    })?;
    *plan = match &reply {
        Ok(_) => Plan::Applied,
        Err(error) => Plan::Unconfirmed(format!("{error:#}")),
    };
    reply?;
    control.check()?;
    protocol.emit(&ApplyEvent::OwnerListening {
        pid: existing.status()?.owner_pid,
    })
}

/// Stop the `running` deployment and wait for the owner this process started.
fn stop_and_reap(
    mut result: Result<()>,
    running: Option<&DeploymentClient>,
    mut owner: Option<&mut Owner>,
    control: &Control,
) -> Result<()> {
    // The start of the time that the owner has to end in.
    let asked = control.cancelled_at().unwrap_or_else(Instant::now);
    let _announced = owner.as_ref().map(|owner| owner.announce_slow_stop());
    if let Some(client) = running
        && let Err(error) = client.stop()
        && owner.is_none()
    {
        result = unfinished(result, error.context("stopping deployment"));
    }
    if let Some(owner) = &mut owner {
        // Only now that the stop is sent: the limit is read from a disk, which may hang.
        let deadline = asked + owner.stop_limit();
        if let Err(error) = owner.reap(deadline.saturating_duration_since(Instant::now())) {
            result = unfinished(result, error.context("reaping deployment owner"));
        }
    }
    result
}

/// What a command ends with whose cleanup could not do all of it: a failure, also where it was
/// only asked to stop, as something may still run.
fn unfinished(result: Result<()>, why: anyhow::Error) -> Result<()> {
    match result {
        Err(first) if !is_cancellation(&first) => Err(first.context(format!("{why:#}"))),
        _ => Err(why),
    }
}

/// Whether `error` says no more than that the command was asked to stop.
pub(crate) fn is_cancellation(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<reiny_launch::PrepareError>(),
        Some(reiny_launch::PrepareError::Cancelled)
    )
}

/// Wait for readiness. Cancellation stops the deployment only when this process
/// started its `owner`.
fn observe_ready(
    client: &DeploymentClient,
    owner: Option<&Owner>,
    detach: bool,
    timeout: Duration,
    runtime: &tokio::runtime::Runtime,
    watch: &StopWatch,
    protocol: &Protocol,
) -> Result<(DeploymentStatus, Option<TerminalSubscription>)> {
    let control = watch.control();
    // Register before Ready is exposed: another authenticated client may
    // immediately stop the owner and remove its listening endpoint.
    let stop_started = || match owner {
        Some(owner) => {
            let _announced = owner.announce_slow_stop();
            client.stop().map(|_| ())
        }
        None => Ok(()),
    };
    let terminal = if detach {
        None
    } else {
        let watched = client.clone();
        Some(interruptible(
            runtime,
            control,
            move || watched.watch_terminal(),
            stop_started,
        )?)
    };
    // Stop requests run beside blocking control requests, never behind readiness.
    let waited = client.clone();
    let notices = owner.and_then(|owner| notice::leftovers(&owner.root, owner.log_start));
    let ready = interruptible(
        runtime,
        control,
        move || waited.wait_ready(timeout),
        stop_started,
    );
    if let Some(finish) = notices {
        finish();
    }
    let ready = ready?;
    watch.hand_over();
    control.active(|| {
        protocol.emit(&ApplyEvent::Ready {
            status: ready.clone(),
        })
    })?;
    if !protocol.enabled() {
        out!("{}", serde_json::to_string_pretty(&ready)?);
    }
    Ok((ready, terminal))
}

fn follow(
    client: &DeploymentClient,
    mut state: DeploymentStatus,
    mut terminal: Option<TerminalSubscription>,
    owner: Option<&Owner>,
    runtime: &tokio::runtime::Runtime,
    control: &Control,
    protocol: &Protocol,
) -> Result<DeploymentStatus> {
    while !matches!(
        state.phase,
        DeploymentPhase::Stopped | DeploymentPhase::Completed
    ) {
        control.check()?;
        let polled = client.clone();
        let revision = state.revision;
        let subscribed = terminal.take();
        (state, terminal) = interruptible(
            runtime,
            control,
            move || next_state(&polled, revision, subscribed),
            || match owner {
                Some(owner) => {
                    owner.revoke()?;
                    client.stop().map(|_| ())
                }
                None => Ok(()),
            },
        )?;
        protocol.emit(&ApplyEvent::Status {
            status: state.clone(),
        })?;
        match state.phase {
            DeploymentPhase::Stopped | DeploymentPhase::Completed => break,
            DeploymentPhase::Failed => {
                anyhow::bail!("{}", state.error.as_deref().unwrap_or("deployment failed"))
            }
            DeploymentPhase::Starting
            | DeploymentPhase::Ready
            | DeploymentPhase::Stopping
            | DeploymentPhase::Degraded
            | DeploymentPhase::Suspended => {}
        }
    }
    if !protocol.enabled() {
        out!("{}", serde_json::to_string_pretty(&state)?);
    }
    Ok(state)
}

/// The state after `revision`, and the terminal subscription while it is unused.
fn next_state(
    client: &DeploymentClient,
    revision: u64,
    terminal: Option<TerminalSubscription>,
) -> Result<(DeploymentStatus, Option<TerminalSubscription>)> {
    // A long-poll deadline is not deployment failure; authenticate
    // current state before registering the next revision wait.
    match client
        .wait_for_revision(revision, STOP_DEADLINE)
        .or_else(|_| client.status())
    {
        Ok(state) => Ok((state, terminal)),
        Err(error) => {
            let state = terminal
                .context("foreground terminal subscription missing")?
                .wait()
                .with_context(|| {
                    format!("observing shutdown after control request failed: {error:#}")
                })?;
            Ok((state, None))
        }
    }
}

fn finish(protocol: &Protocol, result: Result<()>) -> Result<()> {
    let (status, error) = match &result {
        Ok(()) => (ApplyStatus::Stopped, None),
        Err(error) => (
            if is_cancellation(error) {
                ApplyStatus::Cancelled
            } else {
                ApplyStatus::Failed
            },
            Some(format!("{error:#}")),
        ),
    };
    protocol.emit(&ApplyEvent::Finished { status, error })?;
    result
}

/// Run a synchronous client request on its own thread, so that cancellation can return
/// without it. `on_cancel` runs first; the request is bounded by its own deadline.
fn interruptible<T: Send + 'static>(
    runtime: &tokio::runtime::Runtime,
    control: &Control,
    operation: impl FnOnce() -> Result<T> + Send + 'static,
    on_cancel: impl FnOnce() -> Result<()>,
) -> Result<T> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("reiny-request".into())
        .spawn(move || {
            if sender.send(operation()).is_err() {
                tracing::debug!("cancelled owner request completed");
            }
        })?;
    runtime.block_on(async {
        tokio::select! {
            biased;
            () = control.cancelled() => {
                if let Err(error) = on_cancel() {
                    err!("cancelling owner request: {error:#}");
                }
                control.check().and_then(|()| anyhow::bail!("cancelled owner request"))
            },
            result = receiver => result.context("owner request thread exited")?,
        }
    })
}

struct Owner {
    child: Box<dyn ChildWrapper>,
    runtime: tokio::runtime::Runtime,
    lease: Option<std::net::TcpStream>,
    prepared_path: PathBuf,
    reaped: bool,
    root: PathBuf,
    log_start: u64,
    /// Modules of the plan the owner was started with.
    modules: usize,
    /// `STOP_DEADLINE`, shorter in tests.
    stop_base: Duration,
    /// The owner may have started modules, so `Drop` gives it time to stop them.
    accepted: bool,
    /// The wait for a slow stop has been announced.
    announced: Arc<AtomicBool>,
}

impl Owner {
    #[expect(clippy::too_many_lines, reason = "one owner bootstrap and rendezvous")]
    fn start(
        prepared: &PreparedDeployment,
        retain_lease: bool,
        timeout: Duration,
        control: &Control,
        protocol: &Protocol,
    ) -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
        let rendezvous = Rendezvous {
            address: listener.local_addr()?,
            nonce: nonce()?,
            lease: retain_lease,
        };
        let directory = prepared.root.join(".reiny/prepared");
        std::fs::create_dir_all(&directory)?;
        let mut file = tempfile::Builder::new()
            .prefix("owner-")
            .suffix(".json")
            .tempfile_in(directory)?;
        serde_json::to_writer(&mut file, prepared)?;
        file.flush()?;
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(prepared.root.join(".reiny/owner.log"))?;
        // Where this owner's lines begin.
        let written = log.metadata()?.len();
        let mut command = tokio::process::Command::new(std::env::current_exe()?);
        command
            .arg("__supervise")
            .arg(file.path())
            .env(
                "REINY_OWNER_RENDEZVOUS",
                serde_json::to_string(&rendezvous)?,
            )
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        let mut command = CommandWrap::from(command);
        #[cfg(unix)]
        command.wrap(process_wrap::tokio::ProcessGroup::leader());
        if retain_lease {
            command.wrap(process_wrap::tokio::KillOnDrop);
            #[cfg(windows)]
            {
                command.wrap(process_wrap::tokio::JobObject);
                command.wrap(reiny_launch::WindowsJobCompletion::default());
            }
        }
        control.check()?;
        #[cfg(windows)]
        prevent_stdio_inheritance()?;
        let child = {
            let _entered = runtime.enter();
            command.spawn().context("starting deployment owner")?
        };
        let mut owner = Self {
            child,
            runtime,
            lease: None,
            prepared_path: file.path().to_owned(),
            reaped: false,
            root: prepared.root.clone(),
            log_start: written,
            modules: prepared.nodes.len(),
            stop_base: STOP_DEADLINE,
            accepted: false,
            announced: Arc::default(),
        };
        let pid = owner.child.id().context("owner process has no PID")?;
        let stream = owner.runtime.block_on(async {
            tokio::select! {
                biased;
                () = control.cancelled() => {
                    control.check()?;
                    anyhow::bail!("owner bootstrap cancelled")
                },
                ready = tokio::time::timeout(timeout, async {
                    let (stream, _) = listener.accept().await?;
                    let mut reader = BufReader::new(stream.take(4097));
                    let mut line = String::new();
                    reader.read_line(&mut line).await?;
                    anyhow::ensure!(line.len() <= 4096 && line.ends_with('\n'), "invalid owner rendezvous frame");
                    let ready: OwnerReady = serde_json::from_str(&line)?;
                    anyhow::ensure!(ready.nonce == rendezvous.nonce && ready.pid == pid, "invalid owner rendezvous");
                    control.check()?;
                    let mut stream = reader.into_inner().into_inner().into_std()?;
                    stream.set_nonblocking(false)?;
                    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
                    control.active(|| {
                        protocol.emit(&ApplyEvent::OwnerListening { pid })?;
                        stream.write_all(b"accepted\n")?;
                        Ok(())
                    })?;
                    Ok::<_, anyhow::Error>(stream)
                }) => ready.context("owner bootstrap timed out")?,
                exited = owner.child.inner_mut().inner_mut().wait() => Err(exited_early(exited?, &prepared.root, written)),
            }
        }).with_context(|| format!("owner log: {}", prepared.root.join(".reiny/owner.log").display()))?;
        owner.accepted = true;
        if retain_lease {
            owner.lease = Some(stream);
        }
        file.close()?;
        owner.prepared_path.clear();
        Ok(owner)
    }

    /// How long this owner may take to stop its deployment before it is killed. One that
    /// ends is noticed at once, however long this is.
    fn stop_limit(&self) -> Duration {
        // A later `apply` may have given the owner more modules.
        let now = reiny_launch::last_status(&self.root)
            .ok()
            .flatten()
            .map_or(0, |status| status.modules.len());
        let modules = u32::try_from(self.modules.max(now)).unwrap_or(u32::MAX);
        self.stop_base
            .saturating_add(STOP_PER_MODULE.saturating_mul(modules))
    }

    /// Say on stderr, once, what a stop is waiting for if it takes long. The wait ends
    /// when the returned sender is dropped.
    fn announce_slow_stop(&self) -> mpsc::Sender<()> {
        let (waiting, ended) = mpsc::channel();
        let announced = Arc::clone(&self.announced);
        // Taken here, as the thread cannot borrow the child.
        let owner = self.child.id();
        let notice = std::thread::Builder::new().spawn(move || {
            if ended.recv_timeout(STOP_NOTICE) == Err(RecvTimeoutError::Timeout)
                && !announced.swap(true, Ordering::Relaxed)
            {
                // Elsewhere the owner is in a job that ends with this process.
                let kill = if cfg!(unix) {
                    // Nothing but this `apply` kills an owner that hangs.
                    let hung = owner.map(|pid| {
                        format!(
                            " If the modules do not stop, the owner may be hung: `kill -KILL \
                             {pid}` stops the modules built on the SDK, while ending this command \
                             leaves them running."
                        )
                    });
                    format!(
                        " `kill` does not shorten it either. `kill -KILL {}` ends this command \
                         alone and leaves the owner to finish the stop.{}",
                        std::process::id(),
                        hung.unwrap_or_default()
                    )
                } else {
                    String::new()
                };
                err!(
                    "waiting for the deployment owner to stop its modules. \
                     Ctrl+C does not shorten this.{kill}"
                );
            }
        });
        // Without a thread there is no notice; the stop goes on all the same.
        if let Err(error) = notice {
            tracing::debug!(%error, "no notice of a slow stop");
        }
        waiting
    }

    fn detach(&mut self) {
        self.reaped = true;
    }

    /// Wait for the owner, and kill what does not end. One that had to be killed, or that ended
    /// with an error, may have left modules running: that is an error.
    fn reap(&mut self, timeout: Duration) -> Result<()> {
        self.lease.take();
        let ended = match self.runtime.block_on(async {
            tokio::time::timeout(timeout, self.child.inner_mut().inner_mut().wait()).await
        }) {
            Ok(status) => Some(status.context("waiting for deployment owner")?),
            Err(_) => None,
        };
        // The leader-only deadline above is not tree completion. Terminate any
        // stragglers and retain the completion wrapper through its final wait.
        self.terminate()?;
        match ended {
            Some(status) if status.success() => Ok(()),
            Some(status) => anyhow::bail!(
                "the deployment owner ended with {status}, see {}",
                self.root.join(".reiny/owner.log").display()
            ),
            None => anyhow::bail!(
                "the deployment owner did not end in time and was killed; a module that it had \
                 not stopped may still run"
            ),
        }
    }

    fn revoke(&self) -> Result<()> {
        if let Some(lease) = &self.lease {
            lease.shutdown(std::net::Shutdown::Both)?;
        }
        Ok(())
    }

    fn terminate(&mut self) -> Result<()> {
        let killed = match self.child.start_kill() {
            Ok(()) => Ok(()),
            #[cfg(unix)]
            Err(error) if error.raw_os_error() == Some(3) => Ok(()),
            Err(error) => Err(error).context("terminating owner process tree"),
        };
        let waited = self
            .runtime
            .block_on(self.child.wait())
            .context("reaping owner process tree");
        self.reaped = waited.is_ok();
        killed.and(waited.map(|_| ()))
    }
}

/// Keep the caller's protocol pipes out of the owner and all its descendants.
/// Rust's explicit child stdio is duplicated separately by `Command::spawn`.
#[cfg(windows)]
fn prevent_stdio_inheritance() -> Result<()> {
    use std::os::windows::io::{AsHandle, AsRawHandle};
    use windows_sys::Win32::Foundation::{HANDLE_FLAG_INHERIT, SetHandleInformation};

    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    let stderr = std::io::stderr();
    for handle in [stdin.as_handle(), stdout.as_handle(), stderr.as_handle()] {
        // SAFETY: The standard-I/O object lends a live handle for this call.
        // SetHandleInformation changes flags only; it does not dereference Rust
        // memory, replace the handle, or transfer/close its ownership.
        let changed =
            unsafe { SetHandleInformation(handle.as_raw_handle(), HANDLE_FLAG_INHERIT, 0) };
        if changed == 0 {
            return Err(std::io::Error::last_os_error())
                .context("preventing inherited protocol handles");
        }
    }
    Ok(())
}

impl Drop for Owner {
    fn drop(&mut self) {
        if !self.reaped {
            // One that was never accepted has no modules to stop.
            let ended = if self.accepted {
                self.reap(self.stop_limit())
            } else {
                self.terminate()
            };
            if let Err(error) = ended {
                err!("owner cleanup: {error:#}");
            }
        }
        if !self.prepared_path.as_os_str().is_empty()
            && self.prepared_path.exists()
            && let Err(error) = std::fs::remove_file(&self.prepared_path)
        {
            err!("bootstrap file cleanup: {error}");
        }
    }
}

/// An owner that ended before it said that it is there. With the `Error:` it ended with, if
/// its own lines in `owner.log`, from `from` on, have one.
fn exited_early(status: std::process::ExitStatus, root: &Path, from: u64) -> anyhow::Error {
    /// The end of what it wrote, which is where the error stands.
    const TAIL: u64 = 8192;
    let read = || {
        let mut file = std::fs::File::open(root.join(".reiny/owner.log")).ok()?;
        let length = file.metadata().ok()?.len();
        file.seek(SeekFrom::Start(from.max(length.saturating_sub(TAIL))))
            .ok()?;
        let mut bytes = Vec::new();
        file.take(TAIL).read_to_end(&mut bytes).ok()?;
        let text = format!("\n{}", String::from_utf8_lossy(&bytes));
        let (_, error) = text.rsplit_once("\nError: ")?;
        Some(error.trim_end().to_owned())
    };
    match read() {
        Some(why) => anyhow::anyhow!("owner exited before bootstrap: {status}: {why}"),
        None => anyhow::anyhow!("owner exited before bootstrap: {status}"),
    }
}

fn nonce() -> Result<String> {
    use std::fmt::Write as _;
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(anyhow::Error::msg)?;
    let mut token = String::with_capacity(64);
    for byte in bytes {
        write!(&mut token, "{byte:02x}")?;
    }
    Ok(token)
}

#[cfg(all(test, unix))]
mod tests {
    use std::io::Read;

    use super::*;

    /// An owner that needs a second to stop, and leaves `finished` if it was given it.
    fn owner(root: &Path, modules: usize) -> Result<Owner> {
        let mut owner = owner_running(root, "sleep 1 && touch finished")?;
        owner.modules = modules;
        Ok(owner)
    }

    /// A process in the place of an owner, running the shell `script` in `root`.
    fn owner_running(root: &Path, script: &str) -> Result<Owner> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let mut command = tokio::process::Command::new("sh");
        command.args(["-c", script]).current_dir(root);
        let mut command = CommandWrap::from(command);
        command.wrap(process_wrap::tokio::ProcessGroup::leader());
        let child = {
            let _entered = runtime.enter();
            command.spawn()?
        };
        Ok(Owner {
            child,
            runtime,
            lease: None,
            prepared_path: PathBuf::new(),
            reaped: false,
            root: root.to_owned(),
            log_start: 0,
            modules: 0,
            stop_base: Duration::from_millis(100),
            accepted: true,
            announced: Arc::default(),
        })
    }

    fn finished(root: &Path) -> bool {
        root.join("finished").exists()
    }

    #[test]
    fn a_waiting_apply_gives_the_owner_time_for_every_module() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut owner = owner(root.path(), 1)?;

        stop_and_reap(Ok(()), None, Some(&mut owner), &Control::default())?;

        assert!(finished(root.path()), "the owner was killed at its work");
        Ok(())
    }

    #[test]
    fn dropping_an_accepted_owner_gives_it_the_same_time() -> Result<()> {
        let root = tempfile::tempdir()?;

        drop(owner(root.path(), 1)?);

        assert!(finished(root.path()), "the owner was killed at its work");
        Ok(())
    }

    #[test]
    fn an_owner_without_modules_yet_is_killed_at_once_by_drop() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut owner = owner(root.path(), 1)?;
        owner.accepted = false;

        drop(owner);

        assert!(!finished(root.path()));
        Ok(())
    }

    #[test]
    fn an_owner_that_overstays_its_limit_is_killed() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut owner = owner(root.path(), 0)?;

        let ended = stop_and_reap(Ok(()), None, Some(&mut owner), &Control::default());

        let why = format!("{:#}", ended.err().context("an owner that was killed")?);
        assert!(why.contains("did not end in time"), "{why}");
        assert!(!finished(root.path()));
        Ok(())
    }

    /// A later `apply` can have given the owner more modules than the one waiting for it knows.
    #[test]
    fn the_modules_the_owner_has_now_count() -> Result<()> {
        let root = tempfile::tempdir()?;
        let module = serde_json::json!({
            "namespace": "d/a", "desired_fingerprint": "", "actual_fingerprint": null,
            "pid": null, "generation": 1, "phase": "stopped", "error": null, "report": null,
        });
        std::fs::create_dir(root.path().join(".reiny"))?;
        std::fs::write(
            root.path().join(".reiny/state.json"),
            serde_json::to_vec(&serde_json::json!({
                "version": 3, "root": root.path(), "deployment": "d", "domain": "d",
                "owner_generation": "g", "owner_pid": 1, "owner_alive": true, "revision": 1,
                "phase": "stopping", "modules": { "d/a": module, "d/b": module },
                "error": null,
            }))?,
        )?;
        let mut owner = owner(root.path(), 0)?;

        stop_and_reap(Ok(()), None, Some(&mut owner), &Control::default())?;

        assert!(finished(root.path()), "the owner was killed at its work");
        Ok(())
    }

    /// However long the limit is, it is not waited out for an owner that is gone.
    #[test]
    fn an_owner_that_has_ended_is_noticed_at_once() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut owner = owner(root.path(), 1000)?;
        owner.child.start_kill()?;
        let asked = Instant::now();

        let ended = stop_and_reap(Ok(()), None, Some(&mut owner), &Control::default());

        let why = format!("{:#}", ended.err().context("an owner that was killed")?);
        assert!(why.contains("ended with"), "{why}");

        assert!(asked.elapsed() < Duration::from_secs(5));
        Ok(())
    }

    /// `reap` ends the lease before it waits: an owner may be waiting for exactly that.
    #[test]
    fn reap_ends_the_lease_before_it_waits() -> Result<()> {
        let root = tempfile::tempdir()?;
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let lease = std::net::TcpStream::connect(listener.local_addr()?)?;
        let (mut peer, _) = listener.accept()?;
        let revoked = root.path().join("revoked");
        let watcher = std::thread::spawn(move || -> std::io::Result<()> {
            peer.read_to_end(&mut Vec::new())?;
            std::fs::write(revoked, "")
        });
        let mut owner = owner_running(
            root.path(),
            "while [ ! -e revoked ]; do sleep 0.02; done; touch finished",
        )?;
        owner.lease = Some(lease);

        owner.reap(Duration::from_secs(10))?;

        assert!(
            finished(root.path()),
            "killed while it waited for the lease"
        );
        watcher
            .join()
            .map_err(|_| anyhow::anyhow!("the lease watcher"))??;
        Ok(())
    }

    /// Stands in for the owner when [`Owner::start`] runs this test binary as one: its two
    /// arguments are filters to the harness, and the first one selects this.
    #[test]
    #[expect(
        non_snake_case,
        reason = "the harness filters by the argument `__supervise`"
    )]
    fn stand_in__supervise() -> Result<()> {
        let Ok(rendezvous) = std::env::var("REINY_OWNER_RENDEZVOUS") else {
            return Ok(());
        };
        let rendezvous: Rendezvous = serde_json::from_str(&rendezvous)?;
        let mut stream = std::net::TcpStream::connect(rendezvous.address)?;
        let ready = OwnerReady {
            nonce: rendezvous.nonce,
            pid: std::process::id(),
        };
        writeln!(stream, "{}", serde_json::to_string(&ready)?)?;
        let mut accepted = [0; 9];
        stream.read_exact(&mut accepted)?;
        // Until the lease ends, then a stop that takes a moment.
        stream.read_to_end(&mut Vec::new())?;
        std::thread::sleep(Duration::from_secs(1));
        let prepared = std::env::args().next_back().context("the prepared file")?;
        let root = Path::new(&prepared)
            .ancestors()
            .nth(3)
            .context("the deployment root")?;
        std::fs::write(root.join("finished"), "")?;
        Ok(())
    }

    /// What `start` returns has its modules running or starting, so `Drop` gives it time.
    #[test]
    fn an_owner_that_start_returns_is_given_time_by_drop() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let root = std::fs::canonicalize(directory.path())?;
        std::fs::create_dir(root.join("bin"))?;
        std::fs::create_dir(root.join("node"))?;
        std::fs::write(root.join("bin/idle"), "#!/bin/sh\n")?;
        std::fs::write(
            root.join("node/main.yaml"),
            "version: 5\nimpl: {bin: idle}\n",
        )?;
        std::fs::write(
            root.join("main.yaml"),
            "version: 5\ndeployment: test-accepted\nengine: zenoh\n\
             providers: {process: {bin_dir: bin}}\nmodules: {node: {source: node}}\n",
        )?;
        let prepared = reiny_launch::DeploymentPlan::load(&root, false)?.prepare()?;
        let owner = Owner::start(
            &prepared,
            true,
            Duration::from_secs(60),
            &Control::default(),
            &Protocol::new(None),
        )?;

        drop(owner);

        assert!(finished(&root), "the owner was killed at its work");
        Ok(())
    }
}
