//! Deployment lifecycle decisions and the authenticated owner event loop.

use std::collections::VecDeque;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use attempts::{Attempts, FAILED_START_LIMIT};

use super::contracts::validate_report;
use super::gate::{Answer, Gate, Locks};
use super::lifelines::Lifelines;
use super::state_writer::StateWriter;
use super::{
    Action, BTreeMap, BTreeSet, Connection, Context, Control, DeploymentPhase, DeploymentStatus,
    Duration, ErrorKind, FailurePolicy, FileLock, IO_TIMEOUT, Instant, MAX_CONNECTIONS,
    ModuleObserver, ModuleReport, ModuleStatus, OwnedProcess, Path, PathBuf, PreparedDeployment,
    PreparedModule, ProcessLauncher, RestartPolicy, Result, RunKind, START_GRACE, STATUS_VERSION,
    STOP_GRACE, SshTarget, StopNotice, TICK, UNSAVED, Waiter, atomic_json, authenticated, digest,
    disconnected, ensure, hosted, lock_file, nonce, private_directory, receive, remote, reply,
    validate_prepared,
};
use crate::CancelToken;

/// Run one deployment owner until stop, cancellation, or an owner error.
///
/// `on_listening` runs after the lock and authenticated endpoint are published,
/// before process startup. It may notify a parent rendezvous but must not make
/// a synchronous request back to this event loop.
pub fn serve(
    prepared: PreparedDeployment,
    observer: &dyn ModuleObserver,
    stop: &AtomicBool,
    on_listening: &dyn Fn() -> Result<()>,
) -> Result<()> {
    serve_remote(prepared, BTreeMap::new(), observer, stop, on_listening)
}

/// Run explicit SSH process hosts alongside ordinary local process hosts.
///
/// Remote assignments are immutable for this owner's lifetime. A changed apply
/// is refused: stop, inspect Unknown ownership, reconcile exact generations, and
/// create a new owner with explicit targets. The old `serve` API stays local.
pub fn serve_remote(
    prepared: PreparedDeployment,
    targets: BTreeMap<String, SshTarget>,
    observer: &dyn ModuleObserver,
    stop: &AtomicBool,
    on_listening: &dyn Fn() -> Result<()>,
) -> Result<()> {
    anyhow::ensure!(
        targets
            .keys()
            .all(|name| prepared.component_hosts.contains_key(name)),
        "SSH targets must name prepared component hosts"
    );
    Owner::new(prepared, observer, targets)?.serve(stop, on_listening)
}

/// Before the reason of a start that the gate has refused.
const NOT_STARTED: &str = "not started: ";

struct Owner<'a> {
    desired: PreparedDeployment,
    observer: &'a dyn ModuleObserver,
    status: DeploymentStatus,
    published: Option<DeploymentStatus>,
    writer: Arc<StateWriter>,
    control: Control,
    cache: PathBuf,
    listener: TcpListener,
    // Locks outlive both the process handles and endpoint cleanup.
    locks: Vec<FileLock>,
    children: BTreeMap<String, OwnedProcess>,
    retries: BTreeMap<String, Instant>,
    /// Modules that the gate holds back, with whether a failed start of one is retried.
    held: BTreeMap<String, bool>,
    /// Whether the component hosts wait at the gate.
    hosts_held: bool,
    /// Whether nothing at all of the generation before was left when this owner started.
    cleared: bool,
    gate: Gate,
    attempts: BTreeMap<String, Attempts>,
    /// The fingerprint each module had when it last had a report and every input passed.
    proven_fingerprints: BTreeMap<String, String>,
    /// The modules that had proven themselves when the last `apply` left them as they
    /// were; `None` before any `apply`.
    kept_by_apply: Option<BTreeSet<String>>,
    graph_generation: u64,
    hosted: Option<hosted::Hosted>,
    remote: BTreeMap<String, remote::SshTarget>,
    waiters: Vec<Waiter>,
    launcher: ProcessLauncher,
    /// Watches the loop while component hosts are replaced.
    lifelines: Lifelines,
    /// Hosts whose start needs nothing more from the disk, and whose plan is recorded.
    staged: BTreeMap<String, hosted::Staged>,
    retiring: retiring::Retiring<'a>,
    /// Asks for readiness while something is being stopped, and what is being asked.
    ask: asking::Ask<'a>,
    askers: BTreeMap<PathBuf, asking::Answers>,
    /// Those of them that this round of the loop asked.
    asked_beside: std::collections::BTreeSet<PathBuf>,
    /// Until when this round of the loop waits for an answer.
    wait_until: Instant,
    /// `apply` requests that have no answer yet; the first one is being verified.
    applies: VecDeque<applying::Apply>,
}

impl Drop for Owner<'_> {
    fn drop(&mut self) {
        self.children.clear();
        if let Some(hosted) = &mut self.hosted {
            hosted.drop_children();
        }
        match std::fs::remove_file(self.cache.join("control.json")) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => tracing::error!(%error, "could not remove owner endpoint"),
        }
        self.writer.release(std::mem::take(&mut self.locks));
    }
}

impl<'a> Owner<'a> {
    fn new(
        mut desired: PreparedDeployment,
        observer: &'a dyn ModuleObserver,
        remote: BTreeMap<String, SshTarget>,
    ) -> Result<Self> {
        desired.root = std::fs::canonicalize(&desired.root)?;
        validate_prepared(&desired, &CancelToken::default())?;
        let cache = desired.root.join(".reiny");
        private_directory(&cache)?;
        let root_lock = lock_file(&cache.join("owner.lock"))?;
        super::remote::refuse_unresolved(&desired.root)?;
        let global = std::env::temp_dir().join("reiny-deployment-owners-v1");
        private_directory(&global)?;
        let identity = digest(&serde_json::to_vec(&(
            &desired.domain,
            &desired.deployment,
        ))?);
        let global_lock = lock_file(&global.join(format!("{identity}.lock")))?;
        let gate = Gate::new([
            cache.join("alive"),
            global.join(format!("{identity}.alive")),
        ]);
        let generation = nonce()?;
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let control = Control {
            version: 1,
            address: listener.local_addr()?,
            token: nonce()?,
            owner_generation: generation.clone(),
        };
        let status = DeploymentStatus {
            version: STATUS_VERSION,
            root: desired.root.clone(),
            deployment: desired.deployment.clone(),
            domain: desired.domain.clone(),
            owner_generation: generation,
            owner_pid: std::process::id(),
            owner_alive: true,
            revision: 0,
            phase: DeploymentPhase::Starting,
            modules: BTreeMap::new(),
            component_hosts: BTreeMap::new(),
            components: BTreeMap::new(),
            resources: desired.resources.clone(),
            error: None,
        };
        let launcher =
            ProcessLauncher::new(cache.join("generations").join(&status.owner_generation))?;
        let mut owner = Self {
            desired,
            observer,
            status,
            published: None,
            writer: Arc::new(StateWriter::new()?),
            control,
            cache,
            listener,
            locks: vec![root_lock, global_lock],
            children: BTreeMap::new(),
            retries: BTreeMap::new(),
            held: BTreeMap::new(),
            hosts_held: false,
            cleared: false,
            gate,
            attempts: BTreeMap::new(),
            proven_fingerprints: BTreeMap::new(),
            kept_by_apply: None,
            graph_generation: 0,
            hosted: None,
            remote,
            waiters: Vec::new(),
            launcher,
            staged: BTreeMap::new(),
            lifelines: Lifelines::default(),
            retiring: retiring::Retiring::new(observer),
            ask: asking::in_place(observer),
            askers: BTreeMap::new(),
            asked_beside: std::collections::BTreeSet::new(),
            wait_until: Instant::now(),
            applies: VecDeque::new(),
        };
        owner.install_desired_status();
        // Nothing runs yet, so a slow disk may take its time here.
        owner.record()?;
        owner.writer.wait(Duration::MAX);
        owner.writer.failure()?;
        atomic_json(&owner.cache.join("prepared.json"), &owner.desired)?;
        atomic_json(&owner.cache.join("control.json"), &owner.control)?;
        Ok(owner)
    }

    fn install_desired_status(&mut self) {
        self.status.resources.clone_from(&self.desired.resources);
        if !self.desired.components.is_empty() {
            self.status.version = 3;
            self.status.modules.clear();
            hosted::install(&self.desired, &mut self.status);
            return;
        }
        self.status.version = STATUS_VERSION;
        self.status.components.clear();
        self.status.component_hosts.clear();
        let names: BTreeSet<_> = self
            .desired
            .nodes
            .iter()
            .map(|node| node.namespace.clone())
            .collect();
        self.status.modules.retain(|name, _| names.contains(name));
        for node in &self.desired.nodes {
            self.status
                .modules
                .entry(node.namespace.clone())
                .and_modify(|status| {
                    if status.desired_fingerprint != node.fingerprint
                        && status.phase == DeploymentPhase::Completed
                    {
                        status.phase = DeploymentPhase::Starting;
                    }
                    status.desired_fingerprint.clone_from(&node.fingerprint);
                })
                .or_insert_with(|| ModuleStatus {
                    namespace: node.namespace.clone(),
                    desired_fingerprint: node.fingerprint.clone(),
                    actual_fingerprint: None,
                    pid: None,
                    generation: 0,
                    phase: DeploymentPhase::Starting,
                    error: None,
                    report: None,
                });
        }
    }

    /// Record the state if it changed, and tell those who wait for it.
    fn publish(&mut self) -> Result<()> {
        self.writer.failure()?;
        if self.record()? {
            self.writer.failure()?;
            self.notify_waiters();
        }
        Ok(())
    }

    /// Like `publish` on the way to a stop: it neither fails on the disk nor, beyond a moment,
    /// waits for it.
    fn note(&mut self) -> Result<()> {
        if self.record()? {
            self.notify_waiters();
        }
        Ok(())
    }

    /// Give a changed state to the writer and say whether there was one. A disk that keeps up
    /// has it before anyone acts on it; one that does not is not waited for again until it
    /// has caught up.
    fn record(&mut self) -> Result<bool> {
        if self.published.as_ref() == Some(&self.status) {
            return Ok(false);
        }
        self.status.revision = self
            .status
            .revision
            .checked_add(1)
            .context("state revision exhausted")?;
        let keeping_up = !self.writer.behind();
        self.write_state(self.status.clone());
        self.published = Some(self.status.clone());
        if keeping_up {
            self.writer.wait_briefly();
        }
        Ok(true)
    }

    fn write_state(&self, state: DeploymentStatus) {
        let path = self.cache.join("state.json");
        self.writer
            .write(path, move |path| atomic_json(path, &state));
    }

    /// Record the state the owner ends with, before anyone is told of it. A disk that does
    /// not answer is waited for only so long.
    fn save(&mut self) -> Result<()> {
        self.record()?;
        let written = self.writer.flush();
        self.writer.failure()?;
        ensure!(written, "the disk does not answer");
        self.notify_waiters();
        Ok(())
    }
}

impl Owner<'_> {
    fn serve(self, stop: &AtomicBool, on_listening: &dyn Fn() -> Result<()>) -> Result<()> {
        // The owner is gone before the last stop request is joined.
        std::thread::scope(|scope| self.asking_from(scope).run_to_end(stop, on_listening))
    }

    fn run_to_end(
        mut self,
        stop: &AtomicBool,
        on_listening: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        // Handed over, not read back: the directory may hold the record of an earlier owner.
        self.observer.owned_by(&self.status.owner_generation);
        // A stop from here on means that nothing is started.
        let stops = StopNotice::watch(&self.desired.root);
        let mut result = (|| {
            on_listening()?;
            if stop.load(Ordering::Acquire) {
                return Ok(());
            }
            self.observer.configure(&self.desired)?;
            if stop.load(Ordering::Acquire) {
                return Ok(());
            }
            if stops.arrived() {
                self.status.phase = DeploymentPhase::Stopped;
            } else {
                self.reconcile()?;
            }
            self.publish()?;
            self.run(stop)
        })();
        // What the loop was stuck on is not the reason: that it let go of the hosts is.
        if let Err(let_go) = self.lifelines.check() {
            result = Err(let_go);
        }
        let refusal = result.as_ref().err().map_or_else(
            || applying::STOPPED.to_owned(),
            |error| format!("the deployment owner failed; nothing was started: {error:#}"),
        );
        self.refuse_applies(&refusal);
        if let Err(error) = self.stop_all() {
            result = Err(match result {
                Ok(()) => error,
                Err(original) => original.context(format!("cleanup also failed: {error:#}")),
            });
        }
        if let Err(error) = remote::refuse_unresolved(&self.desired.root) {
            result = Err(match result {
                Ok(()) => error,
                Err(original) => original.context(format!("remote ownership retained: {error:#}")),
            });
        }
        if let Err(error) = self.remove_endpoint() {
            result = Err(match result {
                Ok(()) => error,
                Err(original) => {
                    original.context(format!("endpoint cleanup also failed: {error:#}"))
                }
            });
        }
        self.lifelines.answering();
        self.status.owner_alive = false;
        if let Err(error) = &result {
            self.status.phase = DeploymentPhase::Failed;
            self.status.error = Some(format!("{error:#}"));
        } else {
            self.status.phase = DeploymentPhase::Stopped;
        }
        if let Err(error) = self.save() {
            let error = error.context("persisting final deployment status");
            result = Err(match result {
                Ok(()) => error,
                Err(original) => {
                    original.context(format!("final persistence also failed: {error:#}"))
                }
            });
        }
        for waiter in self.waiters.drain(..) {
            let response = if matches!(waiter.action, Action::WaitStopped | Action::WaitTerminal)
                && result.is_ok()
            {
                Ok(self.status.clone())
            } else {
                Err(anyhow::anyhow!(
                    "deployment owner failed: {}",
                    result.as_ref().err().map_or_else(
                        || "owner stopped before the requested state".to_owned(),
                        |error| format!("{error:#}")
                    )
                ))
            };
            reply(waiter.stream, response);
        }
        result
    }

    fn run(&mut self, stop: &AtomicBool) -> Result<()> {
        let mut connections: Vec<Connection> = Vec::new();
        while !stop.load(Ordering::Acquire) {
            self.observe()?;
            self.lifelines.check()?;
            self.publish()?;
            for _ in 0..MAX_CONNECTIONS {
                match self.listener.accept() {
                    Ok((stream, _)) => {
                        // A waiter holds its place until its event; make room
                        // by forgetting those whose client has gone.
                        let held = self.waiters.len().saturating_add(self.applies.len());
                        if connections.len().saturating_add(held) >= MAX_CONNECTIONS {
                            self.waiters.retain(|waiter| !disconnected(&waiter.stream));
                        }
                        let held = self.waiters.len().saturating_add(self.applies.len());
                        if connections.len().saturating_add(held) < MAX_CONNECTIONS {
                            stream.set_nonblocking(true)?;
                            connections.push(Connection {
                                stream,
                                bytes: Vec::new(),
                                deadline: Instant::now() + IO_TIMEOUT,
                            });
                        }
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                    Err(error) => return Err(error.into()),
                }
            }
            let mut index = 0;
            while index < connections.len() {
                match receive(&mut connections[index]) {
                    Ok(Some(request)) => {
                        let connection = connections.swap_remove(index);
                        if !authenticated(&self.control, &request) {
                            reply(
                                connection.stream,
                                Err(anyhow::anyhow!("authentication failed")),
                            );
                            continue;
                        }
                        match request.action {
                            Action::Status => reply(connection.stream, Ok(self.status.clone())),
                            Action::Apply { prepared } => {
                                self.queue_apply(connection.stream, prepared);
                            }
                            Action::Stop => {
                                if let Err(error) = self.stop_all() {
                                    reply(connection.stream, Err(anyhow::anyhow!("{error:#}")));
                                    return Err(error);
                                }
                                self.status.phase = DeploymentPhase::Stopped;
                                self.status.owner_alive = false;
                                // Everything has ended: what fails from here on is told so.
                                let removed = self.remove_endpoint();
                                let saved = self.save().and(removed).context(UNSAVED);
                                let answer = match &saved {
                                    Ok(()) => Ok(self.status.clone()),
                                    Err(error) => Err(anyhow::anyhow!("{error:#}")),
                                };
                                reply(connection.stream, answer);
                                return saved;
                            }
                            action @ (Action::WaitStopped | Action::WaitTerminal) => {
                                reply(connection.stream.try_clone()?, Ok(self.status.clone()));
                                self.waiters.push(Waiter {
                                    stream: connection.stream,
                                    action,
                                    deadline: None,
                                });
                            }
                            action @ (Action::WaitReady { timeout_ms }
                            | Action::WaitRevision { timeout_ms, .. }) => {
                                let timeout =
                                    Duration::from_millis(timeout_ms).min(Duration::from_hours(1));
                                self.waiters.push(Waiter {
                                    stream: connection.stream,
                                    action,
                                    deadline: Some(Instant::now() + timeout),
                                });
                            }
                        }
                    }
                    Ok(None) => index += 1,
                    Err(error) => {
                        tracing::debug!(%error, "discarding invalid owner request");
                        connections.swap_remove(index);
                    }
                }
            }
            self.lifelines.answering();
            // After the requests, so that a stop among them wins.
            self.advance_apply(stop);
            self.lifelines.check()?;
            self.notify_waiters();
            std::thread::park_timeout(TICK);
        }
        Ok(())
    }

    fn notify_waiters(&mut self) {
        // That the deployment has stopped is told only once it is recorded. Until then those
        // who wait go on waiting, for `save` or for the end of the owner.
        if self.status.phase == DeploymentPhase::Stopped
            && !(self.published.as_ref() == Some(&self.status) && self.writer.saved())
        {
            return;
        }
        let mut index = 0;
        while index < self.waiters.len() {
            let outcome = self.wait_outcome(&self.waiters[index]);
            if let Some(outcome) = outcome {
                let waiter = self.waiters.swap_remove(index);
                reply(waiter.stream, outcome);
            } else {
                index += 1;
            }
        }
    }

    /// The first module that the gate has refused, with the reason.
    fn not_started(&self) -> Option<String> {
        self.status.modules.iter().find_map(|(name, module)| {
            let error = module.error.as_deref()?;
            (module.phase == DeploymentPhase::Failed && error.starts_with(NOT_STARTED))
                .then(|| format!("{name}: {error}"))
        })
    }

    fn wait_outcome(&self, waiter: &Waiter) -> Option<Result<DeploymentStatus>> {
        match waiter.action {
            // A module being stopped for a fault fails a wait for `Ready` at once.
            Action::WaitReady { .. } if self.retiring.fault().is_some() => {
                return self.retiring.fault().map(|fault| {
                    let phase = self.status.phase;
                    Err(anyhow::anyhow!("deployment {phase:?}: {fault}"))
                });
            }
            Action::WaitReady { .. } if self.not_started().is_some() => {
                return self.not_started().map(|why| {
                    let phase = self.status.phase;
                    Err(anyhow::anyhow!("deployment {phase:?}: {why}"))
                });
            }
            Action::WaitReady { .. } => match self.status.phase {
                DeploymentPhase::Ready | DeploymentPhase::Completed => {
                    return Some(Ok(self.status.clone()));
                }
                DeploymentPhase::Failed
                | DeploymentPhase::Suspended
                | DeploymentPhase::Stopped
                | DeploymentPhase::Stopping => {
                    return Some(Err(anyhow::anyhow!(
                        "deployment {:?}: {}",
                        self.status.phase,
                        self.status.error.as_deref().unwrap_or("not ready")
                    )));
                }
                // No component host is restarted, so an admitted graph stays as it is.
                DeploymentPhase::Degraded
                    if self.hosted.as_ref().is_some_and(hosted::Hosted::settled) =>
                {
                    return Some(Err(anyhow::anyhow!(
                        "deployment {:?}: {}",
                        self.status.phase,
                        self.status.error.as_deref().unwrap_or("not ready")
                    )));
                }
                DeploymentPhase::Starting | DeploymentPhase::Degraded => {}
            },
            Action::WaitRevision { revision, .. } if self.status.revision > revision => {
                return Some(Ok(self.status.clone()));
            }
            Action::WaitTerminal
                if matches!(
                    self.status.phase,
                    DeploymentPhase::Stopped | DeploymentPhase::Completed
                ) =>
            {
                return Some(Ok(self.status.clone()));
            }
            Action::WaitRevision { .. } | Action::WaitStopped | Action::WaitTerminal => {}
            Action::Status | Action::Apply { .. } | Action::Stop => {
                return Some(Err(anyhow::anyhow!("invalid wait request")));
            }
        }
        waiter
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
            .then(|| Err(self.wait_timeout_error()))
    }

    /// The timeout, followed by one line per module that is `Failed`, is being stopped for
    /// a failure, or has lost its readiness at this moment.
    fn wait_timeout_error(&self) -> anyhow::Error {
        let failed: Vec<_> = self
            .status
            .modules
            .iter()
            .filter(|(_, module)| {
                matches!(
                    module.phase,
                    DeploymentPhase::Failed | DeploymentPhase::Stopping
                )
            })
            .filter_map(|(name, module)| Some(format!("\n  {name}: {}", module.error.as_ref()?)))
            .collect();
        let degraded: Vec<_> = self
            .degraded_modules()
            .map(|(name, error)| format!("\n  {name}: {error}"))
            .collect();
        let mut message = "deployment wait timed out".to_owned();
        if !failed.is_empty() {
            message = format!("{message}; failed modules:{}", failed.concat());
        }
        if !degraded.is_empty() {
            let separator = if failed.is_empty() { "; " } else { "\n" };
            message = format!("{message}{separator}degraded modules:{}", degraded.concat());
        }
        anyhow::anyhow!(message)
    }

    fn remove_endpoint(&self) -> Result<()> {
        match std::fs::remove_file(self.cache.join("control.json")) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error).with_context(|| {
                format!(
                    "removing owner endpoint {}",
                    self.cache.join("control.json").display()
                )
            }),
        }
    }

    /// What the loop does with an `apply`, in one call.
    #[cfg(test)]
    fn apply(&mut self, mut prepared: PreparedDeployment) -> Result<()> {
        prepared.root = std::fs::canonicalize(&prepared.root)?;
        validate_prepared(&prepared, &CancelToken::default())?;
        let staged = self.stage_plan(&prepared).recv()??;
        let since = applying::Since {
            interrupted: &|| false,
            failed: self.failure().is_some(),
        };
        self.adopt(prepared, &staged, &since)
    }

    /// An owner serves one deployment of one root.
    fn same_deployment(&self, prepared: &PreparedDeployment) -> Result<()> {
        ensure!(
            prepared.root == self.desired.root
                && prepared.deployment == self.desired.deployment
                && prepared.domain == self.desired.domain,
            "apply cannot change owner root, deployment, or domain"
        );
        Ok(())
    }

    /// Adopt a verified plan that `staged` holds. `since` says what has happened meanwhile.
    fn adopt(
        &mut self,
        prepared: PreparedDeployment,
        staged: &plan_record::StagedPlan,
        since: &applying::Since,
    ) -> Result<()> {
        self.same_deployment(&prepared)?;
        // What had failed before is no failure of this `apply`.
        self.writer
            .failure()
            .context("an earlier write of the state failed, so nothing was changed; apply again")?;
        let down = self.failed_now();
        self.finish_retiring()?;
        // `give_up` is for an `apply` that has stopped something, and for no other.
        let mut stopped = false;
        if self.hosted.is_some() || !prepared.components.is_empty() {
            if self.identical_hosted(&prepared)? {
                return Ok(());
            }
            ensure!(
                self.remote.is_empty(),
                "remote apply requires stopping and exact-generation reconciliation"
            );
            if self.hosted.is_some()
                && !prepared.components.is_empty()
                && self.replace_hosts(&prepared, staged, since)?
            {
                return Ok(());
            }
            if self.hosted.is_some() {
                self.lifelines.watch()?;
            }
            stopped = !self.children.is_empty()
                || self
                    .hosted
                    .as_ref()
                    .is_some_and(hosted::Hosted::has_children);
            self.stop_all()?;
            super::remote::refuse_unresolved(&self.desired.root)?;
            self.hosted = None;
        }
        let removed: Vec<_> = self
            .children
            .keys()
            .filter(|name| {
                !prepared.nodes.iter().any(|node| {
                    &node.namespace == *name
                        && self
                            .status
                            .modules
                            .get(*name)
                            .and_then(|status| status.actual_fingerprint.as_ref())
                            == Some(&node.fingerprint)
                })
            })
            .cloned()
            .collect();
        stopped |= !removed.is_empty();
        if let Err(error) = self.retire(&removed, &prepared) {
            self.resume_observing();
            return Err(error);
        }
        // Stopping what the plan replaces takes a while, in which a stop may arrive.
        // The record is waited for only where a failure may stop everything: with process
        // modules of which some have been stopped.
        let recorded = if (since.interrupted)() {
            Ok(())
        } else if stopped && prepared.components.is_empty() {
            self.commit_plan(staged, since.interrupted)
        } else {
            self.record_later(staged);
            Ok(())
        };
        if (since.interrupted)() {
            return self.stopped_over_an_apply();
        }
        if let Err(error) = recorded {
            return self.give_up(error);
        }
        self.desired = prepared;
        self.install_desired_status();
        self.keep_proven_modules();
        self.retries.clear();
        self.drop_held();
        self.attempts.clear();
        self.status.error = None;
        self.status.phase = DeploymentPhase::Starting;
        let kept: BTreeSet<_> = self.children.keys().cloned().collect();
        self.reconcile()?;
        self.observe()?;
        // A start that failed is left to the restart policy, and whoever waits for readiness
        // is told of it. Only a disk that then takes neither the files of a start nor the
        // state leaves a plan half taken over, for which something has been stopped.
        let in_vain = |name: &String| !kept.contains(name) && !down.contains(name);
        if !(stopped && self.failed_now().iter().any(in_vain)) {
            return self.publish();
        }
        // What a write of this `apply` has already said goes into the answer and decides
        // nothing: the disk may be well again.
        let earlier = self.writer.failure();
        match self.write_present_state(since.interrupted)? {
            None => return self.stopped_over_an_apply(),
            Some(Err(error)) => {
                return self.give_up(
                    error.context("the new plan cannot be started and the state cannot be saved"),
                );
            }
            Some(Ok(())) => {}
        }
        let published = self.publish();
        earlier.and(published)
    }

    /// A stop arrived while an `apply` was taking its plan over.
    fn stopped_over_an_apply(&mut self) -> Result<()> {
        self.stop_all()?;
        self.status.phase = DeploymentPhase::Stopped;
        self.publish()?;
        anyhow::bail!(applying::STOPPED);
    }

    /// Write the present state, changed or not, and wait for that write and no other, as
    /// `commit_plan` does: `None` when a stop is asked for meanwhile, and otherwise what
    /// became of it.
    fn write_present_state(
        &mut self,
        interrupted: &dyn Fn() -> bool,
    ) -> Result<Option<Result<()>>> {
        self.status.revision = self
            .status
            .revision
            .checked_add(1)
            .context("state revision exhausted")?;
        let state = self.status.clone();
        self.published = Some(state.clone());
        let (sender, answer) = std::sync::mpsc::sync_channel(1);
        self.writer
            .write(self.cache.join("state.json"), move |path| {
                let written = atomic_json(path, &state);
                let failed = written.as_ref().err().map(|error| format!("{error:#}"));
                drop(sender.send(failed));
                written
            });
        let deadline = Instant::now() + super::state_writer::SAVE_LIMIT;
        Ok(loop {
            // The wait is bounded here: it is no hang of the loop.
            self.lifelines.progress();
            match answer.recv_timeout(TICK) {
                Ok(None) => break Some(Ok(())),
                Ok(Some(error)) => break Some(Err(anyhow::anyhow!(error))),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) if interrupted() => break None,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) if Instant::now() < deadline => {}
                Err(_) => break Some(Err(anyhow::anyhow!("the disk does not answer"))),
            }
        })
    }

    /// Stop the `removed` processes and hand observation over to `prepared`.
    fn retire(&mut self, removed: &[String], prepared: &PreparedDeployment) -> Result<()> {
        self.stop_names(removed)?;
        // Stop with the old observer registry: removed namespaces and replaced
        // providers may no longer be reachable through the new configuration.
        self.observer.configure(prepared)
    }

    /// The plan could be neither kept nor taken over as a whole: stop everything.
    fn give_up(&mut self, reason: anyhow::Error) -> Result<()> {
        self.stop_all()?;
        self.status.phase = DeploymentPhase::Failed;
        self.status.error = Some(format!("{reason:#}"));
        self.note()?;
        Err(reason)
    }

    /// What has no process because of a failure.
    fn failed_now(&self) -> BTreeSet<String> {
        let modules = self.status.modules.iter();
        let hosts = self.status.component_hosts.iter();
        modules
            .filter(|(_, module)| module.phase == DeploymentPhase::Failed)
            .map(|(name, _)| name)
            .chain(
                hosts
                    .filter(|(_, host)| host.error.is_some())
                    .map(|(name, _)| name),
            )
            .cloned()
            .collect()
    }

    /// `stop_names` leaves the phase at `Stopping`, in which `observe` does nothing.
    /// The deployment of a rejected apply keeps running, so it has to be watched.
    fn resume_observing(&mut self) {
        if self.status.phase == DeploymentPhase::Stopping {
            self.status.phase = DeploymentPhase::Starting;
        }
    }

    fn reconcile(&mut self) -> Result<()> {
        if !self.cleared && !self.clear_to_start() {
            return Ok(());
        }
        if !self.desired.components.is_empty() {
            return self.start_hosted_when_free();
        }
        // Clone the small desired descriptions so spawning can mutate ownership.
        let missing: Vec<_> = self
            .desired
            .nodes
            .iter()
            .filter(|node| {
                !self.children.contains_key(&node.namespace)
                    && !self
                        .status
                        .modules
                        .get(&node.namespace)
                        .is_some_and(|status| status.phase == DeploymentPhase::Completed)
            })
            .cloned()
            .collect();
        for node in missing {
            self.start(&node, false)?;
            if self.retiring.suspending() {
                break;
            }
        }
        Ok(())
    }

    /// Whether nothing of the generation before is left, at all.
    fn clear_to_start(&mut self) -> bool {
        match self.gate.ask(&[], true) {
            Answer::Free(_) => self.cleared = true,
            Answer::Wait => self.status.phase = DeploymentPhase::Starting,
            Answer::Refused(refusal) => self.refuse_all(&refusal.why),
        }
        self.cleared
    }

    fn refuse_all(&mut self, why: &str) {
        let error = format!("nothing was started: {why}");
        tracing::error!("{error}");
        // Nothing of the plan is on its way any more.
        for (name, module) in &mut self.status.modules {
            if !self.children.contains_key(name) {
                module.phase = DeploymentPhase::Stopped;
            }
        }
        self.status.phase = DeploymentPhase::Failed;
        self.status.error = Some(error);
    }

    /// Start the module of `node` if nothing of the process before it is left; hold it back
    /// while that may still end.
    fn start(&mut self, node: &PreparedModule, restart: bool) -> Result<()> {
        let name = &node.namespace;
        match self.gate.ask(std::slice::from_ref(name), false) {
            Answer::Free(locks) => {
                self.held.remove(name);
                // Dropped here: from then on only the process holds its lock.
                if let Err(error) = self.spawn(node, &locks) {
                    self.failed(name, &format!("{error:#}"), restart)?;
                }
            }
            Answer::Wait => {
                self.held.insert(name.clone(), restart);
                let status = self
                    .status
                    .modules
                    .get_mut(name)
                    .context("missing held module status")?;
                status.phase = DeploymentPhase::Starting;
                status.pid = None;
                status.error = None;
                status.report = None;
            }
            Answer::Refused(refusal) => {
                self.held.remove(name);
                let error = format!("{NOT_STARTED}{}", refusal.why);
                tracing::error!(module = %name, "{error}");
                self.failed(name, &error, false)?;
            }
        }
        Ok(())
    }

    /// Forget what is held back: a stop or another plan has taken its place.
    fn drop_held(&mut self) {
        self.gate.clear();
        self.hosts_held = false;
        for name in std::mem::take(&mut self.held).into_keys() {
            if let Some(status) = self.status.modules.get_mut(&name) {
                status.phase = DeploymentPhase::Stopped;
            }
        }
    }

    /// The names of the component hosts that run on this machine.
    fn local_hosts(&self, plan: &PreparedDeployment) -> Vec<String> {
        plan.component_hosts
            .keys()
            .filter(|name| !self.remote.contains_key(*name))
            .cloned()
            .collect()
    }

    fn start_hosted_when_free(&mut self) -> Result<()> {
        let names = self.local_hosts(&self.desired);
        self.hosts_held = false;
        match self.gate.ask(&names, false) {
            Answer::Free(locks) => return self.start_hosted(&locks),
            Answer::Wait => {
                self.hosts_held = true;
                self.status.phase = DeploymentPhase::Starting;
            }
            Answer::Refused(refusal) => self.refuse_all(&refusal.why),
        }
        Ok(())
    }

    /// Stop the processes of `names` and show the deployment as `Stopping` meanwhile.
    fn stop_names(&mut self, names: &[String]) -> Result<()> {
        let announced = self.announce_stopping(names);
        let ended = self.end_processes(names);
        match (announced, ended) {
            (Ok(()), ended) => ended,
            (Err(error), Ok(())) => Err(error),
            (Err(error), Err(cleanup)) => Err(cleanup.context(format!("{error:#}"))),
        }
    }

    fn announce_stopping(&mut self, names: &[String]) -> Result<()> {
        let stopping: Vec<_> = names
            .iter()
            .filter(|name| self.children.contains_key(*name))
            .collect();
        if !stopping.is_empty() {
            self.status.phase = DeploymentPhase::Stopping;
            self.forget_losses(&stopping);
            for name in stopping {
                let status = self
                    .status
                    .modules
                    .get_mut(name)
                    .context("missing stopping module status")?;
                status.phase = DeploymentPhase::Stopping;
            }
            self.note()?;
        }
        Ok(())
    }

    /// Stop and reap the processes of `names`; the deployment phase is left alone.
    fn end_processes(&mut self, names: &[String]) -> Result<()> {
        let mut errors = Vec::new();
        // Ask all of them at once: a request can wait for its whole timeout, and
        // that must not hold back the request to another module.
        let observer = self.observer;
        std::thread::scope(|scope| {
            for name in names {
                if self.children.contains_key(name) {
                    let lease = self.launcher.lease(name);
                    scope.spawn(move || retiring::request(observer, name, lease.as_ref()));
                }
            }
        });
        let deadline = Instant::now() + STOP_GRACE;
        let mut pending: BTreeSet<_> = names
            .iter()
            .filter(|name| self.children.contains_key(*name))
            .cloned()
            .collect();
        while !pending.is_empty() {
            let mut done = Vec::new();
            for name in &pending {
                let process = self
                    .children
                    .get_mut(name)
                    .context("missing stopping process")?;
                match process.poll_leader() {
                    Ok(exit) if exit.is_some() || Instant::now() >= deadline => {
                        done.push(name.clone());
                    }
                    Ok(_) => {}
                    Err(error) => {
                        errors.push(format!("{name}: observing stopping process: {error}"));
                        done.push(name.clone());
                    }
                }
            }
            for name in done {
                pending.remove(&name);
                if let Err(error) = self.reap(&name) {
                    errors.push(error);
                }
            }
            if !pending.is_empty() {
                std::thread::park_timeout(TICK);
            }
        }
        ensure!(
            errors.is_empty(),
            "owned process cleanup failed: {}",
            errors.join("; ")
        );
        Ok(())
    }

    /// Kill what is left of the process of `name` and reap it; if that fails it stays owned.
    fn reap(&mut self, name: &str) -> std::result::Result<(), String> {
        let Some(process) = self.children.get_mut(name) else {
            return Ok(());
        };
        if let Err(error) = process.terminate() {
            let error = format!("{name}: {error:#}");
            if let Some(status) = self.status.modules.get_mut(name) {
                status.phase = DeploymentPhase::Failed;
                status.error = Some(error.clone());
            }
            return Err(error);
        }
        self.children.remove(name);
        if let Some(status) = self.status.modules.get_mut(name) {
            status.pid = None;
            status.actual_fingerprint = None;
            status.report = None;
            status.phase = DeploymentPhase::Stopped;
        }
        Ok(())
    }

    fn stop_all(&mut self) -> Result<()> {
        if self.hosted.is_some() {
            return self.stop_hosted();
        }
        self.drop_held();
        // What is being stopped for a fault ends first; a failure there keeps nobody running.
        let finished = self.retire_before_stop();
        self.retries.clear();
        let names: Vec<_> = self.children.keys().cloned().collect();
        let stopped = self.stop_names(&names);
        finished.and(stopped)
    }

    fn start_hosted(&mut self, locks: &Locks) -> Result<()> {
        self.graph_generation = self
            .graph_generation
            .checked_add(1)
            .context("graph generation exhausted")?;
        let mut hosted = hosted::Hosted::new(
            &self.desired,
            self.graph_generation,
            Arc::clone(&self.writer),
        )?;
        hosted.lifelines = self.lifelines.clone();
        self.hosted.insert(hosted).spawn(
            &self.desired,
            &mut self.status,
            &self.remote,
            &mut self.launcher,
            &mut self.staged,
            locks,
        )
    }

    fn observe_hosted(&mut self) -> Result<()> {
        self.lifelines.progress();
        self.hosted
            .as_mut()
            .context("missing hosted owner state")?
            .tick(&self.desired, &mut self.status)
    }

    fn stop_hosted(&mut self) -> Result<()> {
        self.hosted
            .as_mut()
            .context("missing hosted owner state")?
            .stop_all(
                &self.desired,
                &mut self.status,
                reiny_core::host_protocol::StopReason::Requested,
                DeploymentPhase::Stopped,
            )?;
        while self
            .hosted
            .as_ref()
            .is_some_and(hosted::Hosted::has_children)
        {
            self.observe_hosted()?;
            self.note()?;
            if self
                .hosted
                .as_ref()
                .is_some_and(hosted::Hosted::has_children)
            {
                std::thread::park_timeout(TICK);
            }
        }
        Ok(())
    }

    fn identical_hosted(&self, prepared: &PreparedDeployment) -> Result<bool> {
        let digest = digest(&serde_json::to_vec(prepared)?);
        Ok(self.status.error.is_none()
            && self
                .hosted
                .as_ref()
                .is_some_and(|hosted| hosted.matches(&digest)))
    }

    fn spawn(&mut self, node: &PreparedModule, locks: &Locks) -> Result<()> {
        let (generation, process) = self.launcher.launch_module(
            node,
            &self.desired.domain,
            &self.status.owner_generation,
            locks,
        )?;
        let pid = process.id().context("spawned child has no process ID")?;
        self.children.insert(node.namespace.clone(), process);
        let status = self
            .status
            .modules
            .get_mut(&node.namespace)
            .context("missing desired module status")?;
        status.pid = Some(pid);
        status.generation = generation;
        status.actual_fingerprint = Some(node.fingerprint.clone());
        status.phase = DeploymentPhase::Starting;
        status.error = None;
        status.report = None;
        Ok(())
    }

    fn observe(&mut self) -> Result<()> {
        self.observe_modules()?;
        let stopping = self.retiring.busy();
        self.advance(Instant::now())?;
        // The phase was judged while the last stopped module was still there.
        if stopping && !self.retiring.busy() && self.watching() {
            self.judge_phase();
        }
        Ok(())
    }

    /// Whether the phase of the deployment still follows from what its modules do.
    fn watching(&self) -> bool {
        matches!(
            self.status.phase,
            DeploymentPhase::Starting | DeploymentPhase::Ready | DeploymentPhase::Degraded
        )
    }

    fn observe_modules(&mut self) -> Result<()> {
        // Nothing has been started yet: ask the gate again.
        if !self.cleared || self.hosts_held {
            if self.watching() {
                self.reconcile()?;
            }
            return Ok(());
        }
        if self.hosted.is_some() {
            return self.observe_hosted();
        }
        if !self.watching() {
            return Ok(());
        }
        let names: Vec<_> = self.children.keys().cloned().collect();
        self.start_round();
        for name in names {
            // What is being stopped is no longer observed.
            if !self.retiring.contains(&name) {
                self.observe_process(&name)?;
            }
        }
        self.end_round();
        // A start writes files: while the disk does not even take the state, it could hold
        // the loop for good.
        let disk_answers = !self.writer.behind();
        let held: Vec<_> = self.held.clone().into_iter().collect();
        for (name, restart) in held {
            if disk_answers && !self.retiring.suspending() {
                let node = self.node(&name)?;
                self.start(&node, restart)?;
            }
        }
        let due: Vec<_> = self
            .retries
            .iter()
            .filter(|(_, deadline)| disk_answers && Instant::now() >= **deadline)
            .map(|(name, _)| name.clone())
            .collect();
        for name in due {
            if self.retiring.suspending() {
                break;
            }
            self.retries.remove(&name);
            let node = self.node(&name)?;
            self.start(&node, true)?;
        }
        // A suspension starts nothing and keeps its reason as the deployment's error.
        if self.retiring.suspending() {
            return Ok(());
        }
        if self.enforce_connections()? {
            return Ok(());
        }
        self.judge_phase();
        Ok(())
    }

    /// The module `name` of the plan, apart from `self`.
    fn node(&self, name: &str) -> Result<PreparedModule> {
        self.desired
            .nodes
            .iter()
            .find(|node| node.namespace == name)
            .context("missing module to start")
            .cloned()
    }

    fn judge_phase(&mut self) {
        if self.all_modules_ready() {
            self.status.phase = if !self.status.modules.is_empty()
                && self
                    .status
                    .modules
                    .values()
                    .all(|status| status.phase == DeploymentPhase::Completed)
            {
                DeploymentPhase::Completed
            } else {
                DeploymentPhase::Ready
            };
        } else if self
            .status
            .modules
            .values()
            .any(|status| status.phase == DeploymentPhase::Failed)
        {
            if self.retries.is_empty()
                && self.status.modules.values().all(|status| {
                    matches!(
                        status.phase,
                        DeploymentPhase::Failed | DeploymentPhase::Completed
                    )
                })
            {
                self.status.phase = DeploymentPhase::Failed;
                self.status.error = self
                    .status
                    .modules
                    .values()
                    .find_map(|status| status.error.clone());
            } else {
                self.status.phase = DeploymentPhase::Degraded;
            }
        } else if self.degraded_modules().next().is_some() {
            self.status.phase = DeploymentPhase::Degraded;
        } else {
            self.status.phase = DeploymentPhase::Starting;
        }
        if self.status.phase != DeploymentPhase::Failed {
            self.status.error = self.losses();
        }
    }

    fn observe_process(&mut self, name: &str) -> Result<()> {
        let process = self
            .children
            .get_mut(name)
            .context("missing owned process")?;
        if let Some(exit) = process.poll_leader()? {
            let success = exit.success();
            let report_path = process.module_readiness()?.0.to_owned();
            process.terminate()?;
            self.children.remove(name);
            let node = self
                .desired
                .nodes
                .iter()
                .find(|node| node.namespace == name)
                .context("missing desired module")?;
            // What a task exits with says nothing when its transport closed: a program that goes
            // by `is_shutdown()` ends as after any stop, with work undone.
            let closed = readiness::transport_closed(&report_path);
            if node.run.kind == RunKind::Task && success && !closed {
                // The task may have written its report after the last poll, and
                // whatever consumes it is checked against that report.
                let report = match read_report(&report_path, node) {
                    Ok(Some(Ok(report))) => Some(report),
                    Ok(Some(Err(error))) => {
                        return self.failed(name, &format!("{error:#}"), false);
                    }
                    Ok(None) => None,
                    Err(error) => {
                        let error = format!("reading the module readiness report: {error:#}");
                        return self.failed(name, &error, false);
                    }
                };
                let status = self
                    .status
                    .modules
                    .get_mut(name)
                    .context("missing task status")?;
                status.phase = DeploymentPhase::Completed;
                status.pid = None;
                status.actual_fingerprint = None;
                status.error = None;
                if report.is_some() {
                    status.report = report;
                }
                return Ok(());
            }
            let restart = match node.run.restart {
                RestartPolicy::Manual => false,
                RestartPolicy::OnFailure | RestartPolicy::Always => true,
            };
            let why = if closed { "the transport closed; " } else { "" };
            return self.failed(name, &format!("{why}process exited: {exit}"), restart);
        }
        match self.judge_readiness(name)? {
            Some(reason) => self.stop_failed(name, &reason),
            None => Ok(()),
        }
    }

    /// Record what the running process of `name` reports and whether it is ready, and say
    /// why it has to be stopped, if it has to.
    fn judge_readiness(&mut self, name: &str) -> Result<Option<String>> {
        let process = self.children.get(name);
        let process = process.context("missing owned process")?;
        let (path, started) = process.module_readiness()?;
        let path = &path.to_owned();
        let (ready, withdrawn) = self.readiness(name, path)?;
        let node = self
            .desired
            .nodes
            .iter()
            .find(|node| node.namespace == name)
            .context("missing desired module")?;
        // The start deadline counts only until this process has been `Ready` once.
        let was_ready = self.status.modules.get(name).is_some_and(|status| {
            matches!(
                status.phase,
                DeploymentPhase::Ready | DeploymentPhase::Degraded
            )
        });
        // A process that has been ready is never `Starting` again.
        let overdue = started.elapsed() >= START_GRACE;
        match read_report(path, node)? {
            Some(Ok(report)) => {
                self.status
                    .modules
                    .get_mut(name)
                    .context("missing module status")?
                    .report = Some(report);
                self.record_readiness(name, ready);
                if started.elapsed() >= Duration::from_mins(1) {
                    self.attempts.remove(name);
                } else if let Some(attempts) = self.attempts.get_mut(name) {
                    attempts.report_accepted();
                }
            }
            Some(Err(error)) => return Ok(Some(format!("{error:#}"))),
            // The accepted report stands when its file has gone since.
            None if was_ready => self.record_readiness(name, ready),
            None if overdue => {
                return Ok(Some("application readiness report timed out".into()));
            }
            None => {}
        }
        // A start is judged without an answer too: a check may make starting harder.
        let failure = self.readiness_failure(name, overdue, withdrawn)?;
        Ok(failure.map(str::to_owned))
    }

    /// Record that the process of `name`, which is gone, failed.
    fn failed(&mut self, name: &str, error: &str, restart: bool) -> Result<()> {
        let status = self
            .status
            .modules
            .get_mut(name)
            .context("missing failed module status")?;
        let report_accepted = status.report.is_some();
        status.phase = DeploymentPhase::Failed;
        status.pid = None;
        status.actual_fingerprint = None;
        status.report = None;
        status.error = Some(error.to_owned());
        let policy = self
            .desired
            .nodes
            .iter()
            .find(|node| node.namespace == name)
            .context("missing failed desired module")?
            .run
            .on_failure;
        match policy {
            FailurePolicy::SuspendDeployment => self.suspend(name, error),
            FailurePolicy::Report => {
                if restart && !self.retiring.suspending() {
                    self.schedule_restart(name, report_accepted)?;
                }
            }
        }
        Ok(())
    }

    fn schedule_restart(&mut self, name: &str, report_accepted: bool) -> Result<()> {
        let attempts = self.attempts.entry(name.to_owned()).or_default();
        let delay = if report_accepted {
            Some(attempts.delay_after_crash())
        } else {
            attempts.delay_after_failed_start()
        };
        match delay {
            Some(delay) => {
                self.retries.insert(name.to_owned(), Instant::now() + delay);
                Ok(())
            }
            None => self.record_give_up(name),
        }
    }

    /// Extend the module's error with why it stays down and where its output is.
    fn record_give_up(&mut self, name: &str) -> Result<()> {
        let status = self
            .status
            .modules
            .get_mut(name)
            .context("missing given-up module status")?;
        let log = self
            .launcher
            .directory(status.generation)
            .join("stderr.log");
        let error = status.error.take().context("missing failed start error")?;
        status.error = Some(format!(
            "{error}; gave up after {FAILED_START_LIMIT} starts without a readiness report; \
             see {}",
            log.display()
        ));
        Ok(())
    }
}

/// The report at `path`, checked against what `node` is bound to; `None` while the
/// process has not written one.
fn read_report(path: &Path, node: &PreparedModule) -> Result<Option<Result<ModuleReport>>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let report = serde_json::from_slice::<ModuleReport>(&bytes)
        .context("invalid module readiness report")
        .and_then(|report| {
            validate_report(node, &report)?;
            Ok(report)
        });
    Ok(Some(report))
}

mod ahead;
mod applying;
mod asking;
mod attempts;
mod connections;
mod plan_record;
mod readiness;
mod replace;
mod retiring;
#[cfg(test)]
mod tests;
