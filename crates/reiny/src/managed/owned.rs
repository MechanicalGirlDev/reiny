//! Exclusive endpoint delegation, compiled child reports, and owned process reaping.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context;
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, watch};

use super::{BUNDLE_DIR_ENV, CONFIG_DIR_ENV, MODULE_REPORT_ENV, Ports};
use crate::bindings::{ModuleBindings, ModuleReport};
use crate::contract_io as config;
use crate::engine::{Engine, Guard, Key, Presence, QueryParams, READY_CHUNK, STOP_CHUNK};
use crate::{ModuleContext, Result};
use reiny_core::bindings::ENGINE_BINDINGS_VERSION;

/// Every owned child of this process that has not been reaped, for [`exit_now`].
static RUNNING: Mutex<BTreeMap<u32, mpsc::UnboundedSender<Termination>>> =
    Mutex::new(BTreeMap::new());

fn running() -> std::sync::MutexGuard<'static, BTreeMap<u32, mpsc::UnboundedSender<Termination>>> {
    RUNNING.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The domain and namespace of every owned child of this process, from before its spawn until it
/// is reaped. One name is one delegation of endpoints, so a second child of it is not started.
static NAMED: Mutex<BTreeSet<(String, String)>> = Mutex::new(BTreeSet::new());

fn named() -> std::sync::MutexGuard<'static, BTreeSet<(String, String)>> {
    NAMED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A child's name, given back when dropped.
struct Name((String, String));

impl Name {
    fn take(domain: &str, namespace: &str) -> Option<Self> {
        let name = (domain.to_owned(), namespace.to_owned());
        named().insert(name.clone()).then(|| Self(name))
    }
}

impl Drop for Name {
    fn drop(&mut self) {
        named().remove(&self.0);
    }
}

/// Takes a child off [`RUNNING`] when its supervisor lets go of it: once reaped, or when the
/// runtime drops the supervisor, which kills the child (`kill_on_drop`).
struct Listed(u32);

impl Drop for Listed {
    fn drop(&mut self) {
        running().remove(&self.0);
    }
}

/// Spawn `command` and record it in [`RUNNING`], locked over the spawn so that a forced exit
/// cannot miss the new child.
fn spawn_registered(
    command: &mut Command,
    kill: &mpsc::UnboundedSender<Termination>,
) -> Result<(Child, Listed)> {
    let mut live = running();
    let process = command.spawn().context("spawning owned child")?;
    let pid = process
        .id()
        .ok_or_else(|| anyhow::anyhow!("spawned child has no process id"))?;
    live.insert(pid, kill.clone());
    Ok((process, Listed(pid)))
}

#[cfg(all(test, unix))]
pub(crate) fn is_listed(pid: u32) -> bool {
    running().contains_key(&pid)
}

/// How long a process has to end once the SDK asks it to from within: the grace of `reiny stop`.
const EXIT_GRACE: Duration = Duration::from_secs(2);

/// `stop`, and `end` the process [`EXIT_GRACE`] later, whatever has become of that. `stop` and
/// then `say` run on a thread named `name`, beside this one, which keeps the time: neither a
/// stop hook nor a full log pipe may hold back the forced exit. Without a thread, only `stop`
/// runs, here.
pub(super) fn stop_then_end(
    name: &str,
    stop: impl Fn() + Clone + Send + 'static,
    say: impl FnOnce() + Send + 'static,
    end: impl FnOnce(),
) {
    let stopping = stop.clone();
    let spawned = std::thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            stopping();
            say();
        });
    if spawned.is_err() {
        stop();
    }
    std::thread::sleep(EXIT_GRACE);
    end();
}

/// Kill the owned children and end the process, as [`leave`] does.
pub(crate) fn exit_now(code: i32) -> ! {
    // Held to the end: no child can be spawned behind this. Nothing is logged while it is held.
    let children = running();
    #[cfg(unix)]
    for pid in children.keys() {
        // Zero and negative numbers would signal whole process groups.
        if let Ok(pid) = libc::pid_t::try_from(*pid)
            && pid > 0
        {
            // SAFETY: sends a signal and touches no memory. It fails if the child is gone.
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    }
    // Elsewhere only the supervisors can; give them a moment.
    #[cfg(not(unix))]
    {
        for kill in children.values() {
            let _ = kill.send(Termination::Forced);
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    leave(code)
}

/// End this process, and only it, without exit handlers or static destructors: every forced exit
/// goes through here. `std::process::exit` runs those while the other threads are still running,
/// and one that never returns (a driver library's, a C++ destructor's) would keep the process,
/// with nothing but SIGKILL left to end it. Output that is still buffered is lost.
pub(super) fn leave(code: i32) -> ! {
    #[cfg(unix)]
    // SAFETY: ends the process at once; nothing of it is used afterwards.
    unsafe {
        libc::_exit(code)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Threading::{GetCurrentProcess, TerminateProcess};

        let code = u32::try_from(code).unwrap_or(1);
        // SAFETY: the pseudo handle of this process is always valid.
        unsafe { TerminateProcess(GetCurrentProcess(), code) };
        // Only reached if that failed. This runs no exit handlers either.
        std::process::abort()
    }
}

/// How a supervisor is asked to end its child.
#[derive(Clone, Copy)]
pub(super) enum Termination {
    /// Ask the child to stop, and kill it after the grace period. What dropping does.
    Cooperative,
    /// [`OwnedChild::kill`].
    Forced,
}

pub(super) struct ChildState {
    pub(super) ready: bool,
    pub(super) exited: bool,
    pub(super) report: Option<ModuleReport>,
    pub(super) kill: mpsc::UnboundedSender<Termination>,
    _watch: Guard,
}

#[derive(Clone)]
enum ProcessState {
    Running,
    Exited(ExitStatus),
    Failed(String),
}

/// An owned helper process. Dropping the handle (or the host's [`ModuleContext`]) requests
/// termination: the child gets its cooperative stop, then is killed after one second; the
/// supervisor reaps it. That needs the tokio runtime to keep running. [`crate::run_with`] takes
/// care of it; with a runtime of your own, request shutdown and await [`Self::wait`] before
/// dropping the runtime, or the child is killed with it.
///
/// Keep this handle alive while the helper implements delegated endpoints. [`Self::wait`] and
/// [`Self::kill`] finish only after the child has been reaped, not merely after a stop request.
pub struct OwnedChild {
    name: String,
    pid: u32,
    bindings: ModuleBindings,
    /// The engine of the parent.
    engine: String,
    report_path: PathBuf,
    ports: Arc<Mutex<Ports>>,
    ready: watch::Receiver<bool>,
    process: watch::Receiver<ProcessState>,
    kill: mpsc::UnboundedSender<Termination>,
}

impl Drop for OwnedChild {
    fn drop(&mut self) {
        self.request_kill(Termination::Cooperative);
    }
}

impl OwnedChild {
    fn request_kill(&self, how: Termination) {
        if self.kill.send(how).is_err() && matches!(*self.process.borrow(), ProcessState::Running) {
            let (child, pid) = (self.name.clone(), self.pid);
            super::files::log_aside(super::files::PATIENCE, move || {
                tracing::warn!(
                    child,
                    pid,
                    "owned child supervisor ended before reporting process exit"
                );
            });
        }
        // A closed channel after Exited/Failed is normal: the supervisor has already reaped.
    }

    /// The child process id, retained after reaping for diagnostics.
    #[must_use]
    pub fn id(&self) -> u32 {
        self.pid
    }

    /// The child's distinct runtime and readiness namespace.
    #[must_use]
    pub fn namespace(&self) -> &str {
        &self.bindings.namespace
    }

    /// Wait at most ten seconds for exact live readiness, then verify the child's compiled report.
    pub async fn wait_ready(&mut self) -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                anyhow::ensure!(
                    matches!(*self.process.borrow(), ProcessState::Running),
                    "owned child '{}' exited before readiness",
                    self.name
                );
                if *self.ready.borrow_and_update() {
                    break;
                }
                tokio::select! {
                    result = self.ready.changed() => result.context("child readiness watch ended")?,
                    result = self.process.changed() => result.context("child process watch ended")?,
                }
            }
            let report: ModuleReport = serde_json::from_slice(
                &std::fs::read(&self.report_path).context("reading owned child report")?,
            )
            .context("parsing owned child report")?;
            // First, so that a report without an engine id is told by that.
            let reported = report.engine.as_deref();
            if self.bindings.version == ENGINE_BINDINGS_VERSION && reported != Some(&self.engine) {
                self.request_kill(Termination::Forced);
                anyhow::bail!(
                    "owned child '{}' reported the engine `{}`, its parent runs on `{}`",
                    self.name,
                    reported.unwrap_or("none"),
                    self.engine
                );
            }
            reiny_core::bindings::validate_report(&self.bindings, &report)
                .context("invalid owned child report")?;
            let mut ports = self.ports.lock().unwrap_or_else(PoisonError::into_inner);
            let child = ports
                .children
                .get_mut(&self.name)
                .ok_or_else(|| anyhow::anyhow!("owned child registration disappeared"))?;
            anyhow::ensure!(child.ready && !child.exited, "owned child lost readiness");
            child.report = Some(report);
            Ok(())
        })
        .await
        .context("owned child readiness deadline elapsed")?
    }

    /// Wait for the process supervisor to reap the child.
    pub async fn wait(&mut self) -> Result<ExitStatus> {
        loop {
            match self.process.borrow_and_update().clone() {
                ProcessState::Running => {}
                ProcessState::Exited(status) => return Ok(status),
                ProcessState::Failed(message) => anyhow::bail!(message),
            }
            self.process
                .changed()
                .await
                .context("child process supervisor ended")?;
        }
    }

    /// Kill the owned child at once, also while its cooperative stop is under way, and wait for
    /// reaping.
    pub async fn kill(&mut self) -> Result<ExitStatus> {
        self.request_kill(Termination::Forced);
        self.wait().await
    }
}

impl ModuleContext {
    /// Resolve a declared executable from the prepared bundle, never from a developer directory.
    pub fn artifact(&self, name: &str) -> Result<PathBuf> {
        let bindings = self
            .module
            .bindings
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("artifacts require managed module bindings"))?;
        anyhow::ensure!(
            bindings.executables.iter().any(|item| item == name),
            "undeclared executable '{name}'"
        );
        crate::validate_segment("executable", name)?;
        anyhow::ensure!(!matches!(name, "." | ".."), "invalid executable name");
        let directory = self
            .module
            .bundle_dir
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("{BUNDLE_DIR_ENV} is required for artifacts"))?;
        anyhow::ensure!(directory.is_absolute(), "{BUNDLE_DIR_ENV} must be absolute");
        let directory = directory
            .canonicalize()
            .context("resolving prepared bundle")?;
        let filename = if cfg!(windows)
            && !Path::new(name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
        {
            format!("{name}.exe")
        } else {
            name.to_string()
        };
        let executable = directory
            .join(filename)
            .canonicalize()
            .context("resolving declared executable")?;
        anyhow::ensure!(
            executable.parent() == Some(directory.as_path()) && executable.is_file(),
            "executable escapes prepared bundle"
        );
        Ok(executable)
    }

    /// The optional prepared configuration asset directory.
    pub fn config_dir(&self) -> Result<Option<&Path>> {
        anyhow::ensure!(
            self.module.bindings.is_some(),
            "prepared configuration requires managed bindings"
        );
        if let Some(path) = &self.module.config_dir {
            anyhow::ensure!(
                path.is_absolute() && path.is_dir(),
                "{CONFIG_DIR_ENV} must be an absolute directory"
            );
        }
        Ok(self.module.config_dir.as_deref())
    }

    /// Spawn a declared owned child using an executable returned by [`Self::artifact`].
    ///
    /// `directory` must be an absolute writable runtime directory. A fresh child subdirectory
    /// contains its dedicated bindings and report; stale files are never accepted. The command's
    /// application arguments are preserved. SDK identity, domain and contract arguments are set
    /// here, and the child's endpoint address remains the host's public namespace.
    ///
    /// Dropping the handle or this context only starts the child's cooperative stop. With a
    /// runtime of your own, await [`OwnedChild::wait`] before returning from it. A
    /// `process::exit` or a crash of the host within that grace period leaves the child running.
    ///
    /// A child is not started while one of its name runs, in this context or another: the call
    /// fails at once. Before starting it again from a new context, await `wait()` of the old one.
    /// A child that another program runs is noticed only as far as the engine knows of it when
    /// this is called; nothing is waited for.
    pub fn spawn_owned_child(
        &self,
        name: &str,
        command: &mut Command,
        directory: &Path,
    ) -> Result<OwnedChild> {
        let bindings = self
            .module
            .bindings
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("owned children require module bindings"))?;
        let child_bindings = delegated_bindings(bindings, name)?;
        anyhow::ensure!(
            directory.is_absolute(),
            "owned child runtime directory must be absolute"
        );
        self.staged_program(command, &bindings.executables)?;
        let handle = tokio::runtime::Handle::try_current()
            .context("owned child requires a Tokio runtime")?;
        let running = || anyhow::anyhow!("owned child '{name}' is already running");
        let reserved = Name::take(&self.domain, &child_bindings.namespace).ok_or_else(running)?;
        // Before the lock below: an engine may call a new watch on this thread, and the callback
        // takes that lock.
        let (guard, ready) = self.watch_owned_child(name, &child_bindings.namespace)?;
        let mut ports = self
            .module
            .ports
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // Taken before the shutdown check: whoever requests shutdown then sees this child.
        let supervised = self.module.supervision.subscribe();
        anyhow::ensure!(
            !self.shutdown.is_triggered() && ports.ready.is_none(),
            "cannot spawn a child after readiness or shutdown"
        );
        anyhow::ensure!(
            !ports.children.contains_key(name),
            "owned child '{name}' already spawned"
        );
        // Another program's child, as far as the engine has said so by now.
        if *ready.borrow() {
            return Err(running());
        }
        // Said here: the spawn would only answer `Bad file descriptor`.
        #[cfg(unix)]
        anyhow::ensure!(
            !super::lease::closed(),
            "this program closed the descriptor of the deployment owner's pipe (as `close_range` \
             and `closefrom` do), which an owned child inherits"
        );
        let child_dir = directory.join(name);
        std::fs::create_dir(&child_dir).context("creating fresh owned child runtime directory")?;
        let bindings_path = child_dir.join("bindings.json");
        let report_path = child_dir.join("report.json");
        std::fs::write(&bindings_path, serde_json::to_vec(&child_bindings)?)?;
        self.hand_down_engine(command, &child_dir)?;
        command
            .arg("--name")
            .arg(&child_bindings.namespace)
            .arg("--domain")
            .arg(&self.domain)
            .arg("--module-bindings")
            .arg(&bindings_path)
            .env(MODULE_REPORT_ENV, &report_path)
            .kill_on_drop(true);
        self.hand_down(command);
        let (kill, kills) = mpsc::unbounded_channel();
        let (process, listed) = spawn_registered(command, &kill)?;
        let pid = listed.0;
        let (process_tx, process_rx) = watch::channel(ProcessState::Running);
        ports.children.insert(
            name.to_string(),
            ChildState {
                ready: false,
                exited: false,
                report: None,
                kill: kill.clone(),
                _watch: guard,
            },
        );
        drop(ports);
        self.child_monitor(name).start(
            &handle,
            (process, listed, reserved),
            kills,
            process_tx,
            supervised,
        );
        Ok(OwnedChild {
            name: name.to_string(),
            pid,
            bindings: child_bindings,
            engine: self.engine.id().to_owned(),
            report_path,
            ports: Arc::clone(&self.module.ports),
            ready,
            process: process_rx,
            kill,
        })
    }

    /// A child runs only what the bundle declares and has staged.
    fn staged_program(&self, command: &Command, executables: &[String]) -> Result<()> {
        let program = Path::new(command.as_std().get_program());
        anyhow::ensure!(
            program.is_absolute(),
            "owned child executable must come from artifact()"
        );
        let program = program.canonicalize().context("resolving child program")?;
        for executable in executables {
            if self.artifact(executable)? == program {
                return Ok(());
            }
        }
        anyhow::bail!("owned child executable is not a declared staged artifact")
    }

    /// Name the engine and write its settings for a child. A module given `--engine` hands
    /// both on as it was given them; without it the source's own flag is used.
    fn hand_down_engine(&self, command: &mut Command, child_dir: &Path) -> Result<()> {
        let engine = self.module.configured_engine.as_deref();
        if let Some(engine) = engine {
            command.arg("--engine").arg(engine);
        }
        if let Some(config) = &self.module.child_engine_config {
            let path = child_dir.join(config.file_name);
            std::fs::write(&path, &config.contents)?;
            let flag = engine.map_or(config.flag, |_| "--engine-config");
            command.arg(flag).arg(path);
        }
        Ok(())
    }

    /// Give a child what it takes over from this module: the prepared directories and the
    /// deployment owner's lease.
    fn hand_down(&self, command: &mut Command) {
        if let Some(path) = &self.module.bundle_dir {
            command.env(BUNDLE_DIR_ENV, path);
        }
        if let Some(path) = &self.module.config_dir {
            command.env(CONFIG_DIR_ENV, path);
        } else {
            command.env_remove(CONFIG_DIR_ENV);
        }
        #[cfg(unix)]
        super::lease::pass_on(command);
    }

    /// Resolves [`watch::Sender::closed`] once every owned child has been reaped.
    pub(crate) fn supervision(&self) -> watch::Sender<()> {
        self.module.supervision.clone()
    }

    fn child_monitor(&self, name: &str) -> ChildMonitor {
        ChildMonitor {
            ports: Arc::downgrade(&self.module.ports),
            name: name.to_owned(),
            shutdown: self.shutdown.clone(),
            engine: Arc::clone(&self.engine),
            stop_key: Key::module(
                &self.domain,
                Some(&format!("{}/owned/{name}", self.id)),
                STOP_CHUNK,
            ),
        }
    }

    fn watch_owned_child(
        &self,
        name: &str,
        namespace: &str,
    ) -> Result<(Guard, watch::Receiver<bool>)> {
        let (ready_tx, ready) = watch::channel(false);
        let observed_ports = Arc::downgrade(&self.module.ports);
        let observed_name = name.to_string();
        let shutdown = self.shutdown.clone();
        let key = Key::module(&self.domain, Some(namespace), READY_CHUNK);
        let guard = self.engine.watch_alive(
            &key,
            Box::new(move |event| {
                let is_ready = matches!(event, Presence::Joined(_));
                if let Some(ports) = observed_ports.upgrade() {
                    let mut ports = ports.lock().unwrap_or_else(PoisonError::into_inner);
                    if let Some(child) = ports.children.get_mut(&observed_name) {
                        let lost = child.ready && !is_ready;
                        child.ready = is_ready && !child.exited;
                        if lost {
                            child.report = None;
                            ports.ready = None;
                            shutdown.trigger();
                        }
                    }
                }
                ready_tx.send_replace(is_ready);
            }),
        )?;
        Ok((guard, ready))
    }
}

struct ChildMonitor {
    ports: std::sync::Weak<Mutex<Ports>>,
    name: String,
    shutdown: crate::shutdown::Shutdown,
    engine: Arc<dyn Engine>,
    stop_key: Key,
}

impl ChildMonitor {
    fn start(
        self,
        handle: &tokio::runtime::Handle,
        (mut process, listed, reserved): (Child, Listed, Name),
        mut kills: mpsc::UnboundedReceiver<Termination>,
        process_tx: watch::Sender<ProcessState>,
        supervised: watch::Receiver<()>,
    ) {
        handle.spawn(async move {
            let Self {
                ports: process_ports,
                name,
                shutdown,
                engine,
                stop_key,
            } = self;
            let status = tokio::select! {
                result = process.wait() => result,
                how = kills.recv() => match how {
                    Some(Termination::Forced) => kill_and_reap(&mut process).await,
                    _ => stop_and_reap(&mut process, &mut kills, &engine, &stop_key).await,
                },
                () = shutdown.wait() => {
                    stop_and_reap(&mut process, &mut kills, &engine, &stop_key).await
                }
            };
            // Reaped: its pid may be reused and must not be signalled any more.
            drop(listed);
            drop(reserved);
            if let Some(ports) = process_ports.upgrade() {
                let mut ports = ports.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(child) = ports.children.get_mut(&name) {
                    child.exited = true;
                    child.ready = false;
                    child.report = None;
                }
                ports.ready = None;
            }
            shutdown.trigger();
            process_tx.send_replace(match status {
                Ok(status) => ProcessState::Exited(status),
                Err(error) => ProcessState::Failed(error.to_string()),
            });
            drop(supervised);
        });
    }
}

async fn kill_and_reap(process: &mut Child) -> std::io::Result<ExitStatus> {
    process.kill().await?;
    process
        .try_wait()?
        .ok_or_else(|| std::io::Error::other("child was not reaped"))
}

/// Resolves once [`OwnedChild::kill`] is called. Further cooperative requests change nothing.
async fn forced(kills: &mut mpsc::UnboundedReceiver<Termination>) {
    while let Some(how) = kills.recv().await {
        if matches!(how, Termination::Forced) {
            return;
        }
    }
    std::future::pending::<()>().await;
}

async fn stop_and_reap(
    process: &mut Child,
    kills: &mut mpsc::UnboundedReceiver<Termination>,
    engine: &Arc<dyn Engine>,
    key: &Key,
) -> std::io::Result<ExitStatus> {
    // Leave room for the enclosing deployment owner's two-second tree deadline.
    let grace = Duration::from_secs(1);
    let deadline = tokio::time::Instant::now() + grace;
    // Keep the query alive, but wait for process exit rather than treating its ack as cleanup.
    let _request = match engine.query(
        key,
        QueryParams {
            payload: Some(Vec::new()),
            attachment: None,
            timeout: grace,
        },
    ) {
        Ok(replies) => Some(replies),
        Err(error) => {
            let (key, error) = (key.to_string(), error.to_string());
            super::files::log_aside(Duration::ZERO, move || {
                tracing::warn!(key, error, "owned child cooperative stop unavailable");
            });
            None
        }
    };
    tokio::select! {
        status = process.wait() => status,
        () = tokio::time::sleep_until(deadline) => kill_and_reap(process).await,
        () = forced(kills) => kill_and_reap(process).await,
    }
}

pub(super) fn delegated_bindings(bindings: &ModuleBindings, name: &str) -> Result<ModuleBindings> {
    let delegation = bindings
        .children
        .get(name)
        .ok_or_else(|| anyhow::anyhow!("undeclared owned child '{name}'"))?;
    let child = ModuleBindings {
        version: bindings.version,
        namespace: format!("{}/owned/{name}", bindings.namespace),
        endpoint_namespace: bindings.endpoint_namespace.clone(),
        inputs: delegation
            .inputs
            .iter()
            .map(|name| (name.clone(), bindings.inputs[name].clone()))
            .collect(),
        outputs: delegation
            .outputs
            .iter()
            .map(|name| (name.clone(), bindings.outputs[name].clone()))
            .collect(),
        children: BTreeMap::new(),
        executables: bindings.executables.clone(),
    };
    config::validate_bindings(&child, &child.namespace)?;
    Ok(child)
}
