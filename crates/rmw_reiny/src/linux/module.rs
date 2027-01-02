//! The reiny module that this process is: one for the life of the process, whatever the node
//! creates, destroys, shuts down and initializes again.

use std::collections::BTreeMap;
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::{Context as _, ensure};
use reiny::bindings::ModuleBindings;
use reiny::engine::{BoxFuture, ChildEngineConfig, Engine, EngineSource};
use reiny::{ModuleContext, RuntimeOptions};
use reiny_engine_zenoh::ZenohOptions;
use serde::Deserialize;

use super::graph::Graph;
use super::ports::Ports;
use super::waiting::lock;

/// The file with the settings of a ROS leaf, written by the deployment owner.
const MODULE_ENV: &str = "REINY_ROS_MODULE";
const VERSION: u64 = 1;

/// What the owner tells a ROS leaf.
#[derive(Debug, Deserialize)]
pub(crate) struct Settings {
    domain: String,
    /// The instance path, which also names the leaf in messages.
    pub(crate) name: String,
    bindings: PathBuf,
    engine: String,
    engine_config: Option<PathBuf>,
    /// ROS name to port.
    pub(crate) topics: BTreeMap<String, String>,
    undeclared_topics: String,
}

impl Settings {
    pub(super) fn open_topics(&self) -> bool {
        self.undeclared_topics == "open"
    }
}

pub(crate) struct Module {
    pub(crate) settings: Settings,
    pub(crate) bindings: ModuleBindings,
    pub(crate) context: ModuleContext,
    /// For what the SDK has no raw form of: `@schema`.
    pub(crate) engine: Arc<dyn Engine>,
    pub(crate) runtime: tokio::runtime::Runtime,
    pub(crate) ports: Ports,
    pub(super) graph: Arc<Graph>,
    process: u32,
    /// Locked as long as the process lives: one leaf is one process.
    _settings_file: File,
}

/// The module of this process, started by the first call, or `None` in a process that reiny did
/// not start from a leaf.
pub(crate) fn join() -> anyhow::Result<Option<&'static Module>> {
    static MODULE: Mutex<Option<&'static Module>> = Mutex::new(None);

    let Some(path) = std::env::var_os(MODULE_ENV).map(PathBuf::from) else {
        return Ok(None);
    };
    let mut module = lock(&MODULE);
    if let Some(module) = *module {
        module.ensure_same_process()?;
        ensure!(
            !module.context.is_shutdown(),
            "this module has been asked to stop"
        );
        return Ok(Some(module));
    }
    let started = start(&path).with_context(|| format!("{MODULE_ENV}={}", path.display()))?;
    *module = Some(started);
    Ok(Some(started))
}

impl Module {
    pub(crate) fn leaf(&self) -> (&Settings, &ModuleBindings) {
        (&self.settings, &self.bindings)
    }

    /// A forked copy has none of the threads that receive, send and stop.
    pub(crate) fn ensure_same_process(&self) -> anyhow::Result<()> {
        ensure!(
            self.process == std::process::id(),
            "a forked process cannot use the module of its parent: one leaf is one process"
        );
        Ok(())
    }

    /// Announce readiness, on a thread of its own: it waits for the disk.
    pub(crate) fn announce(&'static self) -> anyhow::Result<()> {
        std::thread::Builder::new()
            .name("rmw_reiny-ready".into())
            .spawn(|| {
                match self.context.ready() {
                    Ok(()) => tracing::info!("every declared topic and service is open; ready"),
                    Err(_) if self.context.is_shutdown() => {}
                    // As with a native module that never gets ready, the owner ends this one.
                    Err(error) => tracing::error!("cannot become ready: {error:#}"),
                }
            })?;
        Ok(())
    }
}

fn start(path: &Path) -> anyhow::Result<&'static Module> {
    let (settings, settings_file) = read(path)?;
    let bindings: ModuleBindings = serde_json::from_slice(&std::fs::read(&settings.bindings)?)
        .with_context(|| format!("parsing {}", settings.bindings.display()))?;
    check(&settings, &bindings)?;

    // As `reiny::run_with` does. This library has a `tracing` of its own, which no node sees.
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .log_internal_errors(false)
        .try_init();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("rmw_reiny")
        .enable_all()
        .build()?;
    let mut zenoh = ZenohOptions::default();
    zenoh.use_zenoh_file(settings.engine_config.clone());
    let opened = Arc::new(OnceLock::new());
    let source = Opening(zenoh, Arc::clone(&opened));
    let options = RuntimeOptions::new(settings.name.clone(), source)
        .with_domain(settings.domain.clone())
        .with_bindings_file(settings.bindings.clone())
        .without_tracing();
    let context = runtime.block_on(ModuleContext::open(options))?;
    let engine = opened.get().cloned().context("the engine did not open")?;

    let module: &'static Module = Box::leak(Box::new(Module {
        ports: Ports::default(),
        graph: Arc::new(Graph::default()),
        settings,
        bindings,
        context,
        engine,
        runtime,
        process: std::process::id(),
        _settings_file: settings_file,
    }));
    // Before the node gets to do anything. Without this thread it could not be stopped.
    std::thread::Builder::new()
        .name("rmw_reiny-stop".into())
        .spawn(|| stop(module))?;
    module.watch_sources()?;
    Graph::watch_managed(module);
    if module.bindings.inputs.is_empty() && module.bindings.outputs.is_empty() {
        module.announce()?;
    }
    Ok(module)
}

fn read(path: &Path) -> anyhow::Result<(Settings, File)> {
    let file = File::open(path)?;
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => anyhow::bail!(
            "another process runs as this leaf already: one leaf is one process, and what it \
             starts must not use ROS with this variable"
        ),
        Err(TryLockError::Error(error)) => return Err(error).context("locking"),
    }
    let text: serde_json::Value = serde_json::from_reader(&file)?;
    ensure!(
        text["version"].as_u64() == Some(VERSION),
        "version {} of the settings is not supported (expected {VERSION}): build rmw_reiny and \
         reiny from the same release",
        text["version"]
    );
    Ok((serde_json::from_value(text)?, file))
}

/// Refuse what this version cannot do, before anything is opened.
fn check(settings: &Settings, bindings: &ModuleBindings) -> anyhow::Result<()> {
    let leaf = &settings.name;
    ensure!(
        settings.undeclared_topics == "strict" || settings.open_topics(),
        "leaf `{leaf}`: invalid `undeclared_topics: {}`; expected `strict` or `open`",
        settings.undeclared_topics
    );
    ensure!(
        settings.engine == "zenoh",
        "leaf `{leaf}`: rmw_reiny runs on zenoh, the deployment configures `{}`",
        settings.engine
    );
    for (name, port) in &settings.topics {
        ensure!(
            bindings.inputs.contains_key(port) || bindings.outputs.contains_key(port),
            "leaf `{leaf}`: `{name}` names no port of its bindings"
        );
    }
    Ok(())
}

/// Wait for the end that reiny asks for and pass it on as the signal that ROS nodes handle.
/// Nothing stands between the two: no lock that a node can hold, no log line, no callback.
fn stop(module: &Module) {
    module.runtime.block_on(module.context.shutdown());
    interrupt();
    tracing::info!("reiny asked this module to stop: sent SIGINT to the node");
}

/// Send SIGINT to this process. Where nobody has asked for it and it is ignored, as in a process
/// started in the background of a script, it would be lost: then it gets its default action back.
fn interrupt() {
    // SAFETY: plain system calls on two local structs, which all-zero bytes are valid for.
    unsafe {
        let mut now: libc::sigaction = std::mem::zeroed();
        if libc::sigaction(libc::SIGINT, std::ptr::null(), &raw mut now) == 0
            && now.sa_sigaction == libc::SIG_IGN
        {
            let mut default: libc::sigaction = std::mem::zeroed();
            default.sa_sigaction = libc::SIG_DFL;
            libc::sigaction(libc::SIGINT, &raw const default, &raw mut now);
            if now.sa_sigaction != libc::SIG_IGN {
                // The node has installed its handler in between.
                libc::sigaction(libc::SIGINT, &raw const now, std::ptr::null_mut());
            }
        }
        // To the main thread, as a terminal's SIGINT in effect is: a signal to the whole process
        // can be taken by a thread that is just starting (the SDK starts one to answer `@stop`),
        // and would then not wake the main thread out of a sleep.
        let process = libc::getpid();
        if !main_thread_takes_interrupts()
            || libc::syscall(libc::SYS_tgkill, process, process, libc::SIGINT) != 0
        {
            libc::kill(process, libc::SIGINT);
        }
    }
}

/// Whether the main thread still runs and does not block SIGINT, as it does in a program that
/// waits for signals on another thread.
fn main_thread_takes_interrupts() -> bool {
    let process = std::process::id();
    let status = std::fs::read_to_string(format!("/proc/self/task/{process}/status"));
    status.is_ok_and(|status| takes_interrupts(&status))
}

/// Read that out of the `status` file of a thread.
fn takes_interrupts(status: &str) -> bool {
    let field = |name| status.lines().find_map(|line| line.strip_prefix(name));
    let blocked = field("SigBlk:").and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok());
    let ended = field("State:").is_none_or(|state| state.trim().starts_with(['Z', 'X']));
    !ended && blocked.is_some_and(|mask| mask & (1 << (libc::SIGINT - 1)) == 0)
}

/// The zenoh source of every module, which also keeps the engine it opened. The SDK opens it
/// itself, so that it watches the owner before, as in every module.
struct Opening(ZenohOptions, Arc<OnceLock<Arc<dyn Engine>>>);

impl EngineSource for Opening {
    fn engine_id(&self) -> &str {
        self.0.engine_id()
    }

    fn take_arguments(&mut self, args: &mut Vec<String>) -> reiny::Result<()> {
        self.0.take_arguments(args)
    }

    fn open(&self) -> BoxFuture<'_, reiny::Result<Arc<dyn Engine>>> {
        Box::pin(async move {
            let engine = self.0.open().await?;
            Ok(Arc::clone(self.1.get_or_init(|| engine)))
        })
    }

    fn child_config(&self) -> reiny::Result<Option<ChildEngineConfig>> {
        Ok(None)
    }

    fn open_hosted<'a>(
        &'a self,
        transport: &'a reiny_core::host_protocol::TransportSettings,
        host: &'a str,
    ) -> BoxFuture<'a, Result<Arc<dyn Engine>, reiny_core::host_protocol::FailureCode>> {
        self.0.open_hosted(transport, host)
    }
}

#[cfg(test)]
mod tests {
    use super::takes_interrupts;

    #[test]
    fn a_main_thread_that_blocks_sigint_or_has_ended_is_not_sent_one() {
        let status = |state: &str, blocked: &str| {
            format!("Name:\tnode\nState:\t{state}\nSigPnd:\t0\nSigBlk:\t{blocked}\n")
        };
        assert!(takes_interrupts(&status(
            "S (sleeping)",
            "0000000000000000"
        )));
        assert!(takes_interrupts(&status("R (running)", "fffffffffffffffd")));
        assert!(!takes_interrupts(&status(
            "S (sleeping)",
            "0000000000000002"
        )));
        assert!(!takes_interrupts(&status("Z (zombie)", "0000000000000000")));
        assert!(!takes_interrupts(""));
    }
}
