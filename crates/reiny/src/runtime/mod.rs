//! Startup options and entry points for a launch.
//!
//! `#[reiny::main]` does nothing but call [`RuntimeOptions::from_args`] → [`run_with`], so building
//! the options yourself gets you the same entry point as a library. When the tokio runtime is yours
//! already (tests, a bridge), [`ModuleContext::open`] is the async entry point.

use std::future::Future;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use tracing::Level;

use crate::bindings::ModuleBindings;
use crate::engine::{ChildEngineConfig, Engine, EngineSource};
use crate::managed::MODULE_REPORT_ENV;
use crate::{DEFAULT_DOMAIN, ModuleContext, Result};

mod startup;

/// The environment variable key for giving the domain. The way to split systems apart without editing
/// a config — parallel CI jobs, for instance.
pub const DOMAIN_ENV: &str = "REINY_DOMAIN";

/// The launch runtime's startup options.
pub struct RuntimeOptions {
    /// The instance namespace. Slash-separated module paths are preserved in the key's source.
    pub id: String,
    /// The logical namespace. It becomes the key's `<domain>` segment.
    pub domain: String,
    /// The engine to use. `None` opens one from the source given to
    /// [`RuntimeOptions::with_engine_source`]. Tests slot [`crate::engine::Local`] in here.
    pub engine: Option<Arc<dyn Engine>>,
    engine_source: Option<Box<dyn EngineSource>>,
    /// Whether reiny installs a global `tracing_subscriber`.
    ///
    /// A launch with a subscriber of its own (a log-collecting layer, say) sets it to `false`. Left
    /// `true`, reiny silently does nothing if it is beaten to it (`try_init` does not win when it runs
    /// later), which means taking on an ordering dependency on "install it before reiny does".
    pub install_tracing: bool,
    /// The log level, when `install_tracing` is true.
    pub log_level: Level,
    /// tokio's worker thread count (unset = tokio's default, the CPU count).
    pub worker_threads: Option<usize>,
    /// `--config <path>`. The raw material for [`ModuleContext::config_table`](crate::ModuleContext::config_table).
    pub config_path: Option<PathBuf>,
    /// A resolved named-port contract supplied directly by an embedding supervisor.
    pub module_bindings: Option<ModuleBindings>,
    /// The absolute JSON contract supplied by `--module-bindings`.
    pub module_bindings_path: Option<PathBuf>,
    /// Optional absolute runtime report path, defaulting to `REINY_MODULE_REPORT`.
    pub module_report_path: Option<PathBuf>,
    /// The arguments reiny did not interpret. Passed straight to [`ModuleContext::extra_args`](crate::ModuleContext::extra_args).
    pub extra_args: Vec<String>,
    argument_errors: Vec<String>,
    bindings_requested: bool,
}

impl RuntimeOptions {
    /// Configure a module embedded in an existing runtime with an already resolved contract.
    #[must_use]
    pub fn with_bindings(mut self, bindings: ModuleBindings) -> Self {
        self.module_bindings = Some(bindings);
        self
    }

    /// Use a resolved contract file instead of supplying the contract in memory.
    #[must_use]
    pub fn with_bindings_file(mut self, path: PathBuf) -> Self {
        self.module_bindings_path = Some(path);
        self
    }

    /// Reuse a caller-owned engine rather than opening a new session.
    #[must_use]
    pub fn with_engine(mut self, engine: Arc<dyn Engine>) -> Self {
        self.engine = Some(engine);
        self
    }

    /// Leave global tracing configuration to the embedding application.
    #[must_use]
    pub fn without_tracing(mut self) -> Self {
        self.install_tracing = false;
        self
    }

    /// Run without writing a readiness report, even if the parent set its environment variable.
    #[must_use]
    pub fn without_module_report(mut self) -> Self {
        self.module_report_path = None;
        self
    }

    /// Set the launch domain, replacing the environment-derived default.
    #[must_use]
    pub fn with_domain(mut self, domain: String) -> Self {
        self.domain = domain;
        self
    }

    /// Apply CLI and embedding options without duplicating startup's default resolution.
    pub fn configure_launch(&mut self, domain: Option<&str>, config_path: Option<PathBuf>) {
        if let Some(domain) = domain {
            self.domain.clear();
            self.domain.push_str(domain);
        }
        self.config_path = config_path;
    }

    /// Open the engine from `source` when [`RuntimeOptions::engine`] is unset. The source takes
    /// its own flags out of `extra_args` here and applies them on top of what it already holds.
    #[must_use]
    pub fn with_engine_source(mut self, mut source: impl EngineSource + 'static) -> Self {
        source.take_arguments(&mut self.extra_args);
        self.engine_source = Some(Box::new(source));
        self
    }

    fn validate_arguments(&self) -> Result<()> {
        anyhow::ensure!(
            self.argument_errors.is_empty(),
            "{}",
            self.argument_errors.join("; ")
        );
        Ok(())
    }

    fn take_resolved_bindings(&mut self) -> Result<ModuleBindings> {
        anyhow::ensure!(
            !(self.module_bindings.is_some() && self.module_bindings_path.is_some()),
            "supply module bindings either directly or by path, not both"
        );
        let bindings = match self.module_bindings.take() {
            Some(bindings) => Some(bindings),
            None => self
                .module_bindings_path
                .as_deref()
                .map(crate::contract_io::read_bindings)
                .transpose()?,
        };
        bindings.ok_or_else(|| {
            anyhow::anyhow!("module bindings are required; launch through reiny apply/run with explicit YAML ports")
        })
    }

    /// The defaults. Apart from `id`, the bare state that has looked at no `--` argument.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            domain: std::env::var(DOMAIN_ENV).unwrap_or_else(|_| DEFAULT_DOMAIN.to_string()),
            engine: None,
            engine_source: None,
            install_tracing: true,
            log_level: Level::INFO,
            worker_threads: None,
            config_path: None,
            module_bindings: None,
            module_bindings_path: None,
            module_report_path: std::env::var_os(MODULE_REPORT_ENV).map(PathBuf::from),
            extra_args: Vec::new(),
            argument_errors: Vec::new(),
            bindings_requested: false,
        }
    }

    /// Build from the process arguments. The path `#[reiny::main]` takes.
    ///
    /// The only ones interpreted are `--id` / `--name` / `--log-level` / `--config` / `--domain` /
    /// `--module-bindings`. Transport flags are the engine source's to interpret.
    /// **An unknown argument is not an error**; it
    /// lands in [`RuntimeOptions::extra_args`] — reiny cannot know a launch's own arguments, and being
    /// strict would break every existing launch. Catching typos is the launch's argument parser's job.
    #[must_use]
    pub fn from_args(default_id: &str) -> Self {
        Self::from_arg_list(default_id, std::env::args().skip(1))
    }

    fn from_arg_list<I: IntoIterator<Item = String>>(default_id: &str, args: I) -> Self {
        let mut opts = Self::new(default_id);
        let mut args = args.into_iter().peekable();

        while let Some(arg) = args.next() {
            match arg.as_str() {
                // The launcher passes an instance id (numbered, e.g. pong-2). `--name` means the same.
                "--id" | "--name" | "--domain" | "--config" | "--module-bindings" => {
                    if arg == "--module-bindings" {
                        if opts.bindings_requested {
                            opts.argument_errors
                                .push("repeated --module-bindings".to_string());
                        }
                        opts.bindings_requested = true;
                    }
                    match args.next_if(|value| !value.starts_with("--")) {
                        Some(value) => match arg.as_str() {
                            "--id" | "--name" => opts.id = value,
                            "--domain" => opts.domain = value,
                            "--config" => opts.config_path = Some(PathBuf::from(value)),
                            // The enclosing match limits this arm to --module-bindings.
                            _ => opts.module_bindings_path = Some(PathBuf::from(value)),
                        },
                        None => opts.argument_errors.push(format!("{arg} requires a value")),
                    }
                }
                "--log-level" => {
                    if let Some(v) = args.next()
                        && let Ok(level) = Level::from_str(&v)
                    {
                        opts.log_level = level;
                    }
                }
                _ => opts.extra_args.push(arg),
            }
        }

        opts
    }

    fn child_engine_config(&self) -> Result<Option<ChildEngineConfig>> {
        match (&self.engine, &self.engine_source) {
            (None, Some(source)) => source.child_config(),
            _ => Ok(None),
        }
    }

    /// Open an engine from the source when there is no `engine`.
    async fn take_engine(&mut self) -> Result<Arc<dyn Engine>> {
        if let Some(engine) = self.engine.take() {
            return Ok(engine);
        }
        match &self.engine_source {
            Some(source) => source.open().await,
            None => anyhow::bail!(
                "no engine: set RuntimeOptions::engine or call RuntimeOptions::with_engine_source"
            ),
        }
    }
}

/// Build a tokio runtime, set up the engine and shutdown (Ctrl+C / SIGTERM), and run the caller's
/// `async fn main(cloudy)`.
pub fn run_with<F, Fut>(opts: RuntimeOptions, user: F) -> Result<()>
where
    F: FnOnce(ModuleContext) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    if opts.install_tracing {
        let _ = tracing_subscriber::fmt()
            .with_max_level(opts.log_level)
            .try_init();
    }

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if let Some(n) = opts.worker_threads {
        builder.worker_threads(n);
    }
    let rt = builder.enable_all().build()?;

    rt.block_on(async move {
        let cloudy = ModuleContext::open(opts).await?;
        let shutdown = cloudy.shutdown_handle();
        tokio::spawn(async move {
            wait_for_signal().await;
            shutdown.trigger();
        });
        user(cloudy).await
    })
}

/// Wait for a termination signal. On unix it watches SIGTERM too (what launchers, containers and
/// systemd use). Where signals cannot be subscribed to it waits forever — "cannot wait" must never
#[cfg(unix)]
async fn wait_for_signal() {
    use tokio::signal::unix::{SignalKind, signal};

    let mut term = signal(SignalKind::terminate()).ok();
    match term.as_mut() {
        Some(term) => {
            tokio::select! {
                r = tokio::signal::ctrl_c() => {
                    if r.is_err() { return std::future::pending().await; }
                    tracing::info!("Ctrl+C received; shutting down");
                }
                _ = term.recv() => tracing::info!("SIGTERM received; shutting down"),
            }
        }
        None => wait_for_ctrl_c().await,
    }
}

#[cfg(not(unix))]
async fn wait_for_signal() {
    wait_for_ctrl_c().await;
}

async fn wait_for_ctrl_c() {
    if tokio::signal::ctrl_c().await.is_err() {
        // If no handler can be installed, choose "the signal never comes" over "exit right now".
        return std::future::pending().await;
    }
    tracing::info!("Ctrl+C received; shutting down");
}

#[cfg(test)]
#[allow(clippy::expect_used)] // tests may fail by panicking
mod tests;
