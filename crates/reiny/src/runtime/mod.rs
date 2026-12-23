//! Startup options and entry points for a launch.
//!
//! `#[reiny::main]` does nothing but call [`RuntimeOptions::from_args`] → [`run_with`], so building
//! the options yourself gets you the same entry point as a library. When the tokio runtime is yours
//! already (tests, a bridge), [`ModuleContext::open`] is the async entry point.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use tracing::Level;
use tracing::level_filters::LevelFilter;

use crate::bindings::ModuleBindings;
use crate::engine::{ChildEngineConfig, EngineChoice};
use crate::managed::MODULE_REPORT_ENV;
use crate::{DEFAULT_DOMAIN, ModuleContext, Result};

mod startup;
pub(crate) use startup::parse_config;

/// The environment variable key for giving the domain. The way to split systems apart without editing
/// a config — parallel CI jobs, for instance.
pub const DOMAIN_ENV: &str = "REINY_DOMAIN";

/// Stands in `extra_args`, while a source reads them, where a flag of reiny's was. No process
/// argument can hold a NUL.
const TAKEN: &str = "--\0";

/// The launch runtime's startup options.
pub struct RuntimeOptions {
    /// The instance namespace. Slash-separated module paths are preserved in the key's source.
    pub id: String,
    /// The logical namespace. It becomes the key's `<domain>` segment.
    pub domain: String,
    engine: EngineChoice,
    /// Whether reiny installs a global `tracing_subscriber`.
    ///
    /// A launch with a subscriber of its own (a log-collecting layer, say) sets it to `false`. Left
    /// `true`, reiny silently does nothing if it is beaten to it (`try_init` does not win when it runs
    /// later), which means taking on an ordering dependency on "install it before reiny does".
    pub install_tracing: bool,
    /// The log level, when `install_tracing` is true.
    pub log_level: Level,
    /// `--log-level off`, which [`Level`] cannot say.
    log_off: bool,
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
    /// The arguments neither reiny nor the engine source interpreted. Passed straight to [`ModuleContext::extra_args`](crate::ModuleContext::extra_args).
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
    ///
    /// The engine is not optional. An [`EngineSource`](crate::engine::EngineSource) value is
    /// opened at launch; an `Arc` of a built engine is used as it is.
    ///
    /// ```compile_fail,E0061
    /// let options = reiny::RuntimeOptions::new("launch");
    /// ```
    #[must_use]
    pub fn new(id: impl Into<String>, engine: impl Into<EngineChoice>) -> Self {
        Self {
            id: id.into(),
            domain: std::env::var(DOMAIN_ENV).unwrap_or_else(|_| DEFAULT_DOMAIN.to_string()),
            engine: engine.into(),
            install_tracing: true,
            log_level: Level::INFO,
            log_off: false,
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
    /// `--module-bindings`. A source then takes its transport flags from the rest. A value the
    /// program set on the source wins over the flag for it.
    /// A built engine takes none.
    /// One of these flags, or of the source's, without its value is an error, as is an
    /// unreadable `--log-level`: the launch then fails to open.
    /// reiny's flags and the source's are read everywhere, also behind a `--`: the launcher
    /// appends its flags behind a module's own arguments, which may hold a wrapper's `--`.
    /// `--log-level off` turns reiny's logging off.
    /// **An unknown argument is not an error**; it
    /// lands in [`RuntimeOptions::extra_args`] — reiny cannot know a launch's own arguments, and being
    /// strict would break every existing launch. Catching typos is the launch's argument parser's job.
    #[must_use]
    pub fn from_args(default_id: &str, engine: impl Into<EngineChoice>) -> Self {
        Self::from_arg_list(default_id, engine, std::env::args().skip(1))
    }

    fn from_arg_list<I: IntoIterator<Item = String>>(
        default_id: &str,
        engine: impl Into<EngineChoice>,
        args: I,
    ) -> Self {
        let mut opts = Self::new(default_id, engine);
        let mut args = args.into_iter().peekable();

        while let Some(arg) = args.next() {
            // A flag of reiny's leaves a gap, so that a flag of the source in front of it does
            // not take what stood behind it as its value.
            if matches!(
                arg.as_str(),
                "--id" | "--name" | "--domain" | "--config" | "--module-bindings" | "--log-level"
            ) {
                opts.extra_args.push(TAKEN.to_owned());
            }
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
                "--log-level" => match args.next_if(|value| !value.starts_with("--")) {
                    Some(value) if value.eq_ignore_ascii_case("off") => opts.log_off = true,
                    Some(value) => match Level::from_str(&value) {
                        Ok(level) => {
                            opts.log_level = level;
                            opts.log_off = false;
                        }
                        Err(_) => opts
                            .argument_errors
                            .push(format!("invalid --log-level value '{value}'")),
                    },
                    None => opts.argument_errors.push(format!("{arg} requires a value")),
                },
                _ => opts.extra_args.push(arg),
            }
        }

        if let EngineChoice::Source(source) = &mut opts.engine
            && let Err(error) = source.take_arguments(&mut opts.extra_args)
        {
            opts.argument_errors.push(error.to_string());
        }
        opts.extra_args.retain(|arg| arg != TAKEN);
        opts
    }

    fn max_level(&self) -> LevelFilter {
        if self.log_off {
            LevelFilter::OFF
        } else {
            self.log_level.into()
        }
    }

    fn child_engine_config(&self) -> Result<Option<ChildEngineConfig>> {
        match &self.engine {
            EngineChoice::Source(source) => source.child_config(),
            EngineChoice::Built(_) => Ok(None),
        }
    }
}

/// How long [`run_with`] waits for owned children after the user's main has ended: their one
/// second of cooperative stop, then time to kill and reap the ones that did not exit.
const CHILD_STOP_BOUND: Duration = Duration::from_millis(1500);

/// Build a tokio runtime, set up the engine and shutdown (Ctrl+C / SIGTERM), and run the caller's
/// `async fn main(cloudy)`.
///
/// Ctrl+C and SIGTERM are subscribed before `user` is called.
///
/// However `user` ends (returning, failing or panicking), shutdown is then requested and owned
/// children are asked to stop.
///
/// Only two things are waited for before the runtime is dropped: owned children, for at most 1.5
/// seconds, and `spawn_blocking` work, without a bound. A task started with `tokio::spawn` is not:
/// it is cut off when `user` ends, even if it has only just seen the shutdown. If such a task
/// cleans up after shutdown (makes hardware safe, say), keep its `JoinHandle` and await it inside
/// `user`, on every way out of it.
///
/// A module of a deployment also shuts down when the deployment owner is gone, and is ended two
/// seconds later; see [`ModuleContext::open`].
pub fn run_with<F, Fut>(opts: RuntimeOptions, user: F) -> Result<()>
where
    F: FnOnce(ModuleContext) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    if opts.install_tracing {
        let _ = tracing_subscriber::fmt()
            .with_max_level(opts.max_level())
            .try_init();
    }

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if let Some(n) = opts.worker_threads {
        builder.worker_threads(n);
    }
    let rt = builder.enable_all().build()?;

    let cloudy = rt.block_on(ModuleContext::open(opts))?;
    let shutdown = cloudy.shutdown_handle();
    let supervision = cloudy.supervision();
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(async {
            let signal = termination_signal();
            let on_signal = shutdown.clone();
            tokio::spawn(async move {
                signal.await;
                on_signal.trigger();
            });
            user(cloudy).await
        })
    }));

    shutdown.trigger();
    rt.block_on(async {
        if tokio::time::timeout(CHILD_STOP_BOUND, supervision.closed())
            .await
            .is_err()
        {
            tracing::warn!("owned children were not reaped in time");
        }
    });
    outcome.unwrap_or_else(|panic| resume_unwind(panic))
}

/// Subscribe to the termination signals now and return the wait for the first one. A signal raised
/// before that future is first polled is kept. On unix that is SIGINT and SIGTERM (what
/// launchers, containers and systemd use). Where a signal cannot be subscribed to it never
/// arrives: "cannot wait" must not mean "exit right now".
#[cfg(unix)]
fn termination_signal() -> impl Future<Output = ()> + Send {
    use tokio::signal::unix::{Signal, SignalKind, signal};

    async fn received(subscription: &mut Option<Signal>) {
        if let Some(subscription) = subscription
            && subscription.recv().await.is_some()
        {
            return;
        }
        std::future::pending::<()>().await;
    }

    let mut interrupt = signal(SignalKind::interrupt()).ok();
    let mut terminate = signal(SignalKind::terminate()).ok();
    async move {
        tokio::select! {
            () = received(&mut interrupt) => tracing::info!("Ctrl+C received; shutting down"),
            () = received(&mut terminate) => tracing::info!("SIGTERM received; shutting down"),
        }
    }
}

#[cfg(windows)]
fn termination_signal() -> impl Future<Output = ()> + Send {
    let interrupt = tokio::signal::windows::ctrl_c();
    async move {
        if let Ok(mut interrupt) = interrupt
            && interrupt.recv().await.is_some()
        {
            tracing::info!("Ctrl+C received; shutting down");
            return;
        }
        std::future::pending().await
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)] // tests may fail by panicking
pub(crate) mod tests;
