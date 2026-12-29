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
use crate::managed::{MODULE_REPORT_ENV, TRANSPORT_CLOSED};
use crate::{DEFAULT_DOMAIN, ModuleContext, Result};

mod signals;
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
    /// `--engine`: the engine the deployment configures.
    pub(crate) configured_engine: Option<String>,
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
            configured_engine: None,
        }
    }

    /// Build from the process arguments. The path `#[reiny::main]` takes.
    ///
    /// The only ones interpreted are `--id` / `--name` / `--log-level` / `--config` / `--domain` /
    /// `--module-bindings` / `--engine`. A source then takes its transport flags from the rest. A value the
    /// program set on the source wins over the flag for it.
    /// A built engine takes none.
    /// One of these flags, or of the source's, without its value is an error, as is an
    /// unreadable `--log-level`: the launch then fails to open.
    /// reiny's flags and the source's are read everywhere, also behind a `--`: the launcher
    /// appends its flags behind a module's own arguments, which may hold a wrapper's `--`.
    /// `--engine <id>` names the engine the deployment configures: a launch on another one
    /// (see [`Engine::id`](crate::engine::Engine::id)) fails before it opens its engine or a
    /// port. `--engine-config` belongs to the source; with `--engine`, a source that leaves it
    /// is an error.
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
                "--id"
                    | "--name"
                    | "--domain"
                    | "--config"
                    | "--module-bindings"
                    | "--log-level"
                    | "--engine"
            ) {
                opts.extra_args.push(TAKEN.to_owned());
            }
            match arg.as_str() {
                // The launcher passes an instance id (numbered, e.g. pong-2). `--name` means the same.
                "--id" | "--name" | "--domain" | "--config" | "--module-bindings" | "--engine" => {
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
                            "--engine" => opts.configured_engine = Some(value),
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
        // A source that leaves the settings it was given would open its defaults instead.
        if matches!(opts.engine, EngineChoice::Source(_))
            && opts.configured_engine.is_some()
            && opts.extra_args.iter().any(|arg| arg == "--engine-config")
        {
            let error = format!("the engine `{}` takes no --engine-config", opts.engine_id());
            opts.argument_errors.push(error);
        }
        opts.extra_args.retain(|arg| arg != TAKEN);
        opts
    }

    /// The [`Engine::id`](crate::engine::Engine::id) of what this launch runs on.
    fn engine_id(&self) -> &str {
        match &self.engine {
            EngineChoice::Source(source) => source.engine_id(),
            EngineChoice::Built(engine) => engine.id(),
        }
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

/// Refuse a deployment that configures another engine than the one this binary runs on.
fn check_engine(built: &str, configured: &str) -> Result<()> {
    anyhow::ensure!(
        built == configured,
        "engine mismatch: this binary was built with `{built}`, the deployment configures `{configured}`"
    );
    Ok(())
}

/// [`check_engine`] for a component host, whose arguments are not read into options.
pub(crate) fn check_host_engine(args: impl IntoIterator<Item = String>, built: &str) -> Result<()> {
    let mut args = args.into_iter().peekable();
    let mut configured = None;
    while let Some(arg) = args.next() {
        if arg == "--engine" {
            let value = args.next_if(|value| !value.starts_with("--"));
            configured = Some(value.ok_or_else(|| anyhow::anyhow!("--engine requires a value"))?);
        }
    }
    configured.map_or(Ok(()), |configured| check_engine(built, &configured))
}

/// How long [`run_with`] waits for owned children after the user's main has ended: their one
/// second of cooperative stop, then time to kill and reap the ones that did not exit.
const CHILD_STOP_BOUND: Duration = Duration::from_millis(1500);

/// Build a tokio runtime, set up the engine and shutdown (Ctrl+C / SIGTERM), and run the caller's
/// `async fn main(cloudy)`.
///
/// Ctrl+C and SIGTERM are subscribed before `user` is called, and stay so for the life of the
/// process:
///
/// - The first one asks for shutdown.
/// - One within 0.5 s of the first is not counted, so that a parent that passes signals on (GNU
///   `timeout`, a wrapper script) does not turn one key press into two.
/// - **A later one, of either kind, exits the process at once** with 130 (Ctrl+C) or 143
///   (SIGTERM). The owned children themselves are killed (not what they started; on Windows
///   they can remain) and nothing else is cleaned up: no destructor and no exit handler runs,
///   and output that is still buffered is lost.
/// - The same holds once every `run_with` has returned: the first signal ends nothing, so that
///   it does not cut off what the program still does, and only a later one exits. A program that
///   goes on for long after `run_with` therefore takes two key presses to stop.
///
/// A signal is carried over to the next `run_with` when no run could still be asked as it came:
/// none was running (it came between two calls), or all of them had already been asked to shut
/// down (being torn down, or stopped by the program itself or by the owner). The next `run_with`
/// then **calls `user` with shutdown already requested: look before enabling hardware.** One more
/// signal after 0.5 s forces the exit.
///
/// A signal that asked a run to shut down has been answered and is not carried over: the next
/// `run_with` that starts while no other is running counts from the start again. One that starts
/// while another is being stopped by a signal is asked to shut down at once, too.
///
/// This errs on the side of stopping. A program with a Ctrl+C handler of its own that calls
/// [`ModuleContext::shutdown_now`] can find one Ctrl+C stopping the next `run_with` too: the
/// handler may run first, and then there is nobody left to ask. So can a Ctrl+C that ends a
/// foreground command which the program runs between two calls. On the other hand, a run that
/// never looked at the shutdown (finite work, or releasing in a `Drop` at the end of `user`) has
/// answered all the same, and the next one starts as usual.
///
/// To look before enabling hardware:
///
/// ```no_run
/// # fn demo(options: reiny::RuntimeOptions) -> reiny::Result<()> {
/// reiny::run_with(options, |cloudy| async move {
///     if cloudy.is_shutdown() { return Ok(()); }
///     // Enable the hardware here.
///     cloudy.shutdown().await;
///     // Make it safe again here.
///     Ok(())
/// })
/// # }
/// ```
///
/// However `user` ends (returning, failing or panicking), shutdown is then requested and owned
/// children are asked to stop.
///
/// A module of a deployment whose transport closes under it (a callback of the engine panicked,
/// or the program closed the session it handed in) can no longer be reached or stopped. Shutdown
/// is requested, the reason is logged, and this returns an error even if `user` returns `Ok`. A
/// network that is only lost for a while does not do this.
///
/// Only two things are waited for before the runtime is dropped: owned children, for at most 1.5
/// seconds, and `spawn_blocking` work, without a bound. A task started with `tokio::spawn` is not:
/// it is cut off when `user` ends, even if it has only just seen the shutdown. If such a task
/// cleans up after shutdown (makes hardware safe, say), keep its `JoinHandle` and await it inside
/// `user`, on every way out of it.
///
/// A module of a deployment also shuts down when the deployment owner is gone, or is stopping it
/// and cannot ask it to over the bus, and is ended two seconds later; see
/// [`ModuleContext::open`].
pub fn run_with<F, Fut>(opts: RuntimeOptions, user: F) -> Result<()>
where
    F: FnOnce(ModuleContext) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    if opts.install_tracing {
        // A line that cannot be written is lost, and the failure is not reported: the report goes
        // to standard error with `eprintln!`, which panics when that fails too, as on a full disk.
        // That takes the logging thread with it, and a log in a cleanup would end the program.
        let _ = tracing_subscriber::fmt()
            .with_max_level(opts.max_level())
            .log_internal_errors(false)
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
    // The watch itself outlives this registration.
    let registration = signals::watch(shutdown.clone());
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(async { user(cloudy).await })
    }));

    shutdown.trigger();
    rt.block_on(async {
        if tokio::time::timeout(CHILD_STOP_BOUND, supervision.closed())
            .await
            .is_err()
        {
            crate::managed::log_aside(crate::managed::PATIENCE, || {
                tracing::warn!("owned children were not reaped in time");
            });
        }
    });
    // In this order: until the runtime is gone, blocking work may still be cleaning up, and the
    // first signal must not end the process under it.
    drop(rt);
    drop(registration);
    match outcome {
        // Not a success: a task would count as completed, and a supervisor would not start the
        // program again.
        Ok(Ok(())) if shutdown.is_transport_closed() => Err(anyhow::anyhow!(
            "{TRANSPORT_CLOSED}: this module could no longer be reached or stopped"
        )),
        // As the owner, which would have stopped it, counts this as a failure.
        Ok(Ok(())) if shutdown.has_given_up() => Err(anyhow::anyhow!(
            "readiness was withdrawn and could not be marked, so this module stopped itself"
        )),
        outcome => outcome.unwrap_or_else(|panic| resume_unwind(panic)),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)] // tests may fail by panicking
pub(crate) mod tests;
