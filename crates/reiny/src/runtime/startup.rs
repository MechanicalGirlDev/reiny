//! Parse startup contracts before opening the engine.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::bindings::ModuleBindings;
use crate::contract_io as managed_config;
use crate::engine::{ChildEngineConfig, Engine, EngineChoice};
use crate::managed::MODULE_REPORT_ENV;
use crate::shutdown::Shutdown;
use crate::{ModuleContext, Result, RuntimeOptions, validate_segment};
use anyhow::Context as _;

struct LaunchInputs {
    engine: Arc<dyn Engine>,
    id: String,
    domain: String,
    config: Option<toml::Table>,
    extra_args: Vec<String>,
    bindings: ModuleBindings,
    report_path: Option<PathBuf>,
    child_engine_config: Option<ChildEngineConfig>,
    configured_engine: Option<String>,
}

impl RuntimeOptions {
    async fn resolve(mut self) -> Result<LaunchInputs> {
        managed_config::validate_namespace(&self.id)?;
        validate_segment("--domain", &self.domain)?;
        // Before the other checks, and before anything of the engine is asked for.
        if let Some(configured) = &self.configured_engine {
            super::check_engine(self.engine_id(), configured)?;
        }
        self.validate_arguments()?;
        let bindings = self.take_resolved_bindings()?;
        managed_config::validate_bindings(&bindings, &self.id)?;
        if let Some(path) = &self.module_report_path {
            anyhow::ensure!(
                path.is_absolute(),
                "{MODULE_REPORT_ENV} requires an absolute path"
            );
        }
        let config = self
            .config_path
            .as_deref()
            .map(|path| {
                let text = std::fs::read_to_string(path).map_err(|error| {
                    anyhow::anyhow!("reading --config {}: {error}", path.display())
                })?;
                parse_config(path, &text)
            })
            .transpose()?;
        let child_engine_config = self.child_engine_config()?;
        let engine = match self.engine {
            EngineChoice::Built(engine) => engine,
            EngineChoice::Source(source) => source.open().await?,
        };
        Ok(LaunchInputs {
            engine,
            id: self.id,
            domain: self.domain,
            config,
            extra_args: self.extra_args,
            bindings,
            report_path: self.module_report_path,
            child_engine_config,
            configured_engine: self.configured_engine,
        })
    }
}

impl ModuleContext {
    /// Open a launch from its resolved contract and configured transport.
    ///
    /// Call inside a Tokio runtime. This entry point does not watch process signals;
    /// use [`crate::run_with`] to own the runtime and signal handling.
    ///
    /// With a runtime of your own, nothing waits for owned children: request shutdown and await
    /// [`OwnedChild::wait`](crate::OwnedChild::wait) before returning, or the child is killed with
    /// the runtime. Before starting the same child again, await `wait()` of the old one, or two
    /// drivers can run at once for up to one second. A `process::exit` or a crash within that grace
    /// period after a drop leaves the child running.
    ///
    /// In a module that a deployment owner started (Unix), shutdown is also requested when the
    /// owner process is gone, and **this process exits two seconds later** if it is still there,
    /// without running destructors or `atexit` handlers. Only the process itself ends, unlike
    /// with `reiny stop`, which kills the module's whole process group: owned children built
    /// on the SDK notice by themselves, other owned children and ordinary subprocesses remain.
    /// `open` fails if the owner is gone already.
    pub async fn open(opts: RuntimeOptions) -> Result<Self> {
        let shutdown = Shutdown::new();
        // Before the engine opens, which can take long: the owner may be gone by then.
        #[cfg(unix)]
        crate::managed::lease::watch(&shutdown);
        let inputs = opts.resolve().await?;
        tracing::info!(id = %inputs.id, domain = %inputs.domain, "reiny launch up");
        let mut cloudy = ModuleContext::new(
            inputs.engine,
            inputs.id,
            inputs.domain,
            shutdown,
            inputs.config,
            inputs.extra_args,
        )
        .await?;
        cloudy.configure_module(Some(inputs.bindings), inputs.report_path)?;
        cloudy.module.child_engine_config = inputs.child_engine_config;
        cloudy.module.configured_engine = inputs.configured_engine;
        // The owner may have died before or while the engine opened: the program must not go
        // on and enable its hardware.
        #[cfg(unix)]
        anyhow::ensure!(
            !crate::managed::lease::owner_is_gone(),
            "the deployment owner of this module is gone"
        );
        Ok(cloudy)
    }
}

/// YAML is the format; `.toml` and `.json` are read by extension. All three deserialize into the
/// same `toml::Table`, so the generated `config()` never sees the difference. A YAML `null` has no
/// TOML counterpart and rejects the whole file. Integers are `i64`; one that does not fit
/// is an error. Limit: `serde_yaml` reads an integer of 2^128 or more (or below -2^127) as a
/// float, which this does not catch.
pub(crate) fn parse_config(path: &Path, text: &str) -> Result<toml::Table> {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    let table = || -> Result<toml::Table> {
        Ok(match ext.as_deref() {
            Some("toml") => text.parse::<toml::Table>()?,
            Some("json") => {
                crate::__config::check_json_integers(text, "")?;
                serde_json::from_str(text)?
            }
            _ => serde_yaml::from_str(text)?,
        })
    };
    table().with_context(|| format!("config {}", path.display()))
}
