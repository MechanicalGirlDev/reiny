//! Parse startup contracts before opening the engine.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::bindings::ModuleBindings;
use crate::contract_io as managed_config;
use crate::engine::Engine;
use crate::managed::MODULE_REPORT_ENV;
use crate::shutdown::Shutdown;
use crate::{ModuleContext, Result, RuntimeOptions, validate_segment};

struct LaunchInputs {
    engine: Arc<dyn Engine>,
    id: String,
    domain: String,
    config: Option<toml::Table>,
    extra_args: Vec<String>,
    bindings: ModuleBindings,
    report_path: Option<PathBuf>,
    #[cfg(feature = "zenoh")]
    child_zenoh_config: Option<String>,
}

impl RuntimeOptions {
    async fn resolve(mut self) -> Result<LaunchInputs> {
        managed_config::validate_namespace(&self.id)?;
        validate_segment("--domain", &self.domain)?;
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
        #[cfg(feature = "zenoh")]
        let child_zenoh_config = self.child_zenoh_config()?;
        let engine = self.take_engine().await?;
        Ok(LaunchInputs {
            engine,
            id: self.id,
            domain: self.domain,
            config,
            extra_args: self.extra_args,
            bindings,
            report_path: self.module_report_path,
            #[cfg(feature = "zenoh")]
            child_zenoh_config,
        })
    }
}

impl ModuleContext {
    /// Open a launch from its resolved contract and configured transport.
    ///
    /// Call inside a Tokio runtime. This entry point does not watch process signals;
    /// use [`crate::run_with`] to own the runtime and signal handling.
    pub async fn open(opts: RuntimeOptions) -> Result<Self> {
        let inputs = opts.resolve().await?;
        tracing::info!(id = %inputs.id, domain = %inputs.domain, "reiny launch up");
        let mut cloudy = ModuleContext::new(
            inputs.engine,
            inputs.id,
            inputs.domain,
            Shutdown::new(),
            inputs.config,
            inputs.extra_args,
        )
        .await?;
        cloudy.configure_module(Some(inputs.bindings), inputs.report_path)?;
        #[cfg(feature = "zenoh")]
        {
            cloudy.module.child_zenoh_config = inputs.child_zenoh_config;
        }
        Ok(cloudy)
    }
}

/// YAML is the format; `.toml` and `.json` are read by extension. All three deserialize into the
/// same `toml::Table`, so the generated `config()` never sees the difference. A YAML `null` has no
/// TOML counterpart and rejects the whole file.
pub(super) fn parse_config(path: &Path, text: &str) -> Result<toml::Table> {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    Ok(match ext.as_deref() {
        Some("toml") => text.parse::<toml::Table>()?,
        Some("json") => serde_json::from_str(text)?,
        _ => serde_yaml::from_str(text)?,
    })
}
