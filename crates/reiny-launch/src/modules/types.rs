use super::{Deserialize, EndpointContract, PathBuf, Serialize, invalid, validate_name};
use reiny_core::bindings::repeated_executable;

/// Failure to load or connect a module declaration.
#[derive(Debug, thiserror::Error)]
pub enum ModuleError {
    /// A module file could not be read.
    #[error("reading {path}: {source}")]
    Io {
        /// The affected path.
        path: PathBuf,
        /// The underlying filesystem error.
        source: std::io::Error,
    },
    /// YAML did not match the module language.
    #[error("parsing {path}: {source}")]
    Yaml {
        /// The affected path.
        path: PathBuf,
        /// The YAML parsing error.
        source: serde_yaml::Error,
    },
    /// A declaration violates a module invariant.
    #[error("{module}: {message}")]
    Invalid {
        /// The module instance.
        module: String,
        /// The violated invariant.
        message: String,
    },
    /// A port reference does not name a visible endpoint.
    #[error("{module}: invalid reference '{reference}': {message}")]
    Reference {
        /// The module containing the reference.
        module: String,
        /// The supplied reference.
        reference: String,
        /// The missing or inaccessible endpoint.
        message: String,
    },
    /// Two connected ports declare different types.
    #[error("{port}: expected {expected}, found {actual}")]
    TypeMismatch {
        /// The destination port.
        port: String,
        /// Its declared type.
        expected: String,
        /// The source type.
        actual: String,
    },
    /// Module sources or endpoint aliases recurse without an executable source.
    #[error("module or endpoint alias cycle: {0}")]
    Cycle(String),
    /// Git module acquisition failed.
    #[error(transparent)]
    Acquisition(#[from] anyhow::Error),
}

/// What a module declares of one port.
#[derive(Clone, Debug)]
pub(super) struct PortSpec {
    pub(super) contract: EndpointContract,
    /// The outputs that a composite forwards.
    pub(super) from: Option<PortSources>,
}

/// One exact endpoint reference, or an explicit fan-in set.
#[derive(Clone, Debug)]
pub(super) enum PortSources {
    /// One sibling output.
    One(String),
    /// Explicit stream fan-in.
    Many(Vec<String>),
}

impl PortSources {
    pub(super) fn references(&self) -> &[String] {
        match self {
            Self::One(source) => std::slice::from_ref(source),
            Self::Many(sources) => sources,
        }
    }
}

/// The supported provider implementations.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    /// Spawn and supervise native executable modules.
    Process,
}

/// A root-level provider configuration.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderSpec {
    /// The implementation used by this configuration.
    #[serde(rename = "type")]
    pub kind: ProviderKind,
    /// Prebuilt executable search directory, relative to the declaring root. Empty, and
    /// not written, for a version 5 `cargo` provider, which has none.
    #[serde(default = "current_dir", skip_serializing_if = "is_unset")]
    pub bin_dir: PathBuf,
}

fn is_unset(path: &std::path::Path) -> bool {
    path.as_os_str().is_empty()
}

fn current_dir() -> PathBuf {
    PathBuf::from(".")
}

/// Restart policy of a long-running executable module.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RestartPolicy {
    /// Keep a failed module stopped until an explicit apply.
    #[default]
    Manual,
    /// Restart a failed task or an unexpectedly terminated service.
    OnFailure,
    /// Restart after service termination or task failure, but not task completion.
    Always,
}

/// Deployment-level behavior when a module cannot recover.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FailurePolicy {
    /// Report the failed module while observing its siblings.
    #[default]
    Report,
    /// Cooperatively stop the whole deployment and require explicit resumption.
    SuspendDeployment,
}

/// The meaning of successful, unrequested process termination.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RunKind {
    /// A long-running process whose natural exit is a failure.
    #[default]
    Service,
    /// A finite process whose successful exit completes its work.
    Task,
}

/// A module's native executable declaration.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunSpec {
    /// Long-running service or finite task.
    #[serde(default)]
    pub kind: RunKind,
    /// The provider slot used to execute this module.
    pub provider: String,
    /// The binary built or found in the provider's directory.
    pub bin: String,
    /// Additional executable names staged in the same immutable runtime bundle.
    #[serde(default)]
    pub companions: Vec<String>,
    /// Optional application configuration, resolved against this module.
    #[serde(default)]
    pub config: Option<PathBuf>,
    /// Declared assets, relative to the selected configuration's parent.
    #[serde(default)]
    pub config_assets: Vec<PathBuf>,
    /// Additional application arguments.
    #[serde(default)]
    pub args: Vec<String>,
    /// Process restart policy.
    #[serde(default)]
    pub restart: RestartPolicy,
    /// Unrecoverable failure behavior.
    #[serde(default)]
    pub on_failure: FailurePolicy,
    /// Startup data present only for a ROS leaf.
    // Leave native fingerprints unchanged. Older readers reject this field on a ROS plan
    // through RunSpec's deny_unknown_fields, including plans on the owner control wire.
    #[doc(hidden)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ros: Option<RosModule>,
}

// Public only because reiny-launch users can construct a RunSpec for native modules.
#[doc(hidden)]
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RosModule {
    pub(crate) topics: std::collections::BTreeMap<String, String>,
    pub(crate) undeclared_topics: UndeclaredTopics,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UndeclaredTopics {
    Strict,
    Open,
}

impl RunSpec {
    pub(crate) fn validate(&self, namespace: &str) -> Result<(), ModuleError> {
        self.validate_names(namespace)?;
        if self.config.is_none() && !self.config_assets.is_empty() {
            return Err(invalid(
                namespace,
                "config_assets requires the selected instance config",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_names(&self, namespace: &str) -> Result<(), ModuleError> {
        validate_name(&self.bin, "binary")?;
        for companion in &self.companions {
            validate_name(companion, "companion binary")?;
        }
        if repeated_executable(&self.bin, &self.companions).is_some() {
            return Err(invalid(namespace, "duplicate executable in runtime bundle"));
        }
        Ok(())
    }
}
