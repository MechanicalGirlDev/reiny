use super::{
    BTreeMap, BuildSpec, ComponentHost, ComponentModule, EndpointContract, ModuleBindings, PathBuf,
    ProviderSpec, RunSpec, Serialize,
};

/// A fully resolved executable module.
#[derive(Clone, Debug, Serialize)]
pub struct ExecutableModule {
    /// Canonical namespace, including the deployment.
    pub namespace: String,
    /// Directory of this instance's source manifest.
    pub module_dir: PathBuf,
    /// Executable settings.
    pub run: RunSpec,
    /// Optional build settings.
    pub build: Option<BuildSpec>,
    /// The selected provider configuration.
    pub provider: ProviderSpec,
    /// Exact runtime port bindings, without forwarding publishers.
    pub bindings: ModuleBindings,
    /// The settings file of the engine, from version 5 on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine_config: Option<PathBuf>,
}

/// One file artifact to materialize.
#[derive(Clone, Debug, Serialize)]
pub struct ArtifactResource {
    /// Stable deployment-relative resource address.
    pub address: String,
    /// Absolute source path.
    pub source: PathBuf,
    /// Optional expected content digest.
    pub sha256: Option<String>,
}

/// A validated deployment, before any build or process start.
#[derive(Clone, Debug, Serialize)]
pub struct DeploymentPlan {
    /// Directory of the root runtime manifest.
    pub root: PathBuf,
    /// Absolute selected root manifest, independent of its filename.
    pub root_manifest: PathBuf,
    /// Stable owner/state identity.
    pub deployment: String,
    /// Shared communication domain.
    pub domain: String,
    /// The engine id of a version 5 deployment; versions 3 and 4 name none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    /// The profile of each version 5 `cargo` provider, by name.
    #[serde(skip)]
    pub(crate) cargo_profiles: BTreeMap<String, String>,
    /// The root of the Git checkout of each version 5 instance that is in one.
    #[serde(skip)]
    pub(crate) checkouts: BTreeMap<String, PathBuf>,
    /// Definition directories of every instance, including composite modules.
    pub module_sources: BTreeMap<String, PathBuf>,
    /// Executable modules sorted by namespace.
    pub nodes: Vec<ExecutableModule>,
    /// Hosted component instances sorted by canonical namespace.
    pub components: Vec<ComponentModule>,
    /// Process hosts keyed by the root's explicit host names.
    pub component_hosts: BTreeMap<String, ComponentHost>,
    /// Concrete connections sorted by destination namespace and input name,
    /// preserving declared fan-in order within each input.
    pub connections: Vec<ResolvedConnection>,
    /// Managed immutable files.
    pub resources: Vec<ArtifactResource>,
}

/// One named input or output of a module instance.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct PortAddress {
    /// Deployment-relative module namespace.
    pub namespace: String,
    /// Whether this address names an input rather than an output.
    pub input: bool,
    /// Declared port name.
    pub name: String,
}

/// One resolved route between executable ports, without intermediate forwarding.
#[derive(Clone, Debug, Serialize)]
pub struct ResolvedConnection {
    /// Concrete executable output publishing this route.
    pub source: PortAddress,
    /// Concrete executable input receiving this route.
    pub destination: PortAddress,
    /// Intermediate alias addresses, ordered from destination toward source,
    /// excluding both concrete endpoints.
    pub via: Vec<PortAddress>,
    /// Contract of the concrete executable output.
    pub contract: EndpointContract,
}
