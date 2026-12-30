//! The file of versions 3 and 4, and what only it says: the version and the root's settings.

use super::{
    BTreeMap, BuildSpec, ComponentHostSpec, ComponentSpec, Deserialize, ModuleCall, PortDelegation,
    PortSpec, ProviderSpec, ResourceSpec, RunSpec, Serialize, hosted,
};

/// The file of versions 3 and 4. Public only because `reiny-cli` rewrites these files when
/// it bundles such a deployment; both go when those versions do.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ModuleManifest {
    /// Module language version: three for legacy modules, four for hosted leaves.
    pub version: u32,
    /// Root deployment identity.
    #[serde(default)]
    pub deployment: Option<String>,
    /// Root communication domain (defaults to the deployment name).
    #[serde(default)]
    pub domain: Option<String>,
    /// Root provider configurations.
    #[serde(default)]
    pub providers: BTreeMap<String, ProviderSpec>,
    /// Child module invocations.
    #[serde(default)]
    pub modules: BTreeMap<String, ModuleCall>,
    /// Native executable declaration (mutually exclusive with child modules).
    #[serde(default)]
    pub run: Option<RunSpec>,
    /// Registered component factory, mutually exclusive with run and modules.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub component: Option<ComponentSpec>,
    /// Root-only process hosts for explicitly placed component instances.
    #[serde(
        default,
        deserialize_with = "hosted::unique_map",
        skip_serializing_if = "Option::is_none"
    )]
    pub component_hosts: Option<BTreeMap<String, ComponentHostSpec>>,
    /// Root-only full canonical instance namespace to host name assignments.
    #[serde(
        default,
        deserialize_with = "hosted::unique_map",
        skip_serializing_if = "Option::is_none"
    )]
    pub placement: Option<BTreeMap<String, String>>,
    /// Optional explicit build for the native executable.
    #[serde(default)]
    pub build: Option<BuildSpec>,
    /// Public input contract.
    #[serde(default, rename = "in")]
    pub inputs: BTreeMap<String, PortSpec>,
    /// Public output contract.
    #[serde(default, rename = "out")]
    pub outputs: BTreeMap<String, PortSpec>,
    /// Named file artifacts.
    #[serde(default)]
    pub resources: BTreeMap<String, ResourceSpec>,
    /// Exclusive endpoint subsets implemented by owned child processes.
    #[serde(default)]
    pub owned_children: BTreeMap<String, PortDelegation>,
}
