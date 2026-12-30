//! What one module declares, in whatever version of file it is written.

use super::{
    BTreeMap, BuildSpec, ComponentSpec, ModuleCall, PortDelegation, PortSpec, ResourceSpec, RunSpec,
};

/// Neither a version nor a setting of the deployment root: those belong to the files.
#[derive(Default)]
pub(super) struct Declaration {
    /// Child module invocations.
    pub(super) modules: BTreeMap<String, ModuleCall>,
    /// Native executable, mutually exclusive with `component` and `modules`.
    pub(super) run: Option<RunSpec>,
    /// Registered component factory.
    pub(super) component: Option<ComponentSpec>,
    /// Explicit build of the executable.
    pub(super) build: Option<BuildSpec>,
    pub(super) inputs: BTreeMap<String, PortSpec>,
    pub(super) outputs: BTreeMap<String, PortSpec>,
    /// Named file artifacts.
    pub(super) resources: BTreeMap<String, ResourceSpec>,
    /// Endpoint subsets implemented by owned child processes.
    pub(super) owned_children: BTreeMap<String, PortDelegation>,
}
