//! What one module declares.

use super::{BTreeMap, ComponentSpec, PortDelegation, PortSources, PortSpec, RunSpec};

/// A composite, which has calls, or a leaf, which has one of `run` and `component`.
#[derive(Default)]
pub(super) struct Declaration {
    /// The calls by name, each with the sources of its inputs.
    pub(super) modules: BTreeMap<String, BTreeMap<String, PortSources>>,
    /// Native executable.
    pub(super) run: Option<RunSpec>,
    /// Registered component factory.
    pub(super) component: Option<ComponentSpec>,
    pub(super) inputs: BTreeMap<String, PortSpec>,
    pub(super) outputs: BTreeMap<String, PortSpec>,
    /// Endpoint subsets implemented by owned child processes.
    pub(super) owned_children: BTreeMap<String, PortDelegation>,
}
