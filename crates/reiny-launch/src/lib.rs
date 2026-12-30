//! Declarative modules, revision-pinned sources, immutable builds and owned deployments.
//!
//! Endpoint aliases resolve to their executable publisher, without forwarding data.
//! Communication observation is supplied by the CLI; this crate remains engine-neutral.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

mod acquire;
mod apply_progress;
mod artifacts;
mod bins;
mod checkout;
mod deployment;
mod file_lock;
mod materialize;
mod modules;
mod prepared;
pub mod progress;
mod runner;
#[cfg(windows)]
mod windows_job;

#[cfg(windows)]
pub use windows_job::WindowsJobCompletion;

pub use acquire::{GitSource, shell_word};
pub use apply_progress::{ApplyEvent, ApplyStatus};
pub use artifacts::{BuildKind, BuildSpec, CargoBuild, CommandBuild};
pub use deployment::{
    ComponentHostStatus, ComponentStatus, DeploymentClient, DeploymentPhase, DeploymentStatus,
    ModuleObserver, ModuleStatus, RemoteOwnership, RemoteTreeCleanup, SshTarget, StopNotice,
    StopSubscription, TerminalSubscription, last_status, reconcile_remote, remote_ownership,
    restarts_every_component_host, root_is_owned, serve, serve_remote, stop,
};
pub use modules::{
    ArtifactResource, BUNDLE_SLOT_PREFIX, DeploymentPlan, ExecutableModule, FailurePolicy,
    MIGRATION, ModuleError, PortAddress, ProviderKind, ProviderSpec, ROOT_MANIFESTS,
    ResolvedConnection, RestartPolicy, RunKind, RunSpec, check_manifest, root_manifest,
};
// The file of versions 3 and 4, for `reiny-cli`, which rewrites it in a bundle of those.
#[doc(hidden)]
pub use modules::{ModuleManifest, ModuleSource, PortSources};
pub use prepared::{PreparedComponent, PreparedComponentHost, PreparedDeployment, PreparedModule};
/// A registered component declaration with factory identity and configuration.
pub type ComponentSpec = modules::ComponentSpec;
/// A root-owned native component-host declaration.
pub type ComponentHostSpec = modules::ComponentHostSpec;
/// Explicit hosted data transport and visibility.
pub type ComponentTransport = modules::ComponentTransport;
/// A resolved host provider and executable build declaration.
pub type ComponentHost = modules::ComponentHost;
/// A resolved component instance with exact placement and endpoint bindings.
pub type ComponentModule = modules::ComponentModule;
pub use progress::{
    CancelToken, GroupKind, GroupState, PrepareError, PrepareEvent, PrepareObserver,
    PrepareOptions, PreparePhase, PrepareStatus,
};

/// Release version of the linked launch implementation.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
/// Preparation event/control protocol version.
pub const PREPARE_PROTOCOL_VERSION: u32 = 1;
/// Public prepared deployment envelope version.
pub const PREPARED_FILE_VERSION: u32 = 2;
/// Controlled apply event/control protocol version.
pub const APPLY_PROTOCOL_VERSION: u32 = 1;
