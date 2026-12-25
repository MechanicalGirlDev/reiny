//! What the user learns before a plan reaches a running owner.

use reiny_launch::{DeploymentClient, PreparedDeployment};

/// Say that every component host is about to restart. An owner that cannot be read is left
/// to the `apply` itself to report.
pub(super) fn full_restart(prepared: &PreparedDeployment) {
    let running = DeploymentClient::find(&prepared.root)
        .ok()
        .flatten()
        .and_then(|owner| owner.status().ok());
    if let Some(reason) =
        running.and_then(|running| reiny_launch::restarts_every_component_host(&running, prepared))
    {
        eprintln!("apply restarts every component host: {reason}");
    }
}
