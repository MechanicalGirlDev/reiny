//! What the user learns before a plan reaches a running owner.

use reiny_launch::PreparedDeployment;

use super::running::find_owner;
use crate::control::Control;

/// Say that every component host is about to restart. An owner that cannot be read is left
/// to the `apply` itself to report.
pub(super) fn full_restart(prepared: &PreparedDeployment, control: &Control) {
    let running = find_owner(&prepared.root, || control.check().is_err())
        .ok()
        .flatten()
        .and_then(|owner| owner.status().ok());
    if let Some(reason) =
        running.and_then(|running| reiny_launch::restarts_every_component_host(&running, prepared))
    {
        err!("apply restarts every component host: {reason}");
    }
}
