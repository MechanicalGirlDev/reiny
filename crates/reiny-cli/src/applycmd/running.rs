//! An `apply` that began while a deployment was running starts nothing once that
//! deployment has stopped or failed, whatever did it: a signal, another reiny's `stop`,
//! a failure policy.

use std::fmt::Write;
use std::path::Path;

use anyhow::{Context, Result, bail};
use reiny_launch::{DeploymentClient, DeploymentPhase, DeploymentStatus};

/// The owner of the deployment that was running when this `apply` began.
pub(super) struct Running(Option<String>);

impl Running {
    /// What this `apply` finds at `root` as it begins.
    pub(super) fn at(root: Option<&Path>) -> Self {
        let status =
            root.and_then(|root| DeploymentClient::find(root).ok().flatten()?.status().ok());
        Self(
            status
                .filter(|status| {
                    matches!(
                        status.phase,
                        DeploymentPhase::Starting
                            | DeploymentPhase::Ready
                            | DeploymentPhase::Degraded
                            | DeploymentPhase::Stopping
                    )
                })
                .map(|status| status.owner_generation),
        )
    }

    /// Fail if that deployment has ended; asked before the plan is handed over to `owner`.
    pub(super) fn check(&self, root: &Path, owner: Option<&DeploymentClient>) -> Result<()> {
        let Some(generation) = &self.0 else {
            return Ok(());
        };
        let status = match owner {
            Some(owner) => owner.status()?,
            None => reiny_launch::last_status(root)?.context("the deployment state is gone")?,
        };
        let same = status.owner_generation == *generation;
        let ended = match status.phase {
            DeploymentPhase::Suspended => "was suspended",
            DeploymentPhase::Failed => "failed",
            DeploymentPhase::Stopped => "was stopped",
            DeploymentPhase::Completed if same => return Ok(()),
            _ if owner.is_none() => "lost its owner, or that owner does not answer,",
            DeploymentPhase::Stopping => "is being stopped",
            _ if same => return Ok(()),
            // Another owner: it was stopped and then started by someone else.
            _ => "was stopped",
        };
        bail!(
            "the deployment {ended} while this apply was preparing; nothing was started, apply \
             again{}",
            causes(&status)
        )
    }
}

/// What the status records as the reason, naming the modules and hosts that failed.
fn causes(status: &DeploymentStatus) -> String {
    let mut causes = status
        .error
        .as_ref()
        .map_or_else(String::new, |error| format!("\n  {error}"));
    let modules = status
        .modules
        .iter()
        .filter_map(|(name, module)| Some(("module", name, module.error.as_ref()?)));
    let hosts = status
        .component_hosts
        .iter()
        .filter_map(|(name, host)| Some(("host", name, host.error.as_ref()?)));
    for (kind, name, error) in modules.chain(hosts) {
        if let Err(error) = write!(causes, "\n  {kind} {name}: {error}") {
            tracing::debug!(%error, "formatting a failure");
        }
    }
    causes
}
