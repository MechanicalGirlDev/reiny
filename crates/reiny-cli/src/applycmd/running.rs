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
        Self(status.and_then(began))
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
        let Some(ended) = ended(generation, &status, owner.is_some()) else {
            return Ok(());
        };
        bail!(
            "the deployment {ended} while this apply was preparing; nothing was started, apply \
             again{}",
            causes(&status)
        )
    }
}

/// The owner of a deployment that counts as running.
fn began(status: DeploymentStatus) -> Option<String> {
    matches!(
        status.phase,
        DeploymentPhase::Starting
            | DeploymentPhase::Ready
            | DeploymentPhase::Degraded
            | DeploymentPhase::Stopping
    )
    .then_some(status.owner_generation)
}

/// How the deployment that the owner `generation` ran has ended, going by `status`.
/// `answered` says whether a live owner gave it.
fn ended(generation: &str, status: &DeploymentStatus, answered: bool) -> Option<&'static str> {
    // Also after its owner was ended, which leaves the tasks as they were.
    let done = status.phase == DeploymentPhase::Completed
        || !status.modules.is_empty()
            && status
                .modules
                .values()
                .all(|module| module.phase == DeploymentPhase::Completed);
    match status.phase {
        DeploymentPhase::Suspended => Some("was suspended"),
        DeploymentPhase::Failed => Some("failed"),
        _ if done => None,
        DeploymentPhase::Stopped => Some("was stopped"),
        _ if !answered => Some("lost its owner, or that owner does not answer,"),
        DeploymentPhase::Stopping => Some("is being stopped"),
        _ if status.owner_generation == generation => None,
        // Another owner: it was stopped and then started by someone else.
        _ => Some("was stopped"),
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

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A status of the owner `g` with one module in the phase `module`.
    fn status(phase: &str, module: &str) -> Result<DeploymentStatus> {
        Ok(serde_json::from_value(json!({
            "version": 2, "root": "/d", "deployment": "d", "domain": "d",
            "owner_generation": "g", "owner_pid": 1, "owner_alive": true, "revision": 1,
            "phase": phase, "resources": {}, "error": null,
            "modules": { "d/m": {
                "namespace": "d/m", "desired_fingerprint": "f", "actual_fingerprint": null,
                "pid": null, "generation": 1, "phase": module, "error": null, "report": null,
            }},
        }))?)
    }

    #[test]
    fn one_finished_task_beside_another_module_is_not_the_end_of_them() -> Result<()> {
        let mut status = status("stopped", "completed")?;
        let other = serde_json::from_value(json!({
            "namespace": "d/n", "desired_fingerprint": "f", "actual_fingerprint": null,
            "pid": null, "generation": 1, "phase": "stopped", "error": null, "report": null,
        }))?;
        status.modules.insert("d/n".into(), other);

        assert_eq!(ended("g", &status, false), Some("was stopped"));
        Ok(())
    }

    #[test]
    fn a_deployment_counts_as_running_until_it_has_ended() -> Result<()> {
        for phase in ["starting", "ready", "degraded", "stopping"] {
            assert_eq!(
                began(status(phase, "ready")?).as_deref(),
                Some("g"),
                "{phase}"
            );
        }
        for phase in ["stopped", "failed", "suspended", "completed"] {
            assert_eq!(began(status(phase, "failed")?), None, "{phase}");
        }
        Ok(())
    }

    #[test]
    fn a_running_deployment_that_has_ended_is_told_apart() -> Result<()> {
        const LOST: &str = "lost its owner, or that owner does not answer,";
        // The status, whether it is of the owner the apply began with, and whether a live
        // owner gave it.
        for (phase, module, same, answered, expected) in [
            ("starting", "starting", true, true, None),
            ("ready", "ready", true, true, None),
            ("degraded", "failed", true, true, None),
            ("completed", "completed", true, true, None),
            ("completed", "completed", false, false, None),
            ("stopped", "completed", true, false, None),
            ("stopping", "completed", true, true, None),
            ("stopped", "stopped", true, false, Some("was stopped")),
            ("stopped", "stopped", false, true, Some("was stopped")),
            ("suspended", "failed", true, true, Some("was suspended")),
            ("failed", "failed", true, false, Some("failed")),
            ("failed", "completed", true, true, Some("failed")),
            ("ready", "ready", true, false, Some(LOST)),
            ("degraded", "failed", true, false, Some(LOST)),
            ("stopping", "stopping", true, true, Some("is being stopped")),
            ("ready", "ready", false, true, Some("was stopped")),
        ] {
            let generation = if same { "g" } else { "other" };
            assert_eq!(
                ended(generation, &status(phase, module)?, answered),
                expected,
                "{phase} {module} same={same} answered={answered}"
            );
        }
        Ok(())
    }
}
