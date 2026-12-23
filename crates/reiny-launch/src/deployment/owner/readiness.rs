//! What a process's readiness, or its absence, means for the deployment.

use std::time::SystemTime;

use super::{DeploymentPhase, Owner};

impl Owner<'_> {
    /// Record whether the running process of `name`, whose report was accepted, is
    /// `ready`. Once it has been, losing readiness leaves it running as `Degraded`:
    /// only the process itself or `stop` ends it then.
    pub(super) fn record_readiness(&mut self, name: &str, ready: bool) {
        let Some(module) = self.status.modules.get_mut(name) else {
            return;
        };
        if ready {
            module.phase = DeploymentPhase::Ready;
            module.error = None;
        } else if module.phase == DeploymentPhase::Ready {
            module.phase = DeploymentPhase::Degraded;
            module.error = Some(format!(
                "application readiness lost at {}",
                humantime::format_rfc3339_seconds(SystemTime::now())
            ));
        }
    }

    /// The modules that are running but no longer ready, each with its reason.
    pub(super) fn degraded_modules(&self) -> impl Iterator<Item = (&String, &String)> {
        self.status
            .modules
            .iter()
            .filter(|(_, module)| module.phase == DeploymentPhase::Degraded)
            .filter_map(|(name, module)| Some((name, module.error.as_ref()?)))
    }
}
