//! What the owner does with its processes when it rejects an apply.

use super::failed_starts::{Deployment, EXIT_WHEN_TOLD, STAY_UP, assert_delay};
use super::*;

struct RejectsConfiguration;

impl ModuleObserver for RejectsConfiguration {
    fn configure(&self, _prepared: &PreparedDeployment) -> Result<()> {
        anyhow::bail!("unreachable provider")
    }

    fn ready(&self, _namespace: &str) -> Result<bool> {
        Ok(false)
    }

    fn request_stop(&self, _namespace: &str) -> Result<()> {
        Ok(())
    }
}

#[test]
fn a_rejected_apply_keeps_watching_the_modules_it_did_not_stop() -> Result<()> {
    let mut deployment = Deployment::start_beside(EXIT_WHEN_TOLD, &[("removed", STAY_UP)])?;
    deployment.owner.observer = &RejectsConfiguration;
    let mut plan = deployment.owner.desired.clone();
    plan.nodes.truncate(1);
    assert!(deployment.owner.apply(plan).is_err());
    deployment.accept_report()?;
    assert_delay(deployment.exit_with(3)?, Duration::from_millis(200));
    deployment.owner.stop_all()
}
