//! What the owner does with its processes when it rejects an apply.

use super::failed_starts::{Deployment, EXIT_WHEN_TOLD, STAY_UP, assert_delay};
use std::sync::{Mutex, PoisonError};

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
    let rejected = deployment.owner.apply(plan);
    assert!(
        rejected.is_err_and(|error| error.to_string() == "unreachable provider"),
        "the observer's rejection"
    );
    deployment.accept_report()?;
    assert_delay(deployment.exit_with(3)?, Duration::from_millis(200));
    deployment.owner.stop_all()
}

/// Remembers how many modules each configured plan had.
#[derive(Default)]
struct RecordsConfigurations(Mutex<Vec<usize>>);

impl ModuleObserver for RecordsConfigurations {
    fn configure(&self, prepared: &PreparedDeployment) -> Result<()> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(prepared.nodes.len());
        Ok(())
    }

    fn ready(&self, _namespace: &str) -> Result<bool> {
        Ok(false)
    }

    fn request_stop(&self, _namespace: &str) -> Result<()> {
        Ok(())
    }
}

/// A failed apply leaves the running modules alone, so the plan is recorded first.
#[test]
fn a_plan_that_cannot_be_recorded_stops_nothing() -> Result<()> {
    let mut deployment = Deployment::start_beside(STAY_UP, &[("removed", STAY_UP)])?;
    let observer: &'static RecordsConfigurations = Box::leak(Box::default());
    deployment.owner.observer = observer;
    let saved = deployment.owner.cache.join("prepared.json");
    std::fs::remove_file(&saved)?;
    std::fs::create_dir(&saved)?;
    let running: Vec<_> = deployment.owner.children.keys().cloned().collect();
    let mut plan = deployment.owner.desired.clone();
    plan.nodes.truncate(1);

    assert!(deployment.owner.apply(plan).is_err());

    assert!(deployment.owner.children.keys().eq(&running));
    let configured = observer.0.lock().unwrap_or_else(PoisonError::into_inner);
    assert!(configured.is_empty(), "{configured:?}");
    drop(configured);
    deployment.owner.stop_all()
}

#[test]
fn the_record_after_a_rejected_apply_is_the_running_plan() -> Result<()> {
    let mut deployment = Deployment::start_beside(STAY_UP, &[("removed", STAY_UP)])?;
    deployment.owner.observer = &RejectsConfiguration;
    let saved = deployment.owner.cache.join("prepared.json");
    let before = std::fs::read(&saved)?;
    let mut plan = deployment.owner.desired.clone();
    plan.nodes.truncate(1);

    assert!(deployment.owner.apply(plan).is_err());

    assert_eq!(std::fs::read(&saved)?, before);
    deployment.owner.stop_all()
}
