//! Modules that the owner stops while it goes on.

use std::sync::{Mutex, PoisonError};

use super::failed_starts::{Deployment, STAY_UP};
use super::*;
use crate::FailurePolicy;

const WITHDREW: &str = "application withdrew its readiness";

/// Readiness the test takes away module by module, and who was asked to stop when.
#[derive(Default)]
struct Recorded {
    unready: Mutex<BTreeSet<String>>,
    asked: Mutex<Vec<(String, Instant)>>,
}

impl Recorded {
    fn asked(&self, name: &str) -> Option<Instant> {
        let asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        asked.iter().find(|(it, _)| it == name).map(|(_, at)| *at)
    }
}

impl ModuleObserver for Recorded {
    fn ready(&self, namespace: &str) -> Result<bool> {
        let unready = self.unready.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(!unready.contains(namespace))
    }

    fn request_stop(&self, namespace: &str) -> Result<()> {
        let name = namespace.rsplit('/').next().unwrap_or_default();
        let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        asked.push((name.to_owned(), Instant::now()));
        Ok(())
    }
}

/// `module` and `others`, all `Ready`; those in `suspending` suspend the deployment.
fn running(others: &[&str], suspending: &[&str]) -> Result<(Deployment, &'static Recorded)> {
    let observer: &'static Recorded = Box::leak(Box::default());
    let others: Vec<_> = others.iter().map(|name| (*name, STAY_UP)).collect();
    let mut deployment = Deployment::observed_beside(STAY_UP, observer, &others)?;
    for name in suspending {
        let namespace = deployment.sibling(name);
        let node = deployment.owner.desired.nodes.iter_mut();
        let node = node.into_iter().find(|node| node.namespace == namespace);
        node.context("no such module")?.run.on_failure = FailurePolicy::SuspendDeployment;
    }
    deployment.accept_reports()?;
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Ready);
    Ok((deployment, observer))
}

/// The modules `names` withdraw their readiness and have had their grace to end.
fn withdraw(deployment: &mut Deployment, observer: &Recorded, names: &[&str]) -> Result<()> {
    for name in names {
        let namespace = deployment.sibling(name);
        let generation = deployment.owner.status.modules[&namespace].generation;
        let directory = deployment.owner.launcher.directory(generation);
        std::fs::write(directory.join("report.json.withdrawn"), "")?;
        let mut unready = observer
            .unready
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        unready.insert(namespace);
    }
    deployment.owner.observe()?;
    for name in names {
        deployment.age_of(&deployment.sibling(name), STOP_GRACE)?;
    }
    Ok(())
}

/// Run the owner until the deployment is suspended.
fn until_suspended(deployment: &mut Deployment) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(20);
    while deployment.owner.status.phase != DeploymentPhase::Suspended {
        ensure!(Instant::now() < deadline, "not suspended");
        deployment.owner.observe()?;
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

#[test]
fn the_loop_goes_on_while_a_failed_module_is_stopped() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    withdraw(&mut deployment, observer, &["module"])?;
    deployment.owner.observe()?;
    let module = deployment.module();
    assert_eq!(module.phase, DeploymentPhase::Stopping);
    assert_eq!(module.error.as_deref(), Some(WITHDREW));
    assert!(module.pid.is_some());
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Degraded);
    deployment.owner.stop_all()
}

#[test]
fn a_failed_module_that_does_not_suspend_holds_nobody_up() -> Result<()> {
    // In the order of their names, the one that does not suspend comes first.
    let (mut deployment, observer) = running(&["a-logger", "controller"], &["controller"])?;
    withdraw(&mut deployment, observer, &["a-logger", "controller"])?;
    until_suspended(&mut deployment)?;
    let logger = observer.asked("a-logger").context("logger not asked")?;
    let controller = observer
        .asked("controller")
        .context("controller not asked")?;
    assert!(controller.saturating_duration_since(logger) < STOP_GRACE / 2);
    Ok(())
}

#[test]
fn healthy_modules_wait_for_every_suspending_one() -> Result<()> {
    let (mut deployment, observer) = running(&["a-arm", "b-arm"], &["a-arm", "b-arm"])?;
    withdraw(&mut deployment, observer, &["a-arm", "b-arm"])?;
    until_suspended(&mut deployment)?;
    let second = observer.asked("b-arm").context("b-arm not asked")?;
    let driver = observer.asked("module").context("driver not asked")?;
    let waited = driver.saturating_duration_since(second);
    assert!(waited >= STOP_GRACE, "asked {waited:?} after the second");
    Ok(())
}
