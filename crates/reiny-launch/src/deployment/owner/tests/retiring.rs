//! Modules that the owner stops while it goes on.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::mpsc::Sender;
use std::sync::{Mutex, PoisonError};

use super::failed_starts::{Deployment, EXIT_WHEN_TOLD, STAY_UP};
use super::*;
use crate::FailurePolicy;

const WITHDREW: &str = "application withdrew its readiness";

/// Readiness the test takes away module by module, and who was asked to stop when.
#[derive(Default)]
struct Recorded {
    unready: Mutex<BTreeSet<String>>,
    asked: Mutex<Vec<(String, Instant)>>,
    /// The module whose readiness cannot be read.
    unreadable: Mutex<Option<String>>,
}

impl Recorded {
    fn asked(&self, name: &str) -> Option<Instant> {
        let asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        asked.iter().find(|(it, _)| it == name).map(|(_, at)| *at)
    }
}

impl ModuleObserver for Recorded {
    fn ready(&self, namespace: &str) -> Result<bool> {
        let unreadable = self
            .unreadable
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ensure!(unreadable.as_deref() != Some(namespace), "no answer");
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

/// The stop requests made, each unanswered until the test drops it.
type Requests = Rc<RefCell<Vec<(String, Sender<()>)>>>;

fn hold_requests(deployment: &mut Deployment) -> Requests {
    let requests = Requests::default();
    let held = Rc::clone(&requests);
    deployment.owner.retiring.ask = Box::new(move |name, answered| {
        let name = name.rsplit('/').next().unwrap_or_default().to_owned();
        held.borrow_mut().push((name, answered));
    });
    requests
}

fn asked(requests: &Requests) -> Vec<String> {
    requests
        .borrow()
        .iter()
        .map(|(name, _)| name.clone())
        .collect()
}

fn answer(requests: &Requests, name: &str) {
    requests.borrow_mut().retain(|(it, _)| it != name);
}

fn stop_failed(deployment: &mut Deployment, name: &str) -> Result<()> {
    let namespace = deployment.sibling(name);
    deployment.owner.stop_failed(&namespace, "broken")
}

fn running_still(deployment: &Deployment, name: &str) -> bool {
    let namespace = deployment.sibling(name);
    deployment.owner.children.contains_key(&namespace)
}

fn status<'a>(deployment: &'a Deployment, name: &str) -> &'a crate::ModuleStatus {
    &deployment.owner.status.modules[&deployment.sibling(name)]
}

const MILLI: Duration = Duration::from_millis(1);

#[test]
fn a_module_has_the_grace_from_its_own_answer() -> Result<()> {
    let (mut deployment, _observer) = running(&["camera"], &[])?;
    let requests = hold_requests(&mut deployment);
    stop_failed(&mut deployment, "camera")?;
    stop_failed(&mut deployment, "module")?;
    let asked_at = Instant::now();
    deployment.owner.advance(asked_at)?;
    assert_eq!(asked(&requests), ["camera", "module"]);
    answer(&requests, "camera");
    let answered_at = asked_at + Duration::from_secs(1);
    deployment.owner.advance(answered_at)?;
    deployment
        .owner
        .advance(answered_at + Duration::from_millis(1999))?;
    assert!(running_still(&deployment, "camera"));
    deployment.owner.advance(answered_at + STOP_GRACE)?;
    assert!(!running_still(&deployment, "camera"));
    assert!(running_still(&deployment, "module"));
    assert_eq!(status(&deployment, "camera").phase, DeploymentPhase::Failed);
    assert_eq!(
        status(&deployment, "camera").error.as_deref(),
        Some("broken")
    );
    deployment.settle()
}

#[test]
fn a_request_that_never_returns_is_limited() -> Result<()> {
    let (mut deployment, _observer) = running(&[], &[])?;
    let requests = hold_requests(&mut deployment);
    let before = Instant::now();
    stop_failed(&mut deployment, "module")?;
    let after = Instant::now();
    let limit = Duration::from_secs(4);
    deployment
        .owner
        .advance(before + Duration::from_millis(3999))?;
    assert!(running_still(&deployment, "module"));
    deployment.owner.advance(after + limit)?;
    assert!(!running_still(&deployment, "module"));
    assert_eq!(asked(&requests), ["module"]);
    Ok(())
}

struct Panics;

impl ModuleObserver for Panics {
    fn ready(&self, _namespace: &str) -> Result<bool> {
        Ok(true)
    }

    #[allow(clippy::panic)]
    fn request_stop(&self, _namespace: &str) -> Result<()> {
        panic!("observer bug")
    }
}

#[test]
fn a_request_that_panics_is_over() -> Result<()> {
    let mut deployment = Deployment::observed(STAY_UP, &Panics, |_| {})?;
    deployment.accept_report()?;
    stop_failed(&mut deployment, "module")?;
    let asked_at = Instant::now();
    deployment.owner.advance(asked_at)?;
    deployment.owner.advance(asked_at + STOP_GRACE)?;
    assert!(!running_still(&deployment, "module"));
    Ok(())
}

#[test]
fn a_module_that_exits_while_stopped_fails_for_the_same_reason() -> Result<()> {
    let mut deployment = Deployment::observed(EXIT_WHEN_TOLD, &NoProcesses, |_| {})?;
    let _requests = hold_requests(&mut deployment);
    stop_failed(&mut deployment, "module")?;
    let asked_at = Instant::now();
    deployment.owner.advance(asked_at)?;
    deployment.tell_to_exit(0)?;
    let patience = asked_at + Duration::from_secs(10);
    while running_still(&deployment, "module") {
        ensure!(Instant::now() < patience, "not reaped");
        std::thread::sleep(MILLI);
        deployment.owner.advance(asked_at)?;
    }
    assert_eq!(deployment.module().phase, DeploymentPhase::Failed);
    assert_eq!(deployment.module().error.as_deref(), Some("broken"));
    assert!(deployment.owner.retries.is_empty());
    Ok(())
}

#[test]
fn healthy_modules_are_asked_when_the_suspending_one_is_gone_whoever_else_is_left() -> Result<()> {
    let (mut deployment, _observer) = running(&["a-logger", "controller"], &["controller"])?;
    let requests = hold_requests(&mut deployment);
    stop_failed(&mut deployment, "a-logger")?;
    stop_failed(&mut deployment, "controller")?;
    let asked_at = Instant::now();
    deployment.owner.advance(asked_at)?;
    assert_eq!(asked(&requests), ["a-logger", "controller"]);
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Degraded);
    answer(&requests, "controller");
    deployment.owner.advance(asked_at)?;
    deployment.owner.advance(asked_at + STOP_GRACE)?;
    assert!(running_still(&deployment, "a-logger"));
    assert_eq!(asked(&requests), ["a-logger", "module"]);
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Stopping);
    deployment.settle()?;
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Suspended);
    let reason = format!("{}: broken", deployment.sibling("controller"));
    assert_eq!(deployment.owner.status.error, Some(reason));
    assert_eq!(
        status(&deployment, "a-logger").phase,
        DeploymentPhase::Failed
    );
    assert_eq!(deployment.module().phase, DeploymentPhase::Stopped);
    Ok(())
}

#[test]
fn an_exit_that_suspends_asks_all_the_others_at_once() -> Result<()> {
    let observer: &'static Recorded = Box::leak(Box::default());
    let others = [("camera", STAY_UP)];
    let mut deployment = Deployment::observed_beside(EXIT_WHEN_TOLD, observer, &others)?;
    deployment.owner.desired.nodes[0].run.on_failure = FailurePolicy::SuspendDeployment;
    let requests = hold_requests(&mut deployment);
    deployment.exit_with(7)?;
    assert_eq!(asked(&requests), ["camera"]);
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Stopping);
    deployment.settle()
}

#[test]
fn nothing_is_started_again_while_the_deployment_is_being_suspended() -> Result<()> {
    let observer: &'static Recorded = Box::leak(Box::default());
    let others = [("controller", STAY_UP)];
    let mut deployment = Deployment::observed_beside(EXIT_WHEN_TOLD, observer, &others)?;
    deployment.owner.desired.nodes[1].run.on_failure = FailurePolicy::SuspendDeployment;
    let _requests = hold_requests(&mut deployment);
    stop_failed(&mut deployment, "controller")?;
    assert_eq!(deployment.exit_with(7)?, None);
    assert_eq!(deployment.module().phase, DeploymentPhase::Failed);
    deployment.settle()
}

#[test]
fn a_state_that_cannot_be_saved_leaves_nothing_running() -> Result<()> {
    let (mut deployment, _observer) = running(&["controller"], &["controller"])?;
    let requests = hold_requests(&mut deployment);
    let state = deployment.owner.cache.join("state.json");
    std::fs::remove_file(&state)?;
    std::fs::create_dir(&state)?;
    let failed = stop_failed(&mut deployment, "controller")
        .err()
        .context("saved")?;
    assert!(format!("{failed:#}").contains("persisting stopping state"));
    assert_eq!(asked(&requests), ["controller"]);
    // The healthy module is asked too, once the controller is gone.
    let gone = Instant::now() + Duration::from_secs(4);
    assert!(deployment.owner.advance(gone).is_err());
    assert_eq!(asked(&requests), ["controller", "module"]);
    deployment.owner.advance(gone + Duration::from_secs(4))?;
    assert!(deployment.owner.children.is_empty());
    Ok(())
}

#[test]
fn a_module_being_stopped_is_not_shown_ready_again() -> Result<()> {
    let (mut deployment, _observer) = running(&["camera"], &[])?;
    let _requests = hold_requests(&mut deployment);
    stop_failed(&mut deployment, "camera")?;
    // It still declares readiness.
    deployment.owner.observe()?;
    assert_eq!(
        status(&deployment, "camera").phase,
        DeploymentPhase::Stopping
    );
    assert_eq!(
        status(&deployment, "camera").error.as_deref(),
        Some("broken")
    );
    deployment.settle()
}

#[test]
fn a_pass_that_fails_after_the_decision_leaves_nothing_running() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let unreadable = deployment.sibling("module");
    withdraw(&mut deployment, observer, &["camera"])?;
    *observer
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(unreadable);
    assert!(deployment.owner.observe().is_err());
    // Asked when it was found, not after the rest of the pass.
    assert!(observer.asked("camera").is_some());
    // What the owner does with an error of its loop.
    deployment.owner.stop_all()?;
    assert!(deployment.owner.children.is_empty());
    assert_eq!(
        status(&deployment, "camera").error.as_deref(),
        Some(WITHDREW)
    );
    assert_eq!(status(&deployment, "camera").phase, DeploymentPhase::Failed);
    Ok(())
}
