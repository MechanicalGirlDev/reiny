//! Modules that the owner stops while it goes on.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::AtomicUsize;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Condvar, Mutex, PoisonError};

use std::io::Write as _;

use super::failed_starts::{Deployment, EXIT_WHEN_TOLD, STAY_UP};
use super::*;
use crate::FailurePolicy;

const WITHDREW: &str = "application withdrew its readiness";

/// Readiness the test takes away module by module, and who was asked to stop when.
#[derive(Default)]
struct Recorded {
    unready: Mutex<BTreeSet<String>>,
    asked: Mutex<Vec<(String, Instant)>>,
    /// A request does not return before this many have been made, for 5 s at most.
    together: AtomicUsize,
    made: Condvar,
    /// The state is made unwritable at the next query of a module that is not ready.
    breaks: Mutex<Option<std::path::PathBuf>>,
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
        let mut breaks = self.breaks.lock().unwrap_or_else(PoisonError::into_inner);
        if unready.contains(namespace)
            && let Some(state) = breaks.take()
        {
            std::fs::remove_file(&state)?;
            std::fs::create_dir(&state)?;
        }
        Ok(!unready.contains(namespace))
    }

    fn request_stop(&self, namespace: &str) -> Result<()> {
        let name = namespace.rsplit('/').next().unwrap_or_default();
        let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        asked.push((name.to_owned(), Instant::now()));
        self.made.notify_all();
        let wanted = self.together.load(Ordering::SeqCst);
        let limit = Duration::from_secs(5);
        drop(
            self.made
                .wait_timeout_while(asked, limit, |asked| asked.len() < wanted),
        );
        Ok(())
    }
}

/// `module` and `others`, all `Ready`; those in `suspending` suspend the deployment.
fn running(others: &[&str], suspending: &[&str]) -> Result<(Deployment, &'static Recorded)> {
    running_with(STAY_UP, others, suspending)
}

/// The same with `module` running `script`.
fn running_with(
    script: &str,
    others: &[&str],
    suspending: &[&str],
) -> Result<(Deployment, &'static Recorded)> {
    let observer: &'static Recorded = Box::leak(Box::default());
    let others: Vec<_> = others.iter().map(|name| (*name, STAY_UP)).collect();
    let mut deployment = Deployment::observed_beside(script, observer, &others)?;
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
    withdraw_readiness(deployment, observer, names)?;
    for name in names {
        deployment.age_of(&deployment.sibling(name), STOP_GRACE)?;
    }
    Ok(())
}

/// The modules `names` withdraw their readiness themselves; the owner has just seen it.
fn withdraw_readiness(
    deployment: &mut Deployment,
    observer: &Recorded,
    names: &[&str],
) -> Result<()> {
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
    deployment.owner.observe()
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
    deployment.owner.retiring.ask = Box::new(move |name, _, answered| {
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
fn healthy_modules_are_asked_after_one_grace_whoever_else_is_left() -> Result<()> {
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
fn a_state_that_cannot_be_saved_holds_no_request_back() -> Result<()> {
    let (mut deployment, _observer) = running(&["controller"], &["controller"])?;
    let requests = hold_requests(&mut deployment);
    let state = deployment.owner.cache.join("state.json");
    std::fs::remove_file(&state)?;
    std::fs::create_dir(&state)?;
    stop_failed(&mut deployment, "controller")?;
    assert_eq!(asked(&requests), ["controller"]);
    // The healthy module is asked too, once the controller is gone.
    let gone = Instant::now() + Duration::from_secs(4);
    deployment.owner.advance(gone)?;
    assert_eq!(asked(&requests), ["controller", "module"]);
    // The loop hears of the failed write, and ends the owner.
    assert!(deployment.owner.writer.wait(IO_TIMEOUT));
    assert!(deployment.owner.publish().is_err());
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
    withdraw(&mut deployment, observer, &["camera"])?;
    // The report of the module that is looked at next cannot be read.
    let unreadable = deployment.sibling("module");
    let generation = deployment.owner.status.modules[&unreadable].generation;
    let report = deployment
        .owner
        .launcher
        .directory(generation)
        .join("report.json");
    std::fs::remove_file(&report)?;
    std::fs::create_dir(&report)?;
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

/// `name` reports a fault itself: its mark, and no readiness. It is not stopped yet.
fn report_fault(deployment: &mut Deployment, observer: &Recorded, name: &str) -> Result<()> {
    let namespace = deployment.sibling(name);
    let generation = deployment.owner.status.modules[&namespace].generation;
    let directory = deployment.owner.launcher.directory(generation);
    std::fs::write(directory.join("report.json.withdrawn"), "")?;
    let mut unready = observer
        .unready
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    unready.insert(namespace);
    drop(unready);
    deployment.owner.observe()
}

/// `module` suspends the deployment and exits, beside `a-controller` and `driver`; the
/// times around the pass that found it.
fn suspend_by_exit(deployment: &mut Deployment) -> Result<(Instant, Instant)> {
    let before = Instant::now();
    deployment.exit_with(7)?;
    Ok((before, Instant::now()))
}

fn monitored(suspending: &[&str]) -> Result<(Deployment, &'static Recorded)> {
    let others = ["a-controller", "driver"];
    let (mut deployment, observer) = running_with(EXIT_WHEN_TOLD, &others, suspending)?;
    deployment.owner.desired.nodes[0].run.on_failure = FailurePolicy::SuspendDeployment;
    Ok((deployment, observer))
}

#[test]
fn the_healthy_wait_one_grace_for_a_faulty_module_that_does_not_suspend() -> Result<()> {
    let (mut deployment, _observer) = monitored(&[])?;
    let requests = hold_requests(&mut deployment);
    stop_failed(&mut deployment, "a-controller")?;
    let (before, after) = suspend_by_exit(&mut deployment)?;
    assert_eq!(asked(&requests), ["a-controller"]);
    deployment
        .owner
        .advance(before + Duration::from_millis(1999))?;
    assert_eq!(asked(&requests), ["a-controller"]);
    deployment.owner.advance(after + STOP_GRACE)?;
    assert_eq!(asked(&requests), ["a-controller", "driver"]);
    // Its request has not returned: it is still running.
    assert!(running_still(&deployment, "a-controller"));
    deployment.settle()
}

#[test]
fn a_module_that_reported_a_fault_is_asked_with_the_faulty_ones() -> Result<()> {
    let (mut deployment, observer) = monitored(&[])?;
    report_fault(&mut deployment, observer, "a-controller")?;
    let requests = hold_requests(&mut deployment);
    let (_, after) = suspend_by_exit(&mut deployment)?;
    assert_eq!(asked(&requests), ["a-controller"]);
    let controller = status(&deployment, "a-controller");
    assert_eq!(controller.phase, DeploymentPhase::Stopping);
    assert_eq!(controller.error.as_deref(), Some(WITHDREW));
    deployment.owner.advance(after + STOP_GRACE)?;
    assert_eq!(asked(&requests), ["a-controller", "driver"]);
    deployment.settle()
}

#[test]
fn a_suspending_module_that_reported_a_fault_is_waited_for_to_its_end() -> Result<()> {
    let (mut deployment, observer) = monitored(&["a-controller"])?;
    report_fault(&mut deployment, observer, "a-controller")?;
    let requests = hold_requests(&mut deployment);
    let (_, after) = suspend_by_exit(&mut deployment)?;
    deployment.owner.advance(after + STOP_GRACE)?;
    assert_eq!(asked(&requests), ["a-controller"]);
    deployment.owner.advance(after + Duration::from_secs(4))?;
    assert_eq!(asked(&requests), ["a-controller", "driver"]);
    deployment.settle()
}

#[test]
fn a_fault_found_while_waiting_does_not_start_the_grace_again() -> Result<()> {
    let (mut deployment, _observer) = running(&["a-logger", "driver"], &["module"])?;
    let requests = hold_requests(&mut deployment);
    stop_failed(&mut deployment, "module")?;
    let found = Instant::now();
    deployment.owner.advance(found)?;
    answer(&requests, "module");
    // Heard half a second later: `module` ends half a second after the grace.
    deployment
        .owner
        .advance(found + Duration::from_millis(500))?;
    stop_failed(&mut deployment, "a-logger")?;
    deployment
        .owner
        .advance(found + Duration::from_millis(2500))?;
    assert_eq!(asked(&requests), ["a-logger", "driver"]);
    assert!(running_still(&deployment, "a-logger"));
    deployment.settle()
}

/// A wait for `Ready` as `apply` registers it, and the end the test reads the answer from.
fn wait_for_ready(deployment: &mut Deployment) -> Result<std::net::TcpStream> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let client = std::net::TcpStream::connect(listener.local_addr()?)?;
    client.set_read_timeout(Some(IO_TIMEOUT))?;
    deployment.owner.waiters.push(Waiter {
        stream: listener.accept()?.0,
        action: Action::WaitReady { timeout_ms: 0 },
        deadline: Some(Instant::now()),
    });
    Ok(client)
}

fn answer_of(mut client: std::net::TcpStream) -> Result<String> {
    let mut reply = String::new();
    std::io::Read::read_to_string(&mut client, &mut reply)?;
    Ok(reply)
}

#[test]
fn a_wait_for_ready_fails_at_once_while_the_deployment_goes_on() -> Result<()> {
    let (mut deployment, _observer) = running(&["camera"], &[])?;
    let _requests = hold_requests(&mut deployment);
    stop_failed(&mut deployment, "camera")?;
    let client = wait_for_ready(&mut deployment)?;
    deployment.owner.notify_waiters();
    assert!(running_still(&deployment, "camera"));
    let reason = format!(
        "deployment Degraded: {}: broken",
        deployment.sibling("camera")
    );
    let reply = answer_of(client)?;
    assert!(reply.contains(&reason), "{reply}");
    deployment.settle()
}

/// A wait for `Ready` does not have to sit out the stop: the fault is known at its start.
#[test]
fn a_wait_for_ready_fails_at_once_whatever_else_stays() -> Result<()> {
    for suspending in [&[][..], &["module"][..]] {
        let (mut deployment, _observer) = running(&[], suspending)?;
        let _requests = hold_requests(&mut deployment);
        stop_failed(&mut deployment, "module")?;
        let client = wait_for_ready(&mut deployment)?;
        deployment.owner.notify_waiters();
        assert!(running_still(&deployment, "module"));
        let reason = format!("{}: broken", deployment.sibling("module"));
        let reply = answer_of(client)?;
        assert!(reply.contains(&reason), "{suspending:?}: {reply}");
        deployment.settle()?;
    }
    Ok(())
}

/// A module that is being stopped for a fault may need the healthy ones to come to rest.
#[test]
fn a_stop_lets_the_suspending_module_being_stopped_end_first() -> Result<()> {
    let (mut deployment, observer) = running(&["a-arm", "driver"], &["a-arm"])?;
    withdraw(&mut deployment, observer, &["a-arm"])?;
    deployment.owner.observe()?;
    assert!(observer.asked("driver").is_none());
    deployment.owner.stop_all()?;
    let arm = observer.asked("a-arm").context("a-arm not asked")?;
    let driver = observer.asked("driver").context("driver not asked")?;
    let waited = driver.saturating_duration_since(arm);
    assert!(
        waited >= STOP_GRACE,
        "asked {waited:?} after the faulty one"
    );
    assert!(deployment.owner.children.is_empty());
    assert_eq!(status(&deployment, "a-arm").phase, DeploymentPhase::Failed);
    Ok(())
}

#[test]
fn a_stop_lets_a_faulty_module_that_does_not_suspend_end_first() -> Result<()> {
    let (mut deployment, observer) = running(&["a-logger", "driver"], &[])?;
    withdraw(&mut deployment, observer, &["a-logger"])?;
    deployment.owner.observe()?;
    deployment.owner.stop_all()?;
    let logger = observer.asked("a-logger").context("logger not asked")?;
    let driver = observer.asked("driver").context("driver not asked")?;
    let waited = driver.saturating_duration_since(logger);
    assert!(
        waited >= STOP_GRACE,
        "asked {waited:?} after the faulty one"
    );
    assert!(deployment.owner.children.is_empty());
    Ok(())
}

/// All of `names` were asked before the first of them had taken its grace.
fn assert_asked_together(observer: &Recorded, names: &[&str]) -> Result<()> {
    let asked: Vec<_> = names
        .iter()
        .map(|name| observer.asked(name).context("not asked"))
        .collect::<Result<_>>()?;
    let first = asked.iter().min().context("none asked")?;
    let last = asked.iter().max().context("none asked")?;
    let apart = last.duration_since(*first);
    assert!(apart < STOP_GRACE / 2, "asked {apart:?} apart");
    Ok(())
}

#[test]
fn modules_that_withdrew_are_stopped_together() -> Result<()> {
    let names = ["b", "c", "d", "module"];
    let (mut deployment, observer) = running(&["b", "c", "d"], &[])?;
    withdraw(&mut deployment, observer, &names)?;
    deployment.owner.observe()?;
    assert_asked_together(observer, &names)?;
    deployment.settle()?;
    for name in names {
        assert_eq!(status(&deployment, name).phase, DeploymentPhase::Failed);
        assert_eq!(status(&deployment, name).error.as_deref(), Some(WITHDREW));
    }
    Ok(())
}

#[test]
fn modules_past_the_start_limit_are_stopped_together() -> Result<()> {
    let names = ["b", "c", "d", "module"];
    let observer: &'static Recorded = Box::leak(Box::default());
    let others = [("b", STAY_UP), ("c", STAY_UP), ("d", STAY_UP)];
    let mut deployment = Deployment::observed_beside(STAY_UP, observer, &others)?;
    for name in names {
        let namespace = deployment.sibling(name);
        deployment.age_of(&namespace, Duration::from_secs(31))?;
    }
    deployment.owner.observe()?;
    assert_asked_together(observer, &names)?;
    deployment.settle()?;
    for name in names {
        assert_eq!(status(&deployment, name).phase, DeploymentPhase::Failed);
    }
    Ok(())
}

/// The wait of a stop takes seconds, and whoever reads the record meanwhile learns of it.
#[test]
fn the_record_says_stopping_while_a_stop_waits_for_a_faulty_module() -> Result<()> {
    let (mut deployment, _observer) = running(&["a-logger", "driver"], &[])?;
    // Asked already, so the stop has nothing left to ask and note on the way.
    stop_failed(&mut deployment, "a-logger")?;
    let root = deployment.owner.desired.root.clone();
    let logger = deployment.sibling("a-logger");
    let done = Arc::new(AtomicBool::new(false));
    let over = Arc::clone(&done);
    let reader = std::thread::spawn(move || -> Result<bool> {
        while !over.load(Ordering::Acquire) {
            let record = crate::last_status(&root)?.context("no record")?;
            if record.phase == DeploymentPhase::Stopping
                && record.modules[&logger].phase == DeploymentPhase::Stopping
            {
                return Ok(true);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(false)
    });
    let stopped = deployment.owner.stop_all();
    done.store(true, Ordering::Release);
    let seen = reader
        .join()
        .map_err(|_| anyhow::anyhow!("the reader panicked"))??;
    stopped?;
    assert!(seen, "the record did not show the stop during the wait");
    Ok(())
}

#[test]
fn a_stop_beside_a_fault_shows_that_the_deployment_is_stopping() -> Result<()> {
    let (mut deployment, observer) = running(&["a-logger", "driver"], &[])?;
    withdraw(&mut deployment, observer, &["a-logger"])?;
    deployment.owner.observe()?;
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Degraded);
    // Answered at the next change of the state, with the phase of that moment.
    let client = wait_for_ready(&mut deployment)?;
    deployment.owner.stop_all()?;
    let answer = answer_of(client)?;
    assert!(answer.contains("deployment Stopping"), "{answer}");
    Ok(())
}

/// `serve` puts a thread behind each request: one that is not answered holds no other back.
#[test]
fn the_served_owner_asks_while_a_request_is_unanswered() -> Result<()> {
    let (mut deployment, observer) = running(&["a-arm", "b-arm"], &["a-arm", "b-arm"])?;
    withdraw(&mut deployment, observer, &["a-arm", "b-arm"])?;
    observer.together.store(2, Ordering::SeqCst);
    let stop = Arc::new(AtomicBool::new(false));
    let stopper = Arc::clone(&stop);
    let watcher = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(20);
        let both = || observer.asked("a-arm").and(observer.asked("b-arm"));
        while both().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        stopper.store(true, Ordering::Release);
    });
    let Deployment { owner, .. } = deployment;
    owner.serve(&stop, &|| Ok(()))?;
    ensure!(watcher.join().is_ok(), "the watcher panicked");
    let first = observer.asked("a-arm").context("a-arm not asked")?;
    let second = observer.asked("b-arm").context("b-arm not asked")?;
    let apart = first.max(second) - first.min(second);
    assert!(apart < STOP_GRACE, "asked {apart:?} apart");
    Ok(())
}

#[test]
fn a_suspension_keeps_its_reason_as_the_error_of_the_deployment() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &["module"])?;
    withdraw(&mut deployment, observer, &["module"])?;
    until_suspended(&mut deployment)?;
    let reason = format!("{}: {WITHDREW}", deployment.sibling("module"));
    assert_eq!(deployment.owner.status.error, Some(reason));
    Ok(())
}

#[test]
fn a_restart_that_was_waiting_is_dropped_by_a_suspension() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &["module"])?;
    let camera = deployment.sibling("camera");
    let reaped = deployment.owner.reap(&camera);
    reaped.map_err(anyhow::Error::msg)?;
    deployment.owner.failed(&camera, "gone", true)?;
    let later = Instant::now() + Duration::from_secs(600);
    let due = deployment.owner.retries.get_mut(&camera);
    *due.context("no restart waits")? = later;
    withdraw(&mut deployment, observer, &["module"])?;
    deployment.owner.observe()?;
    assert!(deployment.owner.retiring.suspending());
    // Had the restart been kept, it would be due now.
    if let Some(due) = deployment.owner.retries.get_mut(&camera) {
        *due = Instant::now();
    }
    // Nothing is restarted while the state is unwritten.
    assert!(deployment.owner.writer.wait(IO_TIMEOUT));
    deployment.owner.observe()?;
    assert!(!running_still(&deployment, "camera"));
    deployment.settle()
}

#[test]
fn an_apply_during_the_stop_of_a_fault_starts_the_module_again() -> Result<()> {
    let (mut deployment, _observer) = running(&["camera"], &[])?;
    let before = status(&deployment, "camera").pid;
    stop_failed(&mut deployment, "camera")?;
    let prepared = deployment.owner.desired.clone();
    let since = applying::Since {
        interrupted: &|| false,
        failed: false,
    };
    deployment.owner.adopt(prepared, &since)?;
    let after = status(&deployment, "camera");
    assert!(after.pid.is_some() && after.pid != before, "{after:?}");
    assert_eq!(after.error, None);
    deployment.owner.stop_all()
}

/// An answer brings the grace, but never moves the limit of the request further out.
#[test]
fn a_late_answer_does_not_move_the_limit_of_the_request() -> Result<()> {
    let (mut deployment, _observer) = running(&["camera"], &[])?;
    let requests = hold_requests(&mut deployment);
    stop_failed(&mut deployment, "camera")?;
    let asked_at = Instant::now();
    answer(&requests, "camera");
    deployment
        .owner
        .advance(asked_at + Duration::from_secs(3))?;
    deployment
        .owner
        .advance(asked_at + Duration::from_millis(3900))?;
    assert!(running_still(&deployment, "camera"));
    deployment
        .owner
        .advance(asked_at + Duration::from_secs(4))?;
    assert!(!running_still(&deployment, "camera"));
    deployment.settle()
}

/// What a blocking path has waited for is on record before it goes on.
#[test]
fn the_end_of_the_stops_is_recorded_before_what_follows() -> Result<()> {
    let (mut deployment, _observer) = running(&["camera"], &[])?;
    stop_failed(&mut deployment, "camera")?;
    deployment.owner.finish_retiring()?;
    assert!(deployment.owner.writer.wait(IO_TIMEOUT));
    let record = crate::last_status(&deployment.owner.desired.root)?.context("no record")?;
    let camera = &record.modules[&deployment.sibling("camera")];
    assert_eq!(camera.phase, DeploymentPhase::Failed);
    deployment.owner.stop_all()
}

/// A suspension asks the healthy modules after one grace; a stop waits for the faulty ones.
#[test]
fn stop_all_in_a_suspension_waits_for_a_faulty_module_past_the_grace() -> Result<()> {
    let (mut deployment, observer) = running(&["a-logger", "driver"], &[])?;
    let asked = Rc::new(RefCell::new(Vec::new()));
    let held = Rc::clone(&asked);
    // Never answered: the faulty module has until the limit of its request.
    deployment.owner.retiring.ask = Box::new(move |name, _, answered| {
        held.borrow_mut().push((name, Instant::now(), answered));
    });
    stop_failed(&mut deployment, "a-logger")?;
    deployment.owner.suspend("module", "broken");
    deployment.owner.stop_all()?;
    let asked = asked.borrow();
    let at = |name: &str| {
        let name = deployment.sibling(name);
        asked.iter().find(|it| it.0 == name).map(|it| it.1)
    };
    let logger = at("a-logger").context("logger not asked")?;
    // The healthy ones are asked through the observer once the logger is gone.
    let driver = observer.asked("driver").context("driver not asked")?;
    let waited = driver.saturating_duration_since(logger);
    assert!(
        waited > STOP_GRACE + Duration::from_secs(1),
        "asked after {waited:?}"
    );
    Ok(())
}

/// An owner that fails while a fault is being stopped ends through `stop_all` as well.
#[test]
fn an_owner_that_fails_during_the_stop_of_a_fault_leaves_the_driver_to_the_end() -> Result<()> {
    let (mut deployment, observer) = running(&["controller"], &["controller"])?;
    withdraw(&mut deployment, observer, &["controller"])?;
    // The first write to fail is then the one that records the stop of the controller.
    let state = deployment.owner.cache.join("state.json");
    *observer
        .breaks
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(state);
    let stop = Arc::new(AtomicBool::new(false));
    let (done, ended) = std::sync::mpsc::channel::<()>();
    let limit = Arc::clone(&stop);
    let watchdog = std::thread::spawn(move || {
        if ended.recv_timeout(Duration::from_secs(20)).is_err() {
            limit.store(true, Ordering::Release);
        }
    });
    let Deployment { owner, .. } = deployment;
    let served = owner.serve(&stop, &|| Ok(()));
    drop(done);
    ensure!(watchdog.join().is_ok(), "the watchdog panicked");
    assert!(served.is_err(), "the owner did not fail");
    let controller = observer
        .asked("controller")
        .context("controller not asked")?;
    let driver = observer.asked("module").context("driver not asked")?;
    let waited = driver.saturating_duration_since(controller);
    assert!(
        waited >= STOP_GRACE,
        "asked {waited:?} after the controller"
    );
    Ok(())
}

/// It may have become ready since it was last asked.
#[test]
fn the_start_deadline_is_not_judged_while_the_bus_is_not_asked() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let starting = deployment.sibling("module");
    withdraw(&mut deployment, observer, &["camera"])?;
    // `camera` is stopped in the next pass, before this module is looked at.
    let status = deployment.owner.status.modules.get_mut(&starting);
    status.context("module")?.phase = DeploymentPhase::Starting;
    deployment.age_of(&starting, Duration::from_secs(31))?;
    deployment.owner.observe()?;
    assert_eq!(status_of(&deployment, &starting), DeploymentPhase::Starting);
    deployment.owner.stop_all()
}

fn status_of(deployment: &Deployment, namespace: &str) -> DeploymentPhase {
    deployment.owner.status.modules[namespace].phase
}

#[test]
fn a_fault_a_module_marks_is_seen_while_the_bus_is_not_asked() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let marking = deployment.sibling("module");
    look(&mut deployment)?;
    withdraw(&mut deployment, observer, &["camera"])?;
    report_fault(&mut deployment, observer, "module")?;
    look(&mut deployment)?;
    assert_eq!(status_of(&deployment, &marking), DeploymentPhase::Degraded);
    deployment.owner.stop_all()
}

/// The owner stops a module that has reported a fault itself only after a grace. A stop
/// within it must not take the others from that module.
#[test]
fn a_stop_lets_a_module_that_just_reported_its_fault_end_first() -> Result<()> {
    let (mut deployment, observer) = running(&["a-logger", "driver"], &[])?;
    withdraw_readiness(&mut deployment, observer, &["a-logger"])?;
    assert!(observer.asked("a-logger").is_none());
    deployment.owner.stop_all()?;
    let logger = observer.asked("a-logger").context("logger not asked")?;
    let driver = observer.asked("driver").context("driver not asked")?;
    let waited = driver.saturating_duration_since(logger);
    assert!(
        waited >= STOP_GRACE,
        "asked {waited:?} after the faulty one"
    );
    assert_eq!(
        status(&deployment, "a-logger").phase,
        DeploymentPhase::Failed
    );
    assert_eq!(
        status(&deployment, "a-logger").error.as_deref(),
        Some(WITHDREW)
    );
    Ok(())
}

/// The pass that sees the last stopped module end says what is true after it. An `apply`
/// reads this state, and leaves an owner without a single running module behind if it
/// still says `Starting` or `Degraded`.
#[test]
fn the_pass_that_ends_the_last_module_does_not_say_that_it_still_starts() -> Result<()> {
    for failed_before in [&[][..], &["other"][..]] {
        let (mut deployment, _observer) = running_with(EXIT_WHEN_TOLD, failed_before, &[])?;
        for name in failed_before {
            stop_failed(&mut deployment, name)?;
        }
        deployment.settle()?;
        stop_failed(&mut deployment, "module")?;
        deployment.tell_to_exit(0)?;
        let module = deployment.sibling("module");
        let process = deployment.owner.children.get_mut(&module);
        let process = process.context("module not running")?;
        let deadline = Instant::now() + Duration::from_secs(10);
        while process.poll_leader()?.is_none() {
            ensure!(Instant::now() < deadline, "the module did not exit");
            std::thread::sleep(Duration::from_millis(5));
        }
        deployment.owner.observe()?;
        assert!(deployment.owner.children.is_empty());
        assert_eq!(
            deployment.owner.status.phase,
            DeploymentPhase::Failed,
            "with {failed_before:?} failed before"
        );
    }
    Ok(())
}

#[test]
fn a_stop_lets_every_module_that_reported_a_fault_end_first() -> Result<()> {
    let faulty = ["a-controller", "b-controller"];
    let (mut deployment, observer) = running(&["a-controller", "b-controller", "driver"], &[])?;
    withdraw_readiness(&mut deployment, observer, &faulty)?;
    deployment.owner.stop_all()?;
    let driver = observer.asked("driver").context("driver not asked")?;
    for name in faulty {
        let asked = observer.asked(name).context("faulty module not asked")?;
        let waited = driver.saturating_duration_since(asked);
        assert!(
            waited >= STOP_GRACE,
            "{name}: driver asked {waited:?} later"
        );
        assert_eq!(
            status(&deployment, name).phase,
            DeploymentPhase::Failed,
            "{name}"
        );
    }
    Ok(())
}

/// Every module the owner runs is in its plan. Should that ever break, the stop still ends
/// everything, and does not report success.
#[test]
fn a_stop_that_cannot_retire_a_reported_module_ends_everything_and_says_so() -> Result<()> {
    let (mut deployment, observer) = running(&["a-logger", "driver"], &[])?;
    withdraw_readiness(&mut deployment, observer, &["a-logger"])?;
    let logger = deployment.sibling("a-logger");
    let nodes = &mut deployment.owner.desired.nodes;
    nodes.retain(|node| node.namespace != logger);
    let Err(error) = deployment.owner.stop_all() else {
        anyhow::bail!("the stop reported success");
    };
    let error = format!("{error:#}");
    assert!(error.contains("missing failed desired module"), "{error}");
    assert!(deployment.owner.children.is_empty());
    Ok(())
}

/// What a stop itself does to the deployment is no reason to give a waiting client, and
/// neither is a loss it had.
#[test]
fn a_waiting_client_is_not_given_a_module_as_the_reason_of_a_stop() -> Result<()> {
    let (mut deployment, observer) = running(&["a-logger", "camera", "driver"], &["a-logger"])?;
    let camera = deployment.sibling("camera");
    observer
        .unready
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(camera);
    withdraw_readiness(&mut deployment, observer, &["a-logger"])?;
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let client = std::net::TcpStream::connect(listener.local_addr()?)?;
    client.set_read_timeout(Some(IO_TIMEOUT))?;
    deployment.owner.waiters.push(Waiter {
        stream: listener.accept()?.0,
        action: Action::WaitReady { timeout_ms: 60_000 },
        deadline: Some(Instant::now() + Duration::from_secs(60)),
    });
    deployment.owner.stop_all()?;
    let answer = answer_of(client)?;
    assert!(
        answer.contains("deployment Stopping: not ready"),
        "{answer}"
    );
    assert_eq!(deployment.owner.status.error, None);
    Ok(())
}

/// One pass that starts a look for the marks and one that acts on what it found.
fn look(deployment: &mut Deployment) -> Result<()> {
    deployment.owner.observe()?;
    deployment.owner.marks.settle();
    deployment.owner.observe()
}

/// A mark beside the ready module `name` for long enough to be an old one.
fn leave_mark(deployment: &mut Deployment, name: &str) -> Result<()> {
    write_mark(deployment, name)?;
    look(deployment)?;
    deployment.age_of(&deployment.sibling(name), Duration::from_secs(1))?;
    deployment.owner.observe()
}

fn write_mark(deployment: &mut Deployment, name: &str) -> Result<()> {
    let namespace = deployment.sibling(name);
    let generation = deployment.owner.status.modules[&namespace].generation;
    let directory = deployment.owner.launcher.directory(generation);
    // As the SDK does at each withdrawal.
    let mut options = std::fs::OpenOptions::new();
    let options = options.create(true).append(true);
    options
        .open(directory.join("report.json.withdrawn"))?
        .write_all(b".")?;
    Ok(())
}

/// As of a context that was closed while another one of the process is ready.
#[test]
fn a_left_mark_says_nothing_while_another_module_is_stopped() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let marked = deployment.sibling("module");
    leave_mark(&mut deployment, "module")?;
    withdraw(&mut deployment, observer, &["camera"])?;
    look(&mut deployment)?;
    deployment.age_of(&marked, STOP_GRACE)?;
    deployment.owner.observe()?;
    let module = status(&deployment, "module");
    assert_eq!(
        (module.phase, &module.error),
        (DeploymentPhase::Ready, &None)
    );
    deployment.owner.stop_all()
}

/// It may be of one context of several that was closed just now: only the bus can tell.
#[test]
fn a_mark_found_without_the_bus_stops_nothing_until_the_bus_is_asked() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let marking = deployment.sibling("module");
    look(&mut deployment)?;
    let requests = hold_requests(&mut deployment);
    withdraw(&mut deployment, observer, &["camera"])?;
    write_mark(&mut deployment, "module")?;
    look(&mut deployment)?;
    deployment.age_of(&marking, STOP_GRACE)?;
    deployment.owner.observe()?;
    assert_eq!(
        status_of(&deployment, &marking),
        DeploymentPhase::Degraded,
        "stopped without the bus"
    );
    answer(&requests, "camera");
    deployment.owner.finish_retiring()?;
    deployment.owner.observe()?;
    assert_eq!(status_of(&deployment, &marking), DeploymentPhase::Ready);
    deployment.owner.stop_all()
}

/// A read that does not return for a long time.
fn hanging(report: &std::path::Path) -> Option<u64> {
    std::thread::sleep(Duration::from_secs(60));
    report.to_str().map(|_| 1)
}

#[test]
fn a_disk_that_hangs_holds_neither_the_loop_nor_a_stop() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let healthy = deployment.sibling("module");
    deployment.owner.marks = crate::deployment::owner::marks::Marks::new(hanging);
    let begun = Instant::now();
    withdraw(&mut deployment, observer, &["camera"])?;
    for _ in 0..5 {
        deployment.owner.observe()?;
    }
    assert_eq!(status_of(&deployment, &healthy), DeploymentPhase::Ready);
    deployment.owner.stop_all()?;
    assert!(
        begun.elapsed() < Duration::from_secs(20),
        "{:?}",
        begun.elapsed()
    );
    Ok(())
}

/// The driver is stopped for a report that cannot be read, and takes no notice until it is
/// killed. The controller, ready beside the mark of a context it closed, is left alone.
#[test]
fn a_ready_module_with_a_left_mark_runs_on_while_a_frozen_one_is_stopped() -> Result<()> {
    let (mut deployment, _observer) = running(&["driver"], &[])?;
    let (controller, driver) = (deployment.sibling("module"), deployment.sibling("driver"));
    leave_mark(&mut deployment, "module")?;
    let _requests = hold_requests(&mut deployment);
    let generation = deployment.owner.status.modules[&driver].generation;
    let directory = deployment.owner.launcher.directory(generation);
    let pid = deployment.owner.status.modules[&driver]
        .pid
        .context("no driver")?;
    let pid = libc::pid_t::try_from(pid)?;
    // SAFETY: stops our own child, which the owner kills.
    let stopped = unsafe { libc::kill(pid, libc::SIGSTOP) };
    assert_eq!(stopped, 0);
    std::fs::write(directory.join("report.json"), "damaged")?;
    let begun = Instant::now();
    loop {
        deployment.owner.observe()?;
        assert_eq!(
            status_of(&deployment, &controller),
            DeploymentPhase::Ready,
            "after {:?}",
            begun.elapsed()
        );
        if status_of(&deployment, &driver) == DeploymentPhase::Failed {
            break;
        }
        ensure!(
            begun.elapsed() < Duration::from_secs(20),
            "the driver stays"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(begun.elapsed() >= STOP_GRACE, "{:?}", begun.elapsed());
    deployment.owner.stop_all()
}

#[test]
fn a_ready_module_stays_ready_while_another_one_is_stopped() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let healthy = deployment.sibling("module");
    let _requests = hold_requests(&mut deployment);
    withdraw(&mut deployment, observer, &["camera"])?;
    for _ in 0..3 {
        deployment.owner.observe()?;
        assert_eq!(status_of(&deployment, &healthy), DeploymentPhase::Ready);
    }
    assert_eq!(
        status_of(&deployment, &deployment.sibling("camera")),
        DeploymentPhase::Stopping
    );
    deployment.owner.stop_all()
}

fn set_unready(observer: &Recorded, namespace: &str, unready: bool) {
    let mut set = observer
        .unready
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if unready {
        set.insert(namespace.to_owned());
    } else {
        set.remove(namespace);
    }
}

/// It had lost its connection when the stop of another one began.
#[test]
fn a_degraded_module_with_an_old_mark_is_not_failed_after_it_recovers() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let lost = deployment.sibling("module");
    leave_mark(&mut deployment, "module")?;
    set_unready(observer, &lost, true);
    deployment.owner.observe()?;
    assert_eq!(status_of(&deployment, &lost), DeploymentPhase::Degraded);
    let requests = hold_requests(&mut deployment);
    withdraw(&mut deployment, observer, &["camera"])?;
    set_unready(observer, &lost, false);
    deployment.owner.observe()?;
    deployment.age_of(&lost, STOP_GRACE)?;
    deployment.owner.observe()?;
    assert_eq!(status_of(&deployment, &lost), DeploymentPhase::Degraded);
    answer(&requests, "camera");
    deployment.owner.finish_retiring()?;
    deployment.owner.observe()?;
    assert_eq!(status_of(&deployment, &lost), DeploymentPhase::Ready);
    deployment.owner.stop_all()
}

/// A stop asks a module that reported a fault first, and records it `Failed`.
#[test]
fn a_stop_does_not_take_an_old_mark_for_a_report() -> Result<()> {
    let (mut deployment, observer) = running(&["driver"], &[])?;
    let controller = deployment.sibling("module");
    leave_mark(&mut deployment, "module")?;
    set_unready(observer, &controller, true);
    deployment.owner.observe()?;
    deployment.owner.stop_all()?;
    assert_ne!(status_of(&deployment, &controller), DeploymentPhase::Failed);
    assert_asked_together(observer, &["module", "driver"])
}

/// The SDK leaves its mark just before it withdraws, so the bus may still say ready beside it.
#[test]
fn a_mark_the_bus_has_only_just_said_ready_beside_still_counts() -> Result<()> {
    let (mut deployment, observer) = running(&[], &[])?;
    let faulty = deployment.sibling("module");
    write_mark(&mut deployment, "module")?;
    look(&mut deployment)?;
    set_unready(observer, &faulty, true);
    deployment.owner.observe()?;
    deployment.age_of(&faulty, STOP_GRACE)?;
    deployment.owner.observe()?;
    assert_eq!(status_of(&deployment, &faulty), DeploymentPhase::Stopping);
    deployment.owner.stop_all()
}

/// The mark is old, and then the module withdraws everything: whatever the SDK did to the
/// mark, `change` has it, and the robot has to stop as it does without the old mark.
fn withdraws_for_good_after_an_old_mark(change: fn(&mut Deployment) -> Result<()>) -> Result<()> {
    let (mut deployment, observer) = running(&["driver"], &["module"])?;
    let controller = deployment.sibling("module");
    leave_mark(&mut deployment, "module")?;
    change(&mut deployment)?;
    set_unready(observer, &controller, true);
    deployment.owner.observe()?;
    deployment.age_of(&controller, STOP_GRACE)?;
    until_suspended(&mut deployment)?;
    assert_eq!(status_of(&deployment, &controller), DeploymentPhase::Failed);
    Ok(())
}

#[test]
fn a_withdrawal_after_an_old_mark_stops_the_deployment() -> Result<()> {
    withdraws_for_good_after_an_old_mark(|deployment| write_mark(deployment, "module"))
}

/// The SDK empties the mark when the disk takes no more.
#[test]
fn a_withdrawal_that_a_full_disk_lets_only_empty_the_mark_counts() -> Result<()> {
    withdraws_for_good_after_an_old_mark(|deployment| {
        let namespace = deployment.sibling("module");
        let generation = deployment.owner.status.modules[&namespace].generation;
        let directory = deployment.owner.launcher.directory(generation);
        std::fs::write(directory.join("report.json.withdrawn"), "")?;
        Ok(())
    })
}

/// The module became ready anew, which removes the mark, and then withdrew.
#[test]
fn a_mark_written_again_after_it_was_seen_gone_counts() -> Result<()> {
    withdraws_for_good_after_an_old_mark(|deployment| {
        let namespace = deployment.sibling("module");
        let generation = deployment.owner.status.modules[&namespace].generation;
        let directory = deployment.owner.launcher.directory(generation);
        std::fs::remove_file(directory.join("report.json.withdrawn"))?;
        look(deployment)?;
        write_mark(deployment, "module")
    })
}

#[test]
fn a_withdrawal_after_an_old_mark_counts_while_another_module_is_stopped() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let marking = deployment.sibling("module");
    leave_mark(&mut deployment, "module")?;
    let requests = hold_requests(&mut deployment);
    withdraw(&mut deployment, observer, &["camera"])?;
    write_mark(&mut deployment, "module")?;
    set_unready(observer, &marking, true);
    look(&mut deployment)?;
    assert_eq!(status_of(&deployment, &marking), DeploymentPhase::Degraded);
    deployment.age_of(&marking, STOP_GRACE)?;
    answer(&requests, "camera");
    deployment.owner.finish_retiring()?;
    deployment.owner.observe()?;
    assert_eq!(status_of(&deployment, &marking), DeploymentPhase::Stopping);
    deployment.owner.stop_all()
}

/// Two of three contexts closed: the mark grows, and one context keeps the module ready.
#[test]
fn a_second_context_closed_while_one_stays_ready_stops_nothing() -> Result<()> {
    let (mut deployment, observer) = running(&["camera"], &[])?;
    let controller = deployment.sibling("module");
    leave_mark(&mut deployment, "module")?;
    leave_mark(&mut deployment, "module")?;
    withdraw(&mut deployment, observer, &["camera"])?;
    look(&mut deployment)?;
    deployment.age_of(&controller, STOP_GRACE)?;
    deployment.owner.observe()?;
    let module = status(&deployment, "module");
    assert_eq!(
        (module.phase, &module.error),
        (DeploymentPhase::Ready, &None)
    );
    deployment.owner.stop_all()
}

/// The same while the bus does not see the module: there is no ready to go by.
#[test]
fn a_mark_seen_gone_without_a_ready_and_written_again_counts() -> Result<()> {
    let (mut deployment, observer) = running(&["driver"], &["module"])?;
    let controller = deployment.sibling("module");
    leave_mark(&mut deployment, "module")?;
    set_unready(observer, &controller, true);
    let generation = deployment.owner.status.modules[&controller].generation;
    let directory = deployment.owner.launcher.directory(generation);
    std::fs::remove_file(directory.join("report.json.withdrawn"))?;
    look(&mut deployment)?;
    write_mark(&mut deployment, "module")?;
    deployment.owner.observe()?;
    deployment.age_of(&controller, STOP_GRACE)?;
    until_suspended(&mut deployment)?;
    assert_eq!(status_of(&deployment, &controller), DeploymentPhase::Failed);
    Ok(())
}
