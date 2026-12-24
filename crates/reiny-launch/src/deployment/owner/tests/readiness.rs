//! Readiness that is lost after a process has been `Ready` once.

use std::sync::atomic::{AtomicBool, Ordering};

use super::failed_starts::{Deployment, EXIT_WHEN_TOLD, STAY_UP, assert_delay};
use super::*;
use crate::{FailurePolicy, RunKind, RunSpec};

/// Longer than the start deadline, which counts from the spawn.
const PAST_DEADLINE: Duration = Duration::from_secs(31);

#[derive(Default)]
struct Switch(AtomicBool);

impl ModuleObserver for Switch {
    fn ready(&self, _namespace: &str) -> Result<bool> {
        Ok(self.0.load(Ordering::SeqCst))
    }

    fn request_stop(&self, _namespace: &str) -> Result<()> {
        Ok(())
    }
}

/// One running module whose readiness the test switches.
fn start(
    script: &str,
    configure: impl FnOnce(&mut RunSpec),
) -> Result<(Deployment, &'static Switch)> {
    let switch: &'static Switch = Box::leak(Box::default());
    Ok((Deployment::observed(script, switch, configure)?, switch))
}

/// The same, after the owner has seen it `Ready`.
fn ready(
    script: &str,
    configure: impl FnOnce(&mut RunSpec),
) -> Result<(Deployment, &'static Switch)> {
    let (mut deployment, switch) = start(script, configure)?;
    switch.0.store(true, Ordering::SeqCst);
    deployment.accept_report()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Ready);
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Ready);
    Ok((deployment, switch))
}

fn lose(deployment: &mut Deployment, switch: &Switch) -> Result<()> {
    switch.0.store(false, Ordering::SeqCst);
    deployment.owner.observe()
}

#[test]
fn readiness_lost_after_the_start_deadline_keeps_the_process() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    let pid = deployment.module().pid;
    deployment.age(PAST_DEADLINE)?;
    lose(&mut deployment, switch)?;
    let module = deployment.module();
    assert_eq!(module.pid, pid);
    assert_eq!(module.phase, DeploymentPhase::Degraded);
    let error = module.error.clone().context("no reason")?;
    assert!(
        error.starts_with("application readiness lost at 2") && error.ends_with('Z'),
        "{error}"
    );
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Degraded);
    let summary = deployment.owner.status.error.clone().context("no reason")?;
    assert!(summary.ends_with(&error), "{summary}");
    Ok(())
}

#[test]
fn a_loss_before_the_start_deadline_is_not_stopped_when_it_passes() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    let pid = deployment.module().pid;
    lose(&mut deployment, switch)?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    deployment.age(PAST_DEADLINE)?;
    deployment.owner.observe()?;
    assert_eq!(deployment.module().pid, pid);
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    Ok(())
}

#[test]
fn the_time_of_the_loss_is_kept_while_it_lasts() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    lose(&mut deployment, switch)?;
    let error = deployment.module().error.clone();
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.starts_with("application readiness lost at ")),
        "{error:?}"
    );
    deployment.owner.publish()?;
    let revision = deployment.owner.status.revision;
    std::thread::sleep(Duration::from_millis(1100));
    deployment.owner.observe()?;
    deployment.owner.publish()?;
    assert_eq!(deployment.module().error, error);
    assert_eq!(deployment.owner.status.revision, revision);
    Ok(())
}

#[test]
fn readiness_that_returns_makes_the_deployment_ready_again() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    let pid = deployment.module().pid;
    deployment.age(PAST_DEADLINE)?;
    lose(&mut deployment, switch)?;
    switch.0.store(true, Ordering::SeqCst);
    deployment.owner.observe()?;
    assert_eq!(deployment.module().pid, pid);
    assert_eq!(deployment.module().phase, DeploymentPhase::Ready);
    assert_eq!(deployment.module().error, None);
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Ready);
    assert_eq!(deployment.owner.status.error, None);
    Ok(())
}

#[test]
fn a_missing_report_file_after_ready_does_not_stop_the_process() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    let generation = deployment.module().generation;
    std::fs::remove_file(
        deployment
            .owner
            .launcher
            .directory(generation)
            .join("report.json"),
    )?;
    deployment.age(PAST_DEADLINE)?;
    lose(&mut deployment, switch)?;
    // And once more, now that it is already `Degraded`.
    deployment.owner.observe()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    assert!(deployment.module().pid.is_some());
    Ok(())
}

#[test]
fn a_process_never_ready_is_still_stopped_at_the_deadline() -> Result<()> {
    let (mut deployment, _switch) = start(STAY_UP, |_| {})?;
    deployment.accept_report()?;
    deployment.age(PAST_DEADLINE)?;
    deployment.owner.observe()?;
    deployment.settle()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Failed);
    assert_eq!(
        deployment.module().error.as_deref(),
        Some("application readiness timed out")
    );
    Ok(())
}

#[test]
fn a_restarted_process_has_a_new_start_deadline() -> Result<()> {
    let (mut deployment, switch) =
        ready(EXIT_WHEN_TOLD, |run| run.restart = RestartPolicy::OnFailure)?;
    lose(&mut deployment, switch)?;
    // Exiting while Degraded is an ordinary crash after an accepted report.
    assert!(deployment.exit_with(7)?.is_some());
    deployment.retry_now()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Starting);
    deployment.accept_report()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Starting);
    deployment.age(PAST_DEADLINE)?;
    deployment.owner.observe()?;
    assert_eq!(
        deployment.module().error.as_deref(),
        Some("application readiness timed out")
    );
    Ok(())
}

#[test]
fn a_loss_does_not_suspend_the_deployment() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |run| {
        run.on_failure = FailurePolicy::SuspendDeployment;
    })?;
    deployment.age(PAST_DEADLINE)?;
    lose(&mut deployment, switch)?;
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Degraded);
    assert!(deployment.module().pid.is_some());
    Ok(())
}

#[test]
fn a_wrong_report_while_degraded_still_stops_the_process() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    lose(&mut deployment, switch)?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    let generation = deployment.module().generation;
    let directory = deployment.owner.launcher.directory(generation);
    std::fs::write(directory.join("report.json"), "{}")?;
    deployment.owner.observe()?;
    deployment.settle()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Failed);
    assert_eq!(deployment.module().pid, None);
    Ok(())
}

#[test]
fn a_repeated_apply_keeps_a_degraded_process_as_proven() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    let pid = deployment.module().pid;
    deployment.age(PAST_DEADLINE)?;
    lose(&mut deployment, switch)?;
    let error = deployment.module().error.clone();
    let prepared = deployment.owner.desired.clone();
    deployment.owner.apply(prepared)?;
    assert_eq!(deployment.module().pid, pid);
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    assert_eq!(deployment.module().error, error);
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Degraded);
    assert!(
        deployment
            .owner
            .kept_by_apply
            .as_ref()
            .is_some_and(|kept| kept.contains(&deployment.module().namespace))
    );
    Ok(())
}

#[test]
fn a_ready_timeout_names_the_degraded_modules() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    lose(&mut deployment, switch)?;
    let module = deployment.module();
    let line = format!(
        "{}: {}",
        module.namespace,
        module.error.as_ref().context("no reason")?
    );
    assert_eq!(
        format!("{:#}", deployment.owner.wait_timeout_error()),
        format!("deployment wait timed out; degraded modules:\n  {line}")
    );
    Ok(())
}

/// What the SDK leaves beside the report before it withdraws readiness itself.
fn mark(deployment: &Deployment) -> std::path::PathBuf {
    let generation = deployment.module().generation;
    deployment
        .owner
        .launcher
        .directory(generation)
        .join("report.json.withdrawn")
}

/// The module withdraws its readiness itself, as after a fault or at its end.
fn withdraw(deployment: &mut Deployment, switch: &Switch) -> Result<()> {
    std::fs::write(mark(deployment), "")?;
    lose(deployment, switch)
}

fn assert_stopped_for_withdrawing(deployment: &Deployment) {
    let module = deployment.module();
    assert_eq!(module.phase, DeploymentPhase::Failed);
    assert_eq!(
        module.error.as_deref(),
        Some("application withdrew its readiness")
    );
    assert_eq!(module.pid, None);
}

#[test]
fn a_module_that_withdrew_and_stays_is_stopped_after_the_grace_of_a_stop() -> Result<()> {
    // `OnFailure`: a process the owner stops is not started again.
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    let pid = deployment.module().pid;
    deployment.age(PAST_DEADLINE)?;
    withdraw(&mut deployment, switch)?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    assert_eq!(deployment.module().pid, pid);
    deployment.age(STOP_GRACE)?;
    deployment.owner.observe()?;
    deployment.settle()?;
    assert_stopped_for_withdrawing(&deployment);
    assert!(deployment.owner.retries.is_empty());
    Ok(())
}

#[test]
fn a_withdrawal_before_the_start_deadline_has_the_same_grace() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    let pid = deployment.module().pid;
    withdraw(&mut deployment, switch)?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    assert_eq!(deployment.module().pid, pid);
    deployment.age(STOP_GRACE)?;
    deployment.owner.observe()?;
    deployment.settle()?;
    assert_stopped_for_withdrawing(&deployment);
    assert!(deployment.owner.retries.is_empty());
    Ok(())
}

#[test]
fn a_withdrawal_before_the_start_deadline_suspends_a_suspend_deployment() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |run| {
        run.on_failure = FailurePolicy::SuspendDeployment;
    })?;
    withdraw(&mut deployment, switch)?;
    deployment.age(STOP_GRACE)?;
    deployment.owner.observe()?;
    deployment.settle()?;
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Suspended);
    assert_stopped_for_withdrawing(&deployment);
    Ok(())
}

#[test]
fn a_mark_without_a_first_ready_leaves_the_start_deadline() -> Result<()> {
    let (mut deployment, _switch) = start(STAY_UP, |_| {})?;
    // The report is there, but the owner has never seen the module `Ready`.
    deployment.accept_report()?;
    std::fs::write(mark(&deployment), "")?;
    deployment.owner.observe()?;
    deployment.age(STOP_GRACE)?;
    deployment.owner.observe()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Starting);
    deployment.age(PAST_DEADLINE)?;
    deployment.owner.observe()?;
    assert_eq!(
        deployment.module().error.as_deref(),
        Some("application readiness timed out")
    );
    Ok(())
}

#[test]
fn an_exit_within_the_grace_before_the_deadline_is_a_crash_after_a_report() -> Result<()> {
    let (mut deployment, switch) = ready(EXIT_WHEN_TOLD, |_| {})?;
    withdraw(&mut deployment, switch)?;
    // The delay after a crash, not the longer one after a failed start.
    assert_delay(deployment.exit_with(7)?, Duration::from_millis(200));
    Ok(())
}

#[test]
fn a_task_that_ends_within_the_grace_completes() -> Result<()> {
    let (mut deployment, switch) = ready(EXIT_WHEN_TOLD, |run| run.kind = RunKind::Task)?;
    withdraw(&mut deployment, switch)?;
    assert!(deployment.exit_with(0)?.is_none(), "no restart");
    assert_eq!(deployment.module().phase, DeploymentPhase::Completed);
    assert_eq!(deployment.module().error, None);
    Ok(())
}

#[test]
fn a_withdrawal_suspends_a_suspend_deployment() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |run| {
        run.on_failure = FailurePolicy::SuspendDeployment;
    })?;
    deployment.age(PAST_DEADLINE)?;
    withdraw(&mut deployment, switch)?;
    deployment.age(STOP_GRACE)?;
    deployment.owner.observe()?;
    deployment.settle()?;
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Suspended);
    assert_stopped_for_withdrawing(&deployment);
    Ok(())
}

#[test]
fn a_module_that_exits_within_the_grace_is_judged_by_its_exit() -> Result<()> {
    let (mut deployment, switch) = ready(EXIT_WHEN_TOLD, |_| {})?;
    deployment.age(PAST_DEADLINE)?;
    withdraw(&mut deployment, switch)?;
    assert!(deployment.exit_with(0)?.is_some(), "no restart");
    assert_eq!(
        deployment.module().error.as_deref(),
        Some("process exited: exit status: 0")
    );
    Ok(())
}

#[test]
fn readiness_that_returns_forgets_the_withdrawal() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    let pid = deployment.module().pid;
    deployment.age(PAST_DEADLINE)?;
    withdraw(&mut deployment, switch)?;
    // Declaring readiness again removes the mark.
    std::fs::remove_file(mark(&deployment))?;
    switch.0.store(true, Ordering::SeqCst);
    deployment.owner.observe()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Ready);
    deployment.age(STOP_GRACE)?;
    // A later withdrawal has the whole grace again.
    withdraw(&mut deployment, switch)?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    assert_eq!(deployment.module().pid, pid);
    Ok(())
}

#[test]
fn a_mark_beside_a_ready_module_changes_nothing() -> Result<()> {
    // The owner can see the mark before the token is gone.
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    let pid = deployment.module().pid;
    deployment.age(PAST_DEADLINE)?;
    std::fs::write(mark(&deployment), "")?;
    deployment.owner.observe()?;
    deployment.age(STOP_GRACE)?;
    deployment.owner.observe()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Ready);
    // The grace counts from the loss.
    lose(&mut deployment, switch)?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    assert_eq!(deployment.module().pid, pid);
    Ok(())
}

#[test]
fn a_restarted_process_does_not_inherit_the_mark() -> Result<()> {
    let (mut deployment, switch) = ready(EXIT_WHEN_TOLD, |_| {})?;
    withdraw(&mut deployment, switch)?;
    let earlier = mark(&deployment);
    assert!(deployment.exit_with(7)?.is_some());
    deployment.retry_now()?;
    switch.0.store(true, Ordering::SeqCst);
    deployment.accept_report()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Ready);
    assert!(earlier.exists() && !mark(&deployment).exists());
    deployment.age(PAST_DEADLINE)?;
    lose(&mut deployment, switch)?;
    deployment.age(STOP_GRACE)?;
    deployment.owner.observe()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Degraded);
    Ok(())
}

/// `module` and `camera`, both `Ready`.
fn ready_pair() -> Result<(Deployment, &'static Switch, String)> {
    let switch: &'static Switch = Box::leak(Box::default());
    let mut deployment = Deployment::observed_beside(STAY_UP, switch, &[("camera", STAY_UP)])?;
    let camera = deployment.sibling("camera");
    switch.0.store(true, Ordering::SeqCst);
    deployment.accept_reports()?;
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Ready);
    Ok((deployment, switch, camera))
}

#[test]
fn every_lost_module_is_named() -> Result<()> {
    let (mut deployment, switch, camera) = ready_pair()?;
    lose(&mut deployment, switch)?;
    let name = deployment.module().namespace.clone();
    let lost = |name: &str| -> Result<String> {
        let error = deployment.owner.status.modules[name].error.as_ref();
        Ok(format!("{name}: {}", error.context("no reason")?))
    };
    // In the order of their names.
    let (first, second) = (lost(&camera)?, lost(&name)?);
    assert_eq!(
        deployment.owner.status.error,
        Some(format!("{first}; {second}"))
    );
    assert_eq!(
        format!("{:#}", deployment.owner.wait_timeout_error()),
        format!("deployment wait timed out; degraded modules:\n  {first}\n  {second}")
    );
    deployment.owner.stop_all()
}

#[test]
fn failed_and_lost_modules_are_listed_apart() -> Result<()> {
    let (mut deployment, switch, camera) = ready_pair()?;
    let generation = deployment.owner.status.modules[&camera].generation;
    let directory = deployment.owner.launcher.directory(generation);
    std::fs::write(directory.join("report.json"), "{}")?;
    lose(&mut deployment, switch)?;
    let failed = &deployment.owner.status.modules[&camera];
    let module = deployment.module();
    assert_eq!(
        format!("{:#}", deployment.owner.wait_timeout_error()),
        format!(
            "deployment wait timed out; failed modules:\n  {camera}: {}\n\
             degraded modules:\n  {}: {}",
            failed.error.as_ref().context("no reason")?,
            module.namespace,
            module.error.as_ref().context("no reason")?
        )
    );
    deployment.owner.stop_all()
}

#[test]
fn a_stopped_module_no_longer_says_it_lost_readiness() -> Result<()> {
    let (mut deployment, switch) = ready(STAY_UP, |_| {})?;
    lose(&mut deployment, switch)?;
    deployment.owner.stop_all()?;
    assert_eq!(deployment.module().phase, DeploymentPhase::Stopped);
    assert_eq!(deployment.module().error, None);
    assert_eq!(deployment.owner.status.error, None);
    Ok(())
}

#[test]
fn a_lost_module_is_not_given_as_the_reason_another_one_is_stopping() -> Result<()> {
    let switch: &'static Switch = Box::leak(Box::default());
    let mut deployment = Deployment::observed_beside(STAY_UP, switch, &[("camera", STAY_UP)])?;
    let camera = deployment.sibling("camera");
    let node = deployment.owner.desired.nodes.iter_mut();
    let node = node.into_iter().find(|node| node.namespace == camera);
    node.context("no camera")?.run.on_failure = FailurePolicy::SuspendDeployment;
    // Only `module` reports; `camera` runs into its deadline.
    switch.0.store(true, Ordering::SeqCst);
    deployment.accept_report()?;
    lose(&mut deployment, switch)?;
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let mut client = std::net::TcpStream::connect(listener.local_addr()?)?;
    client.set_read_timeout(Some(IO_TIMEOUT))?;
    deployment.owner.waiters.push(Waiter {
        stream: listener.accept()?.0,
        action: Action::WaitReady { timeout_ms: 60_000 },
        deadline: Some(Instant::now() + Duration::from_secs(60)),
    });
    deployment.age_of(&camera, PAST_DEADLINE)?;
    deployment.owner.observe()?;
    // Only a part is being stopped: the wait goes on.
    assert_eq!(deployment.owner.waiters.len(), 1);
    deployment.settle()?;
    // Told once nothing runs any more, with what suspended the deployment.
    deployment.owner.publish()?;
    let mut reply = String::new();
    std::io::Read::read_to_string(&mut client, &mut reply)?;
    let reason = format!("deployment Suspended: {camera}: application readiness report timed out");
    assert!(reply.contains(&reason), "{reply}");
    deployment.owner.stop_all()
}
