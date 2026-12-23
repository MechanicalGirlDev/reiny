//! Readiness that is lost after a process has been `Ready` once.

use std::sync::atomic::{AtomicBool, Ordering};

use super::failed_starts::{Deployment, EXIT_WHEN_TOLD, STAY_UP};
use super::*;
use crate::{FailurePolicy, RunSpec};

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
    let generation = deployment.module().generation;
    let directory = deployment.owner.launcher.directory(generation);
    std::fs::write(directory.join("report.json"), "{}")?;
    deployment.owner.observe()?;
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
