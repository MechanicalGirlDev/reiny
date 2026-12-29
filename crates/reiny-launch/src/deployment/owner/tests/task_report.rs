//! A task may write its report and exit between two polls of the owner.

use super::failed_starts::one_module;
use super::*;
use crate::RunKind;

/// Let a task run to its end before the owner looks at it even once. `script` is
/// built from the report the task's bindings ask for.
fn observe_finished_task(
    script: impl FnOnce(ModuleReport) -> Result<String>,
) -> Result<ModuleStatus> {
    let root = tempfile::tempdir()?;
    let mut prepared = one_module(root.path(), "", |run| run.kind = RunKind::Task)?;
    let name = prepared.nodes[0].namespace.clone();
    let report = ModuleReport {
        version: reiny_core::bindings::MODULE_REPORT_VERSION,
        engine: Some("zenoh".into()),
        fingerprint_version: reiny_core::SCHEMA_FINGERPRINT_VERSION,
        namespace: name.clone(),
        endpoint_namespace: name.clone(),
        inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
    };
    prepared.nodes[0].run.args = vec!["-c".into(), script(report)?];
    let mut owner = Owner::new(prepared, &NoProcesses, BTreeMap::new())?;
    owner.reconcile()?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while owner
        .children
        .get_mut(&name)
        .context("missing task process")?
        .poll_leader()?
        .is_none()
    {
        ensure!(Instant::now() < deadline, "the task did not exit");
        std::thread::sleep(Duration::from_millis(5));
    }
    owner.observe()?;
    Ok(owner.status.modules[&name].clone())
}

fn write_report(report: &ModuleReport) -> Result<String> {
    Ok(format!(
        "printf %s '{}' > \"$REINY_MODULE_REPORT\"",
        serde_json::to_string(report)?
    ))
}

#[test]
fn the_report_of_a_task_that_already_ended_is_accepted() -> Result<()> {
    let module = observe_finished_task(|report| write_report(&report))?;
    assert_eq!(module.phase, DeploymentPhase::Completed);
    assert!(module.report.is_some(), "the report was not read");
    Ok(())
}

#[test]
fn an_invalid_report_fails_a_task_that_already_ended() -> Result<()> {
    let module = observe_finished_task(|mut report| {
        report.namespace = "another/module".into();
        write_report(&report)
    })?;
    assert_eq!(module.phase, DeploymentPhase::Failed);
    let error = module.error.context("no error")?;
    assert!(error.contains("invalid readiness report"), "{error}");
    Ok(())
}

#[test]
fn a_task_that_ends_without_a_report_still_completes() -> Result<()> {
    let module = observe_finished_task(|_| Ok("true".into()))?;
    assert_eq!(module.phase, DeploymentPhase::Completed);
    assert_eq!(module.report, None);
    Ok(())
}

#[test]
fn an_unreadable_report_path_fails_the_task_and_not_the_owner() -> Result<()> {
    let module = observe_finished_task(|_| Ok("mkdir \"$REINY_MODULE_REPORT\"".into()))?;
    assert_eq!(module.phase, DeploymentPhase::Failed);
    let error = module.error.context("no error")?;
    assert!(error.contains("readiness report"), "{error}");
    Ok(())
}
