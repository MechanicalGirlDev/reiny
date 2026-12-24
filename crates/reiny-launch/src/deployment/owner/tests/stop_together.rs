//! Modules that have to be stopped in one pass of the owner are stopped together.

use std::path::PathBuf;
use std::sync::Mutex;

use super::failed_starts::{Deployment, EXIT_WHEN_TOLD, STAY_UP};
use super::*;
use crate::FailurePolicy;

const WITHDREW: &str = "application withdrew its readiness";

/// Readiness the test takes away module by module, and when each was asked to stop.
#[derive(Default)]
struct Recorded {
    unready: Mutex<BTreeSet<String>>,
    asked: Mutex<Vec<Instant>>,
    /// The module whose readiness cannot be read.
    unreadable: Mutex<Option<String>>,
}

impl ModuleObserver for Recorded {
    fn ready(&self, namespace: &str) -> Result<bool> {
        let unreadable = self.unreadable.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        ensure!(unreadable.as_deref() != Some(namespace), "no answer");
        let unready = self.unready.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(!unready.contains(namespace))
    }

    /// Asks nothing of the process, so every stop takes its whole grace.
    fn request_stop(&self, _namespace: &str) -> Result<()> {
        let mut asked = self.asked.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        asked.push(Instant::now());
        Ok(())
    }
}

/// Four modules, `b`, `c`, `d` and `module`, that only end when they are killed.
fn four(last: &str) -> Result<(Deployment, &'static Recorded)> {
    let observer: &'static Recorded = Box::leak(Box::default());
    let others = [("b", STAY_UP), ("c", STAY_UP), ("d", last)];
    let deployment = Deployment::observed_beside(STAY_UP, observer, &others)?;
    Ok((deployment, observer))
}

fn names(deployment: &Deployment) -> [String; 4] {
    ["b", "c", "d", "module"].map(|name| deployment.sibling(name))
}

fn report(deployment: &Deployment, name: &str) -> PathBuf {
    let generation = deployment.owner.status.modules[name].generation;
    deployment
        .owner
        .launcher
        .directory(generation)
        .join("report.json")
}

fn suspend_on(deployment: &mut Deployment, name: &str) -> Result<()> {
    deployment
        .owner
        .desired
        .nodes
        .iter_mut()
        .find(|node| node.namespace == name)
        .context("no such module")?
        .run
        .on_failure = FailurePolicy::SuspendDeployment;
    Ok(())
}

/// Bring all four to `Ready`, then let `faulty` withdraw and let their grace pass.
fn withdraw(deployment: &mut Deployment, observer: &Recorded, faulty: &[String]) -> Result<()> {
    deployment.accept_reports()?;
    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Ready);
    for name in faulty {
        let mut mark = report(deployment, name).into_os_string();
        mark.push(".withdrawn");
        std::fs::write(mark, "")?;
        observer
            .unready
            .lock()
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .insert(name.clone());
    }
    deployment.owner.observe()?;
    for name in faulty {
        deployment.age_of(name, STOP_GRACE)?;
    }
    Ok(())
}

fn assert_failed(deployment: &Deployment, name: &str, error: &str) {
    let module = &deployment.owner.status.modules[name];
    assert_eq!(module.phase, DeploymentPhase::Failed, "{name}");
    assert_eq!(module.error.as_deref(), Some(error), "{name}");
    assert!(module.pid.is_none(), "{name}");
}

/// All `count` were asked before the first of them had taken its grace.
fn assert_asked_together(observer: &Recorded, count: usize) -> Result<()> {
    let asked = observer.asked.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
    assert_eq!(asked.len(), count);
    let first = asked.iter().min().context("none asked")?;
    let last = asked.iter().max().context("none asked")?;
    let apart = last.duration_since(*first);
    assert!(apart < STOP_GRACE / 2, "asked {apart:?} apart");
    Ok(())
}

#[test]
fn modules_that_withdrew_are_stopped_together() -> Result<()> {
    let (mut deployment, observer) = four(STAY_UP)?;
    let faulty = names(&deployment);
    withdraw(&mut deployment, observer, &faulty)?;
    deployment.owner.observe()?;
    for name in &faulty {
        assert_failed(&deployment, name, WITHDREW);
    }
    assert_asked_together(observer, 4)
}

#[test]
fn modules_past_the_start_deadline_are_stopped_together() -> Result<()> {
    let (mut deployment, observer) = four(STAY_UP)?;
    let [b, c, d, module] = names(&deployment);
    for name in [&b, &c, &d, &module] {
        observer
            .unready
            .lock()
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .insert(name.clone());
        deployment.age_of(name, Duration::from_secs(31))?;
    }
    // One for each way to be stopped for it: not ready, no report, a wrong one.
    for name in [&b, &module] {
        let node = deployment
            .owner
            .desired
            .nodes
            .iter()
            .find(|node| &node.namespace == name)
            .context("no such module")?;
        let accepted = ModuleReport {
            version: reiny_core::bindings::MODULE_REPORT_VERSION,
            fingerprint_version: reiny_core::SCHEMA_FINGERPRINT_VERSION,
            namespace: node.bindings.namespace.clone(),
            endpoint_namespace: node.bindings.endpoint_namespace.clone(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
        };
        atomic_json(&report(&deployment, name), &accepted)?;
    }
    std::fs::write(report(&deployment, &d), "{")?;

    deployment.owner.observe()?;

    assert_failed(&deployment, &b, "application readiness timed out");
    assert_failed(&deployment, &module, "application readiness timed out");
    assert_failed(&deployment, &c, "application readiness report timed out");
    let wrong = &deployment.owner.status.modules[&d];
    assert_eq!(wrong.phase, DeploymentPhase::Failed);
    assert_asked_together(observer, 4)
}

#[test]
fn a_suspension_stops_the_healthy_module_in_the_same_grace() -> Result<()> {
    let (mut deployment, observer) = four(STAY_UP)?;
    let [b, c, d, module] = names(&deployment);
    suspend_on(&mut deployment, &c)?;
    suspend_on(&mut deployment, &module)?;
    withdraw(
        &mut deployment,
        observer,
        &[b.clone(), c.clone(), module.clone()],
    )?;

    deployment.owner.observe()?;

    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Suspended);
    // The first by name of those that suspend it.
    let why = format!("{c}: {WITHDREW}");
    assert_eq!(deployment.owner.status.error.as_deref(), Some(why.as_str()));
    for name in [&b, &c, &module] {
        assert_failed(&deployment, name, WITHDREW);
    }
    let healthy = &deployment.owner.status.modules[&d];
    assert_eq!(healthy.phase, DeploymentPhase::Stopped);
    assert_eq!(healthy.error, None);
    assert_asked_together(observer, 4)
}

#[test]
fn an_exit_that_suspends_leaves_the_others_their_reason() -> Result<()> {
    // `d` ends by itself, after `b` in the order of the pass.
    let (mut deployment, observer) = four(EXIT_WHEN_TOLD)?;
    let [b, _, d, _] = names(&deployment);
    suspend_on(&mut deployment, &d)?;
    withdraw(&mut deployment, observer, std::slice::from_ref(&b))?;
    let told = deployment.tell_to_exit(7)?;
    while told.exists() {
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(300));

    deployment.owner.observe()?;

    assert_eq!(deployment.owner.status.phase, DeploymentPhase::Suspended);
    let why = format!("{d}: process exited: exit status: 7");
    assert_eq!(deployment.owner.status.error.as_deref(), Some(why.as_str()));
    assert_failed(&deployment, &b, WITHDREW);
    Ok(())
}

#[test]
fn a_pass_that_fails_still_stops_what_it_has_found() -> Result<()> {
    let (mut deployment, observer) = four(STAY_UP)?;
    // `b` is found before the pass comes to `c`.
    let [b, c, _, _] = names(&deployment);
    withdraw(&mut deployment, observer, std::slice::from_ref(&b))?;
    *observer
        .unreadable
        .lock()
        .map_err(|e| anyhow::anyhow!("{e}"))? = Some(c);

    assert!(deployment.owner.observe().is_err());

    assert_failed(&deployment, &b, WITHDREW);
    // The owner of an `apply` that failed like this goes on, and has to observe.
    assert_ne!(deployment.owner.status.phase, DeploymentPhase::Stopping);
    Ok(())
}

#[test]
fn a_pass_and_its_stop_that_both_fail_are_both_reported() -> Result<()> {
    let (mut deployment, observer) = four(STAY_UP)?;
    let [b, c, _, _] = names(&deployment);
    withdraw(&mut deployment, observer, std::slice::from_ref(&b))?;
    *observer
        .unreadable
        .lock()
        .map_err(|e| anyhow::anyhow!("{e}"))? = Some(c);
    // The stopping state cannot be saved over a directory.
    let state = deployment.owner.cache.join("state.json");
    std::fs::remove_file(&state)?;
    std::fs::create_dir(&state)?;

    let failed = deployment
        .owner
        .observe()
        .err()
        .context("the pass went well")?;

    let error = format!("{failed:#}");
    assert!(error.contains("no answer"), "{error}");
    assert!(error.contains("persisting stopping state"), "{error}");
    Ok(())
}
