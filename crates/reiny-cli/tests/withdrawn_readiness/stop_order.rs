//! A stop must not take the driver from a faulty controller that is coming to rest.

use std::io::Read;
use std::process::Child;

use super::{
    BIN, Command, Context, Deployment, DeploymentPhase, Duration, Instant, ModuleContext, PATIENCE,
    Path, PathBuf, Result, Sample, alive, ensure,
};

/// What the controller needs after it is asked, well inside the grace of a stop.
const PARKING: Duration = Duration::from_millis(1500);
const WITH: &str = "with its driver";

/// A controller that fails, and then comes to rest through its driver. It writes down whether
/// the driver was still there at the end.
pub(super) async fn controller(cloudy: ModuleContext, root: PathBuf) -> reiny::Result<()> {
    let output = cloudy.output::<Sample>("value")?;
    cloudy.ready()?;
    while !(root.join("fail").exists() && root.join("drives.ready").exists()) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if root.join("reports").exists() {
        // It reports the fault itself, which asks it to shut down as well.
        drop(output);
    } else {
        let report = std::env::var_os("REINY_MODULE_REPORT").expect("report");
        std::fs::write(report, "garbage")?;
    }
    cloudy.shutdown().await;
    std::fs::write(root.join("parking"), "")?;
    let asked = root.join("drives.asked");
    let until = tokio::time::Instant::now() + PARKING;
    while tokio::time::Instant::now() < until && !asked.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let outcome = if asked.exists() { "without" } else { WITH };
    std::fs::write(root.join("parked"), outcome)?;
    Ok(())
}

pub(super) async fn driver(cloudy: ModuleContext, root: PathBuf) -> reiny::Result<()> {
    let _output = cloudy.output::<Sample>("value")?;
    cloudy.ready()?;
    std::fs::write(root.join("drives.ready"), "")?;
    cloudy.shutdown().await;
    std::fs::write(root.join("drives.asked"), "")?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum How {
    Stop,
    Terminate,
    CtrlC,
}

fn send(signal: &str, target: &str) -> Result<()> {
    let status = Command::new("kill").args([signal, "--", target]).status()?;
    ensure!(status.success(), "kill {signal} {target}: {status}");
    Ok(())
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) -> Result<()> {
    let deadline = Instant::now() + PATIENCE;
    while !done() {
        ensure!(Instant::now() < deadline, "gave up waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

fn parked(root: &Path) -> Result<String> {
    std::fs::read_to_string(root.join("parked")).context("the controller did not finish parking")
}

fn stderr(apply: &mut Child) -> Result<String> {
    let mut said = String::new();
    if let Some(mut pipe) = apply.stderr.take() {
        pipe.read_to_string(&mut said)?;
    }
    Ok(said)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The owner finds it and stops the controller at once.
    BadReport,
    /// The controller drops its port; the owner stops it only after a grace.
    Reported,
}

/// The stop comes while the controller is parking.
fn stop_while_parking(how: How, on_failure: &str, fault: Fault) -> Result<()> {
    let detach = how != How::CtrlC;
    let (deployment, mut apply) =
        Deployment::launch(&["parks", "drives"], on_failure, detach, |_| Ok(None))?;
    let root = deployment.root.path().to_path_buf();
    if detach {
        ensure!(apply.wait()?.success(), "apply: {}", stderr(&mut apply)?);
    } else {
        deployment.wait_for(|status| status.phase == DeploymentPhase::Ready)?;
    }
    let owner = deployment.status()?.owner_pid;

    if fault == Fault::Reported {
        std::fs::write(root.join("reports"), "")?;
    }
    deployment.fail()?;
    wait_until("the parking", || root.join("parking").exists())?;
    if fault == Fault::Reported {
        // The owner has seen it, and has not stopped the controller yet.
        deployment.wait_for(|status| {
            status
                .modules
                .values()
                .any(|module| module.phase == DeploymentPhase::Degraded)
        })?;
    }
    let mut stop = None;
    match how {
        How::Stop => stop = Some(Command::new(BIN).arg("stop").arg(&root).spawn()?),
        How::Terminate => send("-TERM", &owner.to_string())?,
        // As a terminal does: to the foreground `apply` and whatever is in its group.
        How::CtrlC => send("-INT", &format!("-{}", apply.id()))?,
    }

    // The record says at once that the deployment is stopping.
    let mut shown = false;
    wait_until("the end of the parking", || {
        shown |= reiny_launch::last_status(&root)
            .ok()
            .flatten()
            .is_some_and(|status| status.phase == DeploymentPhase::Stopping);
        root.join("parked").exists()
    })?;
    assert_eq!(parked(&root)?, WITH);
    assert!(
        shown,
        "the record did not show the stop while it was under way"
    );
    if let Some(mut stop) = stop {
        ensure!(stop.wait()?.success(), "stop failed");
    }
    if !detach {
        apply.wait()?;
    }
    wait_until("the end of the owner", || {
        !alive(owner).unwrap_or(true) && root.join("drives.asked").exists()
    })?;
    // It failed, although it came to rest and returned successfully.
    let last = reiny_launch::last_status(&root)?.context("no record")?;
    let controller = last
        .modules
        .iter()
        .find(|(name, _)| name.ends_with("/parks"));
    let controller = controller.context("no controller on record")?.1;
    assert_eq!(controller.phase, DeploymentPhase::Failed);
    Ok(())
}

#[test]
fn a_stop_leaves_a_parking_controller_its_driver() -> Result<()> {
    stop_while_parking(How::Stop, "report", Fault::BadReport)
}

#[test]
fn a_termination_signal_leaves_a_parking_controller_its_driver() -> Result<()> {
    stop_while_parking(How::Terminate, "suspend_deployment", Fault::BadReport)
}

#[test]
fn an_interrupt_leaves_a_parking_controller_its_driver() -> Result<()> {
    stop_while_parking(How::CtrlC, "report", Fault::BadReport)
}

#[test]
fn a_stop_leaves_a_controller_that_reported_its_fault_its_driver() -> Result<()> {
    stop_while_parking(How::Stop, "report", Fault::Reported)
}

#[test]
fn a_termination_signal_leaves_a_controller_that_reported_its_fault_its_driver() -> Result<()> {
    stop_while_parking(How::Terminate, "suspend_deployment", Fault::Reported)
}

#[test]
fn an_interrupt_leaves_a_controller_that_reported_its_fault_its_driver() -> Result<()> {
    stop_while_parking(How::CtrlC, "report", Fault::Reported)
}

/// The `apply` that fails stops the deployment itself.
#[test]
fn a_failed_first_apply_leaves_a_parking_controller_its_driver() -> Result<()> {
    let (deployment, apply) =
        Deployment::launch(&["parks", "drives", "late"], "report", true, |root| {
            std::fs::write(root.join("fail"), "")?;
            Ok(None)
        })?;
    let applied = apply.wait_with_output()?;

    ensure!(!applied.status.success(), "the apply succeeded");
    assert_eq!(parked(deployment.root.path())?, WITH);
    Ok(())
}
