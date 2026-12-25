//! A stop must not take the driver from a faulty controller that is coming to rest.

use std::io::Read;
use std::process::Child;

use super::{
    BIN, Command, Context, Deployment, DeploymentPhase, Duration, Instant, ModuleContext, PATIENCE,
    Path, PathBuf, Result, Sample, alive, ensure, hand_over,
};

/// How long the controller goes on once the record says `Stopping`: a driver that is asked
/// with the stop shows within it.
const WATCH: Duration = Duration::from_millis(500);
/// The longest parking, inside the grace of a stop. A machine that stands still for a second
/// leaves the controller room to finish: it needs `WATCH` after the stop has arrived.
const LIMIT: Duration = Duration::from_millis(1700);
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
    hand_over(&root.join("parked"), park(&root).await)?;
    Ok(())
}

/// Park until the driver has been asked, or the record has said `Stopping` for `WATCH`.
async fn park(root: &Path) -> String {
    let asked = root.join("drives.asked");
    let began = Instant::now();
    let mut stopping = None;
    loop {
        let parked = began.elapsed().as_millis();
        if asked.exists() {
            return format!("driver first: it was asked {parked} ms into the parking");
        }
        let record = reiny_launch::last_status(root).ok().flatten();
        if record.is_some_and(|status| status.phase == DeploymentPhase::Stopping) {
            stopping.get_or_insert_with(Instant::now);
        }
        if stopping.is_some_and(|since: Instant| since.elapsed() >= WATCH) {
            return format!("{WITH}: parked {parked} ms");
        }
        if began.elapsed() >= LIMIT {
            let seen = if stopping.is_some() { "late" } else { "not" };
            return format!("no verdict: the stop was {seen} on record after {parked} ms");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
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
    let began = Instant::now();
    while !done() {
        let waited = began.elapsed();
        ensure!(
            waited < PATIENCE,
            "gave up waiting for {what} after {waited:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

/// What the controller found at the end of its parking; `since` is when it was stopped.
fn parked(root: &Path, since: Instant) -> Result<String> {
    let pid = std::fs::read_to_string(root.join("parks.pid"))?.parse()?;
    wait_until("the end of the parking", || {
        root.join("parked").exists() || !alive(pid).unwrap_or(true)
    })?;
    std::fs::read_to_string(root.join("parked")).with_context(|| {
        let after = since.elapsed();
        format!("did not finish parking: the controller was ended, {after:?} after the stop")
    })
}

#[track_caller]
fn assert_with_its_driver(found: &str) {
    assert!(found.starts_with(WITH), "{found}");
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
    let sent = Instant::now();
    match how {
        How::Stop => stop = Some(Command::new(BIN).arg("stop").arg(&root).spawn()?),
        How::Terminate => send("-TERM", &owner.to_string())?,
        // As a terminal does: to the foreground `apply` and whatever is in its group.
        How::CtrlC => send("-INT", &format!("-{}", apply.id()))?,
    }

    assert_with_its_driver(&parked(&root, sent)?);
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
    let began = Instant::now();
    let (deployment, apply) =
        Deployment::launch(&["parks", "drives", "late"], "report", true, |root| {
            std::fs::write(root.join("fail"), "")?;
            Ok(None)
        })?;
    let applied = apply.wait_with_output()?;

    ensure!(!applied.status.success(), "the apply succeeded");
    assert_with_its_driver(&parked(deployment.root.path(), began)?);
    Ok(())
}
