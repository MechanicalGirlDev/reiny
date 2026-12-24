//! What the owner does while it verifies the plan of an `apply`.

use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use reiny_launch::DeploymentPhase;

use super::{EventKind, Fault, support};

/// A suspending failure is enforced at once, and the `apply` then starts nothing.
pub(super) fn a_failure_is_handled_meanwhile() -> Result<()> {
    let mut harness = support::Harness::start(Fault::Healthy, true)?;
    harness.client.wait_ready(support::DEADLINE)?;
    harness.event("failing", EventKind::Run)?;
    let apply = harness.apply_slowly()?;

    let asked = Instant::now();
    harness.client.status()?;
    ensure!(
        asked.elapsed() < Duration::from_secs(2),
        "status waited {:?} for the verification",
        asked.elapsed()
    );
    harness.send("failing", "exit\n")?;
    harness.phase(DeploymentPhase::Suspended)?;
    let error = apply
        .join()
        .map_err(|_| anyhow::anyhow!("apply panicked"))?
        .err()
        .context("apply succeeded")?;
    let error = format!("{error:#}");
    ensure!(error.contains("was suspended"), "{error}");
    let status = harness.stop()?;
    ensure!(
        status
            .component_hosts
            .values()
            .all(|host| host.pid.is_none())
    );
    ensure!(harness.connections() == 2, "a host was started again");
    println!("a suspending failure during a verification is enforced: passed");
    Ok(())
}

/// A stop does not wait for the verification, and no host starts after it.
pub(super) fn a_stop_cancels_it() -> Result<()> {
    let mut harness = support::Harness::start(Fault::Healthy, false)?;
    harness.client.wait_ready(support::DEADLINE)?;
    harness.event("failing", EventKind::Run)?;
    let apply = harness.apply_slowly()?;

    let asked = Instant::now();
    let status = harness.stop()?;
    ensure!(
        asked.elapsed() < Duration::from_secs(10),
        "stop waited {:?} for the verification",
        asked.elapsed()
    );
    ensure!(status.phase == DeploymentPhase::Stopped);
    let error = apply
        .join()
        .map_err(|_| anyhow::anyhow!("apply panicked"))?
        .err()
        .context("apply succeeded")?;
    let error = format!("{error:#}");
    ensure!(error.contains("was stopped"), "{error}");
    ensure!(harness.connections() == 2, "a host was started again");
    println!("a stop cancels a verification: passed");
    Ok(())
}
