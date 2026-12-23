//! Waiting clients that went away must not use up the owner's connections.

use super::*;

fn ready_owner(harness: &mut Harness) -> Result<DeploymentClient> {
    let prepared = harness.prepared(1)?;
    let client = harness.start(prepared)?;
    client.wait_ready(DEADLINE)?;
    Ok(client)
}

#[test]
fn dropped_subscriptions_do_not_lock_the_owner() -> Result<()> {
    let mut harness = Harness::new()?;
    let client = ready_owner(&mut harness)?;
    for _ in 0..64 {
        drop(client.watch_stopped()?);
    }
    client.status()?;
    Ok(())
}

#[test]
fn live_subscriptions_survive_the_removal_of_dropped_ones() -> Result<()> {
    let mut harness = Harness::new()?;
    let client = ready_owner(&mut harness)?;
    let held = (0..10)
        .map(|_| client.watch_stopped())
        .collect::<Result<Vec<_>>>()?;
    for _ in 0..100 {
        drop(client.watch_terminal()?);
    }
    client.stop()?;
    for subscription in held {
        assert_eq!(subscription.wait()?.phase, DeploymentPhase::Stopped);
    }
    Ok(())
}
