//! A stop that arrives while an `apply` replaces processes.

use super::*;

/// Every process the owner has spawned has a directory of its own.
fn spawned(prepared: &PreparedDeployment) -> Result<usize> {
    let directory = prepared.root.join(".reiny/generations");
    if !directory.exists() {
        return Ok(0);
    }
    let mut count = 0;
    for owner in std::fs::read_dir(directory)? {
        count += std::fs::read_dir(owner?.path())?.count();
    }
    Ok(count)
}

fn stop_was_requested(observer: &Observer, namespace: &str) -> Result<()> {
    let deadline = Instant::now() + DEADLINE;
    while !observer
        .state
        .lock()
        .map_err(|error| anyhow::anyhow!("{error}"))?
        .stop_requests
        .contains(namespace)
    {
        anyhow::ensure!(
            Instant::now() < deadline,
            "the module was not asked to stop"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

#[test]
fn a_stop_during_a_replacement_starts_nothing() -> Result<()> {
    let mut harness = Harness::new()?;
    let mut prepared = harness.prepared(1)?;
    // It ignores the stop request, so that replacing it takes the whole grace period.
    prepared.nodes[0].run.args[3] = "ignore-stop".into();
    let namespace = prepared.nodes[0].namespace.clone();
    let client = harness.start(prepared.clone())?;
    client.wait_ready(DEADLINE)?;
    let mut changed = prepared.clone();
    changed.nodes[0].fingerprint = "changed".into();

    let applier = client.clone();
    let apply = std::thread::spawn(move || applier.apply(&changed));
    stop_was_requested(&harness.observer, &namespace)?;
    let stopped = client.stop()?;

    let outcome = apply
        .join()
        .map_err(|_| anyhow::anyhow!("apply panicked"))?;
    let error = format!("{:#}", outcome.err().context("apply succeeded")?);
    assert!(error.contains("was stopped"), "{error}");
    assert_eq!(stopped.phase, DeploymentPhase::Stopped);
    assert_eq!(
        spawned(&prepared)?,
        1,
        "a process was started after the stop"
    );
    harness.join_owner()
}

#[test]
fn a_stop_noted_before_the_first_start_starts_nothing() -> Result<()> {
    let mut harness = Harness::new()?;
    let prepared = harness.prepared(1)?;
    let root = prepared.root.clone();
    let observer = Arc::clone(&harness.observer);
    let stop = Arc::clone(&harness.stop);
    let (send, receive) = mpsc::sync_channel(1);
    let served = prepared.clone();
    harness.owner = Some(std::thread::spawn(move || {
        let root = served.root.clone();
        serve(served, observer.as_ref(), &stop, &|| {
            reiny_launch::StopRequests::record(&root)?;
            send.send(()).context("bootstrap receiver disappeared")
        })
    }));
    receive.recv_timeout(DEADLINE).context("owner bootstrap")?;
    let client = DeploymentClient::find(&root)?.context("owner not found")?;

    wait_phase(&client, DeploymentPhase::Stopped)?;

    assert_eq!(spawned(&prepared)?, 0);
    client.stop()?;
    harness.join_owner()
}
