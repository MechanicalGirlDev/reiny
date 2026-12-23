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
    let observer = Arc::clone(&harness.observer);
    let stop = Arc::clone(&harness.stop);
    let (answer, answered) = mpsc::sync_channel(1);
    let served = prepared.clone();
    harness.owner = Some(std::thread::spawn(move || {
        let root = served.root.clone();
        serve(served, observer.as_ref(), &stop, &|| {
            // The request behind the note is answered once the owner runs.
            let notice = reiny_launch::StopNotice::watch(&root);
            let root = root.clone();
            answer.send(std::thread::spawn(move || reiny_launch::stop(&root)))?;
            let deadline = Instant::now() + DEADLINE;
            while !notice.arrived() {
                anyhow::ensure!(Instant::now() < deadline, "no stop note");
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        })
    }));

    let stopped = answered
        .recv_timeout(DEADLINE)
        .context("stop request")?
        .join()
        .map_err(|_| anyhow::anyhow!("stop panicked"))??;

    assert_eq!(stopped.phase, DeploymentPhase::Stopped);
    assert_eq!(spawned(&prepared)?, 0);
    harness.join_owner()
}

/// Ignores the stop request, so that ending it takes the whole grace period.
fn stubborn(harness: &mut Harness) -> Result<(PreparedDeployment, DeploymentClient, String)> {
    let mut prepared = harness.prepared(1)?;
    prepared.nodes[0].run.args[3] = "ignore-stop".into();
    let namespace = prepared.nodes[0].namespace.clone();
    let client = harness.start(prepared.clone())?;
    client.wait_ready(DEADLINE)?;
    Ok((prepared, client, namespace))
}

#[test]
fn a_stop_that_another_stop_overtook_succeeds() -> Result<()> {
    let mut harness = Harness::new()?;
    let (_, client, namespace) = stubborn(&mut harness)?;
    let first = client.clone();
    let first = std::thread::spawn(move || first.stop());
    stop_was_requested(&harness.observer, &namespace)?;

    // The owner is ending the module: it exits without ever reading this request.
    let second = client.stop()?;

    let first = first
        .join()
        .map_err(|_| anyhow::anyhow!("stop panicked"))??;
    assert_eq!(first.phase, DeploymentPhase::Stopped);
    assert_eq!(second.phase, DeploymentPhase::Stopped);
    harness.join_owner()
}

/// A foreground apply ends its owner as soon as it sees `Stopped`, so a stop that the
/// owner has yet to answer must not be overtaken by that news.
#[test]
fn an_interrupted_replacement_shows_stopped_only_after_the_stop() -> Result<()> {
    let mut harness = Harness::new()?;
    let (prepared, client, namespace) = stubborn(&mut harness)?;
    let mut changed = prepared;
    changed.nodes[0].fingerprint = "changed".into();
    let terminal = client.watch_terminal()?;
    let applier = client.clone();
    let apply = std::thread::spawn(move || applier.apply(&changed));
    stop_was_requested(&harness.observer, &namespace)?;
    let stopper = client.clone();
    let stop = std::thread::spawn(move || stopper.stop());

    let seen = terminal.wait()?;

    assert!(
        !seen.owner_alive,
        "Stopped was shown before the stop was handled"
    );
    stop.join()
        .map_err(|_| anyhow::anyhow!("stop panicked"))??;
    assert!(
        apply
            .join()
            .map_err(|_| anyhow::anyhow!("apply panicked"))?
            .is_err()
    );
    harness.join_owner()
}

/// A note with no request behind it, from a CLI that died in between, still ends in
/// `Stopped`.
#[test]
fn a_note_without_a_request_still_ends_stopped() -> Result<()> {
    let mut harness = Harness::new()?;
    let (prepared, client, namespace) = stubborn(&mut harness)?;
    let note = prepared.root.join(".reiny/stop-request");
    let mut changed = prepared;
    changed.nodes[0].fingerprint = "changed".into();
    let applier = client.clone();
    let apply = std::thread::spawn(move || applier.apply(&changed));
    stop_was_requested(&harness.observer, &namespace)?;
    std::fs::write(note, "stop")?;

    wait_phase(&client, DeploymentPhase::Stopped)?;

    assert!(
        apply
            .join()
            .map_err(|_| anyhow::anyhow!("apply panicked"))?
            .is_err()
    );
    client.stop()?;
    harness.join_owner()
}
