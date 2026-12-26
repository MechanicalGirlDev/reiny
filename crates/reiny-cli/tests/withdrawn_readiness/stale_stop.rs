//! A stop request names a module, so one that was slow on its way can reach the process that has
//! replaced the one it was sent for. The owner's time of start and of request tell them apart.

use super::*;

/// The owner and the time of `<owner>:<nanoseconds>`.
fn parsed(value: &[u8]) -> Result<(String, u64)> {
    let value = std::str::from_utf8(value)?;
    let (owner, time) = value.rsplit_once(':').context("no time")?;
    Ok((owner.to_owned(), time.parse()?))
}

/// What the owner has told the process `pid` about its start.
fn spawned(pid: u32) -> Result<(String, u64)> {
    let environment = std::fs::read(format!("/proc/{pid}/environ"))?;
    let value = environment
        .split(|byte| *byte == 0)
        .find_map(|it| it.strip_prefix(b"REINY_SPAWNED="))
        .context("no REINY_SPAWNED")?;
    parsed(value)
}

/// Ask the module of the deployment to stop, as a request that carries `stamp`.
fn request(deployment: &Deployment, stamp: String) -> Result<()> {
    let reply = deployment
        .router
        .get(format!(
            "reiny/v3/{}/{}/healthy/@stop",
            deployment.status()?.domain,
            deployment.name
        ))
        .payload(stamp)
        .timeout(Duration::from_secs(10))
        .wait()
        .map_err(anyhow::Error::msg)?
        .recv()
        .map_err(anyhow::Error::msg)
        .context("no answer")?;
    ensure!(reply.result().is_ok(), "refused");
    Ok(())
}

#[test]
fn a_stop_sent_before_the_process_started_is_not_obeyed() -> Result<()> {
    let deployment = Deployment::start(&["healthy"], "report")?;
    let cleaned = deployment.root.path().join("healthy.cleaned");
    let (owner, started) = spawned(deployment.pid("healthy")?)?;
    assert_eq!(owner, deployment.status()?.owner_generation);

    request(&deployment, format!("{owner}:{}", started - 1))?;
    std::thread::sleep(Duration::from_secs(2));
    ensure!(!cleaned.exists(), "an older request was obeyed");

    // Of another owner, however old: obeyed.
    request(&deployment, format!("not-{owner}:0"))?;
    let deadline = Instant::now() + PATIENCE;
    while !cleaned.exists() {
        ensure!(Instant::now() < deadline, "another owner was not obeyed");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

/// Stop the deployment: what its owner asks carries its own name and a time after the start of
/// the module, as the module has been told them.
fn stopped_by_its_own_owner(deployment: &Deployment) -> Result<()> {
    let (owner, started) = spawned(deployment.pid("healthy")?)?;
    assert_eq!(owner, deployment.status()?.owner_generation);
    // Beside the module, which answers.
    let requests = deployment
        .router
        .declare_queryable("**/@stop")
        .wait()
        .map_err(anyhow::Error::msg)?;
    std::thread::sleep(Duration::from_millis(500));
    let client = DeploymentClient::find(deployment.root.path())?.context("no live owner")?;
    let stop = std::thread::spawn(move || client.stop());

    let query = requests
        .recv_timeout(PATIENCE)
        .map_err(anyhow::Error::msg)?
        .context("never asked")?;
    let payload = query.payload().context("nothing carried")?.to_bytes();
    let (from, sent) = parsed(&payload)?;
    drop(query);
    assert_eq!(from, owner);
    ensure!(sent > started, "asked at {sent}, started at {started}");
    stop.join().map_err(|_| anyhow::anyhow!("stop"))??;
    ensure!(
        deployment.root.path().join("healthy.cleaned").exists(),
        "no cleanup"
    );
    Ok(())
}

#[test]
fn the_stop_of_the_owner_says_when_it_was_asked_for() -> Result<()> {
    stopped_by_its_own_owner(&Deployment::start(&["healthy"], "report")?)
}

/// The directory keeps the record of the owner before, which the next one must not be taken for.
#[test]
fn the_stop_of_a_later_owner_of_a_directory_says_its_own_name() -> Result<()> {
    let deployment = Deployment::start(&["healthy"], "report")?;
    let earlier = deployment.status()?.owner_generation;
    stopped_by_its_own_owner(&deployment)?;
    let deadline = Instant::now() + PATIENCE;
    while DeploymentClient::find(deployment.root.path())?.is_some() {
        ensure!(Instant::now() < deadline, "the first owner stays");
        std::thread::sleep(Duration::from_millis(20));
    }
    std::fs::remove_file(deployment.root.path().join("healthy.cleaned"))?;
    let applied = Command::new(BIN)
        .args(["apply", "--detach", "--ready-timeout", "60"])
        .arg(deployment.root.path())
        .output()?;
    ensure!(
        applied.status.success(),
        "apply: {}",
        String::from_utf8_lossy(&applied.stderr)
    );
    assert_ne!(deployment.status()?.owner_generation, earlier);
    stopped_by_its_own_owner(&deployment)
}
