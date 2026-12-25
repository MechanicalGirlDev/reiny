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

#[test]
fn the_stop_of_the_owner_says_when_it_was_asked_for() -> Result<()> {
    let deployment = Deployment::start(&["healthy"], "report")?;
    let (owner, started) = spawned(deployment.pid("healthy")?)?;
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
