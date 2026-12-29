//! A foreground `apply` of a component deployment fails if its stop cannot be recorded.

use std::io::ErrorKind;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use tokio::io::{AsyncBufReadExt, BufReader};

use super::fixture::{DEADLINE, Events, Fixture, Hosts};

/// A directory in the place of a file, which can then not be written. The owner may write
/// the file again between the two steps; they are then taken again.
fn block(path: &Path) -> Result<()> {
    let mut tries = 100;
    loop {
        std::fs::remove_file(path)?;
        match std::fs::create_dir(path) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists && tries > 1 => {
                tries -= 1;
            }
            made => return Ok(made?),
        }
    }
}

pub(super) async fn foreground(hosts: &Hosts, endpoint: &str) -> Result<()> {
    let mut events = Events::listen().await?;
    let fixture = Fixture::new(hosts, endpoint, &events.address, false, "1")?;
    fixture.prepare().await?;
    let mut apply = tokio::process::Command::new(env!("CARGO_BIN_EXE_reiny"))
        .args(["apply", "--prepared"])
        .arg(fixture.path().join("prepared.json"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let _received = events.wait("receiver", "delivered").await?;
    let _acknowledged = events.wait("sender", "delivered").await?;
    // Only an `apply` that has said it is ready waits for the end of the deployment: its
    // status is the first thing it prints.
    let mut printed = BufReader::new(apply.stdout.take().context("piped stdout")?).lines();
    tokio::time::timeout(DEADLINE, async {
        while printed.next_line().await?.context("the apply ended")? != "}" {}
        anyhow::Ok(())
    })
    .await
    .context("the apply never said that it was ready")??;
    let rest = tokio::spawn(async move { while let Ok(Some(_)) = printed.next_line().await {} });
    // The owner answers before a slow disk has its record, and a write that is still on
    // its way would take the place of the directory.
    tokio::time::timeout(DEADLINE, async {
        loop {
            let told = fixture.status().await?;
            let recorded = reiny_launch::last_status(fixture.path())?.context("no record")?;
            if told["revision"] == recorded.revision {
                return anyhow::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("the record never caught up")??;
    block(&fixture.path().join(".reiny/state.json"))?;

    let stopped = fixture
        .cli(&["stop", &fixture.path().to_string_lossy()])
        .await?;
    let ended = tokio::time::timeout(DEADLINE, apply.wait_with_output())
        .await
        .context("the foreground apply did not end")??;
    rest.await?;

    let said = String::from_utf8_lossy(&ended.stderr);
    ensure!(!stopped.status.success(), "the stop was recorded");
    ensure!(
        !ended.status.success(),
        "the foreground apply succeeded although its stop was not recorded: {said}"
    );
    Ok(())
}
