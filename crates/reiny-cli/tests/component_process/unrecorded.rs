//! A component deployment whose new plan cannot be recorded goes on as it was.

use anyhow::{Context, Result, ensure};

use super::fixture::{Events, Fixture, Hosts, describe, success};

pub(super) async fn plan(hosts: &Hosts, endpoint: &str) -> Result<()> {
    let mut events = Events::listen().await?;
    let fixture = Fixture::new(hosts, endpoint, &events.address, false, "1")?;
    fixture.prepare().await?;
    success(&fixture.apply().await?, "unrecorded-plan setup")?;
    let _received = events.wait("receiver", "delivered").await?;
    let _acknowledged = events.wait("sender", "delivered").await?;
    let before = fixture.status().await?;

    // Where the new plan is written before anything is stopped for it.
    std::fs::create_dir(fixture.path().join(".reiny/prepared.json.next"))?;
    let settings = fixture.path().join("sender/settings.toml");
    let changed = std::fs::read_to_string(&settings)?.replace("sender.ran", "sender.again");
    std::fs::write(&settings, changed)?;
    std::fs::remove_file(fixture.path().join("prepared.json"))?;
    fixture.prepare().await?;
    let output = fixture.apply().await?;
    ensure!(
        !output.status.success(),
        "a plan without a record was accepted: {}",
        describe(&output)
    );

    let after = fixture.status().await?;
    assert_eq!(after["phase"], "ready", "{after}");
    for name in ["producer", "consumer"] {
        let pid = before["component_hosts"][name]["pid"]
            .as_u64()
            .context("host PID")?;
        assert_eq!(after["component_hosts"][name]["pid"], pid, "{after}");
    }
    assert_eq!(fixture.stop().await?["phase"], "stopped");
    Ok(())
}
