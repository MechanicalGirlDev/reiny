//! Explicit output policies in hosted graphs.

use anyhow::Result;
use serde_json::Value;

use super::fixture::{Events, Fixture, Hosts, success};

/// Give one leaf's output an explicit congestion policy.
fn set_qos(fixture: &Fixture, role: &str, port: &str, qos: &str) -> Result<()> {
    let path = fixture.path().join(role).join("main.yaml");
    let mut leaf: Value = serde_yaml::from_str(&std::fs::read_to_string(&path)?)?;
    leaf["out"][port]["qos"] = qos.into();
    std::fs::write(path, serde_yaml::to_string(&leaf)?)?;
    Ok(())
}

/// Separate hosts: the readers are remote, over the routed transport.
async fn separate_hosts(hosts: &Hosts, endpoint: &str) -> Result<()> {
    let mut events = Events::listen().await?;
    let fixture = Fixture::new(hosts, endpoint, &events.address, false, "1")?;
    set_qos(&fixture, "sender", "data", "command")?;
    set_qos(&fixture, "receiver", "acknowledgement", "sensor")?;
    fixture.prepare().await?;
    let applied = fixture.apply().await?;
    success(&applied, "apply with explicit output qos")?;
    for (role, source) in [
        ("receiver", "placement/sender"),
        ("sender", "placement/receiver"),
    ] {
        let delivered = events.wait(role, "delivered").await?;
        assert_eq!(delivered["sequence"], 42);
        assert_eq!(delivered["source"], source);
    }
    fixture.stop().await?;
    Ok(())
}

pub(super) async fn output_policies(hosts: &Hosts, endpoint: &str) -> Result<()> {
    separate_hosts(hosts, endpoint).await
}
