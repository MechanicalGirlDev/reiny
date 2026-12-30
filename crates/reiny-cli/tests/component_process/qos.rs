//! Explicit output policies in hosted graphs, and the reason of a preparation that fails.

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

use super::fixture::{Events, Fixture, Hosts, describe, success};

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

/// A local-only host cannot enforce a policy; the apply has to say so.
async fn local_host(hosts: &Hosts, endpoint: &str) -> Result<()> {
    let mut events = Events::listen().await?;
    let fixture = Fixture::four(hosts, endpoint, &events.address, false, "1")?;
    set_qos(&fixture, "sender", "data", "command")?;
    let path = fixture.path().join("main.yaml");
    let mut manifest: Value = serde_yaml::from_str(&std::fs::read_to_string(&path)?)?;
    manifest["providers"] = json!({
        "combined": {"type": "process", "bin_dir": hosts.binaries}
    });
    manifest["component_hosts"] = json!({
        "combined": {"provider": "combined", "bin": "placement-local", "transport": "local"}
    });
    manifest["placement"] = json!({
        "placement/sender": "combined", "placement/receiver": "combined"
    });
    std::fs::write(&path, serde_yaml::to_string(&manifest)?)?;
    fixture.prepare().await?;
    let applied = fixture.apply().await?;
    ensure!(
        !applied.status.success(),
        "a local host accepted an explicit qos: {}",
        describe(&applied)
    );
    let reason = "does not support explicit congestion control";
    let status = fixture.status().await?;
    let host = &status["component_hosts"]["combined"];
    let message = host["failure"]["message"]
        .as_str()
        .with_context(|| format!("no host failure: {status}"))?;
    ensure!(
        message.contains(reason),
        "owner lost the reason: {message:?}"
    );
    // The owner's own sentence about the failure names the instance.
    let shown = String::from_utf8_lossy(&applied.stderr);
    ensure!(
        shown.contains("(placement/sender): ") && shown.contains(reason),
        "apply does not show the instance and the reason: {}",
        describe(&applied)
    );
    events.assert_no_run()?;
    Ok(())
}

pub(super) async fn output_policies(hosts: &Hosts, endpoint: &str) -> Result<()> {
    separate_hosts(hosts, endpoint).await?;
    local_host(hosts, endpoint).await
}
