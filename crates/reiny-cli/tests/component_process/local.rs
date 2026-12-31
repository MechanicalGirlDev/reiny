//! Public CLI proof that instances of one host share its process.

use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::fixture::{Events, Fixture, Hosts, success};

pub(super) async fn delivery_and_rejection(hosts: &Hosts, endpoint: &str) -> Result<()> {
    let mut events = Events::listen().await?;
    let fixture = Fixture::new(hosts, endpoint, &events.address, false, "1")?;
    let path = fixture.path().join("deployment.yaml");
    let mut manifest: Value = serde_yaml::from_str(&std::fs::read_to_string(&path)?)?;
    manifest["hosts"] = json!({"combined": {"bin": "placement-local"}});
    for role in ["sender", "receiver"] {
        manifest["modules"][role]["host"] = "combined".into();
    }
    std::fs::write(&path, serde_yaml::to_string(&manifest)?)?;
    fixture.prepare().await?;
    success(&fixture.apply().await?, "same-host shared delivery")?;
    let ready = fixture.status().await?;
    assert_eq!(ready["phase"], "ready");
    assert_eq!(
        ready["component_hosts"].as_object().context("hosts")?.len(),
        1
    );
    let pid = ready["component_hosts"]["combined"]["pid"]
        .as_u64()
        .context("host PID")?;
    for (role, source, port) in [
        ("receiver", "placement/sender", "data"),
        ("sender", "placement/receiver", "acknowledgement"),
    ] {
        let delivered = events.wait(role, "delivered").await?;
        assert_eq!(delivered["pid"], pid);
        assert_eq!(delivered["native"], true);
        assert_eq!(delivered["sequence"], 42);
        assert_eq!(delivered["source"], source);
        assert_eq!(delivered["source_port"], port);
    }
    let stopped = fixture.stop().await?;
    assert_eq!(stopped["phase"], "stopped");
    assert!(stopped["component_hosts"]["combined"]["pid"].is_null());
    assert!(!stopped["component_hosts"]["combined"]["exit"].is_null());
    for role in ["sender", "receiver"] {
        let stopped = events.wait(role, "stop").await?;
        // Both sends are complete before stop: the default route encodes each.
        assert_eq!(stopped["encodes"], 2);
    }

    Ok(())
}
