//! Version 5 hosts that Cargo builds: real SDK components deliver across two hosts, and the
//! hosts find each other through their `engine_config` alone.

use super::{Context, Events, Hosts, Result, Value, describe, ensure, fixture::success};
use std::process::Stdio;
use std::time::Duration;

/// Building the hosts again in the deployment's own cache takes as long as the first build.
const BUILD: Duration = Duration::from_mins(15);

async fn reiny(arguments: &[&str], root: &std::path::Path) -> Result<std::process::Output> {
    tokio::time::timeout(
        BUILD,
        tokio::process::Command::new(env!("CARGO_BIN_EXE_reiny"))
            .args(arguments)
            .arg(root)
            .env("CARGO_PROFILE_DEV_DEBUG", "0")
            .env_remove("CARGO_TARGET_DIR")
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .context("CLI deadline")?
    .context("spawn reiny")
}

pub(super) async fn cargo_built_hosts(hosts: &Hosts, hub: &str) -> Result<()> {
    let mut events = Events::listen().await?;
    // The private copy of the example, beside which its path dependencies resolve.
    let root = hosts.example.as_path();
    let write = |file: &str, text: String| std::fs::write(root.join(file), text);
    let address = |listener: &std::net::TcpListener| -> Result<String> {
        Ok(format!("tcp/{}", listener.local_addr()?))
    };
    let first = std::net::TcpListener::bind(("127.0.0.1", 0))?;
    let second = std::net::TcpListener::bind(("127.0.0.1", 0))?;
    for (name, listen, peer) in [
        ("producer", address(&first)?, address(&second)?),
        ("consumer", address(&second)?, address(&first)?),
    ] {
        write(
            &format!("{name}.json"),
            serde_json::json!({
                "connect": {"endpoints": [hub, peer]},
                "listen": {"endpoints": [listen]},
                "scouting": {"multicast": {"enabled": false}}
            })
            .to_string(),
        )?;
    }
    drop((first, second));
    let domain = format!("five-{}", std::process::id());
    write(
        "deployment.yaml",
        format!(
            "version: 5\ndeployment: placement\ndomain: {domain}\nengine: zenoh\n\
             providers: {{p: {{cargo: {{profile: dev}}}}}}\n\
             hosts:\n  producer: {{bin: placement-sender, engine_config: producer.json}}\n  \
             consumer: {{bin: placement-receiver, engine_config: consumer.json}}\n\
             modules:\n  sender:\n    source: sender\n    host: producer\n    \
             config: sender.toml\n    in: {{acknowledgement: receiver.acknowledgement}}\n  \
             receiver:\n    source: receiver\n    host: consumer\n    config: receiver.toml\n    \
             in: {{data: sender.data}}\n"
        ),
    )?;
    for (role, input, output) in [
        ("sender", "acknowledgement", "data"),
        ("receiver", "data", "acknowledgement"),
    ] {
        write(
            &format!("{role}/main.yaml"),
            format!(
                "version: 5\nimpl: {{component: {role}, revision: \"1\"}}\n\
                 in: {{{input}: {{type: placement.Tick, replay: last}}}}\n\
                 out: {{{output}: {{type: placement.Tick, retention: last}}}}\n"
            ),
        )?;
        write(
            &format!("{role}.toml"),
            format!(
                "events = {:?}\nrun_marker = {:?}\nwrong_type = false\n",
                events.address,
                root.join(format!("{role}.ran")).display().to_string()
            ),
        )?;
    }

    let applied = reiny(&["apply", "--detach", "--ready-timeout", "30"], root).await?;
    success(&applied, "version 5 hosted apply")?;
    let received = events.wait("receiver", "delivered").await?;
    assert_eq!(received["source"], "placement/sender");
    let acknowledged = events.wait("sender", "delivered").await?;
    assert_eq!(acknowledged["source"], "placement/receiver");
    let status = reiny(&["status", "--json"], root).await?;
    success(&status, "status")?;
    let status: Value = serde_json::from_slice(&status.stdout)?;
    for component in ["placement/sender", "placement/receiver"] {
        ensure!(
            status["components"][component]["report"]["engine"] == "zenoh",
            "{status}"
        );
    }
    let stopped = reiny(&["stop"], root).await?;
    ensure!(stopped.status.success(), "{}", describe(&stopped));
    Ok(())
}
