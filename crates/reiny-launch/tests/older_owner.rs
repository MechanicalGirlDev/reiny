//! A running owner of an older reiny: it can be looked at and stopped, not given a plan.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use reiny_launch::{DeploymentClient, PreparedDeployment, last_status, stop};
use serde_json::{Value, json};

fn status(root: &Path, version: u32) -> Value {
    json!({
        "version": version, "root": root, "deployment": "d", "domain": "d",
        "owner_generation": "older", "owner_pid": std::process::id(),
        "owner_alive": true, "revision": 1, "phase": "ready",
        "modules": {}, "resources": {}, "error": null,
    })
}

fn frame(stream: &mut TcpStream) -> Result<Value> {
    let mut length = [0; 4];
    stream.read_exact(&mut length)?;
    let mut body = vec![0; usize::try_from(u32::from_be_bytes(length))?];
    stream.read_exact(&mut body)?;
    Ok(serde_json::from_slice(&body)?)
}

/// An owner that answers everything with a status of `version`, and the operations it got.
fn owner(root: &Path, version: u32) -> Result<Arc<Mutex<Vec<String>>>> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    std::fs::create_dir(root.join(".reiny"))?;
    std::fs::write(
        root.join(".reiny/control.json"),
        json!({
            "version": 1, "address": listener.local_addr()?, "token": "token",
            "owner_generation": "older",
        })
        .to_string(),
    )?;
    let operations: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = Arc::clone(&operations);
    let answer = json!({"status": status(root, version), "error": null}).to_string();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().map_while(Result::ok) {
            let Ok(request) = frame(&mut stream) else {
                continue;
            };
            let operation = request["action"]["operation"].as_str().unwrap_or_default();
            seen.lock().unwrap().push(operation.to_owned());
            let length = u32::try_from(answer.len()).unwrap().to_be_bytes();
            let sent = stream
                .write_all(&length)
                .and_then(|()| stream.write_all(answer.as_bytes()));
            if let Err(error) = sent {
                eprintln!("stand-in owner: {error}");
            }
        }
    });
    Ok(operations)
}

#[test]
fn an_older_owner_is_read_and_stopped_but_given_nothing() -> Result<()> {
    for version in [2, 3] {
        let directory = tempfile::tempdir()?;
        let root = std::fs::canonicalize(directory.path())?;
        let operations = owner(&root, version)?;
        let client = DeploymentClient::find(&root)?.expect("the owner answers");
        assert_eq!(client.status()?.version, version);

        let plan = PreparedDeployment {
            root: root.clone(),
            deployment: "d".into(),
            domain: "d".into(),
            nodes: Vec::new(),
            components: Vec::new(),
            component_hosts: BTreeMap::new(),
            resources: BTreeMap::new(),
            engine: None,
        };
        // Also one that has not asked anything yet.
        let fresh = DeploymentClient::endpoint(&root)?.expect("an endpoint");
        for refused in [
            client.apply(&plan),
            client.apply_since(&plan, 1),
            client.begin_apply(),
            client.wait_ready(Duration::from_secs(1)),
            fresh.apply(&plan),
        ] {
            let error = format!("{:#}", refused.expect_err("an older owner"));
            assert!(error.contains("stop it first"), "{error}");
        }
        let sent = operations.lock().unwrap().clone();
        assert!(
            sent.iter()
                .all(|operation| operation == "status" || operation == "begin_apply"),
            "{sent:?}"
        );

        stop(&root)?;
        assert_eq!(
            operations.lock().unwrap().last().map(String::as_str),
            Some("stop")
        );
    }
    Ok(())
}

#[test]
fn the_record_of_versions_two_to_five_is_read() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    std::fs::create_dir(root.join(".reiny"))?;
    for (version, readable) in [
        (1, false),
        (2, true),
        (3, true),
        (4, true),
        (5, true),
        (6, false),
    ] {
        std::fs::write(
            root.join(".reiny/state.json"),
            status(root, version).to_string(),
        )?;
        assert_eq!(last_status(root).is_ok(), readable, "version {version}");
    }
    Ok(())
}
