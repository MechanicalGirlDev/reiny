//! What `reiny apply` asks a running owner, played by a stand-in for the owner: of one
//! that knows the question about the start of an `apply`, and of one that does not.
#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use reiny_launch::PreparedDeployment;
use serde_json::{Value, json};

/// Every request the stand-in got, in order.
type Requests = Arc<Mutex<Vec<Value>>>;

const REVISION: u64 = 7;

fn frame(stream: &mut TcpStream) -> Result<Value> {
    let mut length = [0; 4];
    stream.read_exact(&mut length)?;
    let mut bytes = vec![0; usize::try_from(u32::from_be_bytes(length))?];
    stream.read_exact(&mut bytes)?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn answer(stream: &mut TcpStream, response: &Value) -> Result<()> {
    let bytes = serde_json::to_vec(response)?;
    stream.write_all(&u32::try_from(bytes.len())?.to_be_bytes())?;
    stream.write_all(&bytes)?;
    Ok(())
}

/// What the stand-in is.
#[derive(Clone, Copy)]
struct Owner {
    /// Unless it knows the newer requests, it closes the connection on them, as an older
    /// owner does.
    knows: bool,
    /// Whether its deployment is suspended once the `apply` has seen it running.
    suspends: bool,
    /// Whether another owner, whose tasks have completed, has taken its place by then.
    succeeded: bool,
}

/// An owner of a running deployment that refuses every plan.
fn owner(root: &Path, stand_in: Owner) -> Result<Requests> {
    let Owner {
        knows,
        suspends,
        succeeded,
    } = stand_in;
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    std::fs::create_dir(root.join(".reiny"))?;
    let control = root.join(".reiny/control.json");
    let address = listener.local_addr()?;
    let named = move |generation: &str| {
        json!({
            "version": 1,
            "address": address,
            "token": "token",
            "owner_generation": generation,
        })
        .to_string()
    };
    std::fs::write(&control, named("stand-in"))?;
    let status = json!({
        "version": 2, "root": root, "deployment": "d", "domain": "d",
        "owner_generation": "stand-in", "owner_pid": std::process::id(),
        "owner_alive": true, "revision": REVISION, "phase": "ready",
        "modules": {}, "resources": {}, "error": null,
    });
    let requests = Requests::default();
    let seen = Arc::clone(&requests);
    let mut suspended = status.clone();
    suspended["phase"] = json!("suspended");
    let mut successor = status.clone();
    successor["owner_generation"] = json!("successor");
    successor["phase"] = json!("completed");
    std::thread::spawn(move || {
        // How many states are still shown as running once the question has arrived: an
        // owner that does not know it is asked for its state instead.
        let after = AtomicUsize::new(usize::MAX);
        for mut stream in listener.incoming().map_while(Result::ok) {
            let Ok(request) = frame(&mut stream) else {
                continue;
            };
            let action = request["action"].clone();
            let second = request["owner_generation"] == "successor";
            let operation = action["operation"].as_str().unwrap_or_default().to_owned();
            if let Ok(mut seen) = seen.lock() {
                seen.push(action);
            }
            if operation == "begin_apply" {
                after.store(usize::from(!knows), Ordering::SeqCst);
            }
            // One thread serves, so nothing changes the count in between.
            let left = after.load(Ordering::SeqCst);
            let gone = suspends && operation == "status" && left == 0;
            if operation == "status" {
                after.store(left.saturating_sub(1), Ordering::SeqCst);
            }
            if succeeded
                && operation == "begin_apply"
                && let Err(error) = std::fs::write(&control, named("successor"))
            {
                eprintln!("stand-in owner: {error}");
            }
            let response = match operation.as_str() {
                "status" if second => json!({"status": successor, "error": null}),
                "status" if gone => json!({"status": suspended, "error": null}),
                "status" | "stop" => json!({"status": status, "error": null}),
                "begin_apply" if knows => json!({"status": status, "error": null}),
                "apply" => json!({"status": null, "error": "refused by the stand-in"}),
                "apply_since" if knows => {
                    json!({"status": null, "error": "refused by the stand-in"})
                }
                _ => continue,
            };
            if let Err(error) = answer(&mut stream, &response) {
                eprintln!("stand-in owner: {error:#}");
            }
        }
    });
    Ok(requests)
}

/// Run `reiny apply` against the stand-in, expecting it to fail with `said`, and give back
/// the requests that carried a plan.
fn plans_sent(stand_in: Owner, said: &str) -> Result<Vec<Value>> {
    let directory = tempfile::tempdir()?;
    let root = std::fs::canonicalize(directory.path())?;
    let plan = root.join("plan.json");
    PreparedDeployment {
        root: root.clone(),
        deployment: "d".into(),
        domain: "d".into(),
        nodes: Vec::new(),
        components: Vec::new(),
        component_hosts: BTreeMap::new(),
        resources: BTreeMap::new(),
    }
    .write_file(&plan)?;
    let requests = owner(&root, stand_in)?;

    let output = Command::new(env!("CARGO_BIN_EXE_reiny"))
        .args(["apply", "--detach", "--prepared"])
        .arg(&plan)
        .env("TMPDIR", &root)
        .stdin(Stdio::null())
        .output()?;

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(said), "{stderr}");
    // Only an owner that does not answer the question is warned about.
    assert_eq!(
        stderr.contains("everything may be started again"),
        !stand_in.knows,
        "{stderr}"
    );
    let requests = requests.lock().ok().context("requests")?.clone();
    Ok(requests
        .into_iter()
        .filter(|action| {
            action["operation"]
                .as_str()
                .is_some_and(|operation| operation.starts_with("apply"))
        })
        .collect())
}

#[test]
fn the_plan_says_at_which_revision_the_deployment_was_seen_running() -> Result<()> {
    let stand_in = Owner {
        knows: true,
        suspends: false,
        succeeded: false,
    };
    let sent = plans_sent(stand_in, "refused by the stand-in")?;

    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0]["operation"], "apply_since");
    assert_eq!(sent[0]["revision"], REVISION);
    Ok(())
}

#[test]
fn an_owner_that_does_not_know_the_question_is_sent_the_plan_as_before() -> Result<()> {
    let stand_in = Owner {
        knows: false,
        suspends: false,
        succeeded: false,
    };
    let sent = plans_sent(stand_in, "refused by the stand-in")?;

    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0]["operation"], "apply");
    let keys: Vec<_> = sent[0].as_object().context("action")?.keys().collect();
    assert_eq!(keys, ["operation", "prepared"]);
    Ok(())
}

/// What `apply` itself sees before it sends the plan is judged as before, with either owner.
#[test]
fn a_suspension_that_apply_sees_keeps_the_plan_from_being_sent() -> Result<()> {
    for knows in [true, false] {
        let stand_in = Owner {
            knows,
            suspends: true,
            succeeded: false,
        };
        let sent = plans_sent(stand_in, "was suspended while this apply was preparing")?;

        assert!(sent.is_empty(), "knows={knows}: {sent:?}");
    }
    Ok(())
}

/// A revision means nothing to an owner other than the one that gave it. `apply` refuses
/// a deployment that another owner runs, but not one whose tasks have completed.
#[test]
fn another_owner_is_not_told_the_revision() -> Result<()> {
    let stand_in = Owner {
        knows: true,
        suspends: false,
        succeeded: true,
    };
    let sent = plans_sent(stand_in, "refused by the stand-in")?;

    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0]["operation"], "apply");
    Ok(())
}
