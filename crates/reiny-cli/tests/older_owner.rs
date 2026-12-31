//! `stop` and `status` act on a directory whatever its files say, and `apply` leaves a
//! deployment of an older reiny as it is.
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

fn reiny(root: &Path, args: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_reiny"))
        .args(args)
        .current_dir(root)
        .env("TMPDIR", root)
        .stdin(Stdio::null())
        .output()?)
}

fn said(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn directory() -> Result<(tempfile::TempDir, PathBuf)> {
    let directory = tempfile::tempdir()?;
    let root = std::fs::canonicalize(directory.path())?;
    Ok((directory, root))
}

fn frame(stream: &mut TcpStream) -> Result<Value> {
    let mut length = [0; 4];
    stream.read_exact(&mut length)?;
    let mut body = vec![0; usize::try_from(u32::from_be_bytes(length))?];
    stream.read_exact(&mut body)?;
    Ok(serde_json::from_slice(&body)?)
}

type Operations = Arc<Mutex<Vec<String>>>;

/// An owner that answers everything with a status of `version` in `phase`.
fn owner(root: &Path, version: u32, phase: &str) -> Result<Operations> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    std::fs::create_dir_all(root.join(".reiny"))?;
    std::fs::write(
        root.join(".reiny/control.json"),
        json!({
            "version": 1, "address": listener.local_addr()?, "token": "token",
            "owner_generation": "older",
        })
        .to_string(),
    )?;
    let status = json!({
        "version": version, "root": root, "deployment": "d", "domain": "d",
        "owner_generation": "older", "owner_pid": std::process::id(),
        "owner_alive": true, "revision": 1, "phase": phase,
        "modules": {}, "error": null,
    });
    let answer = json!({"status": status, "error": null}).to_string();
    let operations = Operations::default();
    let seen = Arc::clone(&operations);
    std::thread::spawn(move || {
        for mut stream in listener.incoming().map_while(Result::ok) {
            let Ok(request) = frame(&mut stream) else {
                continue;
            };
            let operation = request["action"]["operation"].as_str().unwrap_or_default();
            if let Ok(mut seen) = seen.lock() {
                seen.push(operation.to_owned());
            }
            let sent = u32::try_from(answer.len()).ok().map(|length| {
                stream
                    .write_all(&length.to_be_bytes())
                    .and_then(|()| stream.write_all(answer.as_bytes()))
            });
            if !matches!(sent, Some(Ok(()))) {
                eprintln!("stand-in owner: not answered");
            }
        }
    });
    Ok(operations)
}

fn sent(operations: &Operations) -> Result<Vec<String>> {
    Ok(operations.lock().ok().context("operations")?.clone())
}

/// A deployment of one module whose build runs `script`, from the root file and under the name
/// of `root_file`.
fn building_module(root: &Path, root_file: (&str, &str), script: &str) -> Result<()> {
    let (file, deployment) = root_file;
    let module = root.join("node");
    std::fs::create_dir_all(module.join("src"))?;
    let files = [
        ("main.yaml", "version: 5\nimpl: {bin: idle}\n".to_owned()),
        (
            "Cargo.toml",
            "[package]\nname = \"idle\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n"
                .to_owned(),
        ),
        ("src/main.rs", "fn main() {}\n".to_owned()),
        (
            "build.rs",
            format!(
                "fn main() {{\n    std::process::Command::new(\"sh\").args([\"-c\", {script:?}])\
                 .status().unwrap();\n}}\n"
            ),
        ),
    ];
    for (name, text) in files {
        std::fs::write(module.join(name), text)?;
    }
    let locked = Command::new(env!("CARGO"))
        .args(["generate-lockfile", "--offline"])
        .current_dir(&module)
        .output()?;
    ensure!(locked.status.success(), "{}", said(&locked));
    std::fs::write(
        root.join(file),
        format!(
            "version: 5\ndeployment: {deployment}\nengine: zenoh\nproviders:\n  \
             process: {{cargo: {{}}}}\nmodules:\n  node: {{source: node}}\n"
        ),
    )?;
    Ok(())
}

#[test]
fn status_and_stop_serve_an_older_owner() -> Result<()> {
    for version in [2, 3] {
        let (_directory, root) = directory()?;
        let operations = owner(&root, version, "ready")?;
        for command in ["status", "stop"] {
            let output = reiny(&root, &[command, "--json"])?;
            ensure!(output.status.success(), "{command}: {}", said(&output));
        }
        assert_eq!(sent(&operations)?, ["status", "stop"]);
    }
    Ok(())
}

/// Also where the deployment has nothing left to run, which a failed `apply` otherwise stops.
#[test]
fn apply_over_an_older_owner_starts_stops_and_replaces_nothing() -> Result<()> {
    for (version, phase) in [(2, "ready"), (3, "ready"), (2, "failed"), (2, "completed")] {
        let (_directory, root) = directory()?;
        std::fs::write(root.join("main.yaml"), "not a manifest: [")?;
        let operations = owner(&root, version, phase)?;

        let output = reiny(&root, &["apply", "--detach"])?;

        assert!(!output.status.success());
        assert!(said(&output).contains("stop it first"), "{}", said(&output));
        let sent = sent(&operations)?;
        assert!(
            sent.iter().all(|operation| operation == "status"),
            "{phase}: {sent:?}"
        );
    }
    Ok(())
}

/// Told only to stop the old deployment, one would find out afterwards that the files are
/// refused too.
#[test]
fn files_of_an_older_release_are_refused_before_the_older_owner_is_spoken_of() -> Result<()> {
    for command in ["apply", "run"] {
        let (_directory, root) = directory()?;
        std::fs::create_dir(root.join("node"))?;
        std::fs::write(
            root.join("node/main.yaml"),
            "version: 3\nin: {}\nout: {}\nrun: {provider: process, bin: idle}\n",
        )?;
        std::fs::write(
            root.join("main.yaml"),
            "version: 3\ndeployment: d\nproviders:\n  process: {type: process}\n\
             modules:\n  node: {source: node, in: {}, out: {}}\n",
        )?;
        let alone = reiny(&root, &[command, "--detach"])?;
        let operations = owner(&root, 2, "ready")?;

        let beside = reiny(&root, &[command, "--detach"])?;

        assert_eq!(beside.status.code(), Some(1), "{}", said(&beside));
        assert!(
            said(&beside).contains("this file is version 3"),
            "{command}: {}",
            said(&beside)
        );
        assert_eq!(said(&beside), said(&alone), "{command}");
        let sent = sent(&operations)?;
        assert!(
            !sent.is_empty() && sent.iter().all(|operation| operation == "status"),
            "{command}: {sent:?}"
        );
    }
    Ok(())
}

/// The whole of what an `apply` or `run` says where the files do not refuse by themselves.
const OLDER: &str = "the running deployment belongs to an older reiny (status version 2); stop \
                     it first with `reiny stop`, then apply again. Before you stop it, `reiny \
                     check` tells whether the files are ready for this release";

/// Beside a prepared file that is not refused: nothing is said of `reiny check`, which would
/// look at the source files.
const STOP_FIRST: &str = "the running deployment belongs to an older reiny (status version 2); \
                          stop it first with `reiny stop`, then apply again";

/// `said` has the line, as `reiny` prints an error.
fn assert_line(said: &str, expected: &str) {
    assert!(said.lines().any(|line| line == expected), "{said}");
}

fn assert_told_of_the_older_owner(said: &str) {
    assert_line(said, OLDER);
}

/// A Git server that takes connections and never answers them.
fn silent_server() -> Result<(u16, Arc<Mutex<Vec<TcpStream>>>)> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let port = listener.local_addr()?.port();
    let taken = Arc::new(Mutex::new(Vec::new()));
    let held = Arc::clone(&taken);
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            if let Ok(mut held) = held.lock() {
                held.push(stream);
            }
        }
    });
    Ok((port, taken))
}

#[test]
fn an_older_owner_is_told_of_without_fetching_locking_or_writing() -> Result<()> {
    for command in ["apply", "run"] {
        let (_directory, root) = directory()?;
        let (port, taken) = silent_server()?;
        std::fs::write(
            root.join("main.yaml"),
            format!(
                "version: 5\ndeployment: d\nengine: zenoh\nproviders:\n  \
                 process: {{cargo: {{}}}}\nmodules:\n  \
                 node: {{source: {{git: \"http://127.0.0.1:{port}/node.git\", ref: main}}}}\n"
            ),
        )?;
        let pins = "version: 1\nmodules: {}\n";
        std::fs::write(root.join("lock.yaml"), pins)?;
        owner(&root, 2, "ready")?;
        let said = root.join("said");

        let mut child = Command::new(env!("CARGO_BIN_EXE_reiny"))
            .args([command, "--detach"])
            .current_dir(&root)
            .env("TMPDIR", &root)
            .env("no_proxy", "127.0.0.1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&said)?)
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(20);
        let ended = loop {
            if let Some(status) = child.try_wait()? {
                break Some(status);
            }
            if Instant::now() >= deadline {
                child.kill()?;
                child.wait()?;
                break None;
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        let connections = taken.lock().ok().context("connections")?.len();
        // Ends a Git that is still waiting for an answer.
        taken.lock().ok().context("connections")?.clear();

        let ended = ended.context("no answer within 20 s")?;
        assert_eq!(ended.code(), Some(1), "{command}");
        assert_told_of_the_older_owner(&std::fs::read_to_string(&said)?);
        assert_eq!(connections, 0, "{command}");
        assert_eq!(std::fs::read_to_string(root.join("lock.yaml"))?, pins);
        for written in [".reiny/source.lock", ".reiny/cache"] {
            assert!(!root.join(written).exists(), "{command}: {written}");
        }
    }
    Ok(())
}

/// The root alone is read beside an older owner, so `reiny check` is what finds this.
#[test]
fn an_old_module_under_a_new_root_is_left_to_reiny_check() -> Result<()> {
    for command in ["apply", "run"] {
        let (_directory, root) = directory()?;
        std::fs::create_dir(root.join("node"))?;
        std::fs::write(
            root.join("node/main.yaml"),
            "version: 3\nin: {}\nout: {}\nrun: {provider: process, bin: idle}\n",
        )?;
        std::fs::write(
            root.join("main.yaml"),
            "version: 5\ndeployment: d\nengine: zenoh\nproviders:\n  process: {cargo: {}}\n\
             modules:\n  node: {source: node}\n",
        )?;
        let operations = owner(&root, 2, "ready")?;

        let beside = reiny(&root, &[command, "--detach"])?;

        assert_eq!(beside.status.code(), Some(1), "{}", said(&beside));
        assert_told_of_the_older_owner(&said(&beside));
        let before = sent(&operations)?;
        let checked = reiny(&root, &["check"])?;
        assert_eq!(checked.status.code(), Some(1), "{}", said(&checked));
        assert!(
            said(&checked).contains("node/main.yaml: this file is version 3"),
            "{}",
            said(&checked)
        );
        assert_eq!(sent(&operations)?, before, "check spoke to the owner");
    }
    Ok(())
}

#[test]
fn a_prepared_file_beside_an_older_owner_is_judged_by_its_version() -> Result<()> {
    let (_directory, root) = directory()?;
    owner(&root, 2, "ready")?;
    let plan = root.join("plan.json");
    let apply = |version: u32| -> Result<String> {
        let text = json!({"version": version, "deployment": {"root": root}}).to_string();
        std::fs::write(&plan, text)?;
        let output = reiny(&root, &["apply", "--detach", "--prepared", "plan.json"])?;
        assert_eq!(output.status.code(), Some(1), "{}", said(&output));
        Ok(said(&output))
    };

    let old = apply(1)?;
    assert!(
        old.contains("loading the prepared file plan.json: prepared file is version 1"),
        "{old}"
    );
    assert_line(&apply(3)?, STOP_FIRST);
    Ok(())
}

#[test]
fn the_check_that_is_named_is_the_one_of_the_path_that_was_given() -> Result<()> {
    for (command, name, word) in [("apply", "dep", "dep"), ("run", "my dep", "'my dep'")] {
        let (_directory, root) = directory()?;
        let deployment = root.join(name);
        std::fs::create_dir_all(deployment.join("node"))?;
        std::fs::write(
            deployment.join("node/main.yaml"),
            "version: 3\nin: {}\nout: {}\nrun: {provider: process, bin: idle}\n",
        )?;
        std::fs::write(
            deployment.join("main.yaml"),
            "version: 5\ndeployment: d\nengine: zenoh\nproviders:\n  process: {cargo: {}}\n\
             modules:\n  node: {source: node}\n",
        )?;
        owner(&deployment, 2, "ready")?;

        let beside = reiny(&root, &[command, "--detach", name])?;

        assert_eq!(beside.status.code(), Some(1), "{}", said(&beside));
        assert_line(
            &said(&beside),
            &OLDER.replace("`reiny check`", &format!("`reiny check {word}`")),
        );
        // What it names does look at those files.
        let checked = reiny(&root, &["check", name])?;
        assert_eq!(checked.status.code(), Some(1), "{}", said(&checked));
        assert!(
            said(&checked).contains("node/main.yaml: this file is version 3"),
            "{}",
            said(&checked)
        );
        // `.` adds nothing.
        let beside = reiny(&deployment, &[command, "--detach", "."])?;
        assert_told_of_the_older_owner(&said(&beside));
    }
    Ok(())
}

/// An older owner may also appear while the plan is prepared; it is asked again then.
#[test]
fn apply_leaves_an_older_owner_that_appears_during_preparation() -> Result<()> {
    let (_directory, root) = directory()?;
    let (building, go) = (root.join("building"), root.join("go"));
    building_module(
        &root,
        ("main.yaml", "late"),
        &format!(
            "touch '{}'; while [ ! -e '{}' ]; do sleep 0.05; done",
            building.display(),
            go.display()
        ),
    )?;
    let apply = Command::new(env!("CARGO_BIN_EXE_reiny"))
        .args(["apply", "--detach"])
        .current_dir(&root)
        .env("TMPDIR", &root)
        .env_remove("CARGO_TARGET_DIR")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !building.exists() {
        ensure!(Instant::now() < deadline, "the build did not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    // Nothing of it runs any more, which a failed `apply` would otherwise stop.
    let operations = owner(&root, 2, "failed")?;
    std::fs::write(&go, "")?;

    let output = apply.wait_with_output()?;

    assert!(!output.status.success());
    assert!(said(&output).contains("stop it first"), "{}", said(&output));
    let sent = sent(&operations)?;
    assert!(
        sent.iter().all(|operation| operation == "status"),
        "{sent:?}"
    );
    Ok(())
}

#[test]
fn stop_and_status_go_by_the_directory_alone() -> Result<()> {
    let root_file = "version: 5\ndeployment: d\n";
    for files in [
        &[("deployment.yaml", root_file), ("main.yaml", root_file)][..],
        &[("deployment.yaml", "["), ("main.yaml", "[")],
        &[],
    ] {
        let (_directory, root) = directory()?;
        for (name, text) in files {
            std::fs::write(root.join(name), text)?;
        }
        let operations = owner(&root, 4, "ready")?;
        for command in ["status", "stop"] {
            let output = reiny(&root, &[command, "--json"])?;
            ensure!(output.status.success(), "{files:?}: {}", said(&output));
        }
        assert_eq!(sent(&operations)?, ["status", "stop"]);
    }
    Ok(())
}

#[test]
fn a_dead_older_owner_leaves_its_record_and_nothing_to_stop() -> Result<()> {
    let (_directory, root) = directory()?;
    std::fs::create_dir(root.join(".reiny"))?;
    std::fs::write(root.join(".reiny/owner.lock"), "")?;
    // A port that nothing listens on any more.
    let address = TcpListener::bind(("127.0.0.1", 0))?.local_addr()?;
    std::fs::write(
        root.join(".reiny/control.json"),
        json!({"version": 1, "address": address, "token": "t", "owner_generation": "older"})
            .to_string(),
    )?;
    std::fs::write(
        root.join(".reiny/state.json"),
        json!({
            "version": 2, "root": root, "deployment": "d", "domain": "d",
            "owner_generation": "older", "owner_pid": 1, "owner_alive": true, "revision": 1,
            "phase": "ready", "modules": {}, "error": null,
        })
        .to_string(),
    )?;

    let output = reiny(&root, &["status", "--json"])?;
    ensure!(output.status.success(), "{}", said(&output));
    assert!(
        said(&output).contains("\"owner_alive\": false"),
        "{}",
        said(&output)
    );
    let output = reiny(&root, &["stop"])?;
    assert!(!output.status.success());
    assert!(said(&output).contains("no live owner"), "{}", said(&output));
    Ok(())
}

#[test]
fn stop_cancels_an_apply_that_prepares_a_deployment_yaml_root() -> Result<()> {
    let (_directory, root) = directory()?;
    let building = root.join("building");
    building_module(
        &root,
        ("deployment.yaml", "cancelled"),
        &format!("touch '{}'; exec sleep 60", building.display()),
    )?;
    let mut apply = Command::new(env!("CARGO_BIN_EXE_reiny"))
        .args(["apply", "--detach"])
        .current_dir(&root)
        .env("TMPDIR", &root)
        .env_remove("CARGO_TARGET_DIR")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !building.exists() {
        ensure!(Instant::now() < deadline, "the build did not start");
        std::thread::sleep(Duration::from_millis(20));
    }

    // There is no owner yet, so what `stop` itself says is not the point here.
    reiny(&root, &["stop"])?;

    let ended = loop {
        if let Some(status) = apply.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            apply.kill()?;
            apply.wait()?;
            anyhow::bail!("`stop` did not cancel the apply");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(ended.code(), Some(130));
    Ok(())
}
