//! Real owners across versions, against a released 0.12.3 CLI built from its tag. Not run by
//! CI, which has no such binary:
//! `REINY_OLD_CLI=/path/to/0.12.3/reiny cargo test -p reiny-cli --test released_owner -- --ignored`
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use reiny_launch::DeploymentPlan;
use serde_json::Value;

const NEW: &str = env!("CARGO_BIN_EXE_reiny");

fn old() -> Result<String> {
    std::env::var("REINY_OLD_CLI").context("set REINY_OLD_CLI to a released 0.12.3 reiny")
}

fn signal(signal: &str, target: &str) -> bool {
    Command::new("kill")
        .args([signal, "--", target])
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

struct Owner {
    child: Child,
    root: PathBuf,
    module: Option<String>,
    _directory: tempfile::TempDir,
}

impl Drop for Owner {
    fn drop(&mut self) {
        // Ended already in some tests.
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(module) = &self.module {
            signal("-KILL", &format!("-{module}"));
        }
    }
}

fn run(cli: &str, root: &Path, args: &[&str]) -> Result<(Option<i32>, String)> {
    let Output {
        status,
        stdout,
        stderr,
    } = Command::new(cli)
        .args(args)
        .current_dir(root)
        .env("TMPDIR", root)
        .stdin(Stdio::null())
        .output()?;
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&stdout),
        String::from_utf8_lossy(&stderr)
    );
    let last = said.lines().rev().find(|line| !line.trim().is_empty());
    println!(
        "  {} {args:?} -> {:?}: {}",
        if cli == NEW { "new" } else { "old" },
        status.code(),
        last.unwrap_or_default()
    );
    Ok((status.code(), said))
}

/// The files of the deployment, in `version`.
fn files(root: &Path, version: u32) -> Result<()> {
    // Each test runs its own deployment, also beside the others.
    let name = root
        .file_name()
        .context("temporary directory")?
        .to_string_lossy()
        .trim_start_matches('.')
        .to_owned();
    let (leaf, rest) = if version == 3 {
        (
            "version: 3\nin: {}\nout: {}\nrun: {provider: process, bin: idle}\n",
            "providers:\n  process: {type: process, bin_dir: bin, zenoh_config: z.json5}\n\
             modules:\n  node: {source: node, in: {}, out: {}}\n",
        )
    } else {
        (
            "version: 5\nimpl: {bin: idle}\n",
            "engine: zenoh\nengine_config: z.json5\nproviders:\n  process: {bin_dir: bin}\n\
             modules:\n  node: {source: node}\n",
        )
    };
    std::fs::write(root.join("node/main.yaml"), leaf)?;
    std::fs::write(
        root.join("main.yaml"),
        format!("version: {version}\ndeployment: released-{name}\n{rest}"),
    )?;
    Ok(())
}

/// An owner of one idle module, run by `cli`.
fn owner(cli: &str) -> Result<Owner> {
    let directory = tempfile::tempdir()?;
    let root = std::fs::canonicalize(directory.path())?;
    std::fs::create_dir(root.join("bin"))?;
    std::fs::create_dir(root.join("node"))?;
    std::fs::write(root.join("bin/idle"), "#!/bin/sh\nexec sleep 300\n")?;
    std::fs::set_permissions(
        root.join("bin/idle"),
        std::fs::Permissions::from_mode(0o755),
    )?;
    std::fs::write(
        root.join("z.json5"),
        "{ scouting: { multicast: { enabled: false } }, listen: { endpoints: [] } }",
    )?;
    // The old CLI reads version 3, this release version 5: each prepares what it supervises.
    if cli == NEW {
        files(&root, 5)?;
        let prepared = DeploymentPlan::load(&root, false)?.prepare()?;
        std::fs::write(root.join("owner.json"), serde_json::to_vec(&prepared)?)?;
    } else {
        files(&root, 3)?;
        let (code, said) = run(cli, &root, &["prepare", ".", "--out", "prepared.json"])?;
        ensure!(code == Some(0), "{said}");
        // `__supervise` takes the deployment without the envelope of a prepared file.
        let envelope: Value = serde_json::from_slice(&std::fs::read(root.join("prepared.json"))?)?;
        std::fs::write(
            root.join("owner.json"),
            serde_json::to_vec(&envelope["deployment"])?,
        )?;
    }
    let child = Command::new(cli)
        .arg("__supervise")
        .arg(root.join("owner.json"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let mut owner = Owner {
        child,
        root,
        module: None,
        _directory: directory,
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while owner.module.is_none() {
        ensure!(Instant::now() < deadline, "no module started");
        std::thread::sleep(Duration::from_millis(50));
        let record = std::fs::read(owner.root.join(".reiny/state.json"));
        let endpoint = owner.root.join(".reiny/control.json").exists();
        if let (Ok(record), true) = (record, endpoint) {
            let record: Value = serde_json::from_slice(&record)?;
            let pid = record["modules"]
                .as_object()
                .and_then(|modules| modules.values().next())
                .and_then(|module| module["pid"].as_u64());
            owner.module = pid.map(|pid| pid.to_string());
        }
    }
    Ok(owner)
}

fn ended(owner: &mut Owner) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(20);
    while owner.child.try_wait()?.is_none() {
        ensure!(Instant::now() < deadline, "the owner is still running");
        std::thread::sleep(Duration::from_millis(20));
    }
    let module = owner.module.clone().context("module")?;
    ensure!(!signal("-0", &module), "the module is still running");
    Ok(())
}

#[test]
#[ignore = "needs a released 0.12.3 CLI in REINY_OLD_CLI"]
fn the_new_cli_with_a_released_owner() -> Result<()> {
    let mut owner = owner(&old()?)?;
    let root = owner.root.clone();
    let module = owner.module.clone().context("module")?;

    let generation = || -> Result<Value> {
        let record = std::fs::read(root.join(".reiny/state.json"))?;
        let record: Value = serde_json::from_slice(&record)?;
        let modules = record["modules"].as_object().context("modules")?;
        Ok(modules.values().next().context("module")?["generation"].clone())
    };
    let first = generation()?;
    // The files are still the ones the old owner reads, then rewritten for this release:
    // files that are refused are told of first, else the old owner is.
    for (version, told) in [(3, "this file is version 3"), (5, "`reiny check` tells")] {
        files(&root, version)?;
        let (code, said) = run(NEW, &root, &["status", "--json"])?;
        ensure!(code == Some(0) && said.contains("\"version\": 2"), "{said}");
        let (code, said) = run(NEW, &root, &["apply", "--detach"])?;
        ensure!(code == Some(1) && said.contains(told), "{version}: {said}");
        assert_eq!(generation()?, first, "{version}");
        ensure!(
            signal("-0", &module) && owner.child.try_wait()?.is_none(),
            "apply stopped or replaced something"
        );
    }
    // A module of version 3 under a root of this release: `reiny check` is what tells.
    files(&root, 5)?;
    std::fs::write(
        root.join("node/main.yaml"),
        "version: 3\nin: {}\nout: {}\nrun: {provider: process, bin: idle}\n",
    )?;
    let (code, said) = run(NEW, &root, &["apply", "--detach"])?;
    ensure!(
        code == Some(1) && said.contains("`reiny check` tells"),
        "{said}"
    );
    let (code, said) = run(NEW, &root, &["check"])?;
    ensure!(
        code == Some(1) && said.contains("node/main.yaml: this file is version 3"),
        "{said}"
    );
    let (_, said) = run(NEW, &root, &["status", "--json"])?;
    ensure!(said.contains(&format!("\"pid\": {module}")), "{said}");
    assert_eq!(generation()?, first);
    ensure!(
        signal("-0", &module) && owner.child.try_wait()?.is_none(),
        "check or apply stopped or replaced something"
    );

    // `stop` acts on the directory, whatever its files say.
    files(&root, 3)?;
    let (_, said) = run(NEW, &root, &["status", "--json"])?;
    ensure!(said.contains(&format!("\"pid\": {module}")), "{said}");
    let (code, said) = run(NEW, &root, &["stop"])?;
    ensure!(code == Some(0), "{said}");
    ended(&mut owner)?;
    let (code, said) = run(NEW, &root, &["apply", "--detach"])?;
    ensure!(
        code == Some(1) && said.contains("this file is version 3"),
        "{said}"
    );
    Ok(())
}

#[test]
#[ignore = "needs a released 0.12.3 CLI in REINY_OLD_CLI"]
fn a_released_cli_with_the_new_owner() -> Result<()> {
    let old = old()?;
    let mut owner = owner(NEW)?;
    let root = owner.root.clone();
    let module = owner.module.clone().context("module")?;
    // It reads version 3 only: past its parser, it meets the owner.
    files(&root, 3)?;

    run(&old, &root, &["status", "--json"])?;
    let (_, said) = run(&old, &root, &["apply", "--detach"])?;
    ensure!(said.contains("already has an owner"), "{said}");
    ensure!(
        signal("-0", &module) && owner.child.try_wait()?.is_none(),
        "the old apply stopped something"
    );
    run(&old, &root, &["stop"])?;
    ended(&mut owner)
}

#[test]
#[ignore = "needs a released 0.12.3 CLI in REINY_OLD_CLI"]
fn a_hung_or_dead_released_owner() -> Result<()> {
    let mut owner = owner(&old()?)?;
    let root = owner.root.clone();
    let pid = owner.child.id().to_string();
    let module = owner.module.clone().context("module")?;
    files(&root, 5)?;

    ensure!(signal("-STOP", &pid), "stopping the owner");
    let (code, said) = run(NEW, &root, &["status", "--json"])?;
    ensure!(code == Some(1) && said.contains("did not answer"), "{said}");
    let (code, said) = run(NEW, &root, &["stop"])?;
    ensure!(
        code == Some(1) && said.contains("may still be running"),
        "{said}"
    );
    ensure!(signal("-0", &module), "the module is gone");

    ensure!(signal("-KILL", &pid), "killing the owner");
    owner.child.wait()?;
    let (code, said) = run(NEW, &root, &["status", "--json"])?;
    ensure!(
        code == Some(0) && said.contains("\"owner_alive\": false"),
        "{said}"
    );
    let (code, said) = run(NEW, &root, &["stop"])?;
    ensure!(code == Some(1) && said.contains("no live owner"), "{said}");
    Ok(())
}
