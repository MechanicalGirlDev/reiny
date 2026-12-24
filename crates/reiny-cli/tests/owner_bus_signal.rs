//! The owner as `reiny` runs it, over the real bus: the flag that its signal handlers set is
//! the one that the bus calls watch. Loopback only.
#![cfg(target_os = "linux")]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};

const ALONE: &str = "scouting: { multicast: { enabled: false } }, listen: { endpoints: [] }";

/// An `apply --detach` that is killed when the test ends.
struct Apply(Child);

impl Drop for Apply {
    fn drop(&mut self) {
        // It may have ended already.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Stops whatever owner is left, so that a failed test leaves none behind.
struct Deployment(PathBuf);

impl Drop for Deployment {
    fn drop(&mut self) {
        // There is none left after a test that passed.
        let _ = reiny(&self.0).arg("stop").arg(".").output();
    }
}

fn reiny(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_reiny"));
    command.current_dir(root);
    command
}

fn apply(root: &Path, errors: &str) -> Result<Apply> {
    let child = reiny(root)
        .args(["apply", "--detach", "--ready-timeout", "60", "."])
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(root.join(errors))?)
        .spawn()?;
    Ok(Apply(child))
}

/// The module `node`, which idles.
fn module(root: &Path) -> Result<()> {
    std::fs::create_dir(root.join("bin"))?;
    std::fs::create_dir(root.join("node"))?;
    std::fs::write(
        root.join("node/main.yaml"),
        "version: 3\nin: {}\nout: {}\nrun:\n  provider: process\n  bin: idle\n",
    )?;
    std::fs::write(root.join("bin/idle"), "#!/bin/sh\nexec sleep 90\n")?;
    std::fs::set_permissions(
        root.join("bin/idle"),
        std::fs::Permissions::from_mode(0o755),
    )?;
    Ok(())
}

fn manifest(root: &Path, zenoh: &str) -> Result<()> {
    let name = root.file_name().context("temp name")?.to_string_lossy();
    std::fs::write(
        root.join("main.yaml"),
        format!(
            "version: 3\ndeployment: test-signal-{}\nproviders:\n  process:\n    type: process\n    \
             bin_dir: bin\n    zenoh_config: {zenoh}\nin: {{}}\nout: {{}}\nmodules:\n  node:\n    \
             source: node\n    in: {{}}\n    out: {{}}\n",
            name.trim_start_matches('.')
        ),
    )?;
    Ok(())
}

/// Neither gone nor waiting to be reaped.
fn running(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit(')')
            .next()
            .is_some_and(|rest| !rest.trim_start().starts_with('Z'))
    })
}

fn until<T>(limit: Duration, what: &str, mut look: impl FnMut() -> Option<T>) -> Result<T> {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(found) = look() {
            return Ok(found);
        }
        ensure!(Instant::now() < deadline, "no {what} after {limit:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// An owner that gives up before it has said it is there: `apply` says why, not only that.
#[test]
fn apply_says_why_the_owner_gave_up() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = std::fs::canonicalize(directory.path())?;
    module(&root)?;
    // An address that no host has, so the session cannot listen there.
    std::fs::write(
        root.join("elsewhere.json5"),
        "{ scouting: { multicast: { enabled: false } }, listen: { endpoints: [\"tcp/192.0.2.1:7\"] } }",
    )?;
    manifest(&root, "elsewhere.json5")?;
    let _deployment = Deployment(root.clone());
    let mut applying = apply(&root, "apply.log")?;
    let status = until(Duration::from_secs(60), "end of apply", || {
        applying.0.try_wait().ok().flatten()
    })?;
    ensure!(!status.success());
    let errors = std::fs::read_to_string(root.join("apply.log"))?;
    ensure!(
        errors.contains("owner exited before bootstrap") && errors.contains("192.0.2.1"),
        "apply said: {errors}"
    );
    Ok(())
}

#[test]
fn a_signalled_owner_gives_up_sessions_that_never_open() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = std::fs::canonicalize(directory.path())?;
    module(&root)?;
    std::fs::write(root.join("open.json5"), format!("{{ {ALONE} }}"))?;
    // Nothing listens there, and the session waits for it for ever.
    std::fs::write(
        root.join("never.json5"),
        format!(
            "{{ {ALONE}, connect: {{ endpoints: [\"tcp/127.0.0.1:1\"], timeout_ms: -1, \
             exit_on_failure: true }} }}"
        ),
    )?;
    manifest(&root, "open.json5")?;
    let _deployment = Deployment(root.clone());
    let first = apply(&root, "first.log")?;
    let (owner, module) = until(Duration::from_secs(30), "module", || {
        let status = reiny_launch::last_status(&root).ok().flatten()?;
        let module = status.modules.values().find_map(|module| module.pid)?;
        Some((status.owner_pid, module))
    })?;

    // A waiting `apply` would stop the deployment when its module is replaced. Its owner is
    // detached and stays.
    drop(first);
    manifest(&root, "never.json5")?;
    let mut second = apply(&root, "second.log")?;
    until(
        Duration::from_secs(30),
        "end of the replaced module",
        || (!running(module)).then_some(()),
    )?;
    // The sessions of the new plan are asked for right after that.
    std::thread::sleep(Duration::from_millis(500));
    ensure!(running(owner), "the owner ended by itself");
    let asked = Instant::now();
    ensure!(
        Command::new("kill")
            .args(["-TERM", &owner.to_string()])
            .status()?
            .success()
    );
    until(Duration::from_secs(60), "end of the owner", || {
        (!running(owner)).then_some(())
    })?;
    let took = asked.elapsed();
    println!("TABLE real-owner-signalled-while-opening: ends after {took:.1?}");
    ensure!(
        took < Duration::from_secs(10),
        "the owner ended after {took:?}"
    );
    until(Duration::from_secs(30), "end of the second apply", || {
        second.0.try_wait().ok().flatten()
    })?;
    let errors = std::fs::read_to_string(root.join("second.log"))?;
    ensure!(
        errors.contains("while its sessions were being opened"),
        "the session never hung: {errors}"
    );
    Ok(())
}
