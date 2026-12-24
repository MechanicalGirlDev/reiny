//! `reiny status` with an owner that does not answer: said within seconds, and nothing
//! claimed that is not known.
#![cfg(unix)]

use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use reiny_launch::{DeploymentPlan, DeploymentStatus};

/// An owner of one module, run by the test itself.
struct Owner {
    child: Child,
    root: PathBuf,
    module: Option<u32>,
    _directory: tempfile::TempDir,
}

impl Drop for Owner {
    fn drop(&mut self) {
        // Ended already in some tests.
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(module) = self.module {
            signal("-KILL", &format!("-{module}"));
        }
    }
}

fn signal(signal: &str, target: &str) -> bool {
    Command::new("kill")
        .args([signal, "--", target])
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn owner() -> Result<Owner> {
    let directory = tempfile::tempdir()?;
    let root = std::fs::canonicalize(directory.path())?;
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
    std::fs::write(
        root.join("z.json5"),
        "{ scouting: { multicast: { enabled: false } }, listen: { endpoints: [] } }",
    )?;
    let name = root.file_name().context("temp name")?.to_string_lossy();
    std::fs::write(
        root.join("main.yaml"),
        format!(
            "version: 3\ndeployment: test-status-{}\nproviders:\n  process:\n    type: process\n    \
             bin_dir: bin\n    zenoh_config: z.json5\nin: {{}}\nout: {{}}\nmodules:\n  node:\n    \
             source: node\n    in: {{}}\n    out: {{}}\n",
            name.trim_start_matches('.')
        ),
    )?;
    let prepared = DeploymentPlan::load(&root, false)?.prepare()?;
    std::fs::write(root.join("owner.json"), serde_json::to_vec(&prepared)?)?;
    let child = Command::new(env!("CARGO_BIN_EXE_reiny"))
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
    let deadline = Instant::now() + Duration::from_secs(60);
    while owner.module.is_none() {
        ensure!(Instant::now() < deadline, "no module");
        std::thread::sleep(Duration::from_millis(20));
        owner.module = reiny_launch::last_status(&owner.root)
            .ok()
            .flatten()
            .and_then(|status| status.modules.values().find_map(|module| module.pid));
    }
    Ok(owner)
}

impl Owner {
    /// Stopped, so that it holds its root and answers nothing.
    fn silent() -> Result<Self> {
        let owner = owner()?;
        ensure!(signal("-STOP", &owner.child.id().to_string()), "SIGSTOP");
        Ok(owner)
    }

    fn resume_after(&self, pause: Duration) -> std::thread::JoinHandle<bool> {
        let pid = self.child.id().to_string();
        std::thread::spawn(move || {
            std::thread::sleep(pause);
            signal("-CONT", &pid)
        })
    }
}

fn command(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_reiny"));
    command.current_dir(root).args(["status", ".", "--json"]);
    command
}

fn status(root: &Path) -> Result<(Output, Duration)> {
    let asked = Instant::now();
    let output = command(root).output()?;
    Ok((output, asked.elapsed()))
}

fn record(output: &Output) -> Result<DeploymentStatus> {
    serde_json::from_slice(&output.stdout).with_context(|| {
        format!(
            "stdout is not a record: {:?}; stderr: {}",
            String::from_utf8_lossy(&output.stdout),
            errors(output)
        )
    })
}

fn errors(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// An old record must not pass for the state of now.
#[test]
fn a_silent_owner_exits_1() -> Result<()> {
    let owner = Owner::silent()?;
    let (output, _) = status(&owner.root)?;
    ensure!(output.status.code() == Some(1), "{:?}", output.status);
    record(&output)?;
    Ok(())
}

#[test]
fn a_silent_owner_is_named() -> Result<()> {
    let owner = Owner::silent()?;
    let (output, took) = status(&owner.root)?;
    println!("TABLE status of a silent owner: {took:.1?}");
    ensure!(took < Duration::from_secs(45), "status took {took:?}");
    let said = errors(&output);
    ensure!(
        said.contains(&format!(
            "(pid {}) is running but did not answer",
            owner.child.id()
        )) && said.contains("its last record"),
        "stderr: {said}"
    );
    ensure!(record(&output)?.owner_pid == owner.child.id());
    Ok(())
}

/// Long before it gives up.
#[test]
fn a_silent_owner_is_said_to_be_silent_within_seconds() -> Result<()> {
    let owner = Owner::silent()?;
    let asked = Instant::now();
    let mut child = command(&owner.root)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut first = String::new();
    BufReader::new(child.stderr.take().context("stderr")?).read_line(&mut first)?;
    let took = asked.elapsed();
    child.kill()?;
    child.wait()?;
    println!("TABLE first word about a silent owner: {took:.1?}");
    ensure!(took < Duration::from_secs(15), "first word after {took:?}");
    ensure!(first.contains("has not answered for"), "stderr: {first}");
    Ok(())
}

/// An owner drops the questions that it has not read a moment before it lets go of its root,
/// however long they have waited by then.
#[test]
fn an_owner_that_ends_after_a_long_wait_is_waited_out() -> Result<()> {
    let mut owner = owner()?;
    owner.child.kill()?;
    owner.child.wait()?;
    // The test is that owner: it holds the root and takes one question.
    let lock = std::fs::File::open(owner.root.join(".reiny/owner.lock"))?;
    lock.lock()?;
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    std::fs::write(
        owner.root.join(".reiny/control.json"),
        format!(
            "{{\"version\":1,\"address\":\"{}\",\"token\":\"t\",\"owner_generation\":\"g\"}}",
            listener.local_addr()?
        ),
    )?;
    let ending = std::thread::spawn(move || -> std::io::Result<()> {
        let (question, _) = listener.accept()?;
        std::thread::sleep(Duration::from_secs(7));
        drop(listener);
        drop(question);
        std::thread::sleep(Duration::from_secs(1));
        drop(lock);
        Ok(())
    });
    let (output, took) = status(&owner.root)?;
    println!("TABLE status of an owner that ends after 8 s: {took:.1?}");
    ending
        .join()
        .map_err(|_| anyhow::anyhow!("the ending owner"))??;
    ensure!(output.status.success(), "{}", errors(&output));
    ensure!(
        !errors(&output).contains("a deployment owner is running"),
        "{}",
        errors(&output)
    );
    Ok(())
}

#[test]
fn an_owner_that_has_ended_is_not_waited_for() -> Result<()> {
    let mut owner = owner()?;
    owner.child.kill()?;
    owner.child.wait()?;
    let (output, took) = status(&owner.root)?;
    println!("TABLE status of a killed owner: {took:.1?}");
    ensure!(took < Duration::from_secs(4), "status took {took:?}");
    ensure!(output.status.success(), "{}", errors(&output));
    ensure!(!record(&output)?.owner_alive);
    ensure!(!errors(&output).contains("reiny status:"));
    Ok(())
}

/// An owner that stops modules one after another answers only when it has: waited for as
/// long as before.
#[test]
fn an_answer_that_comes_after_the_notice_is_taken() -> Result<()> {
    let owner = Owner::silent()?;
    let resume = owner.resume_after(Duration::from_secs(12));
    let (output, took) = status(&owner.root)?;
    println!("TABLE status of an owner busy for 12 s: {took:.1?}");
    ensure!(resume.join().is_ok_and(|resumed| resumed), "SIGCONT");
    ensure!(output.status.success(), "{}", errors(&output));
    ensure!(record(&output)?.owner_alive);
    ensure!(
        !errors(&output).contains("did not answer"),
        "{}",
        errors(&output)
    );
    Ok(())
}

/// A starting owner holds its root before it says how to reach it, and an ending one after it
/// has taken that back.
#[test]
fn an_owner_that_cannot_be_asked_is_not_taken_for_gone() -> Result<()> {
    let mut owner = owner()?;
    owner.child.kill()?;
    owner.child.wait()?;
    // The test holds the root as such an owner does.
    std::fs::remove_file(owner.root.join(".reiny/control.json"))?;
    let lock = std::fs::File::open(owner.root.join(".reiny/owner.lock"))?;
    lock.lock()?;
    let (output, took) = status(&owner.root)?;
    println!("TABLE status of an owner that cannot be asked: {took:.1?}");
    ensure!(took < Duration::from_secs(20), "status took {took:?}");
    ensure!(
        errors(&output).contains("a deployment owner is running"),
        "stderr: {}",
        errors(&output)
    );
    ensure!(
        !record(&output)?.owner_alive,
        "nothing says whose record that is"
    );

    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(1));
        drop(lock);
    });
    let (output, _) = status(&owner.root)?;
    ensure!(release.join().is_ok(), "release");
    ensure!(output.status.success(), "{}", errors(&output));
    ensure!(!errors(&output).contains("a deployment owner is running"));
    Ok(())
}

/// The process runs, whether or not it answers.
#[test]
fn a_silent_owner_is_reported_alive() -> Result<()> {
    let owner = Owner::silent()?;
    let (output, _) = status(&owner.root)?;
    ensure!(record(&output)?.owner_alive, "{}", errors(&output));
    Ok(())
}
