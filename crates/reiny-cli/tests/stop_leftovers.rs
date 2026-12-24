//! `reiny stop` where no owner is left to ask: what it stops of what a dead one left, how it
//! ends, and what it must not touch. The processes are stand-ins, with records written as the
//! SDK writes them. Every test has a lock directory of its own (`TMPDIR`), and signals go only
//! to processes it started.

#![cfg(target_os = "linux")]

use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};

const REINY: &str = env!("CARGO_BIN_EXE_reiny");
const PATIENCE: Duration = Duration::from_secs(60);
const NO_OWNER: &str = "deployment has no live owner";

fn private(path: &Path) -> Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(path)?;
    Ok(())
}

/// The fields of `/proc/<pid>/stat` after the program name.
fn stat(pid: u32) -> Option<Vec<String>> {
    let text = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fields = text.rsplit_once(')')?.1;
    Some(fields.split_ascii_whitespace().map(str::to_owned).collect())
}

fn running(pid: u32) -> bool {
    stat(pid).is_some_and(|fields| fields[0] != "Z")
}

fn said(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn finish(mut child: Child) -> Result<Output> {
    let deadline = Instant::now() + PATIENCE;
    while child.try_wait()?.is_none() {
        if Instant::now() >= deadline {
            child.kill()?;
            let output = child.wait_with_output()?;
            anyhow::bail!("the command did not end; it said:\n{}", said(&output));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(child.wait_with_output()?)
}

/// A directory of a deployment whose owner is gone.
#[derive(Clone)]
struct Root {
    path: PathBuf,
    /// The lock directory that all roots of one test share.
    temporary: PathBuf,
}

impl Root {
    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(REINY);
        command
            .args(arguments)
            .current_dir(&self.path)
            .env("TMPDIR", &self.temporary)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    fn stop(&self) -> Result<Output> {
        finish(self.command(&["stop", "."]).spawn()?)
    }

    fn shared(&self) -> Result<PathBuf> {
        let shared = self.temporary.join("reiny-deployment-owners-v1");
        private(&shared)?;
        Ok(shared)
    }

    /// The directory under this root where the owner of `token` had its processes recorded.
    fn local_records(&self, identity: &str, token: &str) -> Result<PathBuf> {
        let records = self.path.join(".reiny/records").join(identity).join(token);
        private(&records)?;
        Ok(records)
    }

    fn shared_records(&self, identity: &str, token: &str) -> Result<PathBuf> {
        let records = self
            .shared()?
            .join(format!("{identity}.records"))
            .join(token);
        private(&records)?;
        Ok(records)
    }

    /// Record `process` in both places, as its owner and itself do.
    fn record(&self, identity: &str, token: &str, process: &Stranded) -> Result<()> {
        process.record(&self.local_records(identity, token)?, token)?;
        process.record(&self.shared_records(identity, token)?, token)
    }
}

struct Sandbox {
    directory: tempfile::TempDir,
}

impl Sandbox {
    fn new() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        private(&directory.path().join("tmp"))?;
        Ok(Self { directory })
    }

    /// A token of this test alone: strays are looked for among all processes.
    fn token(&self, owner: &str) -> String {
        let name = self.directory.path().file_name().unwrap_or_default();
        format!("{}-{owner}", name.to_string_lossy().trim_start_matches('.'))
    }

    fn root(&self, name: &str) -> Result<Root> {
        let path = self.directory.path().join(name);
        std::fs::create_dir_all(&path)?;
        private(&path.join(".reiny"))?;
        Ok(Root {
            path,
            temporary: self.directory.path().join("tmp"),
        })
    }
}

/// A process that a dead owner left; killed should the test fail.
struct Stranded(Child);

impl Stranded {
    /// Run `script`, which says `ready` once it is as it should be.
    fn run(token: &str, script: &str) -> Result<Self> {
        let mut child = Command::new("sh")
            .args(["-c", script])
            .env("REINY_OWNER_TOKEN", token)
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut line = String::new();
        BufReader::new(child.stdout.take().context("no stdout")?).read_line(&mut line)?;
        ensure!(line == "ready\n", "the stand-in did not start: {line:?}");
        Ok(Self(child))
    }

    fn new(token: &str) -> Result<Self> {
        Self::run(token, "echo ready; exec sleep 300")
    }

    fn deaf(token: &str) -> Result<Self> {
        Self::run(token, "trap '' TERM; echo ready; exec sleep 300")
    }

    fn pid(&self) -> u32 {
        self.0.id()
    }

    fn running(&self) -> bool {
        running(self.pid())
    }

    fn record(&self, directory: &Path, token: &str) -> Result<()> {
        self.record_as(directory, token, 0, None)
    }

    /// A record that is off by `later` in the start time, or names another boot.
    fn record_as(
        &self,
        directory: &Path,
        token: &str,
        later: u64,
        boot: Option<&str>,
    ) -> Result<()> {
        let fields = stat(self.pid()).context("no stat")?;
        let start_time: u64 = fields[19].parse::<u64>()? + later;
        let running_boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        let record = serde_json::json!({
            "version": 1,
            "module": "driver",
            "token": token,
            "boot_id": boot.unwrap_or_else(|| running_boot.trim()),
            "pid": self.pid(),
            "start_time": start_time,
            "process_group": fields[2].parse::<u32>()?,
        });
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join(format!("{}-{start_time}.json", self.pid())))?
            .write_all(&serde_json::to_vec(&record)?)?;
        Ok(())
    }
}

impl Drop for Stranded {
    fn drop(&mut self) {
        // Not reaped yet, so the pid is still this process's.
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

fn held(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    file.lock()?;
    Ok(file)
}

#[test]
fn with_nothing_to_stop_it_fails_as_without_an_owner() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let empty = sandbox.root("empty")?;
    let output = empty.stop()?;
    ensure!(!output.status.success(), "{}", said(&output));
    ensure!(said(&output).contains(NO_OWNER), "{}", said(&output));

    let ended = sandbox.root("ended")?;
    let process = Stranded::new(&a)?;
    ended.record("same", &a, &process)?;
    let records = ended.local_records("same", &a)?;
    drop(process);
    let output = ended.stop()?;
    ensure!(!output.status.success(), "{}", said(&output));
    ensure!(said(&output).contains(NO_OWNER), "{}", said(&output));
    ensure!(!records.exists(), "the records of what ended stay");
    Ok(())
}

#[test]
fn what_a_dead_owner_left_is_stopped_and_that_is_success() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    let process = Stranded::new(&a)?;
    root.record("same", &a, &process)?;
    let output = root.stop()?;
    ensure!(output.status.success(), "{}", said(&output));
    let line = format!("left process pid {} (module driver)", process.pid());
    ensure!(said(&output).contains(&line), "{}", said(&output));
    ensure!(
        said(&output).contains("stopped by SIGTERM"),
        "{}",
        said(&output)
    );
    ensure!(!process.running());
    Ok(())
}

/// A module that the owner's pipe reached ends during the look: it was left, and it is gone.
#[test]
fn what_ends_while_stop_looks_is_named_and_counts() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    let process = Stranded::run(&a, "echo ready; exec sleep 1.5")?;
    root.record("same", &a, &process)?;
    let output = root.stop()?;
    ensure!(output.status.success(), "{}", said(&output));
    let line = format!(
        "left process pid {} (module driver) ended by itself",
        process.pid()
    );
    ensure!(said(&output).contains(&line), "{}", said(&output));
    Ok(())
}

/// Names are compared only with a running owner: here the records of the directory count.
#[test]
fn without_an_owner_any_file_stops_what_its_directory_records() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    std::fs::write(
        root.path.join("other.yaml"),
        "version: 3\ndeployment: other\n",
    )?;
    let process = Stranded::new(&a)?;
    root.record("same", &a, &process)?;
    let output = finish(root.command(&["stop", "other.yaml"]).spawn()?)?;
    ensure!(output.status.success(), "{}", said(&output));
    ensure!(!process.running());
    Ok(())
}

/// The lock directory holds the records of every root of a deployment.
#[test]
fn only_what_this_directory_records_is_touched() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let b = sandbox.token("b");
    let first = sandbox.root("first")?;
    let elsewhere = Stranded::new(&a)?;
    first.record("same", &a, &elsewhere)?;

    let without = sandbox.root("without")?;
    let output = without.stop()?;
    ensure!(!output.status.success(), "{}", said(&output));
    ensure!(
        elsewhere.running(),
        "stopped from a directory without records"
    );

    let second = sandbox.root("second")?;
    let here = Stranded::new(&b)?;
    second.record("same", &b, &here)?;
    let output = second.stop()?;
    ensure!(output.status.success(), "{}", said(&output));
    ensure!(!here.running());
    ensure!(
        elsewhere.running(),
        "another directory's process: {}",
        said(&output)
    );
    Ok(())
}

/// The owner may only have managed to record in the lock directory.
#[test]
fn the_shared_copy_of_a_record_of_this_directory_counts() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    let process = Stranded::new(&a)?;
    root.local_records("same", &a)?;
    process.record(&root.shared_records("same", &a)?, &a)?;
    let output = root.stop()?;
    ensure!(output.status.success(), "{}", said(&output));
    ensure!(!process.running());
    Ok(())
}

/// A copied directory carries the records of an owner that may well be running.
#[test]
fn while_an_owner_of_the_deployment_runs_nothing_of_it_is_touched() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let original = sandbox.root("original")?;
    let process = Stranded::new(&a)?;
    original.record("same", &a, &process)?;
    let copy = sandbox.root("copy")?;
    process.record(&copy.local_records("same", &a)?, &a)?;
    let _owner = held(&original.shared()?.join("same.lock"))?;

    let output = copy.stop()?;
    ensure!(
        process.running(),
        "a running owner's process: {}",
        said(&output)
    );
    ensure!(!output.status.success(), "{}", said(&output));
    ensure!(
        said(&output).contains("an owner of this deployment is running"),
        "{}",
        said(&output)
    );
    Ok(())
}

#[test]
fn nothing_is_touched_while_the_directory_has_an_owner() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    let process = Stranded::new(&a)?;
    root.record("same", &a, &process)?;
    let _owner = held(&root.path.join(".reiny/owner.lock"))?;
    let output = root.stop()?;
    ensure!(!output.status.success(), "{}", said(&output));
    ensure!(
        said(&output).contains("may still be running"),
        "{}",
        said(&output)
    );
    ensure!(process.running());
    Ok(())
}

#[test]
fn another_process_under_a_recorded_pid_is_not_touched() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    for (name, later, boot) in [("start", 1, None), ("boot", 0, Some("another-boot"))] {
        let root = sandbox.root(name)?;
        let process = Stranded::new(&sandbox.token("stranger"))?;
        process.record_as(&root.local_records(name, &a)?, &a, later, boot)?;
        let output = root.stop()?;
        ensure!(process.running(), "{name}: {}", said(&output));
        ensure!(
            said(&output).contains(NO_OWNER),
            "{name}: {}",
            said(&output)
        );
    }
    Ok(())
}

#[test]
fn a_damaged_record_of_a_running_process_fails_the_stop_and_names_it() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    let process = Stranded::new(&a)?;
    let start = stat(process.pid()).context("no stat")?[19].clone();
    let records = root.local_records("same", &a)?;
    std::fs::write(records.join(format!("{}-{start}.json", process.pid())), "{")?;
    let output = root.stop()?;
    ensure!(!output.status.success(), "{}", said(&output));
    let name = format!("`kill {}`", process.pid());
    ensure!(said(&output).contains(&name), "{}", said(&output));
    ensure!(process.running());
    Ok(())
}

/// A log that cannot be written stands for a disk that does not answer.
#[test]
fn a_look_that_does_not_end_is_given_up() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    let process = Stranded::new(&a)?;
    root.record("same", &a, &process)?;
    ensure!(
        Command::new("mkfifo")
            .arg(root.path.join(".reiny/owner.log"))
            .status()?
            .success()
    );
    let output = root.stop()?;
    ensure!(!output.status.success(), "{}", said(&output));
    ensure!(
        said(&output).contains("did not finish"),
        "{}",
        said(&output)
    );
    ensure!(!process.running(), "what was certain was not stopped");
    Ok(())
}

#[test]
fn a_state_that_cannot_be_read_does_not_turn_a_stop_that_worked_into_a_failure() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    std::fs::write(root.path.join(".reiny/state.json"), "{")?;
    let process = Stranded::new(&a)?;
    root.record("same", &a, &process)?;
    let output = root.stop()?;
    ensure!(output.status.success(), "{}", said(&output));
    ensure!(!process.running());
    Ok(())
}

#[test]
fn two_stops_at_once_end_and_leave_nothing() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    let process = Stranded::deaf(&a)?;
    root.record("same", &a, &process)?;
    let first = root.command(&["stop", "."]).spawn()?;
    let second = root.command(&["stop", "."]).spawn()?;
    let outputs = [finish(first)?, finish(second)?];
    ensure!(!process.running());
    ensure!(
        outputs.iter().any(|output| output.status.success()),
        "{}\n{}",
        said(&outputs[0]),
        said(&outputs[1])
    );
    Ok(())
}

#[test]
fn a_stop_without_an_owner_is_still_noted_for_an_apply() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = sandbox.root("project")?;
    let process = Stranded::new(&a)?;
    root.record("same", &a, &process)?;
    root.stop()?;
    ensure!(root.path.join(".reiny/stop-request").is_file());
    Ok(())
}

/// A deployment of one module that says it ran and never becomes ready.
fn deployment(sandbox: &Sandbox, build: &str) -> Result<Root> {
    let root = sandbox.root("project")?;
    let port = std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port();
    let endpoint = format!("{{ exit_on_failure: false, endpoints: [\"tcp/127.0.0.1:{port}\"] }}");
    std::fs::write(
        root.path.join("zenoh.json5"),
        format!(
            "{{ mode: \"router\", scouting: {{ multicast: {{ enabled: false }}, gossip: {{ enabled: false }} }}, listen: {endpoint}, connect: {endpoint} }}\n"
        ),
    )?;
    let name = format!("stop-without-owner-{}-{port}", std::process::id());
    let binary = if build.is_empty() {
        "bin_dir: bin, "
    } else {
        ""
    };
    std::fs::write(
        root.path.join("main.yaml"),
        format!(
            "version: 3\ndeployment: {name}\ndomain: {name}\nproviders:\n  process: {{type: process, {binary}zenoh_config: zenoh.json5}}\nmodules:\n  worker: {{source: worker}}\n"
        ),
    )?;
    let module = root.path.join("worker");
    std::fs::create_dir(&module)?;
    std::fs::write(
        module.join("main.yaml"),
        format!("version: 3\nrun: {{provider: process, bin: worker}}\n{build}"),
    )?;
    let script = format!(
        "#!/bin/sh\n: > '{}'\nexec sleep 60\n",
        root.path.join("ran").display()
    );
    let written = root.path.join("worker.sh");
    std::fs::write(&written, script)?;
    std::fs::set_permissions(&written, std::fs::Permissions::from_mode(0o755))?;
    std::fs::create_dir(root.path.join("bin"))?;
    // A subprocess copy keeps this process from holding a write descriptor at exec.
    ensure!(
        Command::new("cp")
            .arg("-p")
            .arg(&written)
            .arg(root.path.join("bin/worker"))
            .status()?
            .success()
    );
    Ok(root)
}

fn eventually(mut done: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + PATIENCE;
    while !done()? {
        ensure!(Instant::now() < deadline, "timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

fn owned(root: &Root) -> Result<bool> {
    let Ok(file) = File::open(root.path.join(".reiny/owner.lock")) else {
        return Ok(false);
    };
    Ok(match file.try_lock_shared() {
        Ok(()) => {
            file.unlock()?;
            false
        }
        Err(_) => true,
    })
}

#[test]
fn a_stop_cancels_an_apply_in_preparation_and_stops_what_was_left() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let held_back = sandbox.directory.path().join("held-back");
    let build = format!(
        "build:\n  type: command\n  argv: [sh, -c, \": > '{0}'; exec sleep 300\"]\n  outputs: {{worker: never}}\n",
        held_back.display()
    );
    let root = deployment(&sandbox, &build)?;
    let process = Stranded::new(&a)?;
    root.record("same", &a, &process)?;

    let apply = root.command(&["apply", ".", "--detach"]).spawn()?;
    eventually(|| Ok(held_back.exists()))?;
    let output = root.stop()?;
    ensure!(output.status.success(), "{}", said(&output));
    ensure!(!process.running());
    let apply = finish(apply)?;
    ensure!(!apply.status.success(), "{}", said(&apply));
    ensure!(
        !root.path.join("ran").exists(),
        "the cancelled apply started"
    );
    ensure!(!owned(&root)?, "an owner is left");
    Ok(())
}

/// The stop arrives while the `apply` itself is stopping what was left.
#[test]
fn a_stop_while_apply_clears_what_was_left_lets_nothing_start() -> Result<()> {
    let sandbox = Sandbox::new()?;
    let a = sandbox.token("a");
    let root = deployment(&sandbox, "")?;
    // The name of its lock, which its records go by, is learnt from a first run.
    let first = finish(
        root.command(&["apply", ".", "--detach", "--ready-timeout", "2"])
            .spawn()?,
    )?;
    ensure!(!first.status.success(), "a shell script became ready");
    let identity = std::fs::read_dir(root.shared()?)?
        .filter_map(std::result::Result::ok)
        .find_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            name.strip_suffix(".lock").map(str::to_owned)
        })
        .context("no lock of the deployment")?;
    eventually(|| Ok(!owned(&root)?))?;
    if root.path.join("ran").exists() {
        std::fs::remove_file(root.path.join("ran"))?;
    }
    let process = Stranded::deaf(&a)?;
    root.record(&identity, &a, &process)?;

    let apply = root
        .command(&["apply", ".", "--detach", "--ready-timeout", "20"])
        .spawn()?;
    eventually(|| owned(&root))?;
    root.stop()?;
    let apply = finish(apply)?;
    ensure!(!apply.status.success(), "{}", said(&apply));
    ensure!(
        said(&apply).contains("stop"),
        "not said to be cancelled by the stop: {}",
        said(&apply)
    );
    ensure!(
        !root.path.join("ran").exists(),
        "a module was started after the stop"
    );
    ensure!(!process.running(), "what was left is still there");
    Ok(())
}
