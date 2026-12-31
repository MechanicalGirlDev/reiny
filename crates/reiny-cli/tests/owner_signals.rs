//! A signal that ends the deployment owner must end its modules too.
//!
//! The module is a shell script that never reports, so no bus traffic is needed.
#![cfg(unix)]
#![allow(clippy::expect_used, clippy::unwrap_used)] // tests may fail by panicking

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const REINY: &str = env!("CARGO_BIN_EXE_reiny");
const PATIENCE: Duration = Duration::from_secs(20);

/// Signal 0 only asks whether the process still exists.
fn signal(name: &str, pid: u32) -> bool {
    Command::new("kill")
        .args([name, &pid.to_string()])
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success()
}

fn eventually(mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + PATIENCE;
    while !done() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    true
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

/// A foreground `reiny run` of one module that records its pid.
struct Run {
    root: tempfile::TempDir,
    cli: Child,
}

impl Run {
    fn start() -> Self {
        Self::launch(Command::new(REINY))
    }

    /// As under `nohup`: the CLI, and so its owner, starts with SIGHUP ignored.
    fn start_with_hangup_ignored() -> Self {
        let mut shell = Command::new("sh");
        shell.args(["-c", "trap '' HUP; exec \"$0\" \"$@\"", REINY]);
        Self::launch(shell)
    }

    fn launch(mut command: Command) -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::fs::write(
            path.join("deployment.yaml"),
            format!(
                "version: 5\ndeployment: owner-signals-{}-{nanos}\nengine: zenoh\nengine_config: zenoh.json5\n\
                 providers:\n  process: {{bin_dir: bin}}\nmodules:\n  module: {{source: .}}\n",
                std::process::id()
            ),
        )
        .unwrap();
        std::fs::write(path.join("main.yaml"), "version: 5\nimpl: {bin: module}\n").unwrap();
        // Keep the test off the network.
        std::fs::write(
            path.join("zenoh.json5"),
            "{ scouting: { multicast: { enabled: false } }, listen: { endpoints: [\"tcp/127.0.0.1:0\"] } }\n",
        )
        .unwrap();
        std::fs::create_dir(path.join("bin")).unwrap();
        let script = path.join("module.sh");
        std::fs::write(&script, "#!/bin/sh\necho $$ > module.pid\nexec sleep 60\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        // A subprocess copy keeps this process from holding a write descriptor at exec.
        assert!(
            Command::new("cp")
                .arg("-p")
                .arg(&script)
                .arg(path.join("bin/module"))
                .status()
                .unwrap()
                .success()
        );
        let log = std::fs::File::create(path.join("cli.log")).unwrap();
        let cli = command
            .args(["run", ".", "--ready-timeout", "30"])
            .current_dir(path)
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        Self { root, cli }
    }

    fn module(&self) -> Option<u32> {
        read(&self.root.path().join("module.pid"))
            .trim()
            .parse()
            .ok()
    }

    fn state(&self) -> serde_json::Value {
        serde_json::from_str(&read(&self.root.path().join(".reiny/state.json"))).unwrap_or_default()
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        if self.cli.try_wait().unwrap().is_none() {
            signal("-INT", self.cli.id());
            if !eventually(|| self.cli.try_wait().unwrap().is_some()) {
                let _ = self.cli.kill();
                let _ = self.cli.wait();
            }
        }
        // Only the process this module recorded itself.
        if let Some(pid) = self.module()
            && signal("-0", pid)
        {
            signal("-KILL", pid);
        }
    }
}

fn owner_stops_in_order_on(how: &str) {
    let run = Run::start();
    assert!(
        eventually(|| run.module().is_some() && run.state()["owner_pid"].is_u64()),
        "module did not start: {}",
        read(&run.root.path().join("cli.log"))
    );
    let module = run.module().unwrap();
    let owner = u32::try_from(run.state()["owner_pid"].as_u64().unwrap()).unwrap();

    assert!(signal(how, owner));

    assert!(
        eventually(|| run.state()["phase"] == "stopped"),
        "after {how} the recorded state is {}, module {module} alive: {}",
        run.state()["phase"],
        signal("-0", module)
    );
    assert!(!signal("-0", module), "module {module} outlived {how}");
    assert!(!run.root.path().join(".reiny/control.json").exists());
}

#[test]
fn sigint_stops_the_owner_and_its_modules() {
    owner_stops_in_order_on("-INT");
}

#[test]
fn sigterm_stops_the_owner_and_its_modules() {
    owner_stops_in_order_on("-TERM");
}

#[test]
fn sighup_stops_the_owner_and_its_modules() {
    owner_stops_in_order_on("-HUP");
}

#[test]
fn an_ignored_sighup_stays_ignored_for_the_owner_and_its_modules() {
    let run = Run::start_with_hangup_ignored();
    assert!(
        eventually(|| run.module().is_some() && run.state()["owner_pid"].is_u64()),
        "module did not start: {}",
        read(&run.root.path().join("cli.log"))
    );
    let module = run.module().unwrap();
    let owner = u32::try_from(run.state()["owner_pid"].as_u64().unwrap()).unwrap();

    assert!(signal("-HUP", owner));
    assert!(signal("-HUP", module));
    // Nothing announces an ignored signal; a handled one stops well within this.
    std::thread::sleep(Duration::from_secs(2));

    assert!(signal("-0", owner), "the owner ended on an ignored SIGHUP");
    assert!(
        signal("-0", module),
        "the module ended on an ignored SIGHUP"
    );
    assert_ne!(run.state()["phase"], "stopped");
}
