//! Real CLI processes: a failed repeated apply leaves a running deployment alone.
#![cfg(unix)]

#[path = "apply_keep_running/closed_output.rs"]
mod closed_output;
#[cfg(target_os = "linux")]
#[path = "apply_keep_running/file_limit.rs"]
mod file_limit;
mod full_pipe;
#[path = "apply_keep_running/stuck_output.rs"]
mod stuck_output;

use std::io::{BufRead, BufReader, Read};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use reiny_engine_zenoh::zenoh::{self, Wait};
use reiny_launch::{DeploymentClient, DeploymentPhase, DeploymentStatus};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");
const PATIENCE: Duration = Duration::from_secs(30);
/// Long enough for a healthy module to become ready on a loaded machine.
const READY: &str = "20";
/// Short, for an apply that cannot become ready.
const NEVER_READY: &str = "4";
/// Time for a consumer to report before an apply that must fail gives up.
const MISMATCH: &str = "8";
const LEFT_RUNNING: &str = "so apply did not stop it";

#[derive(Clone, Copy)]
enum Behaviour {
    /// Delivers its readiness report and keeps running.
    Healthy,
    /// Exits before reporting.
    Broken,
    /// Exits before reporting the first time it is started, and is `Healthy` afterwards.
    BrokenOnce,
    /// Exits before reporting and suspends the deployment.
    BrokenAndSuspending,
    /// Keeps running without ever reporting.
    Silent,
    /// Healthy, publishing `value` with schema 1.
    Producer,
    /// Healthy, subscribing to `producer.value` with this schema.
    Consumer(u64),
    /// Like `Consumer`, but reports only once the file `report-now` exists.
    GatedConsumer(u64),
}

/// An `apply` still running; killed if the test fails before it exits.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None))
            && let Err(error) = self.0.kill().and_then(|()| self.0.wait().map(drop))
        {
            eprintln!("apply cleanup: {error}");
        }
    }
}

/// The manifest ports of `behaviour` and the readiness report that matches them.
fn ports(deployment: &str, namespace: &str, behaviour: Behaviour) -> (Value, Value) {
    let mut manifest = json!({});
    let mut report = json!({
        "version": 3, "fingerprint_version": 2, "namespace": namespace,
        "endpoint_namespace": namespace, "inputs": {}, "outputs": {},
    });
    let contract = json!({ "type": "t.Value" });
    match behaviour {
        Behaviour::Producer => {
            manifest["out"]["value"] = contract.clone();
            report["outputs"]["value"] = json!({
                "endpoint": {
                    "direction": "output",
                    "address": { "namespace": namespace, "port": "value" },
                },
                "type": "t.Value", "schema": 1, "contract": contract, "response": null,
            });
        }
        Behaviour::Consumer(schema) | Behaviour::GatedConsumer(schema) => {
            manifest["in"]["value"] = contract.clone();
            report["inputs"]["value"] = json!({
                "endpoint": {
                    "direction": "input",
                    "sources": [{ "namespace": format!("{deployment}/producer"), "port": "value" }],
                },
                "type": "t.Value", "schema": schema, "contract": contract, "response": null,
            });
        }
        _ => {}
    }
    (manifest, report)
}

struct Deployment {
    root: tempfile::TempDir,
    name: String,
    endpoint: String,
    session: zenoh::Session,
    ready: Vec<zenoh::liveliness::LivelinessToken>,
    /// What an owner that `apply` starts inherits.
    preload: Option<PathBuf>,
}

impl Drop for Deployment {
    fn drop(&mut self) {
        if let Ok(Some(client)) = DeploymentClient::find(self.root.path())
            && let Err(error) = client.stop()
        {
            eprintln!("deployment cleanup: {error:#}");
        }
    }
}

impl Deployment {
    fn new() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let name = format!(
            "keep-{}",
            root.path()
                .file_name()
                .context("temp directory")?
                .to_string_lossy()
                .trim_start_matches('.')
        );
        let mut config = zenoh::Config::default();
        for (key, value) in [
            ("listen/endpoints", "[\"tcp/127.0.0.1:0\"]"),
            ("scouting/multicast/enabled", "false"),
        ] {
            config
                .insert_json5(key, value)
                .map_err(anyhow::Error::msg)?;
        }
        let session = zenoh::open(config).wait().map_err(anyhow::Error::msg)?;
        let endpoint = session
            .info()
            .locators()
            .wait()
            .first()
            .map(ToString::to_string)
            .context("Zenoh listener")?;
        std::fs::create_dir(root.path().join("bin"))?;
        std::os::unix::fs::symlink("/bin/sh", root.path().join("bin/module"))?;
        std::fs::write(
            root.path().join("zenoh.json"),
            r#"{"listen":{"endpoints":[]},"scouting":{"multicast":{"enabled":false}}}"#,
        )?;
        Ok(Self {
            root,
            name,
            endpoint,
            session,
            ready: Vec::new(),
            preload: None,
        })
    }

    /// What the shell of a module of `describe` runs.
    fn script(&self, module: &str, behaviour: Behaviour, report: &Value) -> String {
        let deliver = format!(
            "printf %s '{report}' > \"$REINY_MODULE_REPORT.tmp\" && \
             mv \"$REINY_MODULE_REPORT.tmp\" \"$REINY_MODULE_REPORT\" && exec sleep 600"
        );
        let script = match behaviour {
            Behaviour::Healthy | Behaviour::Producer | Behaviour::Consumer(_) => deliver,
            Behaviour::GatedConsumer(_) => format!(
                "while [ ! -e '{}' ]; do sleep 0.01; done; {deliver}",
                self.report_gate().display()
            ),
            Behaviour::Broken | Behaviour::BrokenAndSuspending => "exit 7".into(),
            Behaviour::Silent => "exec sleep 600".into(),
            Behaviour::BrokenOnce => {
                let tried = self.root.path().join(format!("{module}.tried"));
                let tried = tried.display();
                format!("if [ -e '{tried}' ]; then {deliver}; else : > '{tried}'; exit 7; fi")
            }
        };
        // `exec` keeps the PID, so the file names the module process.
        let pid_file = self.pid_file(module);
        format!("echo $$ > '{}'; {script}", pid_file.display())
    }

    /// Declare the deployment `name` to consist of `modules`.
    fn describe_as(&mut self, name: &str, modules: &[(&str, Behaviour)]) -> Result<()> {
        let mut calls = serde_json::Map::new();
        for (module, behaviour) in modules {
            let namespace = format!("{name}/{module}");
            let (manifest, mut report) = ports(name, &namespace, *behaviour);
            report["version"] = 4.into();
            report["engine"] = "zenoh".into();
            let script = self.script(module, *behaviour, &report);
            let mut call = json!({
                "source": *module, "args": ["-c", script], "restart": "manual",
            });
            if matches!(behaviour, Behaviour::BrokenOnce) {
                call["restart"] = "on_failure".into();
            }
            if matches!(behaviour, Behaviour::BrokenAndSuspending) {
                call["on_failure"] = "suspend_deployment".into();
            }
            if matches!(
                behaviour,
                Behaviour::Consumer(_) | Behaviour::GatedConsumer(_)
            ) {
                call["in"]["value"] = "producer.value".into();
            }
            // The call says how it runs, the leaf what it is.
            let mut leaf = json!({"version": 5, "impl": {"bin": "module"}});
            for side in ["in", "out"] {
                if manifest.get(side).is_some() {
                    leaf[side]["value"] = manifest[side]["value"]["type"].clone();
                }
            }
            calls.insert((*module).into(), call);
            let directory = self.root.path().join(module);
            std::fs::create_dir_all(&directory)?;
            std::fs::write(directory.join("main.yaml"), serde_yaml::to_string(&leaf)?)?;
            let key = format!("reiny/v3/{}/{namespace}/@ready", self.name);
            self.ready.push(
                self.session
                    .liveliness()
                    .declare_token(key)
                    .wait()
                    .map_err(anyhow::Error::msg)?,
            );
        }
        self.write_engine_settings()?;
        let root = json!({
            "version": 5, "deployment": name, "domain": self.name,
            "engine": "zenoh", "engine_config": "engine.json",
            "providers": {"local": {"bin_dir": "bin"}},
            "modules": calls,
        });
        std::fs::write(
            self.root.path().join("main.yaml"),
            serde_yaml::to_string(&root)?,
        )?;
        Ok(())
    }

    /// Only `engine_config` says where the bus of a version 5 deployment is.
    fn write_engine_settings(&self) -> Result<()> {
        std::fs::write(
            self.root.path().join("engine.json"),
            json!({
                "connect": {"endpoints": [self.endpoint]},
                "scouting": {"multicast": {"enabled": false}}
            })
            .to_string(),
        )?;
        Ok(())
    }

    /// Change how the root calls `module`.
    fn edit_call(&self, module: &str, edit: impl FnOnce(&mut Value)) -> Result<()> {
        let path = self.root.path().join("main.yaml");
        let mut root: Value = serde_yaml::from_str(&std::fs::read_to_string(&path)?)?;
        edit(&mut root["modules"][module]);
        std::fs::write(path, serde_yaml::to_string(&root)?)?;
        Ok(())
    }

    /// Have `module` built by Cargo from a package whose build script runs `script`.
    fn build_slowly(&self, module: &str, script: &str) -> Result<()> {
        let path = self.root.path().join("main.yaml");
        let mut root: Value = serde_yaml::from_str(&std::fs::read_to_string(&path)?)?;
        root["providers"]["built"] = json!({"cargo": {"profile": "dev"}});
        for (name, call) in root["modules"].as_object_mut().context("modules")? {
            call["provider"] = if name == module { "built" } else { "local" }.into();
        }
        std::fs::write(path, serde_yaml::to_string(&root)?)?;
        let directory = self.root.path().join(module);
        std::fs::create_dir_all(directory.join("src"))?;
        for (file, text) in [
            (
                "Cargo.toml",
                "[package]\nname = \"module\"\nversion = \"0.0.0\"\nedition = \"2024\"\n\
                 [workspace]\n"
                    .to_owned(),
            ),
            // It stands for the shell, as `bin/module` does.
            (
                "src/main.rs",
                "fn main() {\n    use std::os::unix::process::CommandExt;\n    \
                 let arguments = std::env::args_os().skip(1);\n    \
                 panic!(\"{}\", std::process::Command::new(\"/bin/sh\").args(arguments).exec());\n}\n"
                    .to_owned(),
            ),
            (
                "build.rs",
                format!(
                    "fn main() {{\n    std::process::Command::new(\"/bin/sh\")\n        \
                     .args([\"-c\", {script:?}])\n        .status()\n        .unwrap();\n}}\n"
                ),
            ),
        ] {
            std::fs::write(directory.join(file), text)?;
        }
        let locked = Command::new(env!("CARGO"))
            .args(["generate-lockfile", "--offline"])
            .current_dir(directory)
            .output()?;
        ensure!(locked.status.success(), "{}", stderr(&locked));
        Ok(())
    }

    fn describe(&mut self, modules: &[(&str, Behaviour)]) -> Result<()> {
        let name = self.name.clone();
        self.describe_as(&name, modules)
    }

    fn report_gate(&self) -> PathBuf {
        self.root.path().join("report-now")
    }

    /// Identifies the plan the owner saved last; every admitted `apply` replaces it.
    fn saved_plan(&self) -> Result<u64> {
        let saved = self.root.path().join(".reiny/prepared.json");
        Ok(std::fs::metadata(saved)?.ino())
    }

    fn pid_file(&self, module: &str) -> PathBuf {
        self.root.path().join(format!("{module}.pid"))
    }

    /// The PID the last process of `module` wrote, even if it is gone.
    fn written_pid(&self, module: &str) -> Result<u32> {
        Ok(std::fs::read_to_string(self.pid_file(module))?
            .trim()
            .parse()?)
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(BIN);
        command.args(arguments).arg(self.root.path());
        command
    }

    fn apply(&self, ready_timeout: &str) -> Result<Output> {
        let mut command = self.command(&["apply", "--detach", "--ready-timeout", ready_timeout]);
        if let Some(preload) = &self.preload {
            command.env("LD_PRELOAD", preload);
        }
        Ok(command.output()?)
    }

    /// Apply one healthy module and return its PID.
    fn start_healthy(&mut self) -> Result<u32> {
        self.describe(&[("healthy", Behaviour::Healthy)])?;
        let applied = self.apply(READY)?;
        ensure!(
            applied.status.success(),
            "first apply: {}",
            stderr(&applied)
        );
        self.wait_recorded()?;
        self.pid(&self.status()?, "healthy")
    }

    /// The owner answers before a slow disk has its record: wait for that, before a test
    /// reads the record or puts something else in its place.
    fn wait_recorded(&self) -> Result<()> {
        wait_until("the record", || {
            let told = self.status()?.revision;
            Ok(reiny_launch::last_status(self.root.path())?
                .is_some_and(|record| record.revision == told))
        })
    }

    fn client(&self) -> Result<Option<DeploymentClient>> {
        DeploymentClient::find(self.root.path())
    }

    fn status(&self) -> Result<DeploymentStatus> {
        self.client()?.context("no live owner")?.status()
    }

    fn pid(&self, status: &DeploymentStatus, module: &str) -> Result<u32> {
        status
            .modules
            .get(&format!("{}/{module}", self.name))
            .and_then(|module| module.pid)
            .with_context(|| format!("{module} is not running: {status:?}"))
    }

    /// `reiny stop` ends the owner and the process of `pid`.
    fn stop_leaves_nothing(&self, pid: u32) -> Result<()> {
        let owner = self.status()?.owner_pid;
        let stopped = self.command(&["stop"]).output()?;
        ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
        assert!(self.client()?.is_none());
        assert!(!alive(pid)?);
        // The owner answers `stop` before its process has exited.
        wait_gone(owner)
    }
}

fn wait_gone(pid: u32) -> Result<()> {
    let deadline = Instant::now() + PATIENCE;
    while alive(pid)? {
        ensure!(Instant::now() < deadline, "process {pid} is still running");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

fn alive(pid: u32) -> Result<bool> {
    Ok(Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(Stdio::null())
        .status()?
        .success())
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn assert_left_running(deployment: &Deployment, failed: &Output, healthy: u32) -> Result<()> {
    let message = stderr(failed);
    assert!(!failed.status.success(), "{message}");
    assert!(message.contains(LEFT_RUNNING), "{message}");
    assert!(message.contains("reiny stop "), "{message}");
    assert_eq!(
        deployment.pid(&deployment.status()?, "healthy")?,
        healthy,
        "{message}"
    );
    assert!(alive(healthy)?);
    Ok(())
}

/// Has the first look of the owner at a new process come after it has had time to end, so
/// that a module which ends at once is found by the `apply` that starts it.
const LATE: &str = r#"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <sys/wait.h>
#include <unistd.h>

pid_t waitpid(pid_t pid, int *status, int options) {
  static pid_t (*real)(pid_t, int *, int);
  static pid_t seen[64];
  static int count;
  if (!real) real = dlsym(RTLD_NEXT, "waitpid");
  if ((options & WNOHANG) && pid > 0) {
    int i = 0;
    while (i < count && seen[i] != pid) i++;
    if (i == count && count < 64) {
      seen[count++] = pid;
      usleep(1500 * 1000);
    }
  }
  return real(pid, status, options);
}
"#;

/// A start that fails once and that a restart heals is no failure of the `apply`.
#[test]
fn a_start_that_a_restart_heals_ends_with_success() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let source = deployment.root.path().join("late.c");
    let shim = deployment.root.path().join("late.so");
    std::fs::write(&source, LATE)?;
    let built = std::process::Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .args([&shim, &source])
        .arg("-ldl")
        .status()?;
    ensure!(built.success(), "cc");
    deployment.preload = Some(shim);
    let healthy = deployment.start_healthy()?;
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("flaky", Behaviour::BrokenOnce),
    ])?;

    let applied = deployment.apply(READY)?;

    assert!(applied.status.success(), "{}", stderr(&applied));
    deployment.stop_leaves_nothing(healthy)
}

#[test]
fn a_first_apply_that_fails_stops_everything_it_started() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("broken", Behaviour::Broken),
    ])?;
    let failed = deployment.apply(NEVER_READY)?;
    let message = stderr(&failed);
    assert!(!failed.status.success(), "{message}");
    assert!(message.contains("exit status: 7"), "{message}");
    assert!(!message.contains(LEFT_RUNNING), "{message}");
    assert!(deployment.client()?.is_none());
    assert!(!alive(deployment.written_pid("healthy")?)?, "{message}");
    let last = reiny_launch::last_status(deployment.root.path())?.context("status")?;
    assert_eq!(last.phase, DeploymentPhase::Stopped);
    Ok(())
}

#[test]
fn a_failed_repeated_apply_leaves_the_running_modules() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("broken", Behaviour::Broken),
    ])?;
    let failed = deployment.apply(NEVER_READY)?;
    assert!(
        stderr(&failed).contains("exit status: 7"),
        "{}",
        stderr(&failed)
    );
    assert_left_running(&deployment, &failed, healthy)?;
    let broken = format!("{}/broken", deployment.name);
    assert_eq!(
        deployment.status()?.modules[&broken].phase,
        DeploymentPhase::Failed
    );
    deployment.stop_leaves_nothing(healthy)
}

#[test]
fn a_failed_foreground_apply_leaves_the_running_modules() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("broken", Behaviour::Broken),
    ])?;
    let failed = deployment
        .command(&["apply", "--ready-timeout", NEVER_READY])
        .output()?;
    assert_left_running(&deployment, &failed, healthy)?;
    deployment.stop_leaves_nothing(healthy)
}

#[test]
fn a_plan_the_owner_rejects_leaves_the_running_modules() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let renamed = format!("{}-renamed", deployment.name);
    deployment.describe_as(&renamed, &[("healthy", Behaviour::Healthy)])?;
    let failed = deployment.apply(READY)?;
    assert!(
        stderr(&failed).contains("apply cannot change owner root"),
        "{}",
        stderr(&failed)
    );
    assert_left_running(&deployment, &failed, healthy)?;
    deployment.stop_leaves_nothing(healthy)
}

/// An owner that cannot open its sessions ends before it takes the deployment.
#[test]
fn a_bus_that_cannot_be_opened_leaves_the_lock_and_the_records() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let records = ["owner.lock", "state.json", "prepared.json"]
        .map(|file| deployment.root.path().join(".reiny").join(file));
    let found = || {
        records.each_ref().map(|record| {
            let inode = std::fs::metadata(record).ok()?.ino();
            Some((inode, std::fs::read(record).ok()?))
        })
    };
    // Nobody can listen on an address that is not this computer's.
    let refused = |deployment: &Deployment| -> Result<()> {
        std::fs::write(
            deployment.root.path().join("engine.json"),
            r#"{"listen":{"endpoints":["tcp/192.0.2.1:7"]},"scouting":{"multicast":{"enabled":false}}}"#,
        )?;
        let failed = deployment.apply(READY)?;
        ensure!(
            !failed.status.success() && stderr(&failed).contains("192.0.2.1"),
            "apply: {}",
            stderr(&failed)
        );
        Ok(())
    };

    refused(&deployment)?;
    assert_eq!(found(), [None, None, None]);

    deployment.write_engine_settings()?;
    let applied = deployment.apply(READY)?;
    ensure!(applied.status.success(), "apply: {}", stderr(&applied));
    deployment.wait_recorded()?;
    let healthy = deployment.pid(&deployment.status()?, "healthy")?;
    deployment.stop_leaves_nothing(healthy)?;
    let before = found();
    assert!(before.iter().all(Option::is_some), "{records:?}");
    refused(&deployment)?;
    assert_eq!(found(), before);
    Ok(())
}

#[test]
fn a_module_that_suspends_the_deployment_still_stops_the_others() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("broken", Behaviour::BrokenAndSuspending),
    ])?;
    let failed = deployment.apply(NEVER_READY)?;
    let message = stderr(&failed);
    assert!(!failed.status.success());
    assert!(!message.contains(LEFT_RUNNING), "{message}");
    assert!(!alive(healthy)?, "{message}");
    // Nothing runs, so the owner ends as it did before.
    assert!(deployment.client()?.is_none(), "{message}");
    Ok(())
}

#[test]
fn an_added_consumer_with_another_schema_leaves_the_producer_running() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("producer", Behaviour::Producer)])?;
    let applied = deployment.apply(READY)?;
    ensure!(
        applied.status.success(),
        "first apply: {}",
        stderr(&applied)
    );
    let producer = deployment.pid(&deployment.status()?, "producer")?;

    deployment.describe(&[
        ("producer", Behaviour::Producer),
        ("consumer", Behaviour::Consumer(2)),
    ])?;
    let failed = deployment.apply(MISMATCH)?;
    let message = stderr(&failed);
    assert!(!failed.status.success(), "{message}");
    assert!(message.contains("schema mismatch"), "{message}");
    assert!(message.contains(LEFT_RUNNING), "{message}");
    let status = deployment.status()?;
    assert_eq!(deployment.pid(&status, "producer")?, producer, "{message}");
    let consumer = format!("{}/consumer", deployment.name);
    assert_eq!(status.modules[&consumer].phase, DeploymentPhase::Failed);
    assert!(!alive(deployment.written_pid("consumer")?)?);

    deployment.describe(&[
        ("producer", Behaviour::Producer),
        ("consumer", Behaviour::Consumer(1)),
    ])?;
    let corrected = deployment.apply(READY)?;
    ensure!(corrected.status.success(), "{}", stderr(&corrected));
    let status = deployment.status()?;
    assert_eq!(status.phase, DeploymentPhase::Ready);
    assert_eq!(deployment.pid(&status, "producer")?, producer);
    let consumer = deployment.pid(&status, "consumer")?;
    deployment.stop_leaves_nothing(producer)?;
    assert!(!alive(consumer)?);
    Ok(())
}

/// Repeating `apply` after a timeout must not turn the silent consumer into a module
/// that was running before, whose mismatch would take the producer down.
#[test]
fn repeating_apply_does_not_keep_a_consumer_that_never_reported() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("producer", Behaviour::Producer)])?;
    let applied = deployment.apply(READY)?;
    ensure!(
        applied.status.success(),
        "first apply: {}",
        stderr(&applied)
    );
    let producer = deployment.pid(&deployment.status()?, "producer")?;

    deployment.describe(&[
        ("producer", Behaviour::Producer),
        ("consumer", Behaviour::GatedConsumer(2)),
    ])?;
    let timed_out = deployment.apply(NEVER_READY)?;
    assert_eq!(
        deployment.pid(&deployment.status()?, "producer")?,
        producer,
        "{}",
        stderr(&timed_out)
    );

    let previous = deployment.saved_plan()?;
    let mut repeated = Running(
        deployment
            .command(&["apply", "--detach", "--ready-timeout", MISMATCH])
            .stderr(Stdio::piped())
            .spawn()?,
    );
    // The consumer reports only after the owner has admitted the repeated apply.
    let deadline = Instant::now() + PATIENCE;
    while deployment.saved_plan()? == previous {
        ensure!(
            Instant::now() < deadline,
            "the repeated apply was not admitted"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    std::fs::write(deployment.report_gate(), "")?;
    let mut message = String::new();
    repeated
        .0
        .stderr
        .take()
        .context("apply stderr")?
        .read_to_string(&mut message)?;
    assert!(!repeated.0.wait()?.success(), "{message}");
    assert!(message.contains("schema mismatch"), "{message}");
    assert!(message.contains(LEFT_RUNNING), "{message}");
    assert_eq!(
        deployment.pid(&deployment.status()?, "producer")?,
        producer,
        "{message}"
    );
    assert!(!alive(deployment.written_pid("consumer")?)?, "{message}");
    deployment.stop_leaves_nothing(producer)
}

/// An `apply` that is running; its stderr is collected once it exits.
fn spawn(deployment: &Deployment, arguments: &[&str]) -> Result<Running> {
    Ok(Running(
        deployment
            .command(arguments)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
    ))
}

fn signal(signal: &str, target: &str) -> Result<()> {
    Command::new("kill")
        .args([signal, "--", target])
        .stderr(Stdio::null())
        .status()?;
    Ok(())
}

/// The exit code and stderr of an interrupted `apply`.
fn finish(mut apply: Running) -> Result<(Option<i32>, String)> {
    let mut message = String::new();
    apply
        .0
        .stderr
        .take()
        .context("apply stderr")?
        .read_to_string(&mut message)?;
    Ok((apply.0.wait()?.code(), message))
}

fn wait_until(what: &str, mut done: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + PATIENCE;
    while !done()? {
        ensure!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

/// Wait until the repeated `apply` has started `module`.
fn wait_started(deployment: &Deployment, module: &str) -> Result<u32> {
    wait_until(module, || {
        Ok(deployment.pid(&deployment.status()?, module).is_ok())
    })?;
    deployment.pid(&deployment.status()?, module)
}

fn assert_cancelled_and_kept(code: Option<i32>, message: &str, plan: &str) {
    assert_eq!(code, Some(130), "{message}");
    assert!(message.contains("did not stop the deployment"), "{message}");
    assert!(message.contains(plan), "{message}");
    assert!(message.contains("reiny status "), "{message}");
    assert!(message.contains("reiny stop "), "{message}");
    assert!(!message.contains("preparation cancelled"), "{message}");
}

const APPLIED: &str = "the new plan was applied";
const WAITING: &str = "waiting for the owner to answer";

#[test]
fn ctrl_c_with_an_unanswering_owner_does_not_advise_stop() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid.to_string();
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("silent", Behaviour::Silent),
    ])?;
    let apply = spawn(&deployment, &["apply", "--ready-timeout", READY])?;
    wait_started(&deployment, "silent")?;
    signal("-STOP", &owner)?;
    signal("-INT", &apply.0.id().to_string())?;
    let finished = finish(apply);
    signal("-CONT", &owner)?;
    let (code, message) = finished?;
    assert_eq!(code, Some(130), "{message}");
    assert!(message.contains("the owner did not answer"), "{message}");
    assert!(
        message.contains("modules may still be running"),
        "{message}"
    );
    assert!(message.contains("cannot reach them"), "{message}");
    assert!(!message.contains("stop it with"), "{message}");
    deployment.stop_leaves_nothing(healthy)
}

/// Every wait for an owner that does not answer ends with Ctrl+C. `apply` looks for such an
/// owner up to three times, 30 s each: as it begins, to announce a full restart, and to
/// send the plan. A cancelled one looks once more, for its report.
#[test]
fn ctrl_c_ends_an_apply_at_once_although_the_owner_does_not_answer() -> Result<()> {
    for asking in [Duration::from_secs(1), Duration::from_secs(33)] {
        let mut deployment = Deployment::new()?;
        let healthy = deployment.start_healthy()?;
        let owner = deployment.status()?.owner_pid.to_string();
        signal("-STOP", &owner)?;
        let apply = spawn(
            &deployment,
            &["apply", "--detach", "--ready-timeout", READY],
        )?;
        std::thread::sleep(asking);
        let interrupted = Instant::now();
        signal("-INT", &apply.0.id().to_string())?;
        let finished = finish(apply);
        let took = interrupted.elapsed();
        signal("-CONT", &owner)?;
        let (code, message) = finished?;
        assert_eq!(code, Some(130), "{message}");
        assert!(
            took < Duration::from_secs(15),
            "after {asking:?}, Ctrl+C took {took:?}: {message}"
        );
        deployment.stop_leaves_nothing(healthy)?;
    }
    Ok(())
}

/// `--prepared` names no deployment root, so the current directory's is not its business.
#[test]
fn ctrl_c_while_loading_a_prepared_plan_reports_no_other_deployment() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let elsewhere = tempfile::tempdir()?;
    let prepared = elsewhere.path().join("prepared.json");
    ensure!(Command::new("mkfifo").arg(&prepared).status()?.success());
    let apply = Running(
        Command::new(BIN)
            .args(["apply", "--detach", "--prepared"])
            .arg(&prepared)
            .current_dir(deployment.root.path())
            .stderr(Stdio::piped())
            .spawn()?,
    );
    // Opens once `apply` reads the plan.
    let mut plan = std::fs::OpenOptions::new().write(true).open(&prepared)?;
    signal("-INT", &apply.0.id().to_string())?;
    std::thread::sleep(Duration::from_millis(500));
    std::io::Write::write_all(&mut plan, b"not a plan")?;
    drop(plan);
    let (code, message) = finish(apply)?;
    assert_eq!(code, Some(130), "{message}");
    assert!(!message.contains("did not stop"), "{message}");
    assert!(!message.contains("reiny stop"), "{message}");
    deployment.stop_leaves_nothing(healthy)
}

#[test]
fn ctrl_c_while_a_repeated_apply_waits_leaves_the_deployment() -> Result<()> {
    for (detach, interrupts) in [(true, 1), (false, 1), (true, 2)] {
        let mut deployment = Deployment::new()?;
        let healthy = deployment.start_healthy()?;
        let owner = deployment.status()?.owner_pid;
        deployment.describe(&[
            ("healthy", Behaviour::Healthy),
            ("silent", Behaviour::Silent),
        ])?;
        let mut arguments = vec!["apply", "--ready-timeout", READY];
        if detach {
            arguments.push("--detach");
        }
        let apply = spawn(&deployment, &arguments)?;
        let silent = wait_started(&deployment, "silent")?;
        for _ in 0..interrupts {
            signal("-INT", &apply.0.id().to_string())?;
        }
        let (code, message) = finish(apply)?;
        assert_cancelled_and_kept(code, &message, APPLIED);
        assert!(!message.contains(WAITING), "{message}");
        let status = deployment.status()?;
        assert_eq!(status.owner_pid, owner);
        assert_eq!(deployment.pid(&status, "healthy")?, healthy);
        assert_eq!(deployment.pid(&status, "silent")?, silent);
        assert!(alive(healthy)? && alive(silent)?);
        deployment.stop_leaves_nothing(healthy)?;
        assert!(!alive(silent)?);
    }
    Ok(())
}

#[test]
fn ctrl_c_while_a_repeated_apply_follows_is_reported_in_the_events() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let mut apply = spawn(
        &deployment,
        &["apply", "--events", "jsonl", "--ready-timeout", READY],
    )?;
    let mut events = BufReader::new(apply.0.stdout.take().context("events")?).lines();
    loop {
        let line = events.next().context("apply ended early")??;
        if serde_json::from_str::<Value>(&line)?["event"] == "ready" {
            break;
        }
    }
    signal("-INT", &apply.0.id().to_string())?;
    let last = events.last().context("finished event")??;
    let finished: Value = serde_json::from_str(&last)?;
    assert_eq!(finished["event"], "finished", "{last}");
    assert_eq!(finished["status"], "cancelled", "{last}");
    let error = finished["error"].as_str().unwrap_or_default();
    assert!(error.contains("did not stop the deployment"), "{last}");
    assert_eq!(finish(apply)?.0, Some(130));
    assert_eq!(deployment.pid(&deployment.status()?, "healthy")?, healthy);
    deployment.stop_leaves_nothing(healthy)
}

/// A script has no job control, so the owner started by its first `apply` would share
/// the process group, and receive Ctrl+C, unless it leads a group of its own.
#[test]
fn ctrl_c_to_the_whole_process_group_does_not_reach_the_owner() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let script = format!(
        "'{BIN}' apply --detach --ready-timeout {READY} \"$0\" >/dev/null && \
         exec '{BIN}' apply --events jsonl --ready-timeout {READY} \"$0\""
    );
    let mut shell = Running(
        Command::new("/bin/sh")
            .args(["-c", &script])
            .arg(deployment.root.path())
            .process_group(0)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
    );
    let mut events = BufReader::new(shell.0.stdout.take().context("events")?).lines();
    loop {
        let line = events.next().context("apply ended early")??;
        if serde_json::from_str::<Value>(&line)?["event"] == "ready" {
            break;
        }
    }
    let healthy = deployment.pid(&deployment.status()?, "healthy")?;
    signal("-INT", &format!("-{}", shell.0.id()))?;
    let (code, message) = finish(shell)?;
    assert_eq!(code, Some(130), "{message}");
    assert_eq!(deployment.pid(&deployment.status()?, "healthy")?, healthy);
    deployment.stop_leaves_nothing(healthy)
}

#[test]
fn ctrl_c_during_the_apply_request_reports_the_applied_plan() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("removed", Behaviour::Healthy),
    ])?;
    ensure!(deployment.apply(READY)?.status.success(), "first apply");
    let status = deployment.status()?;
    let healthy = deployment.pid(&status, "healthy")?;
    let removed = deployment.pid(&status, "removed")?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let apply = spawn(
        &deployment,
        &["apply", "--detach", "--ready-timeout", READY],
    )?;
    // The owner takes its stop grace to remove a module, before it answers.
    wait_until("the removal", || {
        Ok(reiny_launch::last_status(deployment.root.path())?
            .is_some_and(|status| status.phase == DeploymentPhase::Stopping))
    })?;
    signal("-INT", &apply.0.id().to_string())?;
    let (code, message) = finish(apply)?;
    assert_cancelled_and_kept(code, &message, APPLIED);
    assert!(message.contains(WAITING), "{message}");
    assert_eq!(deployment.pid(&deployment.status()?, "healthy")?, healthy);
    assert!(!alive(removed)?);
    deployment.stop_leaves_nothing(healthy)
}

#[test]
fn ctrl_c_while_building_leaves_the_new_plan_unapplied() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let building = deployment.root.path().join("building");
    let script = format!("touch '{}' && exec sleep 600", building.display());
    deployment.build_slowly("healthy", &script)?;
    let apply = spawn(
        &deployment,
        &["apply", "--detach", "--ready-timeout", READY],
    )?;
    wait_until("the builder", || Ok(building.exists()))?;
    signal("-INT", &apply.0.id().to_string())?;
    let (code, message) = finish(apply)?;
    assert_cancelled_and_kept(code, &message, "the new plan was not applied");
    assert_eq!(deployment.pid(&deployment.status()?, "healthy")?, healthy);
    deployment.stop_leaves_nothing(healthy)
}

/// The owner is paused before it can answer, so that Ctrl+C arrives while `apply` has no
/// endpoint to stop it through. Without one it would be killed, leaving its modules.
#[test]
fn ctrl_c_before_the_new_owner_answers_leaves_no_process() -> Result<()> {
    for detach in [true, false] {
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("silent", Behaviour::Silent)])?;
        let mut arguments = vec!["apply", "--events", "jsonl", "--ready-timeout", READY];
        if detach {
            arguments.push("--detach");
        }
        let mut apply = spawn(&deployment, &arguments)?;
        let mut events = BufReader::new(apply.0.stdout.take().context("events")?).lines();
        let owner = loop {
            let line = events.next().context("apply ended early")??;
            let event: Value = serde_json::from_str(&line)?;
            if event["event"] == "owner_listening" {
                break event["pid"].to_string();
            }
        };
        signal("-STOP", &owner)?;
        signal("-INT", &apply.0.id().to_string())?;
        std::thread::sleep(Duration::from_millis(500));
        signal("-CONT", &owner)?;
        events.for_each(drop);
        let (code, message) = finish(apply)?;
        assert_eq!(code, Some(130), "{message}");
        assert!(deployment.client()?.is_none());
        wait_gone(owner.parse()?)?;
        if let Ok(silent) = deployment.written_pid("silent") {
            wait_gone(silent)?;
        }
    }
    Ok(())
}

#[test]
fn ctrl_c_during_a_first_apply_cleans_up_everything() -> Result<()> {
    for arguments in [
        &["apply", "--detach", "--ready-timeout", READY][..],
        &["apply", "--ready-timeout", READY][..],
    ] {
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("silent", Behaviour::Silent)])?;
        let apply = spawn(&deployment, arguments)?;
        wait_until("the first apply", || {
            Ok(deployment.pid_file("silent").exists())
        })?;
        wait_until("its PID", || Ok(deployment.written_pid("silent").is_ok()))?;
        let silent = deployment.written_pid("silent")?;
        signal("-INT", &apply.0.id().to_string())?;
        let (code, message) = finish(apply)?;
        assert_eq!(code, Some(130), "{message}");
        assert!(!message.contains("did not stop"), "{message}");
        // Its own stop must not read as one from elsewhere.
        assert!(!message.contains("was stopped"), "{message}");
        assert!(deployment.client()?.is_none());
        wait_gone(silent)?;
    }
    Ok(())
}

/// A `stop` that comes while `apply` still waits for the first answer of the owner is as
/// good as one that comes later, whether that answer arrives soon after or not.
#[test]
fn reiny_stop_while_apply_asks_a_hung_owner_starts_nothing() -> Result<()> {
    for answers_after in [Duration::from_secs(2), Duration::from_secs(8)] {
        let mut deployment = Deployment::new()?;
        let healthy = deployment.start_healthy()?;
        let owner = deployment.status()?.owner_pid;
        signal("-STOP", &owner.to_string())?;
        let apply = spawn(
            &deployment,
            &["apply", "--detach", "--ready-timeout", READY],
        )?;
        std::thread::sleep(Duration::from_secs(3));
        let stop = spawn(&deployment, &["stop"])?;
        std::thread::sleep(answers_after);
        signal("-CONT", &owner.to_string())?;
        let (stopped, said) = finish(stop)?;
        assert_eq!(stopped, Some(0), "{said}");
        let (code, message) = finish(apply)?;
        assert_eq!(code, Some(130), "{answers_after:?}: {message}");
        wait_gone(healthy)?;
        wait_gone(owner)?;
        assert!(
            deployment.client()?.is_none(),
            "{answers_after:?}: started again"
        );
    }
    Ok(())
}

/// The plan file names the deployment, so a `stop` before it has arrived is found late.
#[test]
fn reiny_stop_while_apply_waits_for_its_prepared_file_starts_nothing() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    let root = deployment.root.path().to_owned();
    let prepared = reiny_in(&deployment, &["prepare", ".", "--out", "plan.json"]).output()?;
    ensure!(prepared.status.success(), "{}", stderr(&prepared));
    let plan = std::fs::read(root.join("plan.json"))?;
    let pipe = root.join("plan.pipe");
    ensure!(
        Command::new("mkfifo").arg(&pipe).status()?.success(),
        "mkfifo"
    );

    // A plan file names its deployment, so `apply` takes no path beside it.
    let apply = Running(
        reiny_in(
            &deployment,
            &[
                "apply",
                "--detach",
                "--prepared",
                "plan.pipe",
                "--ready-timeout",
                READY,
            ],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?,
    );
    // Opening to write returns once `apply` has opened the pipe to read it; an `apply` that
    // ends before that would leave it waiting.
    let (opened, writer) = std::sync::mpsc::channel();
    std::thread::spawn(move || opened.send(std::fs::OpenOptions::new().write(true).open(pipe)));
    let Ok(writer) = writer.recv_timeout(PATIENCE) else {
        let (code, message) = finish(apply)?;
        anyhow::bail!("apply did not read its prepared file: {code:?} {message}");
    };
    let mut writer = writer?;
    let (stopped, said) = finish(spawn(&deployment, &["stop"])?)?;
    assert_eq!(stopped, Some(0), "{said}");
    std::io::Write::write_all(&mut writer, &plan)?;
    drop(writer);

    let (code, message) = finish(apply)?;
    assert_eq!(code, Some(130), "{message}");
    wait_gone(healthy)?;
    wait_gone(owner)?;
    assert!(deployment.client()?.is_none(), "started again");
    Ok(())
}

/// A clock that was set back leaves a stop request dated ahead, which every prepared `apply`
/// takes for one of its own time: it says so, and one more `stop` renews the request. A stop
/// from before an `apply` began does not cancel it.
#[test]
fn a_stop_request_dated_later_than_now_refuses_a_prepared_apply_until_the_next_stop() -> Result<()>
{
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    let root = deployment.root.path().to_owned();
    let prepared = reiny_in(&deployment, &["prepare", ".", "--out", "plan.json"]).output()?;
    ensure!(prepared.status.success(), "{}", stderr(&prepared));
    let request = root.join(".reiny/stop-request");
    std::fs::write(&request, "an earlier stop")?;
    std::fs::File::options()
        .write(true)
        .open(&request)?
        .set_modified(std::time::SystemTime::now() + Duration::from_secs(3600))?;
    let apply = [
        "apply",
        "--detach",
        "--prepared",
        "plan.json",
        "--ready-timeout",
        READY,
    ];

    let refused = reiny_in(&deployment, &apply).output()?;
    let message = stderr(&refused);
    assert_eq!(refused.status.code(), Some(130), "{message}");
    for part in ["dated later than now", "`reiny stop` once more renews it"] {
        assert!(message.contains(part), "{part}: {message}");
    }
    assert!(alive(healthy)?, "the running deployment was stopped");

    let stopped = reiny_in(&deployment, &["stop"]).output()?;
    ensure!(stopped.status.success(), "{}", stderr(&stopped));
    wait_gone(owner)?;
    let applied = reiny_in(&deployment, &apply).output()?;
    ensure!(applied.status.success(), "{}", stderr(&applied));
    let again = deployment.status()?.owner_pid;
    let stopped = reiny_in(&deployment, &["stop"]).output()?;
    ensure!(stopped.status.success(), "{}", stderr(&stopped));
    wait_gone(again)
}

/// A clock that was set back leaves a stop request dated ahead of it, which reads as just
/// asked for. The `apply` it refuses says so, and another `reiny stop` renews the request.
#[test]
fn a_stop_request_dated_later_than_now_says_how_to_renew_it() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.start_healthy()?;
    let prepared = reiny_in(&deployment, &["prepare", ".", "--out", "plan.json"]).output()?;
    ensure!(prepared.status.success(), "{}", stderr(&prepared));
    let stopped = deployment.command(&["stop"]).output()?;
    ensure!(stopped.status.success(), "{}", stderr(&stopped));
    let note = deployment.root.path().join(".reiny/stop-request");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&note)?
        .set_modified(std::time::SystemTime::now() + Duration::from_secs(3600))?;
    let apply = [
        "apply",
        "--detach",
        "--prepared",
        "plan.json",
        "--ready-timeout",
        READY,
    ];

    let refused = reiny_in(&deployment, &apply).output()?;

    let message = stderr(&refused);
    assert_eq!(refused.status.code(), Some(130), "{message}");
    assert!(
        message.contains("dated later than now") && message.contains("`reiny stop` once more"),
        "{message}"
    );
    // Nothing runs, which `stop` reports as a failure; it renews the request all the same.
    let again = deployment.command(&["stop"]).output()?;
    assert!(
        stderr(&again).contains("no live owner"),
        "{}",
        stderr(&again)
    );
    let applied = reiny_in(&deployment, &apply).output()?;
    assert!(applied.status.success(), "{}", stderr(&applied));
    Ok(())
}

/// What a version 5 module of these tests does once started.
#[derive(Clone, Copy)]
enum Five {
    /// Reports the engine it is said to use, if any, and keeps running.
    Reports(Option<&'static str>),
    /// Keeps running without ever reporting.
    Silent,
    /// Ends as a program built with an older reiny does on bindings it does not know.
    Old,
}

impl Deployment {
    /// Declare a version 5 deployment of `modules` under the same name and directory, with
    /// `on_failure` for each. Only `engine_config` says where the bus is.
    fn describe_five(&mut self, modules: &[(&str, Five)], on_failure: &str) -> Result<()> {
        self.write_engine_settings()?;
        let root = self.root.path();
        let mut calls = serde_json::Map::new();
        for (module, behaviour) in modules {
            let namespace = format!("{}/{module}", self.name);
            let file = |extension: &str| root.join(format!("{module}.{extension}"));
            let body = match behaviour {
                Five::Reports(engine) => {
                    let (_, mut report) = ports(&self.name, &namespace, Behaviour::Healthy);
                    if let Some(engine) = engine {
                        report["version"] = 4.into();
                        report["engine"] = (*engine).into();
                    }
                    format!(
                        "printf %s '{report}' > \"$REINY_MODULE_REPORT.tmp\" && \
                         mv \"$REINY_MODULE_REPORT.tmp\" \"$REINY_MODULE_REPORT\" && exec sleep 600"
                    )
                }
                Five::Silent => "exec sleep 600".into(),
                Five::Old => "echo 'Error: unsupported module bindings version' >&2; exit 1".into(),
            };
            let script = format!(
                "echo $$ > '{}'; echo \"$0 $*\" >> '{}'; {body}",
                file("pid").display(),
                file("argv").display()
            );
            calls.insert(
                (*module).into(),
                json!({
                    "source": format!("{module}-five"), "args": ["-c", script],
                    "restart": "on_failure", "on_failure": on_failure,
                }),
            );
            let directory = root.join(format!("{module}-five"));
            std::fs::create_dir_all(&directory)?;
            std::fs::write(
                directory.join("main.yaml"),
                "version: 5\nimpl: {bin: module}\n",
            )?;
            let key = format!("reiny/v3/{}/{namespace}/@ready", self.name);
            self.ready.push(
                self.session
                    .liveliness()
                    .declare_token(key)
                    .wait()
                    .map_err(anyhow::Error::msg)?,
            );
        }
        std::fs::write(
            root.join("main.yaml"),
            serde_yaml::to_string(&json!({
                "version": 5, "deployment": self.name, "domain": self.name,
                "engine": "zenoh", "engine_config": "engine.json",
                "providers": {"local": {"bin_dir": "bin"}},
                "modules": Value::Object(calls),
            }))?,
        )?;
        Ok(())
    }

    fn starts(&self, module: &str) -> Result<usize> {
        Ok(
            std::fs::read_to_string(self.root.path().join(format!("{module}.argv")))?
                .lines()
                .count(),
        )
    }
}

#[test]
fn a_module_is_given_the_engine_its_settings_and_bindings_of_version_4() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe_five(&[("healthy", Five::Reports(Some("zenoh")))], "report")?;
    let applied = deployment.apply(READY)?;

    ensure!(applied.status.success(), "{}", stderr(&applied));
    let status = deployment.status()?;
    let pid = deployment.pid(&status, "healthy")?;
    let root = deployment.root.path();
    let arguments = std::fs::read_to_string(root.join("healthy.argv"))?;
    assert!(
        arguments.contains("--engine zenoh --engine-config "),
        "{arguments}"
    );
    assert!(!arguments.contains("--zenoh-config"), "{arguments}");
    let bindings = arguments
        .split_whitespace()
        .skip_while(|argument| *argument != "--module-bindings")
        .nth(1)
        .context("bindings")?;
    let bindings: Value = serde_json::from_slice(&std::fs::read(bindings)?)?;
    assert_eq!(bindings["version"], 4);
    deployment.stop_leaves_nothing(pid)
}

/// Another engine or none named: the module is stopped at once and not restarted, and what
/// ran beside it keeps running, as with any invalid report.
#[test]
fn a_module_that_reports_no_or_another_engine_never_becomes_ready() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = ("healthy", Five::Reports(Some("zenoh")));
    deployment.describe_five(&[healthy], "report")?;
    let applied = deployment.apply(READY)?;
    ensure!(applied.status.success(), "{}", stderr(&applied));
    let kept = deployment.pid(&deployment.status()?, "healthy")?;

    for (module, engine, told) in [
        ("other", Some("link"), "module reported `link`"),
        ("none", None, "module reported no engine id"),
    ] {
        deployment.describe_five(&[healthy, (module, Five::Reports(engine))], "report")?;

        let applied = deployment.apply(NEVER_READY)?;

        let message = stderr(&applied);
        assert!(!applied.status.success(), "{module}: {message}");
        assert!(
            message.contains("configures engine `zenoh`") && message.contains(told),
            "{module}: {message}"
        );
        wait_gone(deployment.written_pid(module)?)?;
        assert_eq!(deployment.starts(module)?, 1, "{module}");
        assert_eq!(deployment.pid(&deployment.status()?, "healthy")?, kept);
        assert!(alive(kept)?);
    }

    // Without a report it is never ready; the owner gives it up as it does any module.
    deployment.describe_five(&[healthy, ("silent", Five::Silent)], "report")?;
    let applied = deployment.apply(NEVER_READY)?;
    assert!(!applied.status.success(), "{}", stderr(&applied));
    let silent = deployment.written_pid("silent")?;
    let deadline = Instant::now() + PATIENCE * 3;
    while alive(silent)? {
        let phase = deployment.status()?.modules[&format!("{}/silent", deployment.name)].phase;
        ensure!(
            phase != DeploymentPhase::Ready,
            "a silent module became ready"
        );
        ensure!(
            Instant::now() < deadline,
            "the silent module is still running"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(alive(kept)?);
    deployment.stop_leaves_nothing(kept)
}

#[test]
fn a_wrong_engine_suspends_where_on_failure_says_so() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = ("healthy", Five::Reports(Some("zenoh")));
    deployment.describe_five(&[healthy], "report")?;
    let applied = deployment.apply(READY)?;
    ensure!(applied.status.success(), "{}", stderr(&applied));
    let kept = deployment.pid(&deployment.status()?, "healthy")?;
    deployment.describe_five(
        &[healthy, ("other", Five::Reports(Some("link")))],
        "suspend_deployment",
    )?;

    let applied = deployment.apply(NEVER_READY)?;

    assert!(!applied.status.success(), "{}", stderr(&applied));
    wait_gone(kept)?;
    wait_gone(deployment.written_pid("other")?)
}

/// A program of an older reiny ends on the bindings, before it opens anything.
#[test]
fn a_program_that_refuses_the_bindings_is_told_to_be_rebuilt() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe_five(&[("old", Five::Old)], "report")?;

    let applied = deployment.apply(READY)?;

    let message = stderr(&applied);
    assert!(!applied.status.success());
    assert!(
        message.contains("rebuild it with this release of reiny"),
        "{message}"
    );
    Ok(())
}

/// The advice to rebuild is for what a program of an older reiny says about the bindings of
/// a version 5 deployment, and for nothing else.
#[test]
fn only_a_refusal_of_version_5_bindings_is_told_to_be_rebuilt() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe_five(&[("broken", Five::Silent)], "report")?;
    let path = deployment.root.path().join("main.yaml");
    let mut manifest: Value = serde_yaml::from_slice(&std::fs::read(&path)?)?;
    let script = "exit 7";
    manifest["modules"]["broken"]["args"] = json!(["-c", script]);
    std::fs::write(&path, serde_yaml::to_string(&manifest)?)?;

    let applied = deployment.apply(READY)?;

    let message = stderr(&applied);
    assert!(!applied.status.success(), "{script}");
    assert!(message.contains("exit status: 7"), "{script}: {message}");
    assert!(!message.contains("rebuild"), "{script}: {message}");
    Ok(())
}

/// A prepared file is held to what the CLI can watch, as a manifest is.
#[test]
fn a_prepared_file_of_an_engine_the_cli_cannot_watch_is_refused() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    deployment.describe_five(&[("healthy", Five::Reports(Some("link")))], "report")?;
    let root = deployment.root.path().to_owned();
    let path = root.join("main.yaml");
    let text = std::fs::read_to_string(&path)?.replace("engine: zenoh", "engine: link");
    std::fs::write(&path, text)?;
    reiny_launch::DeploymentPlan::load(&root, false)?
        .prepare()?
        .write_file(&root.join("plan.json"))?;

    let refused = reiny_in(
        &deployment,
        &["apply", "--detach", "--prepared", "plan.json"],
    )
    .args(["--ready-timeout", READY])
    .output()?;

    assert!(!refused.status.success());
    let message = stderr(&refused);
    assert!(message.contains("only watch `zenoh`"), "{message}");
    assert!(alive(healthy)?, "{message}");
    deployment.stop_leaves_nothing(healthy)
}

/// The owner watches the bus that the `engine_config` names now, not the one it named.
#[test]
fn a_changed_engine_config_is_what_the_owner_watches() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = [("healthy", Five::Reports(Some("zenoh")))];
    deployment.describe_five(&healthy, "report")?;
    let applied = deployment.apply(READY)?;
    ensure!(applied.status.success(), "{}", stderr(&applied));
    let first = deployment.pid(&deployment.status()?, "healthy")?;

    // Another bus, on which alone the module is seen from now on.
    let mut other = Deployment::new()?;
    std::mem::swap(&mut deployment.session, &mut other.session);
    std::mem::swap(&mut deployment.endpoint, &mut other.endpoint);
    deployment.ready.clear();
    deployment.describe_five(&healthy, "report")?;
    let applied = deployment.apply(READY)?;

    ensure!(applied.status.success(), "{}", stderr(&applied));
    let again = deployment.pid(&deployment.status()?, "healthy")?;
    assert!(again != first && !alive(first)? && alive(again)?);
    deployment.stop_leaves_nothing(again)
}

/// A bundle that was moved is a deployment like any other: the engine of its modules is
/// checked, and `stop` ends it.
#[test]
fn a_moved_bundle_of_version_5_is_held_to_its_engine() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe_five(&[("healthy", Five::Reports(Some("zenoh")))], "report")?;
    let elsewhere = tempfile::tempdir()?;
    let made = elsewhere.path().join("made");
    let bundled = reiny_in(&deployment, &["bundle", ".", "--out"])
        .arg(&made)
        .output()?;
    ensure!(bundled.status.success(), "{}", stderr(&bundled));
    let moved = elsewhere.path().join("moved");
    std::fs::rename(&made, &moved)?;
    let launcher = |arguments: &[&str]| {
        Command::new(moved.join("reiny"))
            .args(arguments)
            .arg(&moved)
            .output()
    };

    let applied = launcher(&["apply", "--detach", "--ready-timeout", READY])?;

    ensure!(applied.status.success(), "{}", stderr(&applied));
    let pid = deployment.written_pid("healthy")?;
    let arguments = std::fs::read_to_string(deployment.root.path().join("healthy.argv"))?;
    let frozen = moved.canonicalize()?.join(".reiny/config");
    assert!(
        arguments.contains(&format!(
            "--engine zenoh --engine-config {}",
            frozen.display()
        )),
        "{arguments}"
    );
    let stopped = launcher(&["stop"])?;
    ensure!(stopped.status.success(), "{}", stderr(&stopped));
    wait_gone(pid)?;

    let root = moved.join("deployment.yaml");
    let text = std::fs::read_to_string(&root)?.replace(r#""engine":"zenoh""#, r#""engine":"link""#);
    std::fs::write(&root, text)?;
    let refused = launcher(&["apply", "--detach", "--ready-timeout", NEVER_READY])?;
    let message = stderr(&refused);
    let _ = launcher(&["stop"])?;
    assert!(!refused.status.success(), "{message}");
    assert!(message.contains("module reported `link`"), "{message}");
    Ok(())
}

/// The modules below a composite share a directory of binaries, each in its wrapper: bundling
/// that bundle wraps each native file again, and the result starts.
#[test]
fn a_bundle_of_a_bundle_of_two_binaries_starts() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe_five(&[], "report")?;
    let root = deployment.root.path().to_owned();
    let name = deployment.name.clone();
    std::fs::write(
        root.join("main.yaml"),
        format!(
            "version: 5\ndeployment: {name}\ndomain: {name}\nengine: zenoh\n\
             engine_config: engine.json\nproviders: {{local: {{bin_dir: two}}}}\n\
             modules: {{pair: {{source: pair}}}}\n"
        ),
    )?;
    for directory in ["pair", "ping", "pong", "two"] {
        std::fs::create_dir(root.join(directory))?;
    }
    std::fs::write(
        root.join("pair/main.yaml"),
        "version: 5\nmodules: {ping: {source: ../ping}, pong: {source: ../pong}}\n",
    )?;
    for bin in ["ping", "pong"] {
        std::fs::write(
            root.join(bin).join("main.yaml"),
            format!("version: 5\nimpl: {{bin: {bin}}}\n"),
        )?;
        let namespace = format!("{name}/pair/{bin}");
        let (_, mut report) = ports(&name, &namespace, Behaviour::Healthy);
        report["version"] = 4.into();
        report["engine"] = "zenoh".into();
        let script = root.join("two").join(bin);
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho $$ > '{}'\nprintf %s '{report}' > \"$REINY_MODULE_REPORT.tmp\" && \
                 mv \"$REINY_MODULE_REPORT.tmp\" \"$REINY_MODULE_REPORT\" && exec sleep 600\n",
                root.join(format!("{bin}.pid")).display()
            ),
        )?;
        std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755))?;
        deployment.ready.push(
            deployment
                .session
                .liveliness()
                .declare_token(format!("reiny/v3/{name}/{namespace}/@ready"))
                .wait()
                .map_err(anyhow::Error::msg)?,
        );
    }
    let elsewhere = tempfile::tempdir()?;
    let (once, twice) = (
        elsewhere.path().join("once"),
        elsewhere.path().join("twice"),
    );
    for (from, to) in [(&root, &once), (&once, &twice)] {
        let bundled = Command::new(BIN)
            .arg("bundle")
            .arg(from)
            .arg("--out")
            .arg(to)
            .output()?;
        ensure!(bundled.status.success(), "{}", stderr(&bundled));
    }
    // Each is wrapped again, once: nothing of the wrapper of the first bundle is left over.
    for bin in ["ping", "pong"] {
        let native = twice.join("bin/pair").join(format!("{bin}.runtime.so"));
        assert_eq!(
            std::fs::read(native)?,
            std::fs::read(root.join("two").join(bin))?
        );
        assert!(
            !twice
                .join("bin/pair")
                .join(format!("{bin}.runtime.so.runtime.so"))
                .exists()
        );
    }
    std::fs::remove_file(root.join("ping.pid")).ok();
    let launcher = |arguments: &[&str]| {
        Command::new(twice.join("reiny"))
            .args(arguments)
            .arg(&twice)
            .output()
    };

    let applied = launcher(&["apply", "--detach", "--ready-timeout", READY])?;

    ensure!(applied.status.success(), "{}", stderr(&applied));
    let pids = [
        deployment.written_pid("ping")?,
        deployment.written_pid("pong")?,
    ];
    let stopped = launcher(&["stop"])?;
    ensure!(stopped.status.success(), "{}", stderr(&stopped));
    for pid in pids {
        wait_gone(pid)?;
    }
    Ok(())
}

/// A host says why it ends in its own output only; `status` shows the last of it.
#[test]
fn a_host_that_ends_before_it_connects_shows_why() -> Result<()> {
    let deployment = Deployment::new()?;
    let root = deployment.root.path();
    std::fs::create_dir(root.join("part"))?;
    std::fs::write(
        root.join("part/main.yaml"),
        "version: 5\nimpl: {component: part, revision: \"1\"}\n",
    )?;
    let host = root.join("bin/host");
    std::fs::write(
        &host,
        format!(
            "#!/bin/sh\necho \"$*\" > '{}'\necho 'no such device here' >&2\nexit 3\n",
            root.join("host.argv").display()
        ),
    )?;
    std::fs::set_permissions(&host, std::os::unix::fs::PermissionsExt::from_mode(0o755))?;
    std::fs::write(
        root.join("main.yaml"),
        format!(
            "version: 5\ndeployment: {}\nengine: zenoh\nproviders: {{p: {{bin_dir: bin}}}}\n\
             hosts: {{h: {{bin: host}}}}\nmodules: {{part: {{source: part, host: h}}}}\n",
            deployment.name
        ),
    )?;

    let applied = deployment.apply(READY)?;

    let message = stderr(&applied);
    assert!(!applied.status.success());
    assert!(message.contains("no such device here"), "{message}");
    assert_eq!(
        std::fs::read_to_string(root.join("host.argv"))?.trim(),
        "--engine zenoh"
    );
    Ok(())
}

/// What the CLI cannot watch is refused before anything is built or started.
#[test]
fn an_engine_the_cli_cannot_watch_is_refused() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    deployment.describe_five(&[("healthy", Five::Reports(Some("link")))], "report")?;
    let path = deployment.root.path().join("main.yaml");
    let text = std::fs::read_to_string(&path)?.replace("engine: zenoh", "engine: link");
    std::fs::write(&path, text)?;

    for arguments in [&["plan"] as &[&str], &["apply", "--detach"]] {
        let refused = deployment.command(arguments).output()?;
        let message = stderr(&refused);
        assert!(!refused.status.success(), "{arguments:?}");
        assert!(
            message.contains("`link`") && message.contains("only watch `zenoh`"),
            "{arguments:?}: {message}"
        );
        assert!(alive(healthy)?, "{arguments:?}");
    }
    deployment.stop_leaves_nothing(healthy)
}

/// The message of an `apply` that a `reiny stop` overtook.
fn assert_cancelled_by_stop(code: Option<i32>, message: &str) {
    assert_eq!(code, Some(130), "{message}");
    assert!(message.contains("was stopped"), "{message}");
    assert!(!message.contains("did not stop"), "{message}");
    assert!(!message.contains("may still be running"), "{message}");
}

#[test]
fn reiny_stop_while_apply_replaces_a_module_cancels_it() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    // The owner asks the module to stop before it ends it, which shows when it does.
    let key = format!(
        "reiny/v3/{name}/{name}/healthy/@stop",
        name = deployment.name
    );
    let asked = deployment
        .session
        .declare_queryable(key)
        .wait()
        .map_err(anyhow::Error::msg)?;
    deployment.describe(&[("healthy", Behaviour::Producer)])?;
    let apply = spawn(
        &deployment,
        &["apply", "--detach", "--ready-timeout", READY],
    )?;
    ensure!(
        asked
            .recv_timeout(PATIENCE)
            .map_err(anyhow::Error::msg)?
            .is_some(),
        "the owner did not start replacing the module"
    );

    let stopped = deployment.command(&["stop"]).output()?;
    ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
    let (code, message) = finish(apply)?;
    assert_cancelled_by_stop(code, &message);
    wait_gone(healthy)?;
    assert!(deployment.client()?.is_none());
    Ok(())
}

#[test]
fn reiny_stop_while_apply_waits_for_readiness_cancels_it() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("silent", Behaviour::Silent),
    ])?;
    let apply = spawn(
        &deployment,
        &["apply", "--detach", "--ready-timeout", READY],
    )?;
    let silent = wait_started(&deployment, "silent")?;

    let stopped = deployment.command(&["stop"]).output()?;
    ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
    let (code, message) = finish(apply)?;
    assert_cancelled_by_stop(code, &message);
    wait_gone(healthy)?;
    wait_gone(silent)?;
    Ok(())
}

/// Declare the queryable that shows when the owner asks `healthy` to stop.
fn asked_to_stop(
    deployment: &Deployment,
) -> Result<zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>> {
    let key = format!(
        "reiny/v3/{name}/{name}/healthy/@stop",
        name = deployment.name
    );
    deployment
        .session
        .declare_queryable(key)
        .wait()
        .map_err(anyhow::Error::msg)
}

#[test]
fn reiny_stop_succeeds_while_a_foreground_and_a_replacing_apply_run() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let mut foreground = spawn(
        &deployment,
        &["apply", "--events", "jsonl", "--ready-timeout", READY],
    )?;
    let mut events = BufReader::new(foreground.0.stdout.take().context("events")?).lines();
    loop {
        let line = events.next().context("apply ended early")??;
        if serde_json::from_str::<Value>(&line)?["event"] == "ready" {
            break;
        }
    }
    let asked = asked_to_stop(&deployment)?;
    deployment.describe(&[("healthy", Behaviour::Producer)])?;
    let replacing = spawn(
        &deployment,
        &["apply", "--detach", "--ready-timeout", READY],
    )?;
    ensure!(
        asked
            .recv_timeout(PATIENCE)
            .map_err(anyhow::Error::msg)?
            .is_some(),
        "the owner did not start replacing the module"
    );

    let stopped = deployment.command(&["stop"]).output()?;

    ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
    events.for_each(drop);
    let (code, message) = finish(foreground)?;
    assert_eq!(code, Some(0), "{message}");
    let (code, message) = finish(replacing)?;
    assert_cancelled_by_stop(code, &message);
    Ok(())
}

#[test]
fn reiny_stop_succeeds_while_a_first_apply_waits_for_readiness() -> Result<()> {
    for _ in 0..5 {
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("silent", Behaviour::Silent)])?;
        let apply = spawn(
            &deployment,
            &["apply", "--detach", "--ready-timeout", READY],
        )?;
        // Not `wait_started`: a first apply's owner may not answer yet.
        wait_until("its PID", || Ok(deployment.written_pid("silent").is_ok()))?;
        let silent = deployment.written_pid("silent")?;

        let stopped = deployment.command(&["stop"]).output()?;

        ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
        finish(apply)?;
        wait_gone(silent)?;
    }
    Ok(())
}

#[test]
fn reiny_stop_with_an_unanswering_owner_says_that_it_may_still_run() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    signal("-STOP", &owner.to_string())?;
    let stopped = deployment.command(&["stop"]).output();
    signal("-CONT", &owner.to_string())?;
    let stopped = stopped?;

    let message = stderr(&stopped);
    assert!(!stopped.status.success(), "{message}");
    assert!(message.contains("may still be running"), "{message}");
    assert!(!message.contains("will not start"), "{message}");
    assert!(!message.contains("no live owner"), "{message}");
    // The request stays with the owner, which handles it once it runs again.
    wait_gone(healthy)?;
    wait_gone(owner)
}

#[test]
fn reiny_stop_where_nothing_is_recorded_promises_nothing() -> Result<()> {
    let empty = tempfile::tempdir()?;

    let stopped = Command::new(BIN).arg("stop").arg(empty.path()).output()?;

    let message = stderr(&stopped);
    assert!(!stopped.status.success(), "{message}");
    assert!(message.contains("nothing was stopped"), "{message}");
    assert!(!message.contains("will not start"), "{message}");
    assert!(!empty.path().join(".reiny").exists());
    Ok(())
}

/// A file system that hangs on the note must not hold back the stop: writing to a FIFO
/// that nobody reads blocks for ever.
#[test]
fn reiny_stop_does_not_wait_for_a_note_that_cannot_be_written() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    let note = deployment.root.path().join(".reiny/stop-request");
    ensure!(Command::new("mkfifo").arg(&note).status()?.success());
    let asked = Instant::now();
    let stop = Running(
        deployment
            .command(&["stop"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?,
    );

    wait_gone(healthy)?;
    // `stop` waits 5 s for its note, after the request and not before it.
    ensure!(
        asked.elapsed() < Duration::from_secs(6),
        "the stop took {:?}",
        asked.elapsed()
    );
    wait_gone(owner)?;
    let (code, message) = finish(stop)?;
    assert_eq!(code, Some(0), "{message}");
    assert!(message.contains("may not notice this stop"), "{message}");
    Ok(())
}

/// The `apply` that the stop cancels must not claim more than the stop does.
#[test]
fn an_apply_cancelled_by_a_stop_does_not_claim_that_an_unanswering_owner_stopped() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("silent", Behaviour::Silent),
    ])?;
    let apply = spawn(&deployment, &["apply", "--ready-timeout", READY])?;
    let silent = wait_started(&deployment, "silent")?;
    signal("-STOP", &owner.to_string())?;
    let stop = Running(
        deployment
            .command(&["stop"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?,
    );
    let finished = finish(apply);
    signal("-CONT", &owner.to_string())?;
    let (code, message) = finished?;

    assert_eq!(code, Some(130), "{message}");
    assert!(message.contains("may still be running"), "{message}");
    assert!(!message.contains("was stopped"), "{message}");
    drop(stop);
    deployment.command(&["stop"]).output()?;
    wait_gone(healthy)?;
    wait_gone(silent)
}

/// Delays `fsync`, as a slow disk does, in a process that preloads it.
#[cfg(target_os = "linux")]
const SLOW_FSYNC: &str = "
#define _GNU_SOURCE
#include <dlfcn.h>
#include <unistd.h>
int fsync(int fd) {
    int (*real)(int) = (int (*)(int))dlsym(RTLD_NEXT, \"fsync\");
    usleep(500000);
    return real(fd);
}
";

/// Whoever is told that the deployment is stopped must also find it recorded.
#[cfg(target_os = "linux")]
#[test]
fn a_successful_reiny_stop_has_recorded_the_stop() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let source = deployment.root.path().join("slow.c");
    let library = deployment.root.path().join("slow.so");
    std::fs::write(&source, SLOW_FSYNC)?;
    let compiled = Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .arg(&library)
        .arg(&source)
        .arg("-ldl")
        .status()?;
    ensure!(compiled.success(), "compiling the slow disk");
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    // The owner inherits the slow disk from the `apply` that starts it.
    let applied = deployment
        .command(&["apply", "--detach", "--ready-timeout", READY])
        .env("LD_PRELOAD", &library)
        .output()?;
    ensure!(applied.status.success(), "apply: {}", stderr(&applied));

    let stopped = deployment.command(&["stop"]).output()?;
    ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));

    let recorded = reiny_launch::last_status(deployment.root.path())?.context("no record")?;
    assert_eq!(recorded.phase, DeploymentPhase::Stopped);
    Ok(())
}

/// The owner's lock explains why a stop failed; it never holds the request back.
#[test]
fn reiny_stop_stops_without_a_usable_owner_lock() -> Result<()> {
    for removed in [false, true] {
        let mut deployment = Deployment::new()?;
        let healthy = deployment.start_healthy()?;
        let owner = deployment.status()?.owner_pid;
        let lock = deployment.root.path().join(".reiny/owner.lock");
        if removed {
            std::fs::remove_file(&lock)?;
        } else {
            std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o400))?;
        }

        let stopped = deployment.command(&["stop"]).output()?;

        ensure!(
            stopped.status.success(),
            "lock removed: {removed}: {}",
            stderr(&stopped)
        );
        wait_gone(healthy)?;
        wait_gone(owner)?;
    }
    Ok(())
}

/// Like a card that was remounted read-only, which is when a robot has to be stopped.
#[test]
fn reiny_stop_reaches_the_owner_when_nothing_can_be_written() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    let cache = deployment.root.path().join(".reiny");
    let writable = std::fs::metadata(&cache)?.permissions();
    std::fs::set_permissions(&cache, std::fs::Permissions::from_mode(0o500))?;
    if std::fs::write(cache.join("probe"), "").is_ok() {
        std::fs::set_permissions(&cache, writable)?;
        println!("skipped: this user writes whatever the mode says");
        return deployment.stop_leaves_nothing(healthy);
    }

    let stopped = deployment.command(&["stop"]).output();
    let ended = wait_gone(healthy).and_then(|()| wait_gone(owner));
    std::fs::set_permissions(&cache, writable)?;

    stopped?;
    ended
}

/// The cleanup of an `apply` that a stop cancelled must not read as another stop to an
/// `apply` that has begun since, as in `reiny stop; reiny apply`.
#[test]
fn the_cleanup_of_a_stopped_apply_does_not_cancel_the_next_one() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("silent", Behaviour::Silent)])?;
    let arguments = ["apply", "--detach", "--ready-timeout", READY];
    let first = spawn(&deployment, &arguments)?;
    let started = || Ok(deployment.written_pid("silent").is_ok());
    wait_until("the first module", started)?;
    std::thread::sleep(Duration::from_millis(500));
    // Held back, so that its cleanup comes late.
    let held = first.0.id().to_string();
    signal("-STOP", &held)?;
    let stopped = deployment.command(&["stop"]).output();
    let next = stopped.map_err(anyhow::Error::from).and_then(|stopped| {
        ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
        std::fs::remove_file(deployment.pid_file("silent"))?;
        let next = spawn(&deployment, &arguments)?;
        wait_until("the next module", started)?;
        Ok(next)
    });
    signal("-CONT", &held)?;
    let mut next = next?;
    let (code, message) = finish(first)?;
    assert_cancelled_by_stop_of_another(code, &message);
    let module = deployment.written_pid("silent")?;

    // Longer than an apply takes to notice a stop.
    std::thread::sleep(Duration::from_secs(1));

    let ended = next.0.try_wait()?;
    assert!(
        ended.is_none() && alive(module)?,
        "the next apply was cancelled: {ended:?}"
    );
    let stopped = deployment.command(&["stop"]).output()?;
    ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
    finish(next)?;
    wait_gone(module)
}

/// Like `assert_cancelled_by_stop`, when the deployment runs again by the time it says so.
fn assert_cancelled_by_stop_of_another(code: Option<i32>, message: &str) {
    assert_eq!(code, Some(130), "{message}");
    assert!(
        message.contains("a stop was asked for") || message.contains("was stopped"),
        "{message}"
    );
}

/// `reiny` run inside the deployment directory, with exactly these arguments.
fn reiny_in(deployment: &Deployment, arguments: &[&str]) -> Command {
    let mut command = Command::new(BIN);
    command.args(arguments).current_dir(deployment.root.path());
    command
}

/// Another deployment's manifest beside the running one must not stop it.
#[test]
fn stop_with_the_manifest_of_another_deployment_is_refused() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let root = deployment.root.path().to_owned();
    let main = std::fs::read_to_string(root.join("main.yaml"))?;
    std::fs::write(root.join("sim.yaml"), main.replace(&deployment.name, "sim"))?;
    let refused = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;
    let message = stderr(&refused);
    assert_eq!(refused.status.code(), Some(1), "{message}");
    assert_eq!(refused.stdout, [] as [u8; 0]);
    let running = format!("'{}'", deployment.name);
    let command = format!("`reiny stop {}`", std::fs::canonicalize(&root)?.display());
    for part in ["'sim'", &running, "nothing was stopped", &command] {
        assert!(message.contains(part), "{part}: {message}");
    }
    assert!(alive(healthy)?);
    assert_eq!(deployment.pid(&deployment.status()?, "healthy")?, healthy);
    let owner = deployment.status()?.owner_pid;
    let stopped = reiny_in(&deployment, &["stop", "main.yaml"]).output()?;
    assert!(stopped.status.success(), "{}", stderr(&stopped));
    assert!(stderr(&stopped).is_empty(), "{}", stderr(&stopped));
    assert!(!alive(healthy)?);
    wait_gone(owner)
}

/// Stopping never gets harder: a file that cannot name a deployment stops what runs.
#[test]
fn stop_with_a_file_that_names_no_deployment_still_stops() -> Result<()> {
    for (label, content) in [
        ("broken", &b"version: 3\ndeployment: [\n"[..]),
        (
            "unnamed",
            b"version: 3\nrun: {provider: local, bin: module}\n",
        ),
        ("twice", b"deployment: sim\ndeployment: sim\n"),
        ("binary", b"\xff\xfe"),
        ("empty", b"deployment: ''\n"),
        ("doubled", b"deployment: sim\nversion: 3\nversion: 3\n"),
        ("unreadable", b"deployment: sim\n"),
    ] {
        let mut deployment = Deployment::new()?;
        let healthy = deployment.start_healthy()?;
        let other = deployment.root.path().join("other.yaml");
        std::fs::write(&other, content)?;
        if label == "unreadable" {
            std::fs::set_permissions(&other, std::os::unix::fs::PermissionsExt::from_mode(0o000))?;
            if std::fs::read(&other).is_ok() {
                // Permissions do not hold this user back.
                continue;
            }
        }
        let owner = deployment.status()?.owner_pid;
        let stopped = reiny_in(&deployment, &["stop", "other.yaml"]).output()?;
        assert!(stopped.status.success(), "{label}: {}", stderr(&stopped));
        assert!(
            stderr(&stopped).contains("warning:"),
            "{label}: {}",
            stderr(&stopped)
        );
        assert!(!alive(healthy)?, "{label}");
        wait_gone(owner)?;
    }
    Ok(())
}

#[test]
fn stop_with_a_manifest_during_an_apply() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    deployment.describe(&[
        ("healthy", Behaviour::Healthy),
        ("silent", Behaviour::Silent),
    ])?;
    let root = deployment.root.path().to_owned();
    let main = std::fs::read_to_string(root.join("main.yaml"))?;
    std::fs::write(root.join("sim.yaml"), main.replace(&deployment.name, "sim"))?;
    let apply = spawn(&deployment, &["apply", "--ready-timeout", READY])?;
    let silent = wait_started(&deployment, "silent")?;
    let owner = deployment.status()?.owner_pid;
    let refused = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;
    assert_eq!(refused.status.code(), Some(1), "{}", stderr(&refused));
    assert!(alive(healthy)? && alive(silent)?);
    let stopped = reiny_in(&deployment, &["stop", "main.yaml"]).output()?;
    assert!(stopped.status.success(), "{}", stderr(&stopped));
    assert!(!alive(healthy)? && !alive(silent)?);
    finish(apply)?;
    wait_gone(owner)
}

/// The loader reads `deployment: 2` as the name "2", so `stop` has to as well.
#[test]
fn stop_reads_the_deployment_name_as_the_loader_does() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let other = deployment.root.path().join("other.yaml");
    for name in ["2", "true", "1.5"] {
        std::fs::write(&other, format!("version: 5\ndeployment: {name}\n"))?;
        let refused = reiny_in(&deployment, &["stop", "other.yaml"]).output()?;
        let message = stderr(&refused);
        assert_eq!(refused.status.code(), Some(1), "{name}: {message}");
        assert!(message.contains(&format!("'{name}'")), "{message}");
        assert!(alive(healthy)?);
    }
    // A directory is not a manifest: nothing to compare and nothing to warn about.
    let owner = deployment.status()?.owner_pid;
    let stopped = reiny_in(&deployment, &["stop", "."]).output()?;
    assert!(stopped.status.success(), "{}", stderr(&stopped));
    assert!(stderr(&stopped).is_empty(), "{}", stderr(&stopped));
    wait_gone(owner)
}

/// The note that a stop leaves for an `apply`, if one was ever left.
fn note_of(deployment: &Deployment) -> Option<Vec<u8>> {
    std::fs::read(deployment.root.path().join(".reiny/stop-request")).ok()
}

/// Write `sim.yaml`: the manifest of the deployment under another name.
fn write_other_manifest(deployment: &Deployment) -> Result<()> {
    let root = deployment.root.path();
    let main = std::fs::read_to_string(root.join("main.yaml"))?;
    std::fs::write(root.join("sim.yaml"), main.replace(&deployment.name, "sim"))?;
    Ok(())
}

/// Start an `apply` of the module `healthy` that stays in its build until `go` exists.
fn apply_held_in_its_build(deployment: &Deployment) -> Result<Running> {
    let root = deployment.root.path();
    let building = root.join("building");
    let script = format!(
        "touch '{0}'; while [ -e '{0}' ] && [ ! -e '{1}' ]; do sleep 0.05; done; cp -L /bin/sh module && printf x >> module",
        building.display(),
        root.join("go").display()
    );
    deployment.build_slowly("healthy", &script)?;
    let apply = spawn(deployment, &["apply", "--detach", "--ready-timeout", READY])?;
    wait_until("the builder", || Ok(building.exists()))?;
    Ok(apply)
}

/// The refusal is decided from the record: an owner that answers nothing, as one that
/// replaces processes, delays it no more than it delays the stop.
#[test]
fn a_refused_stop_asks_the_owner_nothing_and_leaves_no_note() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    write_other_manifest(&deployment)?;
    let note = note_of(&deployment);
    signal("-STOP", &owner.to_string())?;
    let asked = Instant::now();
    let refused = reiny_in(&deployment, &["stop", "sim.yaml"]).output();
    let took = asked.elapsed();
    signal("-CONT", &owner.to_string())?;
    let refused = refused?;
    let message = stderr(&refused);
    assert_eq!(refused.status.code(), Some(1), "{message}");
    assert!(message.contains("nothing was stopped"), "{message}");
    assert!(took < Duration::from_secs(20), "the refusal took {took:?}");
    assert_eq!(note_of(&deployment), note);
    assert_eq!(deployment.pid(&deployment.status()?, "healthy")?, healthy);
    deployment.stop_leaves_nothing(healthy)
}

#[test]
fn a_refused_stop_does_not_cancel_an_apply_that_is_being_prepared() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    write_other_manifest(&deployment)?;
    let apply = apply_held_in_its_build(&deployment)?;
    let refused = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;
    assert_eq!(refused.status.code(), Some(1), "{}", stderr(&refused));
    assert!(stderr(&refused).contains("nothing was stopped"));
    // Longer than an apply takes to notice a stop.
    std::thread::sleep(Duration::from_secs(1));
    std::fs::write(deployment.root.path().join("go"), "")?;
    let (code, message) = finish(apply)?;
    assert_eq!(code, Some(0), "{message}");
    let replaced = deployment.pid(&deployment.status()?, "healthy")?;
    assert_ne!(replaced, healthy);
    deployment.stop_leaves_nothing(replaced)
}

/// A deployment that ended is not one to protect: its record must not keep an `apply`
/// that is being prepared in that directory from being cancelled.
#[test]
fn the_record_of_a_stopped_deployment_refuses_nothing() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    deployment.stop_leaves_nothing(healthy)?;
    write_other_manifest(&deployment)?;
    let apply = apply_held_in_its_build(&deployment)?;

    let stopped = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;

    let message = stderr(&stopped);
    assert!(!message.contains("nothing was stopped"), "{message}");
    assert!(message.contains("no live owner"), "{message}");
    let mut apply = apply;
    wait_until("the apply to end", || Ok(apply.0.try_wait()?.is_some()))?;
    let (code, message) = finish(apply)?;
    assert_cancelled_by_stop(code, &message);
    Ok(())
}

#[test]
fn the_record_of_completed_tasks_refuses_nothing() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    deployment.edit_call("healthy", |call| {
        call["kind"] = "task".into();
        call["args"] = json!(["-c", "exit 0"]);
    })?;
    let applied = deployment.apply(READY)?;
    ensure!(applied.status.success(), "apply: {}", stderr(&applied));
    let root = deployment.root.path();
    // The owner may have answered before the record says so.
    wait_until("the record of the completed tasks", || {
        Ok(reiny_launch::last_status(root)?
            .is_some_and(|record| record.phase == DeploymentPhase::Completed))
    })?;
    write_other_manifest(&deployment)?;

    let stopped = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;

    let message = stderr(&stopped);
    assert!(stopped.status.success(), "{message}");
    assert!(!message.contains("declares deployment"), "{message}");
    Ok(())
}

/// Bring the deployment to `phase` with its owner alive. Returns the module that runs.
fn reach(deployment: &mut Deployment, phase: DeploymentPhase) -> Result<Option<u32>> {
    let mut healthy = deployment.start_healthy()?;
    match phase {
        DeploymentPhase::Ready => return Ok(Some(healthy)),
        DeploymentPhase::Failed => {}
        DeploymentPhase::Suspended => {
            // Ready first: a failure during an `apply` would make that stop everything.
            deployment.edit_call("healthy", |call| {
                call["on_failure"] = "suspend_deployment".into();
            })?;
            let applied = deployment.apply(READY)?;
            ensure!(applied.status.success(), "apply: {}", stderr(&applied));
            healthy = deployment.pid(&deployment.status()?, "healthy")?;
        }
        other => anyhow::bail!("no way to {other:?}"),
    }
    signal("-KILL", &healthy.to_string())?;
    wait_until("the phase", || Ok(deployment.status()?.phase == phase))?;
    deployment.wait_recorded()?;
    Ok(None)
}

/// Kill the owner, as a crash or a reboot does: the record of `phase` stays.
fn crash(deployment: &mut Deployment, phase: DeploymentPhase) -> Result<()> {
    let module = reach(deployment, phase)?;
    let owner = deployment.status()?.owner_pid;
    signal("-KILL", &owner.to_string())?;
    wait_gone(owner)?;
    if let Some(module) = module {
        // This module has no SDK that would end it with its owner.
        signal("-KILL", &module.to_string())?;
        wait_gone(module)?;
    }
    let recorded = reiny_launch::last_status(deployment.root.path())?.context("no record")?;
    assert_eq!(recorded.phase, phase);
    Ok(())
}

/// The record a crash leaves describes nothing that runs: it must not keep an `apply` of
/// another name from being cancelled.
#[test]
fn the_record_of_a_dead_owner_does_not_keep_an_apply_from_being_cancelled() -> Result<()> {
    for phase in [
        DeploymentPhase::Ready,
        DeploymentPhase::Failed,
        DeploymentPhase::Suspended,
    ] {
        let mut deployment = Deployment::new()?;
        crash(&mut deployment, phase)?;
        let next = format!("{}-next", deployment.name);
        deployment.describe_as(&next, &[("healthy", Behaviour::Healthy)])?;
        let mut apply = apply_held_in_its_build(&deployment)?;

        let stopped = reiny_in(&deployment, &["stop", "main.yaml"]).output()?;

        let message = stderr(&stopped);
        ensure!(
            !message.contains("declares deployment"),
            "{phase:?}: {message}"
        );
        wait_until("the apply to end", || Ok(apply.0.try_wait()?.is_some()))?;
        // What the message says of modules that may be left depends on the record.
        let (code, message) = finish(apply)?;
        assert_eq!(code, Some(130), "{phase:?}: {message}");
        assert!(
            message.contains("while this apply was preparing it: cancelled"),
            "{phase:?}: {message}"
        );
        assert!(deployment.client()?.is_none(), "{phase:?}");
    }
    Ok(())
}

#[test]
fn after_a_crashed_owner_no_name_is_compared() -> Result<()> {
    let mut deployment = Deployment::new()?;
    crash(&mut deployment, DeploymentPhase::Ready)?;
    write_other_manifest(&deployment)?;

    let stopped = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;

    let message = stderr(&stopped);
    assert_eq!(stopped.status.code(), Some(1), "{message}");
    assert!(message.contains("no live owner"), "{message}");
    assert!(!message.contains("declares deployment"), "{message}");
    Ok(())
}

/// Neither `failed` nor `suspended` is an end: the owner still runs, and its name is
/// still compared.
#[test]
fn a_failed_or_suspended_deployment_with_a_live_owner_is_still_compared() -> Result<()> {
    for phase in [DeploymentPhase::Failed, DeploymentPhase::Suspended] {
        let mut deployment = Deployment::new()?;
        reach(&mut deployment, phase)?;
        write_other_manifest(&deployment)?;

        let refused = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;

        let message = stderr(&refused);
        assert_eq!(refused.status.code(), Some(1), "{phase:?}: {message}");
        assert!(message.contains("nothing was stopped"), "{message}");
        let stopped = deployment.command(&["stop"]).output()?;
        ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
    }
    Ok(())
}

/// An owner that has recorded `stopped` is on its way out: there is nothing to protect.
#[test]
fn a_stopped_record_is_not_compared_while_its_owner_still_holds_the_lock() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    write_other_manifest(&deployment)?;
    let state = deployment.root.path().join(".reiny/state.json");
    let mut record: Value = serde_json::from_slice(&std::fs::read(&state)?)?;
    record["phase"] = "stopped".into();
    std::fs::write(&state, serde_json::to_vec(&record)?)?;

    let stopped = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;

    ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
    wait_gone(healthy)?;
    wait_gone(owner)
}

/// A new owner holds the lock before it has written its record. A record whose process
/// is gone is not that of whoever holds the lock.
#[cfg(target_os = "linux")]
#[test]
fn a_record_of_a_process_that_is_gone_is_not_compared() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    write_other_manifest(&deployment)?;
    let mut gone = Command::new("true").spawn()?;
    let pid = gone.id();
    gone.wait()?;
    let state = deployment.root.path().join(".reiny/state.json");
    let mut record: Value = serde_json::from_slice(&std::fs::read(&state)?)?;
    record["owner_pid"] = pid.into();
    std::fs::write(&state, serde_json::to_vec(&record)?)?;

    let stopped = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;

    ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
    wait_gone(healthy)?;
    wait_gone(owner)
}

/// In doubt it stops: with the lock gone, or not readable, no name is compared.
#[test]
fn stop_with_another_manifest_stops_when_the_owner_lock_says_nothing() -> Result<()> {
    for removed in [false, true] {
        let mut deployment = Deployment::new()?;
        let healthy = deployment.start_healthy()?;
        let owner = deployment.status()?.owner_pid;
        write_other_manifest(&deployment)?;
        let lock = deployment.root.path().join(".reiny/owner.lock");
        if removed {
            std::fs::remove_file(&lock)?;
        } else {
            std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o000))?;
        }

        let stopped = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;

        let message = stderr(&stopped);
        ensure!(stopped.status.success(), "removed={removed}: {message}");
        assert_eq!(
            message.contains("warning: the owner lock cannot be read"),
            !removed,
            "{message}"
        );
        wait_gone(healthy)?;
        wait_gone(owner)?;
    }
    Ok(())
}

/// `stop <file>` holds the owner lock shared for a moment. An `apply` whose owner starts
/// then must not take that for another owner.
#[test]
fn an_apply_that_starts_while_the_owner_lock_is_asked_about_succeeds() -> Result<()> {
    let mut deployment = Deployment::new()?;
    // The first `apply` leaves the lock file behind, so that there is something to ask.
    let first = deployment.start_healthy()?;
    deployment.stop_leaves_nothing(first)?;
    let root = deployment.root.path().to_owned();
    let asking = std::fs::File::open(root.join(".reiny/owner.lock"))?;
    asking.try_lock_shared()?;
    let owner_of = format!(
        "__supervise .*{}",
        root.file_name().context("a root")?.to_string_lossy()
    );

    let mut apply = spawn(
        &deployment,
        &["apply", "--detach", "--ready-timeout", READY],
    )?;
    wait_until("the owner", || {
        let found = Command::new("pgrep").args(["-f", &owner_of]).output()?;
        Ok(found.status.success() || apply.0.try_wait()?.is_some())
    })?;
    // Held a little longer than it takes the owner to come for the lock.
    std::thread::sleep(Duration::from_millis(200));
    asking.unlock()?;

    let (code, message) = finish(apply)?;
    assert_eq!(code, Some(0), "{message}");
    let healthy = deployment.pid(&deployment.status()?, "healthy")?;
    deployment.stop_leaves_nothing(healthy)
}

#[test]
fn a_record_that_cannot_be_read_does_not_keep_stop_from_stopping() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let owner = deployment.status()?.owner_pid;
    write_other_manifest(&deployment)?;
    std::fs::write(deployment.root.path().join(".reiny/state.json"), "{")?;

    let stopped = reiny_in(&deployment, &["stop", "sim.yaml"]).output()?;

    let message = stderr(&stopped);
    assert!(stopped.status.success(), "{message}");
    assert!(
        message.contains("warning: the record of the deployment cannot be read"),
        "{message}"
    );
    wait_gone(healthy)?;
    wait_gone(owner)
}

const INT: i32 = 2;
const TERM: i32 = 15;
const HUP: i32 = 1;
const SIGNALS: [(&str, i32); 3] = [("-INT", INT), ("-TERM", TERM), ("-HUP", HUP)];

/// The stderr of an interrupted `apply` or `run`, which ended as `by` asks for: Ctrl+C
/// with exit code 130, SIGTERM and SIGHUP by the signal itself.
fn ended_by(apply: Running, by: i32) -> Result<String> {
    let mut apply = apply;
    let mut message = String::new();
    apply
        .0
        .stderr
        .take()
        .context("apply stderr")?
        .read_to_string(&mut message)?;
    let status = apply.0.wait()?;
    let expected = if by == INT {
        (Some(130), None)
    } else {
        (None, Some(by))
    };
    ensure!(
        (status.code(), status.signal()) == expected,
        "ended with {status}, expected {expected:?}: {message}"
    );
    Ok(message)
}

/// The events of an `apply`, read until the one named `wanted`. The rest are drained aside.
fn until_event(apply: &mut Running, wanted: &str) -> Result<()> {
    let mut events = BufReader::new(apply.0.stdout.take().context("events")?).lines();
    loop {
        let line = events.next().context("apply ended early")??;
        if serde_json::from_str::<Value>(&line)?["event"] == wanted {
            break;
        }
    }
    std::thread::spawn(move || events.for_each(drop));
    Ok(())
}

#[test]
fn a_signal_while_a_first_apply_or_run_starts_stops_what_it_started() -> Result<()> {
    for command in ["apply", "run"] {
        for detach in [false, true] {
            for (kind, by) in SIGNALS {
                let case = format!("{command} detach={detach} {kind}");
                let mut deployment = Deployment::new()?;
                deployment.describe(&[("silent", Behaviour::Silent)])?;
                let mut arguments = vec![command, "--ready-timeout", READY];
                if detach {
                    arguments.push("--detach");
                }
                let apply = spawn(&deployment, &arguments)?;
                wait_until("its PID", || Ok(deployment.written_pid("silent").is_ok()))?;
                let silent = deployment.written_pid("silent")?;
                signal(kind, &apply.0.id().to_string())?;
                let message = ended_by(apply, by).context(case.clone())?;
                assert!(!message.contains("did not stop"), "{case}: {message}");
                assert!(deployment.client()?.is_none(), "{case}");
                wait_gone(silent).context(case)?;
            }
        }
    }
    Ok(())
}

#[test]
fn a_signal_to_a_first_apply_or_run_that_follows_stops_the_deployment() -> Result<()> {
    for command in ["apply", "run"] {
        for (kind, by) in SIGNALS {
            let case = format!("{command} {kind}");
            let mut deployment = Deployment::new()?;
            deployment.describe(&[("healthy", Behaviour::Healthy)])?;
            let mut apply = spawn(
                &deployment,
                &[command, "--events", "jsonl", "--ready-timeout", READY],
            )?;
            until_event(&mut apply, "ready")?;
            let healthy = deployment.written_pid("healthy")?;
            signal(kind, &apply.0.id().to_string())?;
            ended_by(apply, by).context(case.clone())?;
            assert!(deployment.client()?.is_none(), "{case}");
            wait_gone(healthy).context(case)?;
        }
    }
    Ok(())
}

#[test]
fn a_signal_to_an_apply_or_run_that_joined_leaves_the_deployment() -> Result<()> {
    for command in ["apply", "run"] {
        for (kind, by) in SIGNALS {
            let case = format!("{command} {kind}");
            let mut deployment = Deployment::new()?;
            let healthy = deployment.start_healthy()?;
            // Following: the joined command has nothing left to change.
            let mut follows = spawn(&deployment, &[command, "--events", "jsonl"])?;
            until_event(&mut follows, "ready")?;
            signal(kind, &follows.0.id().to_string())?;
            let message = ended_by(follows, by).context(case.clone())?;
            assert!(
                message.contains("did not stop the deployment"),
                "{case}: {message}"
            );
            // Waiting for readiness.
            deployment.describe(&[
                ("healthy", Behaviour::Healthy),
                ("silent", Behaviour::Silent),
            ])?;
            let waits = spawn(
                &deployment,
                &[command, "--detach", "--ready-timeout", READY],
            )?;
            let silent = wait_started(&deployment, "silent")?;
            signal(kind, &waits.0.id().to_string())?;
            let message = ended_by(waits, by).context(case.clone())?;
            assert!(
                message.contains("did not stop the deployment"),
                "{case}: {message}"
            );
            assert!(alive(healthy)? && alive(silent)?, "{case}");
            deployment.stop_leaves_nothing(healthy)?;
        }
    }
    Ok(())
}

#[test]
fn the_first_signal_decides_and_a_second_changes_nothing() -> Result<()> {
    for (first, by, second) in [
        ("-TERM", TERM, "-INT"),
        ("-TERM", TERM, "-TERM"),
        ("-INT", INT, "-TERM"),
        ("-INT", INT, "-HUP"),
        ("-HUP", HUP, "-TERM"),
    ] {
        let case = format!("{first} then {second}");
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("silent", Behaviour::Silent)])?;
        let apply = spawn(&deployment, &["run", "--ready-timeout", READY])?;
        wait_until("its PID", || Ok(deployment.written_pid("silent").is_ok()))?;
        let silent = deployment.written_pid("silent")?;
        signal(first, &apply.0.id().to_string())?;
        // The cleanup takes the grace of a stop that nothing answers.
        std::thread::sleep(Duration::from_millis(300));
        signal(second, &apply.0.id().to_string())?;
        ended_by(apply, by).context(case.clone())?;
        assert!(deployment.client()?.is_none(), "{case}");
        wait_gone(silent).context(case)?;
    }
    Ok(())
}

#[test]
fn a_hangup_that_was_ignored_at_the_start_stays_ignored() -> Result<()> {
    for command in ["apply", "run"] {
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("healthy", Behaviour::Healthy)])?;
        // As under `nohup`.
        let mut apply = Running(
            Command::new("/bin/sh")
                .args(["-c", "trap '' HUP; exec \"$0\" \"$@\"", BIN])
                .args([command, "--events", "jsonl", "--ready-timeout", READY])
                .arg(deployment.root.path())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()?,
        );
        until_event(&mut apply, "ready")?;
        signal("-HUP", &apply.0.id().to_string())?;
        std::thread::sleep(Duration::from_secs(1));
        ensure!(
            apply.0.try_wait()?.is_none(),
            "{command} ended on an ignored SIGHUP"
        );
        ensure!(
            deployment.client()?.is_some(),
            "{command} stopped on an ignored SIGHUP"
        );
        signal("-TERM", &apply.0.id().to_string())?;
        ended_by(apply, TERM)?;
        assert!(deployment.client()?.is_none());
    }
    Ok(())
}

/// A supervisor that takes death by its signal for a clean stop must not take a failure for one:
/// a signal that comes while a failed start is cleaned up leaves it a failure.
#[test]
fn a_signal_during_the_cleanup_of_a_failed_start_leaves_it_a_failure() -> Result<()> {
    for kind in ["-TERM", "-INT"] {
        let mut deployment = Deployment::new()?;
        deployment.describe(&[("silent", Behaviour::Silent)])?;
        // The request to stop the module is where the cleanup begins.
        let (asked, stops) = std::sync::mpsc::channel();
        let _stop = deployment
            .session
            .declare_queryable(format!("reiny/v3/{0}/{0}/silent/@stop", deployment.name))
            .callback(move |_| {
                let _ = asked.send(());
            })
            .wait()
            .map_err(anyhow::Error::msg)?;
        let run = spawn(&deployment, &["run", "--ready-timeout", NEVER_READY])?;
        stops.recv_timeout(PATIENCE).context("no stop request")?;
        // The owner's deadline is a moment before that of `run`, whose failure this is.
        std::thread::sleep(Duration::from_millis(500));
        signal(kind, &run.0.id().to_string())?;
        let (code, message) = finish(run)?;
        assert_eq!(code, Some(1), "{kind}: {message}");
        assert!(message.contains("timed out"), "{kind}: {message}");
    }
    Ok(())
}

/// A cleanup that cannot finish is a failure, whatever had asked for it.
#[test]
fn a_cleanup_that_loses_the_owner_is_a_failure() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("healthy", Behaviour::Healthy)])?;
    let mut run = spawn(
        &deployment,
        &["run", "--events", "jsonl", "--ready-timeout", READY],
    )?;
    until_event(&mut run, "ready")?;
    let owner = deployment.status()?.owner_pid.to_string();
    let healthy = deployment.written_pid("healthy")?;
    signal("-STOP", &owner)?;
    signal("-TERM", &run.0.id().to_string())?;
    // Nothing tells that the signal has been taken up.
    std::thread::sleep(Duration::from_secs(1));
    signal("-KILL", &owner)?;
    let (code, message) = finish(run)?;
    // A shell is no module of the SDK: its lease does not end it.
    signal("-KILL", &healthy.to_string())?;
    assert_eq!(code, Some(1), "{message}");
    assert!(message.contains("deployment owner ended with"), "{message}");
    Ok(())
}

/// A writer that is delivering is waited for, so that the deployment it means is known.
#[test]
fn a_prepared_file_that_arrives_soon_after_a_signal_is_still_read() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let fifo = directory.path().join("prepared.json");
    ensure!(
        Command::new("mkfifo").arg(&fifo).status()?.success(),
        "mkfifo"
    );
    let apply = Running(
        Command::new(BIN)
            .args(["apply", "--prepared"])
            .arg(&fifo)
            .stderr(Stdio::piped())
            .spawn()?,
    );
    // Opens once `apply` reads the plan.
    let mut plan = std::fs::OpenOptions::new().write(true).open(&fifo)?;
    signal("-TERM", &apply.0.id().to_string())?;
    std::thread::sleep(Duration::from_millis(300));
    std::io::Write::write_all(&mut plan, b"not a plan").context("apply stopped reading")?;
    drop(plan);
    let (code, message) = finish(apply)?;
    assert_eq!(code, None, "{message}");
    Ok(())
}

/// A plan from a pipe names its deployment: what stays running is told where it has arrived,
/// and that it cannot be told where it has not.
#[test]
fn a_signal_to_an_apply_of_a_plan_from_a_pipe_says_what_stays_running() -> Result<()> {
    let mut deployment = Deployment::new()?;
    let healthy = deployment.start_healthy()?;
    let elsewhere = tempfile::tempdir()?;
    let prepared = elsewhere.path().join("prepared.json");
    let out = prepared.to_str().context("path")?;
    let made = deployment.command(&["prepare", "--out", out]).output()?;
    ensure!(made.status.success(), "prepare: {}", stderr(&made));
    let plan = std::fs::read(&prepared)?;
    let fifo = elsewhere.path().join("plan.fifo");
    ensure!(
        Command::new("mkfifo").arg(&fifo).status()?.success(),
        "mkfifo"
    );
    for arrives in [true, false] {
        let apply = Running(
            Command::new(BIN)
                .args(["apply", "--detach", "--prepared"])
                .arg(&fifo)
                .stderr(Stdio::piped())
                .spawn()?,
        );
        // Opens once `apply` reads the plan.
        let mut writer = std::fs::OpenOptions::new().write(true).open(&fifo)?;
        signal("-TERM", &apply.0.id().to_string())?;
        let held = if arrives {
            std::thread::sleep(Duration::from_millis(100));
            std::io::Write::write_all(&mut writer, &plan)?;
            drop(writer);
            None
        } else {
            Some(writer)
        };
        let (code, message) = finish(apply)?;
        drop(held);
        assert_eq!(code, None, "{message}");
        let says = if arrives {
            "did not stop the deployment, which is still running"
        } else {
            "cannot be told"
        };
        assert!(message.contains(says), "arrives={arrives}: {message}");
        assert!(alive(healthy)?);
    }
    deployment.stop_leaves_nothing(healthy)
}

#[test]
fn status_with_another_deployments_manifest_warns() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.start_healthy()?;
    let root = deployment.root.path();
    std::fs::rename(root.join("main.yaml"), root.join("deployment.yaml"))?;
    let main = std::fs::read_to_string(root.join("deployment.yaml"))?;
    let mut other: Value = serde_yaml::from_str(&main)?;
    other["deployment"] = "sim".into();
    std::fs::write(root.join("sim.yaml"), serde_yaml::to_string(&other)?)?;
    std::fs::write(root.join("broken.yaml"), "deployment: [\n")?;
    std::fs::write(root.join("unnamed.yaml"), "version: 5\n")?;
    for (argument, warns) in [
        ("deployment.yaml", false),
        ("broken.yaml", false),
        ("unnamed.yaml", false),
        (".", false),
        ("sim.yaml", true),
    ] {
        let shown = Command::new(BIN)
            .args(["status", argument, "--json"])
            .current_dir(root)
            .output()?;
        let message = stderr(&shown);
        assert!(shown.status.success(), "{argument}: {message}");
        let state: DeploymentStatus = serde_json::from_slice(&shown.stdout)?;
        assert_eq!(state.deployment, deployment.name, "{argument}");
        if warns {
            for part in ["warning:", "sim.yaml", "'sim'", deployment.name.as_str()] {
                assert!(message.contains(part), "{part}: {message}");
            }
        } else {
            assert!(message.is_empty(), "{argument}: {message}");
        }
    }
    Ok(())
}

/// Shell stand-ins use the ordinary ready token, report, ownership and stop path. Only
/// their source of launch data differs; this does not test `rmw_reiny` itself.
#[test]
fn ros_apply_keeps_arguments_and_replaces_only_the_changed_module() -> Result<()> {
    use std::path::Path;

    let mut deployment = Deployment::new()?;
    deployment.describe(&[("ros", Behaviour::Producer), ("native", Behaviour::Healthy)])?;
    let root = deployment.root.path();
    let manifest = root.join("deployment.yaml");
    std::fs::rename(root.join("main.yaml"), &manifest)?;
    let leaf = root.join("ros/main.yaml");
    let mut calls: Value = serde_yaml::from_str(&std::fs::read_to_string(&manifest)?)?;
    for module in ["ros", "native"] {
        let args = calls["modules"][module]["args"]
            .as_array_mut()
            .context("args")?;
        let script = args[1].as_str().context("script")?;
        args[1] = format!(
            "{{ printf '%s\\n' \"${{RMW_IMPLEMENTATION-}}\" \"${{REINY_ROS_MODULE-}}\" \"$0\" \"$@\"; }} | tee observed; {script}"
        ).into();
        args.extend([json!("--ros-args"), json!("-p"), json!("rate:=10")]);
    }
    let write_calls = |calls: &Value| -> Result<()> {
        Ok(std::fs::write(&manifest, serde_yaml::to_string(calls)?)?)
    };
    let apply = || -> Result<()> {
        let applied = deployment
            .command(&["apply", "--detach", "--ready-timeout", READY])
            .env("RMW_IMPLEMENTATION", "not_the_rmws_choice")
            .env("REINY_ROS_MODULE", "/not/the/module/file")
            .output()?;
        ensure!(applied.status.success(), "apply: {}", stderr(&applied));
        Ok(())
    };
    // Keep the producer contract in the fixture's readiness report.
    let declaration: Value = serde_yaml::from_str(&std::fs::read_to_string(&leaf)?)?;
    let manifest_with_topic = |topic: &str| -> Result<()> {
        let mut declaration = declaration.clone();
        declaration["ros"] = json!({(topic): "value"});
        Ok(std::fs::write(&leaf, serde_yaml::to_string(&declaration)?)?)
    };
    write_calls(&calls)?;
    manifest_with_topic("/one")?;
    let checked = deployment.command(&["check"]).output()?;
    ensure!(checked.status.success(), "check: {}", stderr(&checked));
    apply()?;
    let status = deployment.status()?;
    let ros = deployment.pid(&status, "ros")?;
    let native = deployment.pid(&status, "native")?;
    let observed = std::fs::read_to_string(root.join("ros/observed"))?;
    let lines: Vec<_> = observed.lines().collect();
    assert_eq!(lines[0], "rmw_reiny");
    assert_eq!(&lines[2..], &["--ros-args", "-p", "rate:=10"]);
    let file = Path::new(lines[1]);
    assert!(file.is_absolute());
    assert_eq!(std::fs::metadata(file)?.permissions().mode() & 0o777, 0o600);
    let read = |file| -> Result<Value> { Ok(serde_json::from_slice(&std::fs::read(file)?)?) };
    let settings = read(file)?;
    assert_eq!(settings["version"], 1);
    assert_eq!(settings["domain"], deployment.name);
    assert_eq!(settings["name"], format!("{}/ros", deployment.name));
    assert_eq!(settings["engine"], "zenoh");
    for key in ["bindings", "engine_config"] {
        let path = Path::new(settings[key].as_str().context(key)?);
        assert!(path.is_absolute() && path.is_file(), "{key}: {path:?}");
    }
    assert_eq!(settings["topics"], json!({"/one": "value"}));
    assert_eq!(settings["undeclared_topics"], "strict");
    let neighbour = std::fs::read_to_string(root.join("native/observed"))?;
    assert!(
        neighbour.starts_with("not_the_rmws_choice\n\n--ros-args\n-p\nrate:=10\n--name\n"),
        "{neighbour:?}"
    );

    manifest_with_topic("/two")?;
    apply()?;
    let changed = deployment.status()?;
    let replaced = deployment.pid(&changed, "ros")?;
    assert_ne!(ros, replaced);
    assert!(!alive(ros)?);
    assert_eq!(deployment.pid(&changed, "native")?, native);
    let observed = std::fs::read_to_string(root.join("ros/observed"))?;
    assert_eq!(
        read(Path::new(observed.lines().nth(1).context("settings path")?))?["topics"],
        json!({"/two": "value"})
    );

    calls["modules"]["ros"]["undeclared_topics"] = json!("open");
    write_calls(&calls)?;
    apply()?;
    let changed = deployment.status()?;
    assert_ne!(deployment.pid(&changed, "ros")?, replaced);
    assert_eq!(deployment.pid(&changed, "native")?, native);
    let observed = std::fs::read_to_string(root.join("ros/observed"))?;
    assert_eq!(
        read(Path::new(observed.lines().nth(1).context("settings path")?))?["undeclared_topics"],
        "open"
    );
    let stopped = deployment.command(&["stop"]).output()?;
    ensure!(stopped.status.success(), "stop: {}", stderr(&stopped));
    Ok(())
}

/// Both in one deployment and under one `stop`. Compared is only what was seen for certain,
/// one alive after the other had ended, so that a late look of this test proves nothing.
#[test]
fn ros_and_native_stand_ins_have_the_same_forced_stop_grace() -> Result<()> {
    struct Seen {
        pid: u32,
        alive: Duration,
        ended: Option<Duration>,
    }
    let mut deployment = Deployment::new()?;
    deployment.describe(&[("ros", Behaviour::Healthy), ("native", Behaviour::Healthy)])?;
    let leaf = deployment.root.path().join("ros/main.yaml");
    let body = std::fs::read_to_string(&leaf)?;
    std::fs::write(leaf, format!("{body}ros: {{}}\n"))?;
    let applied = deployment.apply(READY)?;
    ensure!(applied.status.success(), "apply: {}", stderr(&applied));
    let status = deployment.status()?;
    let mut seen = Vec::new();
    for module in ["ros", "native"] {
        seen.push(Seen {
            pid: deployment.pid(&status, module)?,
            alive: Duration::ZERO,
            ended: None,
        });
    }
    let start = Instant::now();
    let mut stop = deployment.command(&["stop"]).spawn()?;
    while seen.iter().any(|process| process.ended.is_none()) {
        ensure!(start.elapsed() < Duration::from_secs(30), "still alive");
        for process in seen.iter_mut().filter(|process| process.ended.is_none()) {
            let before = start.elapsed();
            if alive(process.pid)? {
                process.alive = before;
            } else {
                process.ended = Some(start.elapsed());
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    ensure!(stop.wait()?.success(), "stop failed");
    for (one, other) in [(&seen[0], &seen[1]), (&seen[1], &seen[0])] {
        let ended = one.ended.context("not ended")?;
        assert!(ended >= Duration::from_secs(2), "{ended:?}");
        let longer = other.alive.saturating_sub(ended);
        assert!(longer < Duration::from_millis(300), "{longer:?} longer");
    }
    Ok(())
}
