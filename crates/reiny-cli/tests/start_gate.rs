//! Real CLI, owner and SDK modules: nothing is started while a process of the generation
//! before is still there.
//!
//! The modules are this test binary again, started through a script.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, clippy::panic)]

use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use reiny::{ModuleContext, RuntimeOptions};
use reiny_engine_zenoh::ZenohOptions;
use reiny_engine_zenoh::zenoh::{self, Wait};
use reiny_launch::{DeploymentClient, DeploymentPhase, DeploymentStatus, ModuleStatus};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");
const PATIENCE: Duration = Duration::from_secs(60);

#[derive(Clone, PartialEq, prost::Message)]
struct Sample {
    #[prost(uint32, tag = "1")]
    value: u32,
}

impl reiny::MessageType for Sample {
    const TYPE_NAME: &'static str = "t.Sample";
    const SCHEMA_FINGERPRINT: u64 = 1;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
}

fn append(path: &Path, line: &str) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("log");
    writeln!(file, "{line}").expect("log line");
}

fn lines(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// Whether `pid` runs; a zombie does not.
fn runs(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit_once(')')
            .is_some_and(|(_, rest)| !rest.trim_start().starts_with(['Z', 'X']))
    })
}

/// A program that a module leaves behind: `keeps` holds what it inherited and has a
/// session of its own; `closes` stays in the module's group and closes every descriptor,
/// as Python's `subprocess` does.
fn leave(mode: &str, root: &Path) {
    let mut command = Command::new("sleep");
    command
        .arg("90")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let session = mode == "keeps";
    // SAFETY: `setsid` and `close` are async-signal-safe.
    unsafe {
        command.pre_exec(move || {
            if session {
                libc::setsid();
            } else {
                // Not the descriptor over which `std` reports a failed `exec`, which is
                // close-on-exec anyway: mark instead of closing.
                for descriptor in 3..1100 {
                    libc::fcntl(descriptor, libc::F_SETFD, libc::FD_CLOEXEC);
                }
            }
            Ok(())
        });
    }
    #[allow(
        clippy::zombie_processes,
        reason = "it is meant to outlive this module"
    )]
    let child = command.spawn().expect("left program");
    append(&root.join("left"), &child.id().to_string());
}

/// The module side of this test binary; does nothing when the suite runs normally.
#[test]
fn module() {
    let argument = |key: &str| {
        std::env::args().find_map(|argument| Some(argument.strip_prefix(key)?.to_owned()))
    };
    let (Some(mode), Some(root)) = (argument("mode="), argument("root=")) else {
        return;
    };
    let root = PathBuf::from(root);
    let options = RuntimeOptions::from_args("module", ZenohOptions::default());
    reiny::run_with(options, |cloudy| serve(cloudy, mode, root)).expect("module");
}

async fn serve(cloudy: ModuleContext, mode: String, root: PathBuf) -> reiny::Result<()> {
    // Two drivers at once, as the second one sees it.
    let starts = root.join(format!("{mode}.starts"));
    for earlier in lines(&starts) {
        if earlier.parse().is_ok_and(runs) {
            append(&root.join("double"), &earlier);
        }
    }
    append(&starts, &std::process::id().to_string());
    let _output = cloudy.output::<Sample>("value")?;
    if mode != "lingers" && !root.join("left").exists() {
        leave(&mode, &root);
    }
    cloudy.ready()?;
    loop {
        tokio::select! {
            () = cloudy.shutdown() => break,
            () = tokio::time::sleep(Duration::from_millis(20)) => {
                if std::fs::remove_file(root.join("crash")).is_ok() {
                    std::process::exit(1);
                }
            }
        }
    }
    // A driver that takes its time to park: shorter than the 2 s the SDK allows.
    std::thread::sleep(Duration::from_millis(1500));
    Ok(())
}

struct Deployment {
    root: tempfile::TempDir,
    name: String,
    mode: &'static str,
    _router: zenoh::Session,
}

impl Drop for Deployment {
    fn drop(&mut self) {
        if let Ok(Some(client)) = DeploymentClient::find(self.root.path())
            && let Err(error) = client.stop()
        {
            eprintln!("deployment cleanup: {error:#}");
        }
        for pid in lines(&self.root.path().join("left")) {
            if pid.parse().is_ok_and(runs) {
                drop(Command::new("kill").args(["-KILL", &pid]).status());
            }
        }
    }
}

impl Deployment {
    /// One module in `mode`, not yet applied.
    fn new(mode: &'static str, on_failure: &str) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let name = format!(
            "gate-{}",
            root.path()
                .file_name()
                .context("temp directory")?
                .to_string_lossy()
                .trim_start_matches('.')
        );
        let scouting = json!({ "multicast": { "enabled": false }, "gossip": { "enabled": false } });
        let mut config = zenoh::Config::default();
        for (key, value) in [
            ("mode", "\"router\"".to_owned()),
            ("listen/endpoints", "[\"tcp/127.0.0.1:0\"]".to_owned()),
            ("scouting", scouting.to_string()),
        ] {
            config
                .insert_json5(key, &value)
                .map_err(anyhow::Error::msg)?;
        }
        let router = zenoh::open(config).wait().map_err(anyhow::Error::msg)?;
        let endpoint = router
            .info()
            .locators()
            .wait()
            .first()
            .map(ToString::to_string)
            .context("Zenoh listener")?;
        std::fs::write(
            root.path().join("zenoh.json"),
            json!({ "mode": "client", "scouting": scouting }).to_string(),
        )?;
        std::fs::create_dir(root.path().join("bin"))?;
        let script = root.path().join("bin/module");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\nexec '{}' --exact module --nocapture -- \"$@\"\n",
                std::env::current_exe()?.display()
            ),
        )?;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))?;
        std::fs::create_dir(root.path().join(mode))?;
        std::fs::write(
            root.path().join("main.yaml"),
            serde_yaml::to_string(&json!({
                "version": 3, "deployment": name,
                "providers": { "local": {
                    "type": "process", "bin_dir": "bin",
                    "zenoh_config": "zenoh.json", "connect": [endpoint],
                }},
                "modules": Value::Object(
                    [(mode.to_owned(), json!({ "source": mode }))].into_iter().collect()
                ),
            }))?,
        )?;
        let deployment = Self {
            root,
            name,
            mode,
            _router: router,
        };
        deployment.manifest(on_failure, "1")?;
        Ok(deployment)
    }

    /// Write the module's manifest; another `revision` is another fingerprint.
    fn manifest(&self, on_failure: &str, revision: &str) -> Result<()> {
        let mut manifest = json!({
            "version": 3,
            "run": {
                "provider": "local", "bin": "module", "on_failure": on_failure,
                "args": [
                    format!("mode={}", self.mode),
                    format!("root={}", self.root.path().display()),
                    format!("revision={revision}"),
                ],
            },
            "out": { "value": { "type": "t.Sample" } },
        });
        if on_failure == "report" {
            manifest["run"]["restart"] = json!("on_failure");
        }
        std::fs::write(
            self.root.path().join(self.mode).join("main.yaml"),
            serde_yaml::to_string(&manifest)?,
        )?;
        Ok(())
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(BIN);
        command
            .args(arguments)
            .arg(self.root.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        command
    }

    fn start_apply(&self) -> Result<Child> {
        Ok(self
            .command(&["apply", "--detach", "--ready-timeout", "60"])
            .spawn()?)
    }

    fn apply(&self) -> Result<Output> {
        Ok(self.start_apply()?.wait_with_output()?)
    }

    fn applied(&self) -> Result<()> {
        let output = self.apply()?;
        ensure!(
            output.status.success(),
            "apply: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }

    fn status(&self) -> Result<DeploymentStatus> {
        DeploymentClient::find(self.root.path())?
            .context("no live owner")?
            .status()
    }

    fn module(&self, status: &DeploymentStatus) -> Result<ModuleStatus> {
        status
            .modules
            .get(&format!("{}/{}", self.name, self.mode))
            .cloned()
            .context("no module")
    }

    fn wait_for(&self, done: impl Fn(&ModuleStatus) -> bool) -> Result<ModuleStatus> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let module = self.module(&self.status()?)?;
            if done(&module) {
                return Ok(module);
            }
            ensure!(Instant::now() < deadline, "gave up waiting: {module:#?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn starts(&self) -> Vec<String> {
        lines(&self.root.path().join(format!("{}.starts", self.mode)))
    }

    fn left(&self) -> Result<u32> {
        Ok(lines(&self.root.path().join("left"))
            .first()
            .context("nothing left")?
            .parse()?)
    }

    fn doubled(&self) -> Vec<String> {
        lines(&self.root.path().join("double"))
    }

    /// `kill -9` of the owner, which is gone when this returns.
    fn kill_owner(&self) -> Result<()> {
        let pid = self.status()?.owner_pid;
        ensure!(
            Command::new("kill")
                .args(["-KILL", &pid.to_string()])
                .status()?
                .success(),
            "kill owner"
        );
        let deadline = Instant::now() + PATIENCE;
        while runs(pid) {
            ensure!(Instant::now() < deadline, "the owner stays");
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }
}

#[test]
fn an_apply_right_after_a_killed_owner_waits_for_its_modules() -> Result<()> {
    let deployment = Deployment::new("lingers", "report")?;
    deployment.applied()?;
    let runs = std::env::var("REINY_GATE_RUNS").map_or(Ok(1), |runs| runs.parse::<usize>())?;
    let mut refused = 0;
    for run in 1..=runs {
        deployment.kill_owner()?;
        let asked = Instant::now();
        let output = deployment.apply()?;
        println!(
            "run {run}: apply ok={} after {:?}, two drivers seen {} times",
            output.status.success(),
            asked.elapsed(),
            deployment.doubled().len()
        );
        refused += usize::from(!output.status.success());
    }

    assert_eq!(deployment.doubled(), Vec::<String>::new(), "two drivers");
    assert_eq!(refused, 0);
    assert_eq!(deployment.starts().len(), runs + 1);
    Ok(())
}

fn refused_while_something_stays(mode: &'static str) -> Result<()> {
    let deployment = Deployment::new(mode, "report")?;
    deployment.applied()?;
    let left = deployment.left()?;
    deployment.kill_owner()?;

    let output = deployment.apply()?;
    let said = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "{said}");
    assert!(said.contains(&format!("pid {left} ")), "{said}");
    assert!(!said.contains("reiny stop"), "{said}");
    assert_eq!(deployment.starts().len(), 1, "{said}");
    assert!(runs(left), "what is left was killed");

    // The `apply` that started the owner stops it: the record says why.
    assert!(deployment.status().is_err(), "an owner stays");
    let status = deployment
        .command(&["status"])
        .stdout(Stdio::piped())
        .output()?;
    let shown = String::from_utf8_lossy(&status.stdout);
    assert!(shown.contains("nothing was started"), "{shown}");
    assert!(shown.contains("\"owner_alive\": false"), "{shown}");
    assert!(!shown.contains("\"starting\""), "{shown}");
    // As for any deployment without an owner.
    let stop = deployment.command(&["stop"]).output()?;
    let refusal = String::from_utf8_lossy(&stop.stderr);
    assert!(!stop.status.success(), "{refusal}");
    assert!(refusal.contains("no live owner"), "{refusal}");
    assert!(runs(left), "`stop` ended what is left");

    ensure!(
        Command::new("kill")
            .args(["-KILL", &left.to_string()])
            .status()?
            .success(),
        "kill"
    );
    deployment.applied()?;
    assert_eq!(deployment.starts().len(), 2);
    Ok(())
}

#[test]
fn a_program_that_holds_the_descriptor_refuses_the_next_apply() -> Result<()> {
    refused_while_something_stays("keeps")
}

#[test]
fn a_program_that_closed_it_and_stays_in_the_group_refuses_the_next_apply() -> Result<()> {
    refused_while_something_stays("closes")
}

#[test]
fn a_restart_is_refused_while_a_program_of_the_process_before_stays() -> Result<()> {
    let deployment = Deployment::new("keeps", "report")?;
    deployment.applied()?;
    let left = deployment.left()?;

    std::fs::write(deployment.root.path().join("crash"), "")?;
    let module = deployment.wait_for(|module| {
        module.phase == DeploymentPhase::Failed
            && module
                .error
                .as_ref()
                .is_some_and(|error| error.contains("not started"))
    })?;

    let error = module.error.context("error")?;
    assert!(error.contains(&format!("pid {left} ")), "{error}");
    assert_eq!(deployment.starts().len(), 1);
    assert!(runs(left));
    let log = std::fs::read_to_string(deployment.root.path().join(".reiny/owner.log"))?;
    assert!(log.contains("not started"), "{log}");

    // Nothing starts by itself once the way is free.
    ensure!(
        Command::new("kill")
            .args(["-KILL", &left.to_string()])
            .status()?
            .success(),
        "kill"
    );
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(deployment.starts().len(), 1);
    deployment.applied()?;
    assert_eq!(deployment.starts().len(), 2);
    Ok(())
}

#[test]
fn a_replacement_that_is_refused_suspends_the_deployment_that_asks_for_it() -> Result<()> {
    let deployment = Deployment::new("keeps", "suspend_deployment")?;
    deployment.applied()?;
    let left = deployment.left()?;

    deployment.manifest("suspend_deployment", "2")?;
    let output = deployment.apply()?;
    let said = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "{said}");
    assert!(said.contains(&format!("pid {left} ")), "{said}");
    assert_eq!(deployment.starts().len(), 1);
    assert!(runs(left));
    Ok(())
}

#[test]
fn a_stop_does_not_wait_for_the_gate() -> Result<()> {
    let deployment = Deployment::new("keeps", "report")?;
    deployment.applied()?;
    deployment.kill_owner()?;
    let apply = deployment.start_apply()?;
    // Into the wait: the owner of this apply is up and has started nothing.
    let deadline = Instant::now() + PATIENCE;
    while deployment.status().is_err() {
        ensure!(Instant::now() < deadline, "no new owner");
        std::thread::sleep(Duration::from_millis(20));
    }

    let asked = Instant::now();
    let stopped = deployment.command(&["stop"]).output()?;
    let took = asked.elapsed();
    let output = apply.wait_with_output()?;

    assert!(
        stopped.status.success(),
        "{}",
        String::from_utf8_lossy(&stopped.stderr)
    );
    assert!(took < Duration::from_secs(4), "stop took {took:?}");
    assert!(!output.status.success());
    assert_eq!(deployment.starts().len(), 1);
    Ok(())
}

#[test]
fn an_interrupt_ends_an_apply_that_waits_at_the_gate() -> Result<()> {
    let deployment = Deployment::new("keeps", "report")?;
    deployment.applied()?;
    deployment.kill_owner()?;
    let apply = deployment.start_apply()?;
    let deadline = Instant::now() + PATIENCE;
    while deployment.status().is_err() {
        ensure!(Instant::now() < deadline, "no new owner");
        std::thread::sleep(Duration::from_millis(20));
    }

    let asked = Instant::now();
    ensure!(
        Command::new("kill")
            .args(["-INT", &apply.id().to_string()])
            .status()?
            .success(),
        "interrupt"
    );
    let output = apply.wait_with_output()?;

    println!(
        "DBG took {:?} code={:?} said={} LOG={}",
        asked.elapsed(),
        output.status,
        String::from_utf8_lossy(&output.stderr).replace('\n', " | "),
        std::fs::read_to_string(deployment.root.path().join(".reiny/owner.log"))
            .unwrap_or_default()
            .replace('\n', " | ")
    );
    assert!(
        asked.elapsed() < Duration::from_secs(4),
        "{:?}",
        asked.elapsed()
    );
    assert!(!output.status.success());
    assert_eq!(deployment.starts().len(), 1);
    assert!(deployment.status().is_err(), "an owner stays");
    Ok(())
}

#[test]
fn what_is_left_after_a_stop_refuses_the_next_apply_as_a_whole() -> Result<()> {
    let deployment = Deployment::new("keeps", "report")?;
    deployment.applied()?;
    let left = deployment.left()?;
    ensure!(
        deployment.command(&["stop"]).output()?.status.success(),
        "stop"
    );

    let output = deployment.apply()?;
    let said = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "{said}");
    assert!(said.contains("nothing was started: "), "{said}");
    assert!(said.contains(&format!("pid {left} ")), "{said}");
    assert!(runs(left), "what is left was killed");
    assert_eq!(deployment.starts().len(), 1);
    Ok(())
}

/// A second module beside the first, so that a refusal leaves the deployment degraded.
fn with_another(deployment: &Deployment) -> Result<()> {
    let root = deployment.root.path();
    let mut main: Value = serde_yaml::from_str(&std::fs::read_to_string(root.join("main.yaml"))?)?;
    main["modules"]["lingers"] = json!({ "source": "lingers" });
    std::fs::write(root.join("main.yaml"), serde_yaml::to_string(&main)?)?;
    let manifest = std::fs::read_to_string(root.join(deployment.mode).join("main.yaml"))?;
    std::fs::create_dir(root.join("lingers"))?;
    std::fs::write(
        root.join("lingers/main.yaml"),
        manifest.replace("mode=keeps", "mode=lingers"),
    )?;
    Ok(())
}

/// A refusal is not a failure of the owner: what ends the foreground `apply` afterwards
/// ends it as it would without one. With nothing else running it ends by itself, because
/// the deployment has failed.
#[test]
fn an_owner_that_refused_a_restart_ends_well_when_it_is_stopped() -> Result<()> {
    use std::os::unix::process::ExitStatusExt as _;

    for how in ["alone", "stop", "TERM"] {
        let deployment = Deployment::new("keeps", "report")?;
        if how != "alone" {
            with_another(&deployment)?;
        }
        let mut apply = deployment
            .command(&["apply", "--ready-timeout", "60"])
            .process_group(0)
            .spawn()?;
        let ready = Instant::now() + PATIENCE;
        while deployment.status().map(|status| status.phase).ok() != Some(DeploymentPhase::Ready) {
            ensure!(
                Instant::now() < ready && apply.try_wait()?.is_none(),
                "not ready"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        // The `apply` has to have seen `Ready` itself: until then it would end here, as
        // any `apply` does whose module is not ready.
        std::thread::sleep(Duration::from_secs(2));
        let first = deployment.starts().first().context("no start")?.clone();
        ensure!(
            Command::new("kill")
                .args(["-KILL", &first])
                .status()?
                .success()
        );
        if how != "alone" {
            deployment.wait_for(|module| {
                module.phase == DeploymentPhase::Failed
                    && module
                        .error
                        .as_deref()
                        .is_some_and(|error| error.starts_with("not started: "))
            })?;
            std::thread::sleep(Duration::from_secs(1));
            ensure!(apply.try_wait()?.is_none(), "the apply ended by itself");
        }
        if how == "stop" {
            let stop = deployment.command(&["stop"]).output()?;
            ensure!(
                stop.status.success(),
                "{}",
                String::from_utf8_lossy(&stop.stderr)
            );
        } else if how == "TERM" {
            let sent = Command::new("kill")
                .args(["-TERM", &apply.id().to_string()])
                .status()?;
            ensure!(sent.success(), "kill");
        }
        let output = apply.wait_with_output()?;
        let said = String::from_utf8_lossy(&output.stderr);
        println!(
            "OBS {how} after a refused restart: {} {said:.600}",
            output.status
        );

        assert!(!said.contains("the deployment owner"), "{how}: {said}");
        match how {
            "alone" => {
                assert_eq!(output.status.code(), Some(1), "{said}");
                assert!(said.contains("not started: "), "{said}");
            }
            "stop" => assert!(output.status.success(), "{}: {said}", output.status),
            _ => assert_eq!(output.status.signal(), Some(libc::SIGTERM), "{said}"),
        }
        assert!(runs(deployment.left()?), "what is left was killed");
    }
    Ok(())
}
