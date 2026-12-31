//! Real CLI, owner and SDK modules: nothing is started while a process of the generation
//! before is still there.
//!
//! The modules are this test binary again, started through a script.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, clippy::panic)]

use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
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

/// Re-execute just this test if the harness did not give it a private PID namespace.
fn isolated(test: &str) -> Result<bool> {
    let current = std::fs::read_link("/proc/self/ns/pid")?;
    if current != Path::new("pid:[4026531836]") && current == std::fs::read_link("/proc/1/ns/pid")?
    {
        return Ok(true);
    }
    ensure!(
        std::env::var_os("REINY_NAMESPACE_REEXEC").is_none(),
        "{test}: still in the host PID namespace after unshare"
    );
    let exe = std::env::current_exe()?;
    let args = ["--exact", test, "--nocapture"];
    let local = Command::new("unshare")
        .args([
            "--user",
            "--map-root-user",
            "--pid",
            "--fork",
            "--mount-proc",
        ])
        .arg(&exe)
        .args(args)
        .env("REINY_NAMESPACE_REEXEC", "1")
        .output();
    let run = match local {
        Ok(out) if !out.stdout.is_empty() => out,
        local => {
            let uid = Command::new("id").arg("-u").output()?;
            let gid = Command::new("id").arg("-g").output()?;
            Command::new("sudo")
                .args([
                    "-n",
                    "unshare",
                    "--pid",
                    "--fork",
                    "--mount-proc",
                    "--setuid",
                ])
                .arg(std::str::from_utf8(&uid.stdout)?.trim())
                .arg("--setgid")
                .arg(std::str::from_utf8(&gid.stdout)?.trim())
                .args(["env", "REINY_NAMESPACE_REEXEC=1"])
                .arg(&exe)
                .args(args)
                .output()
                .with_context(|| {
                    format!("{test}: cannot create a private PID namespace: {local:?}")
                })?
        }
    };
    let out = String::from_utf8_lossy(&run.stdout);
    let err = String::from_utf8_lossy(&run.stderr);
    ensure!(
        run.status.success() && out.contains("1 passed"),
        "{test}: private PID namespace run failed: {out}\n{err}"
    );
    eprint!("{err}");
    Ok(false)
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
    if mode == "closes" {
        // The Python wrapper exercises subprocess's actual default close_fds behavior.
        let output = Command::new("python3")
            .arg(root.join("leave.py"))
            .output()
            .expect("Python wrapper");
        assert!(output.status.success(), "{:?}", output.stderr);
        append(
            &root.join("left"),
            String::from_utf8_lossy(&output.stdout).trim(),
        );
        return;
    }
    let mut command = Command::new("sleep");
    command
        .arg("90")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: setsid is async-signal-safe.
    unsafe {
        command.pre_exec(|| {
            libc::setsid();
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
    if let Some(pid) = lines(&root.join("left"))
        .first()
        .and_then(|pid| pid.parse().ok())
        && runs(pid)
    {
        append(&root.join("double"), "old wrapper driver still running");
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
    append(&root.join("parked"), &std::process::id().to_string());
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
        if mode == "closes" {
            std::fs::write(
                root.path().join("leave.py"),
                "import subprocess\nd = subprocess.DEVNULL\np = subprocess.Popen([\"sleep 90 'wrapper'\", '90'], executable='/bin/sleep', stdin=d, stdout=d, stderr=d)\nprint(p.pid)\n",
            )?;
        }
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
            json!({ "mode": "client", "scouting": scouting, "connect": { "endpoints": [endpoint] } })
                .to_string(),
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
            root.path().join(mode).join("main.yaml"),
            "version: 5\nimpl: {bin: module}\nout: {value: t.Sample}\n",
        )?;
        std::fs::write(
            root.path().join("main.yaml"),
            serde_yaml::to_string(&json!({
                "version": 5, "deployment": name,
                "engine": "zenoh", "engine_config": "zenoh.json",
                "providers": { "local": { "bin_dir": "bin" }},
                "modules": {},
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

    /// Write how the root calls the module; another `revision` is another fingerprint.
    fn manifest(&self, on_failure: &str, revision: &str) -> Result<()> {
        let mut call = json!({
            "source": self.mode, "on_failure": on_failure,
            "args": [
                format!("mode={}", self.mode),
                format!("root={}", self.root.path().display()),
                format!("revision={revision}"),
            ],
        });
        if on_failure == "report" {
            call["restart"] = json!("on_failure");
        }
        let path = self.root.path().join("main.yaml");
        let mut root: Value = serde_yaml::from_str(&std::fs::read_to_string(&path)?)?;
        root["modules"][self.mode] = call;
        std::fs::write(path, serde_yaml::to_string(&root)?)?;
        Ok(())
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(BIN);
        command
            .args(arguments)
            .arg(self.root.path())
            .env("TMPDIR", self.root.path())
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
    let mut refused = Vec::new();
    for run in 1..=runs {
        let old = deployment.starts().last().context("old driver")?.clone();
        deployment.kill_owner()?;
        let asked = Instant::now();
        let output = deployment.apply()?;
        assert!(
            lines(&deployment.root.path().join("parked")).contains(&old),
            "SDK cleanup was interrupted"
        );
        assert!(!String::from_utf8_lossy(&output.stderr).contains("ended after SIG"));
        if !output.status.success() {
            let said = String::from_utf8_lossy(&output.stderr);
            refused.push(format!("run {run} after {:?}: {said}", asked.elapsed()));
        }
    }

    assert_eq!(deployment.doubled(), Vec::<String>::new(), "two drivers");
    assert_eq!(refused, Vec::<String>::new());
    assert_eq!(deployment.starts().len(), runs + 1);
    Ok(())
}

fn refused_while_something_stays() -> Result<()> {
    let deployment = Deployment::new("keeps", "report")?;
    deployment.applied()?;
    let left = deployment.left()?;
    deployment.kill_owner()?;

    let output = deployment.apply()?;
    let said = String::from_utf8_lossy(&output.stderr);

    assert!(!output.status.success(), "{said}");
    assert!(said.contains(&format!("pid {left} ")), "{said}");
    assert!(said.contains("reiny stop"), "{said}");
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
    let stop = deployment
        .command(&["stop", "--json"])
        .stdout(Stdio::piped())
        .output()?;
    let said = String::from_utf8_lossy(&stop.stderr);
    eprintln!("{said}");
    assert_eq!(stop.status.code(), Some(1));
    assert_eq!(stop.stdout, [] as [u8; 0]);
    assert_stop_names_left(&deployment, &stop, left)?;
    ensure!(
        Command::new("kill")
            .args(["-KILL", &left.to_string()])
            .status()?
            .success()
    );
    deployment.applied()?;
    assert_eq!(deployment.starts().len(), 2);
    Ok(())
}

fn assert_answered_stop(stop: &Output) -> Result<()> {
    ensure!(
        stop.status.success(),
        "{}",
        String::from_utf8_lossy(&stop.stderr)
    );
    let status: DeploymentStatus = serde_json::from_slice(&stop.stdout)?;
    assert_eq!(status.phase, DeploymentPhase::Stopped);
    Ok(())
}

fn assert_stop_names_left(deployment: &Deployment, output: &Output, left: u32) -> Result<()> {
    let stderr = std::str::from_utf8(&output.stderr)?;
    let line = stderr
        .lines()
        .find(|line| line.contains(&format!("pid {left} ")))
        .with_context(|| format!("no line for pid {left}: {stderr}"))?;
    for expected in [
        deployment.mode,
        "sleep 90",
        "may still drive hardware",
        "safe pose",
    ] {
        assert!(line.contains(expected), "missing {expected}: {line}");
    }
    assert!(
        line.contains("left the group; may be a guard that releases the hardware"),
        "{line}"
    );
    assert!(!line.contains(&format!("kill {left}")), "{line}");
    assert!(runs(left), "the leftover was stopped");
    Ok(())
}

#[test]
fn a_program_that_holds_the_descriptor_refuses_the_next_apply() -> Result<()> {
    refused_while_something_stays()
}

#[test]
fn first_apply_ends_a_driver_behind_a_wrapper_before_starting() -> Result<()> {
    if !isolated("first_apply_ends_a_driver_behind_a_wrapper_before_starting")? {
        return Ok(());
    }
    reap_before_start("SIGTERM")
}

#[test]
fn first_apply_escalates_to_kill_before_starting() -> Result<()> {
    if !isolated("first_apply_escalates_to_kill_before_starting")? {
        return Ok(());
    }
    reap_before_start("SIGKILL")
}

#[test]
fn first_apply_allows_four_and_a_half_seconds_of_cleanup() -> Result<()> {
    if !isolated("first_apply_allows_four_and_a_half_seconds_of_cleanup")? {
        return Ok(());
    }
    reap_before_start("natural")
}

fn reap_before_start(signal: &str) -> Result<()> {
    let deployment = Deployment::new("closes", "report")?;
    let root = deployment.root.path();
    std::fs::write(
        root.join("driver.py"),
        format!(
            r"import pathlib, signal, sys, time
mode = '{signal}'
def term(*_):
    pathlib.Path('term-arrived').touch()
    if mode != 'SIGKILL':
        sys.exit(0)
signal.signal(signal.SIGTERM, term)
pathlib.Path('driver-started').touch()
if mode == 'natural':
    while not pathlib.Path('owner-dead').exists():
        time.sleep(.005)
    time.sleep(4.5)
    pathlib.Path('cleanup-finished').touch()
else:
    time.sleep(30)
"
        ),
    )?;
    std::fs::write(
        root.join("leave.py"),
        "import pathlib, subprocess\nd = subprocess.DEVNULL\np = subprocess.Popen(['python3', 'driver.py'], cwd=pathlib.Path(__file__).parent, stdin=d, stdout=d, stderr=d)\nprint(p.pid)\n",
    )?;
    deployment.applied()?;
    let left = deployment.left()?;
    let wait = Instant::now() + Duration::from_secs(2);
    while !root.join("driver-started").exists() {
        ensure!(Instant::now() < wait, "fixture driver did not start");
        std::thread::sleep(Duration::from_millis(10));
    }
    deployment.kill_owner()?;
    std::fs::write(root.join("owner-dead"), "")?;
    let start = Instant::now();
    let args = [
        "apply",
        "--detach",
        "--events",
        "jsonl",
        "--ready-timeout",
        "60",
    ];
    let mut command = deployment.command(&args);
    if let Some(reference) = std::env::var_os("REINY_REFERENCE_APPLY") {
        command = Command::new(reference);
        command
            .args(args)
            .arg(root)
            .env("TMPDIR", root)
            .stderr(Stdio::piped());
    }
    let mut apply = command.stdout(Stdio::piped()).spawn()?;
    let (captured, warnings, warning_time) =
        read_cleanup_stderr(apply.stderr.take().context("apply stderr")?)?;
    let output = apply.wait_with_output()?;
    let stderr = &captured;
    eprintln!("leftover {signal}: {:?}\n{stderr}", start.elapsed());
    assert!(output.status.success(), "{stderr}");
    assert!(!runs(left), "old driver survived");
    let term = root.join("term-arrived");
    if signal == "natural" {
        assert!(
            root.join("cleanup-finished").exists() && !term.exists(),
            "cleanup interrupted: {stderr}"
        );
    } else {
        assert_eq!(warnings, 1, "{stderr}");
        let delta = term
            .metadata()?
            .modified()?
            .duration_since(warning_time.context("no early warning")?)?;
        eprintln!("warning preceded TERM by {delta:?}");
        assert!(
            delta >= Duration::from_secs(4),
            "warning only preceded TERM by {delta:?}: {stderr}"
        );
        assert!(
            stderr.contains(&format!("ended after {signal}")),
            "{stderr}"
        );
        assert!(stderr.contains(&format!("pid {left} ")), "{stderr}");
    }
    assert_eq!(deployment.doubled(), Vec::<String>::new(), "two drivers");
    assert_eq!(deployment.starts().len(), 2);
    let log = std::fs::read_to_string(root.join(".reiny/owner.log"))?;
    assert_eq!(
        log.matches("Put the robot in a safe pose now.").count(),
        1,
        "{log}"
    );
    if signal != "natural" {
        assert!(log.contains(&format!("ended after {signal}")), "{log}");
    }
    for line in String::from_utf8(output.stdout)?.lines() {
        serde_json::from_str::<Value>(line)?;
    }
    Ok(())
}

fn read_cleanup_stderr(
    stderr: std::process::ChildStderr,
) -> Result<(String, usize, Option<std::time::SystemTime>)> {
    use std::io::BufRead as _;
    let mut warnings = 0;
    let mut warning_time = None;
    let mut captured = String::new();
    let mut reader = std::io::BufReader::new(stderr);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        if line.contains("verified leftover") {
            warnings += 1;
            warning_time = Some(std::time::SystemTime::now());
        }
        captured.push_str(&line);
    }
    Ok((captured, warnings, warning_time))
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
    if !isolated("a_stop_does_not_wait_for_the_gate")? {
        return Ok(());
    }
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
    let stopped = deployment
        .command(&["stop", "--json"])
        .stdout(Stdio::piped())
        .output()?;
    let took = asked.elapsed();
    let output = apply.wait_with_output()?;
    assert_answered_stop(&stopped)?;
    assert!(took < Duration::from_secs(4), "stop took {took:?}");
    assert_stop_names_left(&deployment, &stopped, deployment.left()?)?;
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

    let took = asked.elapsed();
    let said = String::from_utf8_lossy(&output.stderr);
    let log = std::fs::read_to_string(deployment.root.path().join(".reiny/owner.log"))?;
    assert!(
        took < Duration::from_secs(4),
        "{took:?} {}: {said}\n{log}",
        output.status
    );
    assert!(!output.status.success(), "{said}");
    assert_eq!(deployment.starts().len(), 1);
    assert!(deployment.status().is_err(), "an owner stays");
    Ok(())
}

#[test]
fn what_is_left_after_a_stop_refuses_the_next_apply_as_a_whole() -> Result<()> {
    let deployment = Deployment::new("keeps", "report")?;
    deployment.applied()?;
    let left = deployment.left()?;
    let stop = deployment
        .command(&["stop", "--json"])
        .stdout(Stdio::piped())
        .output()?;
    assert_answered_stop(&stop)?;
    assert_stop_names_left(&deployment, &stop, left)?;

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
    let mut call = main["modules"][deployment.mode].clone();
    call["source"] = json!("lingers");
    call["args"][0] = json!("mode=lingers");
    main["modules"]["lingers"] = call;
    std::fs::write(root.join("main.yaml"), serde_yaml::to_string(&main)?)?;
    std::fs::create_dir(root.join("lingers"))?;
    std::fs::copy(
        root.join(deployment.mode).join("main.yaml"),
        root.join("lingers/main.yaml"),
    )?;
    Ok(())
}

/// A refusal is not a failure of the owner: what ends the foreground `apply` afterwards
/// ends it as it would without one. With nothing else running it ends by itself, because
/// the deployment has failed.
#[test]
fn an_owner_that_refused_a_restart_ends_well_when_it_is_stopped() -> Result<()> {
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
            let stop = deployment
                .command(&["stop", "--json"])
                .stdout(Stdio::piped())
                .output()?;
            assert_answered_stop(&stop)?;
            assert_stop_names_left(&deployment, &stop, deployment.left()?)?;
        } else if how == "TERM" {
            let sent = Command::new("kill")
                .args(["-TERM", &apply.id().to_string()])
                .status()?;
            ensure!(sent.success(), "kill");
        }
        let output = apply.wait_with_output()?;
        let said = String::from_utf8_lossy(&output.stderr);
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

#[test]
fn stop_lists_a_held_lock_when_the_pid_namespace_differs() -> Result<()> {
    let deployment = Deployment::new("keeps", "report")?;
    deployment.applied()?;
    let left = deployment.left()?;
    deployment.kill_owner()?;
    let path = only_alive_record(deployment.root.path())?;
    let record = std::fs::read_to_string(&path)?;
    let namespace = std::fs::read_link("/proc/self/ns/pid")?;
    std::fs::write(
        &path,
        record.replace(&*namespace.to_string_lossy(), "pid:[0]"),
    )?;

    let stop = deployment.command(&["stop"]).output()?;
    let stderr = std::str::from_utf8(&stop.stderr)?;
    assert_eq!(stop.status.code(), Some(1));
    assert!(
        stderr.starts_with("deployment has no live owner"),
        "{stderr}"
    );
    assert!(
        stderr.contains("something of the previous run of keeps still holds"),
        "{stderr}"
    );
    assert!(stderr.contains("lsof "), "{stderr}");
    assert!(!stderr.contains(&format!("pid {left}")), "{stderr}");
    assert!(!stderr.contains("kill "), "{stderr}");
    assert!(runs(left));
    Ok(())
}

fn only_alive_record(root: &Path) -> Result<PathBuf> {
    Ok(std::fs::read_dir(root.join(".reiny/alive"))?
        .next()
        .context("no gate record")??
        .path())
}

#[test]
fn stop_is_quiet_about_records_it_cannot_use() -> Result<()> {
    let deployment = Deployment::new("lingers", "report")?;
    let alive = deployment.root.path().join(".reiny/alive");
    std::fs::create_dir_all(&alive)?;
    let record = alive.join("lingers-test.lock");
    let stop = || {
        deployment
            .command(&["stop", "--json"])
            .stdout(Stdio::piped())
            .output()
    };
    let assert_unchanged = |output: Output| {
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(output.stdout, [] as [u8; 0]);
        assert_eq!(output.stderr, b"deployment has no live owner\n");
    };
    assert_unchanged(stop()?);
    // The PID and group are genuinely live; only the boot ID rules them out.
    let mut child = Command::new("sleep").arg("30").process_group(0).spawn()?;
    let wrote = (|| -> Result<Output> {
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", child.id()))?;
        let namespace = std::fs::read_link("/proc/self/ns/pid")?;
        std::fs::write(
            &record,
            format!("reiny-gate 1\nold-boot\n{}\n{stat}", namespace.display()),
        )?;
        Ok(stop()?)
    })();
    child.kill()?;
    child.wait()?;
    assert_unchanged(wrote?);
    std::fs::set_permissions(&record, std::fs::Permissions::from_mode(0o000))?;
    let unreadable = stop();
    std::fs::set_permissions(&record, std::fs::Permissions::from_mode(0o600))?;
    let unreadable = unreadable?;
    assert_eq!(unreadable.status.code(), Some(1));
    assert_eq!(unreadable.stdout, [] as [u8; 0]);
    let said = String::from_utf8_lossy(&unreadable.stderr);
    assert!(
        said.contains("cannot check") && said.contains("lingers-test.lock"),
        "{said}"
    );
    Ok(())
}

#[test]
fn stop_of_a_live_owner_still_prints_stopped_status() -> Result<()> {
    let deployment = Deployment::new("lingers", "report")?;
    deployment.applied()?;
    let started = Instant::now();
    let mut command = if let Some(reference) = std::env::var_os("REINY_REFERENCE_STOP") {
        let mut command = Command::new(reference);
        command
            .args(["stop", "--json"])
            .arg(deployment.root.path())
            .env("TMPDIR", deployment.root.path());
        command
    } else {
        deployment.command(&["stop", "--json"])
    };
    let stop = command.stdout(Stdio::piped()).output()?;
    eprintln!("normal stop: {:?}", started.elapsed());
    assert!(stop.status.success(), "{:?}", stop.stderr);
    assert_eq!(stop.stderr, [] as [u8; 0]);
    let status: DeploymentStatus = serde_json::from_slice(&stop.stdout)?;
    assert_eq!(status.phase, DeploymentPhase::Stopped);
    Ok(())
}

#[test]
fn apply_cannot_start_beside_a_driver_that_stop_is_ending() -> Result<()> {
    if !isolated("apply_cannot_start_beside_a_driver_that_stop_is_ending")? {
        return Ok(());
    }
    let deployment = Deployment::new("closes", "report")?;
    deployment.applied()?;
    let left = deployment.left()?;
    deployment.kill_owner()?;
    let stop = deployment.command(&["stop"]).spawn()?;
    let deadline = Instant::now() + Duration::from_secs(2);
    while !reiny_launch::root_is_owned(deployment.root.path())? {
        ensure!(
            Instant::now() < deadline,
            "stop did not take the owner lock"
        );
        std::thread::sleep(Duration::from_millis(8));
    }
    let apply = deployment.apply()?;
    if runs(left) {
        assert_eq!(
            deployment.starts().len(),
            1,
            "started beside the prior driver"
        );
        assert!(!apply.status.success(), "{apply:?}");
    }
    let output = stop.wait_with_output()?;
    assert!(output.status.success(), "{output:?}");
    assert!(!runs(left));
    Ok(())
}

#[path = "start_gate/cleanup.rs"]
mod cleanup;

#[test]
fn clean_apply_time() -> Result<()> {
    let deployment = Deployment::new("lingers", "report")?;
    let mut cmd = deployment.command(&["apply", "--detach", "--ready-timeout", "60"]);
    if let Some(reference) = std::env::var_os("REINY_REFERENCE_APPLY") {
        cmd = Command::new(reference);
        cmd.args(["apply", "--detach", "--ready-timeout", "60"])
            .arg(deployment.root.path())
            .env("TMPDIR", deployment.root.path())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
    }
    let start = Instant::now();
    let output = cmd.output()?;
    eprintln!("clean apply: {:?}", start.elapsed());
    assert!(output.status.success(), "{output:?}");
    Ok(())
}

#[test]
fn first_apply_refuses_leftovers_of_another_root() -> Result<()> {
    if !isolated("first_apply_refuses_leftovers_of_another_root")? {
        return Ok(());
    }
    let original = Deployment::new("closes", "report")?;
    original.applied()?;
    let pid = original.left()?;
    original.kill_owner()?;
    let copy = Deployment::new("lingers", "report")?;
    let manifest = copy.root.path().join("main.yaml");
    let mut value: Value = serde_yaml::from_str(&std::fs::read_to_string(&manifest)?)?;
    value["deployment"] = json!(original.name);
    std::fs::write(manifest, serde_yaml::to_string(&value)?)?;
    let refused = copy
        .command(&["apply", "--detach", "--ready-timeout", "60"])
        .env("TMPDIR", original.root.path())
        .output()?;
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success() && said.contains(&format!("pid {pid} ")),
        "{said}"
    );
    assert!(runs(pid), "another root's driver received a signal");
    assert_eq!(copy.starts(), Vec::<String>::new());
    assert!(!said.contains("ended after SIG"), "{said}");
    Ok(())
}

#[test]
fn interrupt_after_term_cancels_the_gate_before_kill() -> Result<()> {
    if !isolated("interrupt_after_term_cancels_the_gate_before_kill")? {
        return Ok(());
    }
    let deployment = Deployment::new("closes", "report")?;
    let root = deployment.root.path();
    std::fs::write(
        root.join("driver.py"),
        "import pathlib, signal, time\nsignal.signal(signal.SIGTERM, lambda *_: pathlib.Path('term-arrived').touch())\ntime.sleep(30)\n",
    )?;
    std::fs::write(
        root.join("leave.py"),
        "import pathlib, subprocess\nd = subprocess.DEVNULL\np = subprocess.Popen(['python3', 'driver.py'], cwd=pathlib.Path(__file__).parent, stdin=d, stdout=d, stderr=d)\nprint(p.pid)\n",
    )?;
    deployment.applied()?;
    let pid = deployment.left()?;
    deployment.kill_owner()?;
    let mut apply = deployment.start_apply()?;
    let until = Instant::now() + Duration::from_secs(7);
    while !root.join("term-arrived").exists() {
        ensure!(
            Instant::now() < until && apply.try_wait()?.is_none(),
            "TERM did not arrive"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    ensure!(
        Command::new("kill")
            .args(["-INT", &apply.id().to_string()])
            .status()?
            .success()
    );
    let result = apply.wait_with_output()?;
    assert!(!result.status.success() && runs(pid), "{result:?}");
    assert_eq!(deployment.starts().len(), 1);
    assert!(deployment.status().is_err());
    let log = std::fs::read_to_string(root.join(".reiny/owner.log"))?;
    assert!(!log.contains("ended after SIGKILL"), "{log}");
    Ok(())
}
