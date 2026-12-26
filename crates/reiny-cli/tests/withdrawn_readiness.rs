//! Real CLI, owner and SDK modules: a module that withdraws its own readiness after a fault
//! is stopped, as a failure, instead of going on running as `Degraded`.
//!
//! The modules are this test binary again, started through a script per executable. Every
//! fault here leaves the process running and deaf to the shutdown the SDK requests.
#![cfg(unix)]
#![allow(clippy::expect_used, clippy::panic)]

#[path = "withdrawn_readiness/owner_log.rs"]
mod owner_log;
#[path = "withdrawn_readiness/stale_stop.rs"]
mod stale_stop;
#[path = "withdrawn_readiness/stop_order.rs"]
mod stop_order;
#[path = "withdrawn_readiness/unmarked.rs"]
mod unmarked;

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use reiny::engine::{Engine, Key};
use reiny::{ModuleContext, Qos, RuntimeOptions};
use reiny_engine_zenoh::zenoh::{self, Wait};
use reiny_engine_zenoh::{Zenoh, ZenohOptions};
use reiny_launch::{DeploymentClient, DeploymentPhase, DeploymentStatus, ModuleStatus};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");
/// For the owner to act, on a loaded machine.
const PATIENCE: Duration = Duration::from_secs(90);
/// The script name of a module; `child` is its owned child.
const EXECUTABLE: &str = "module";
const WITHDREW: &str = "application withdrew its readiness";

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

/// The module side of this test binary; does nothing when the suite runs normally.
#[test]
fn module() {
    let argument = |key: &str| {
        std::env::args().find_map(|argument| Some(argument.strip_prefix(key)?.to_owned()))
    };
    let (Some(mode), Some(root)) = (argument("mode="), argument("root=")) else {
        return;
    };
    if std::env::args().any(|argument| argument == "alone=yes") {
        // SAFETY: `setsid` changes only the session and group of this process.
        assert!(unsafe { libc::setsid() } > 0, "no session of its own");
    }
    if mode.starts_with("own-") {
        own_session(&mode, &PathBuf::from(root));
        return;
    }
    let options = RuntimeOptions::from_args("module", ZenohOptions::default());
    if mode == "blocked-host" {
        blocked_host(options, &PathBuf::from(root));
        return;
    }
    reiny::run_with(options, |cloudy| serve(cloudy, mode, PathBuf::from(root))).expect("module");
}

/// Write a file that another process reads, so that it is there whole or not at all.
fn hand_over(path: &Path, content: impl AsRef<[u8]>) -> std::io::Result<()> {
    let mut part = path.as_os_str().to_owned();
    part.push(".part");
    std::fs::write(&part, content)?;
    std::fs::rename(&part, path)
}

/// A host that withdraws its readiness while the one thread that would act on it is blocked.
fn blocked_host(options: RuntimeOptions, root: &Path) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let cloudy = ModuleContext::open(options).await.expect("module");
        let directory = root.join("host-runtime");
        std::fs::create_dir(&directory).expect("directory");
        let program = cloudy.artifact("child").expect("child");
        let mut command = tokio::process::Command::new(program);
        command.arg(format!("root={}", root.display()));
        // As a driver that detaches: nothing but this module knows it then.
        command.arg("alone=yes");
        let mut child = cloudy
            .spawn_owned_child("driver", &mut command, &directory)
            .expect("child");
        child.wait_ready().await.expect("child ready");
        cloudy.ready().expect("ready");
        hand_over(
            &root.join("blocked-host.pid"),
            std::process::id().to_string(),
        )
        .expect("pid");
        while !root.join("fail").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Holds the only worker, on which the supervisor of the child would run.
        tokio::spawn(async { std::thread::sleep(Duration::from_secs(60)) });
        std::thread::sleep(Duration::from_millis(200));
        drop(cloudy);
        std::thread::sleep(Duration::from_secs(60));
        drop(child);
    });
}

/// The session the owner's arguments describe, opened by the program itself.
fn session_of_the_arguments() -> zenoh::Session {
    let arguments: Vec<String> = std::env::args().collect();
    let values = |flag: &str| {
        arguments
            .windows(2)
            .filter(|pair| pair[0] == flag)
            .map(|pair| pair[1].clone())
            .collect::<Vec<_>>()
    };
    let file = values("--zenoh-config").pop().expect("zenoh config");
    let mut config = zenoh::Config::from_file(file).expect("config");
    config
        .insert_json5("connect/endpoints", &json!(values("--connect")).to_string())
        .expect("endpoints");
    zenoh::open(config).wait().expect("session")
}

/// A callback of the program's own on `engine` panics, which closes the session.
fn panic_a_callback(engine: &Zenoh) {
    let source = std::process::id().to_string();
    let key = Key::output("fault", &source, "fault", "t.Sample");
    let subscriber = engine
        .subscribe(&key, Box::new(|_| panic!("the program's callback failed")))
        .expect("subscriber");
    let publisher = engine.publisher(&key, &Qos::DEFAULT).expect("publisher");
    // Delivered on this thread, which gets an error once the session is closed for it.
    let _ = publisher.put(vec![0], None);
    std::mem::forget(subscriber);
}

/// A module on a zenoh session of its own, which it can close.
fn own_session(mode: &str, root: &Path) {
    let engine = Arc::new(Zenoh::from_session(session_of_the_arguments()));
    let options = RuntimeOptions::from_args("module", Arc::clone(&engine));
    let ready = |cloudy: &ModuleContext| -> reiny::Result<()> {
        hand_over(
            &root.join(format!("{mode}.pid")),
            std::process::id().to_string(),
        )?;
        cloudy.ready()
    };
    let failed = async || {
        while !root.join("fail").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    if mode == "own-stops-then-closes" || mode == "own-drops-context-then-closes" {
        let result = reiny::run_with(options, |cloudy| async move {
            let _output = cloudy.output::<Sample>("value")?;
            ready(&cloudy)?;
            if mode == "own-stops-then-closes" {
                cloudy.shutdown().await;
            } else {
                failed().await;
                drop(cloudy);
            }
            engine.session().close().await.map_err(anyhow::Error::msg)?;
            Ok(())
        });
        let said = result.map_or_else(|error| format!("{error:#}"), |()| "ok".to_owned());
        hand_over(&root.join(format!("{mode}.result")), said).expect("result");
        return;
    }
    // A program that runs its own loop: what it exits with says nothing about the reason.
    let options = options.without_tracing();
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    runtime.block_on(async {
        let cloudy = ModuleContext::open(options).await.expect("module");
        let output = cloudy.output::<Sample>("value").expect("output");
        ready(&cloudy).expect("ready");
        failed().await;
        match mode {
            "own-panics" => panic_a_callback(&engine),
            "own-panics-unmarked" => {
                // Directories where the mark and the file that says why go: neither can be
                // created, as where no new file is taken.
                let mut mark = std::env::var_os("REINY_MODULE_REPORT").expect("report");
                mark.push(".withdrawn");
                std::fs::create_dir(&mark).expect("directory");
                mark.push(".transport-closed");
                std::fs::create_dir(mark).expect("directory");
                panic_a_callback(&engine);
            }
            "own-closes" => engine.session().close().await.expect("close"),
            "own-drops-port" => drop(output),
            // Its own release has shut the module down before the session goes.
            "own-drops-port-then-closes" => {
                drop(output);
                cloudy.shutdown().await;
                engine.session().close().await.expect("close");
            }
            "own-ends" => return,
            other => panic!("unknown mode {other}"),
        }
        cloudy.shutdown().await;
    });
    std::process::exit(0);
}

async fn serve(cloudy: ModuleContext, mode: String, root: PathBuf) -> reiny::Result<()> {
    hand_over(
        &root.join(format!("{mode}.pid")),
        std::process::id().to_string(),
    )?;
    if mode == "host" {
        let runtime = root.join("host-runtime");
        std::fs::create_dir(&runtime)?;
        let mut command = tokio::process::Command::new(cloudy.artifact("child")?);
        command.arg(format!("root={}", root.display()));
        let mut child = cloudy.spawn_owned_child("driver", &mut command, &runtime)?;
        child.wait_ready().await?;
        cloudy.ready()?;
        return std::future::pending().await;
    }
    match mode.as_str() {
        "parks" => return stop_order::controller(cloudy, root).await,
        "drives" => return stop_order::driver(cloudy, root).await,
        // Keeps an `apply` waiting.
        "late" => {
            cloudy.shutdown().await;
            return Ok(());
        }
        _ => {}
    }
    let output = cloudy.output::<Sample>("value")?;
    cloudy.ready()?;
    if mode == "child" || mode == "healthy" {
        cloudy.shutdown().await;
        std::fs::write(root.join(format!("{mode}.cleaned")), "")?;
        return Ok(());
    }
    while !root.join("fail").exists() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    match mode.as_str() {
        "main-errors" => {
            // A worker that does not watch shutdown outlives the main function.
            tokio::task::spawn_blocking(|| {
                loop {
                    std::thread::sleep(Duration::from_secs(1));
                }
            });
            return Err(std::io::Error::other("the device failed").into());
        }
        "task-panics" => {
            tokio::spawn(async move {
                let _output = output;
                panic!("the command task failed");
            });
        }
        "port-dropped" => drop(output),
        "ends" => return Ok(()),
        // Asked to stop, it cleans up and returns as after any stop.
        "port-dropped-heeds" => {
            drop(output);
            cloudy.shutdown().await;
            // Longer than the SDK waits before it gives the module up: the port that went has
            // requested the shutdown already.
            tokio::time::sleep(Duration::from_secs(3)).await;
            std::fs::write(root.join(format!("{mode}.cleaned")), "")?;
            return Ok(());
        }
        other => panic!("unknown mode {other}"),
    }
    std::future::pending().await
}

struct Deployment {
    root: tempfile::TempDir,
    name: String,
    /// The router every module and the owner connect to.
    router: zenoh::Session,
    /// Set where the test holds the owner's log.
    log: Option<owner_log::Log>,
}

impl Drop for Deployment {
    fn drop(&mut self) {
        if let Some(log) = &mut self.log {
            log.drain();
        }
        if let Ok(Some(client)) = DeploymentClient::find(self.root.path())
            && let Err(error) = client.stop()
        {
            eprintln!("deployment cleanup: {error:#}");
        }
    }
}

impl Deployment {
    /// Apply one module per mode and return once all of them are ready.
    fn start(modes: &[&str], on_failure: &str) -> Result<Self> {
        Self::start_after(modes, on_failure, |_| Ok(None))
    }

    /// `start`, with `before` run on the directory before it is applied.
    fn start_after(
        modes: &[&str],
        on_failure: &str,
        before: impl FnOnce(&Path) -> Result<Option<owner_log::Log>>,
    ) -> Result<Self> {
        let (deployment, apply) = Self::launch(modes, on_failure, true, before)?;
        let applied = apply.wait_with_output()?;
        ensure!(
            applied.status.success(),
            "apply: {}",
            String::from_utf8_lossy(&applied.stderr)
        );
        Ok(deployment)
    }

    /// Spawn the `apply` of one module per mode; without `detach` it stays in the foreground,
    /// in a process group of its own.
    fn launch(
        modes: &[&str],
        on_failure: &str,
        detach: bool,
        before: impl FnOnce(&Path) -> Result<Option<owner_log::Log>>,
    ) -> Result<(Self, Child)> {
        let root = tempfile::tempdir()?;
        let name = format!(
            "withdrawn-{}",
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
        let test_binary = std::env::current_exe()?;
        script(root.path(), EXECUTABLE, &test_binary, "")?;
        script(root.path(), "child", &test_binary, "mode=child")?;

        let mut modules = serde_json::Map::new();
        for mode in modes {
            let contract = json!({ "type": "t.Sample" });
            let mut manifest = json!({
                "version": 3,
                "run": {
                    "provider": "local", "bin": EXECUTABLE, "on_failure": on_failure,
                    "args": [format!("mode={mode}"), format!("root={}", root.path().display())],
                },
                "out": { "value": contract },
            });
            let mut call = json!({ "source": mode, "out": { "value": contract } });
            if mode.starts_with("own-") && *mode != "own-stops-then-closes" {
                manifest["run"]["kind"] = json!("task");
            }
            if mode.ends_with("host") {
                manifest["run"]["companions"] = json!(["child"]);
                manifest["owned_children"] = json!({ "driver": { "outputs": ["value"] } });
            }
            call.as_object_mut().context("call")?.remove("out");
            modules.insert((*mode).to_owned(), call);
            let directory = root.path().join(mode);
            std::fs::create_dir(&directory)?;
            std::fs::write(
                directory.join("main.yaml"),
                serde_yaml::to_string(&manifest)?,
            )?;
        }
        std::fs::write(
            root.path().join("main.yaml"),
            serde_yaml::to_string(&json!({
                "version": 3, "deployment": name,
                "providers": { "local": {
                    "type": "process", "bin_dir": "bin",
                    "zenoh_config": "zenoh.json", "connect": [endpoint],
                }},
                "modules": Value::Object(modules),
            }))?,
        )?;
        let log = before(root.path())?;
        let mut apply = Command::new(BIN);
        apply.args(["apply", "--ready-timeout", "60"]);
        if detach {
            apply.arg("--detach");
        } else {
            std::os::unix::process::CommandExt::process_group(&mut apply, 0);
        }
        // As from inside a module of another deployment: no process may be given this.
        apply.env("REINY_SPAWNED", "outer:18446744073709551615");
        let apply = apply
            .arg(root.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let deployment = Self {
            root,
            name,
            router,
            log,
        };
        Ok((deployment, apply))
    }

    fn status(&self) -> Result<DeploymentStatus> {
        DeploymentClient::find(self.root.path())?
            .context("no live owner")?
            .status()
    }

    fn module<'a>(&self, status: &'a DeploymentStatus, mode: &str) -> Result<&'a ModuleStatus> {
        status
            .modules
            .get(&format!("{}/{mode}", self.name))
            .with_context(|| format!("no module {mode}"))
    }

    fn pid(&self, mode: &str) -> Result<u32> {
        let file = self.root.path().join(format!("{mode}.pid"));
        Ok(std::fs::read_to_string(file)?.trim().parse()?)
    }

    /// Let the modules that wait for it fail or end.
    fn fail(&self) -> Result<()> {
        std::fs::write(self.root.path().join("fail"), "")?;
        Ok(())
    }

    fn wait_for(&self, done: impl Fn(&DeploymentStatus) -> bool) -> Result<DeploymentStatus> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let status = match self.status() {
                Ok(status) => status,
                // The owner answers nothing while it stops modules, one after another, and
                // several of them take longer than a status request waits.
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(100));
                    continue;
                }
                Err(error) => return Err(error),
            };
            if done(&status) {
                return Ok(status);
            }
            ensure!(Instant::now() < deadline, "gave up waiting: {status:#?}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// The executable `name`: the test binary, as the module side of it.
fn script(root: &Path, name: &str, test_binary: &Path, mode: &str) -> Result<()> {
    let path = root.join("bin").join(name);
    std::fs::write(
        &path,
        format!(
            "#!/bin/sh\nexec '{}' --exact module --nocapture -- {mode} \"$@\"\n",
            test_binary.display()
        ),
    )?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;
    Ok(())
}

fn kill(pid: u32) -> Result<()> {
    let status = Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()?;
    ensure!(status.success(), "kill {pid}: {status}");
    Ok(())
}

fn alive(pid: u32) -> Result<bool> {
    Ok(Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(Stdio::null())
        .status()?
        .success())
}

#[test]
fn a_module_that_withdraws_after_a_fault_is_stopped() -> Result<()> {
    let faults = ["main-errors", "task-panics", "port-dropped", "host"];
    let modes: Vec<_> = faults.iter().copied().chain(["ends", "healthy"]).collect();
    let deployment = Deployment::start(&modes, "report")?;
    let healthy = deployment.pid("healthy")?;

    deployment.fail()?;
    kill(deployment.pid("child")?)?;

    let status = deployment.wait_for(|status| {
        faults.iter().chain(&["ends"]).all(|mode| {
            deployment
                .module(status, mode)
                .is_ok_and(|module| module.phase == DeploymentPhase::Failed)
        })
    })?;
    for mode in faults {
        let error = deployment.module(&status, mode)?.error.as_deref();
        assert_eq!(error, Some(WITHDREW), "{mode}");
        assert!(!alive(deployment.pid(mode)?)?, "{mode} is still running");
    }
    // A module that ends on its own is judged by how it ended, as ever.
    let ended = deployment.module(&status, "ends")?.error.as_deref();
    assert_eq!(ended, Some("process exited: exit status: 0"));
    let module = deployment.module(&status, "healthy")?;
    assert_eq!(module.phase, DeploymentPhase::Ready);
    assert_eq!(module.pid, Some(healthy));
    Ok(())
}

/// A module of `mode` whose failure suspends the deployment, beside a healthy one.
fn suspends(mode: &str, fail: impl FnOnce(&Deployment) -> Result<()>) -> Result<()> {
    let deployment = Deployment::start(&[mode, "healthy"], "suspend_deployment")?;

    fail(&deployment)?;

    let status = deployment.wait_for(|status| status.phase == DeploymentPhase::Suspended)?;
    let error = deployment.module(&status, mode)?.error.as_deref();
    assert_eq!(error, Some(WITHDREW));
    assert!(!alive(deployment.pid(mode)?)?);
    assert!(!alive(deployment.pid("healthy")?)?);
    Ok(())
}

#[test]
fn a_main_that_fails_suspends_the_deployment() -> Result<()> {
    suspends("main-errors", Deployment::fail)
}

#[test]
fn a_task_that_panics_suspends_the_deployment() -> Result<()> {
    suspends("task-panics", Deployment::fail)
}

#[test]
fn an_owned_child_that_ends_suspends_the_deployment() -> Result<()> {
    suspends("host", |deployment| kill(deployment.pid("child")?))
}

/// A task that could not go on because its transport closed did not do its work, whatever it
/// exits with. One that releases its port, or ends, did.
#[test]
fn a_task_whose_transport_closed_has_failed() -> Result<()> {
    let lost = ["own-panics", "own-closes"];
    let done = [
        "own-drops-port",
        "own-drops-port-then-closes",
        "own-ends",
        "own-drops-context-then-closes",
        // The reason is lost with the mark, so the exit status is what is left.
        "own-panics-unmarked",
    ];
    let modes: Vec<_> = lost
        .iter()
        .chain(&done)
        .copied()
        .chain(["healthy"])
        .collect();
    let deployment = Deployment::start(&modes, "report")?;

    deployment.fail()?;

    let ended = |status: &DeploymentStatus, mode: &str| {
        deployment.module(status, mode).is_ok_and(|module| {
            matches!(
                module.phase,
                DeploymentPhase::Failed | DeploymentPhase::Completed
            )
        })
    };
    let status =
        deployment.wait_for(|status| lost.iter().chain(&done).all(|mode| ended(status, mode)))?;
    for mode in lost {
        let module = deployment.module(&status, mode)?;
        assert_eq!(module.phase, DeploymentPhase::Failed, "{mode}");
        let error = module.error.as_deref().unwrap_or_default();
        assert!(error.starts_with("the transport closed"), "{mode}: {error}");
    }
    for mode in done {
        let module = deployment.module(&status, mode)?;
        assert_eq!(module.phase, DeploymentPhase::Completed, "{mode}");
    }
    // Without a log subscriber the reason still has to be in the module's output, once.
    let said = output_of_modules(&deployment.root.path().join(".reiny"))?;
    assert_eq!(
        said.matches("the transport closed: ").count(),
        lost.len() + 1,
        "{said}"
    );
    assert!(
        said.lines()
            .any(|line| line.contains("the transport closed: ")
                && line.contains("cannot mark why readiness was withdrawn: ")),
        "{said}"
    );
    Ok(())
}

/// Everything the modules of a deployment wrote to their standard error.
fn output_of_modules(directory: &Path) -> Result<String> {
    let mut said = String::new();
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if path.is_dir() {
            said.push_str(&output_of_modules(&path)?);
        } else if path.file_name().is_some_and(|name| name == "stderr.log") {
            said.push_str(&String::from_utf8_lossy(&std::fs::read(&path)?));
        }
    }
    Ok(said)
}

#[test]
fn a_task_whose_transport_closed_suspends_the_deployment() -> Result<()> {
    let deployment = Deployment::start(&["own-panics", "healthy"], "suspend_deployment")?;
    deployment.fail()?;
    deployment.wait_for(|status| status.phase == DeploymentPhase::Suspended)?;
    assert!(!alive(deployment.pid("healthy")?)?);
    Ok(())
}

/// A program that closes its session once it was asked to stop has ended well.
#[test]
fn a_session_closed_after_a_stop_is_no_fault() -> Result<()> {
    let mode = "own-stops-then-closes";
    let deployment = Deployment::start(&[mode, "healthy"], "report")?;
    DeploymentClient::find(deployment.root.path())?
        .context("no live owner")?
        .stop()?;
    let file = deployment.root.path().join(format!("{mode}.result"));
    let deadline = Instant::now() + PATIENCE;
    let said = loop {
        match std::fs::read_to_string(&file) {
            Ok(said) if !said.is_empty() => break said,
            _ => ensure!(Instant::now() < deadline, "no result"),
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(said, "ok");
    Ok(())
}
