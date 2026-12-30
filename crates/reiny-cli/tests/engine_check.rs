//! A version 5 deployment of real SDK modules: the launcher and the child both find the bus
//! through `engine_config`, and an owned child takes over the engine and the bindings version
//! of its parent.
//!
//! The modules are this test binary again, started through a script per executable.
#![cfg(unix)]
#![allow(clippy::expect_used, clippy::panic)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use reiny::{ModuleContext, RuntimeOptions};
use reiny_engine_zenoh::ZenohOptions;
use reiny_engine_zenoh::zenoh::{self, Wait};
use reiny_launch::DeploymentClient;
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");
const PATIENCE: Duration = Duration::from_secs(90);

/// The module side of this test binary; does nothing when the suite runs normally.
#[test]
fn module() {
    let argument = |key: &str| {
        std::env::args().find_map(|argument| Some(argument.strip_prefix(key)?.to_owned()))
    };
    let (Some(mode), Some(root)) = (argument("mode="), argument("root=")) else {
        return;
    };
    if std::env::args().any(|argument| argument == "report=another") {
        report_another(Path::new(&root)).expect("report");
        return;
    }
    let options = RuntimeOptions::from_args("module", ZenohOptions::default());
    reiny::run_with(options, |cloudy| serve(cloudy, mode, PathBuf::from(root))).expect("module");
}

/// A child that reports another engine than its parent runs on, without opening any. The
/// test declares the liveliness that goes with the report.
fn report_another(root: &Path) -> std::io::Result<()> {
    hand_over(&root.join("child.pid"), std::process::id().to_string())?;
    let report = std::env::var_os("REINY_MODULE_REPORT").expect("report path");
    std::fs::copy(root.join("child.report"), report)?;
    std::thread::sleep(PATIENCE);
    Ok(())
}

/// Write a file that the test reads, so that it is there whole or not at all.
fn hand_over(path: &Path, content: impl AsRef<[u8]>) -> std::io::Result<()> {
    let part = path.with_extension("part");
    std::fs::write(&part, content)?;
    std::fs::rename(&part, path)
}

async fn serve(cloudy: ModuleContext, mode: String, root: PathBuf) -> reiny::Result<()> {
    if mode == "child" {
        let arguments: Vec<String> = std::env::args().collect();
        let bindings = arguments
            .windows(2)
            .find(|pair| pair[0] == "--module-bindings")
            .map(|pair| std::fs::read(&pair[1]))
            .expect("bindings")?;
        hand_over(&root.join("child.bindings"), bindings)?;
        hand_over(&root.join("child.argv"), arguments.join(" "))?;
        cloudy.ready()?;
        cloudy.shutdown().await;
        return Ok(());
    }
    let mut command = tokio::process::Command::new(cloudy.artifact("child")?);
    if mode != "parent" {
        command.arg("report=another");
    }
    let directory = root.join("children");
    std::fs::create_dir_all(&directory)?;
    let mut child = cloudy.spawn_owned_child("driver", &mut command, &directory)?;
    let said = child
        .wait_ready()
        .await
        .map_or_else(|error| format!("{error:#}"), |()| "ready".to_owned());
    hand_over(&root.join("child.ready"), said)?;
    // Refused unless every declared child is ready.
    if let Err(error) = cloudy.ready() {
        hand_over(&root.join("parent.refused"), format!("{error:#}"))?;
    }
    cloudy.shutdown().await;
    Ok(())
}

struct Deployment {
    root: tempfile::TempDir,
    name: String,
    session: zenoh::Session,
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
    /// One version 5 module in `mode` with an owned child `driver`. Only `engine_config`
    /// says where the bus is.
    fn new(mode: &str) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let name = format!(
            "engine-{}",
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
        let path = root.path();
        std::fs::write(
            path.join("engine.json"),
            json!({
                "connect": {"endpoints": [endpoint]},
                "scouting": {"multicast": {"enabled": false}}
            })
            .to_string(),
        )?;
        std::fs::create_dir(path.join("bin"))?;
        let test_binary = std::env::current_exe()?;
        for (bin, mode) in [("module", mode), ("child", "child")] {
            let script = path.join("bin").join(bin);
            std::fs::write(
                &script,
                format!(
                    "#!/bin/sh\nexec '{}' --exact module --nocapture -- mode={mode} \\\n'root={}' \"$@\"\n",
                    test_binary.display(),
                    path.display()
                ),
            )?;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))?;
        }
        std::fs::create_dir(path.join("parent"))?;
        std::fs::write(
            path.join("parent/main.yaml"),
            "version: 5\nimpl: {bin: module, companions: [child], owned_children: {driver: {}}}\n",
        )?;
        std::fs::write(
            path.join("main.yaml"),
            format!(
                "version: 5\ndeployment: {name}\nengine: zenoh\nengine_config: engine.json\n\
                 providers: {{local: {{bin_dir: bin}}}}\n\
                 modules: {{parent: {{source: parent}}}}\n"
            ),
        )?;
        Ok(Self {
            root,
            name,
            session,
        })
    }

    /// The liveliness a ready module of `namespace` declares.
    fn alive(&self, namespace: &str) -> Result<zenoh::liveliness::LivelinessToken> {
        self.session
            .liveliness()
            .declare_token(format!("reiny/v3/{}/{namespace}/@ready", self.name))
            .wait()
            .map_err(anyhow::Error::msg)
    }

    fn apply(&self) -> Result<Output> {
        Ok(Command::new(BIN)
            .args(["apply", "--detach", "--ready-timeout", "25"])
            .arg(self.root.path())
            .output()?)
    }

    fn read(&self, file: &str) -> Result<String> {
        let path = self.root.path().join(file);
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Ok(text) = std::fs::read_to_string(&path) {
                return Ok(text);
            }
            ensure!(Instant::now() < deadline, "no {file}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn real_modules_and_their_owned_child_use_the_engine_of_a_version_5_deployment() -> Result<()> {
    let deployment = Deployment::new("parent")?;

    let applied = deployment.apply()?;

    ensure!(applied.status.success(), "{}", stderr(&applied));
    assert_eq!(deployment.read("child.ready")?, "ready");
    let status = DeploymentClient::find(deployment.root.path())?
        .context("owner")?
        .status()?;
    let parent = &status.modules[&format!("{}/parent", deployment.name)];
    let report = parent.report.as_ref().context("report")?;
    assert_eq!(report.engine.as_deref(), Some("zenoh"));
    let bindings: Value = serde_json::from_str(&deployment.read("child.bindings")?)?;
    assert_eq!(bindings["version"], 4);
    let arguments = deployment.read("child.argv")?;
    assert!(arguments.contains("--engine zenoh"), "{arguments}");
    assert!(arguments.contains("--engine-config "), "{arguments}");
    Ok(())
}

/// Versions 3 and 4 name no engine, so their parents compare none.
#[test]
fn an_owned_child_of_a_version_3_deployment_is_not_held_to_an_engine() -> Result<()> {
    let deployment = Deployment::new("parent-of-another")?;
    let path = deployment.root.path();
    let child = format!("{}/parent/owned/driver", deployment.name);
    std::fs::write(
        path.join("child.report"),
        another_engine(&deployment, &child),
    )?;
    std::fs::write(
        path.join("main.yaml"),
        format!(
            "version: 3\ndeployment: {}\n\
             providers: {{local: {{type: process, bin_dir: bin, zenoh_config: engine.json}}}}\n\
             modules: {{parent: {{source: parent}}}}\n",
            deployment.name
        ),
    )?;
    std::fs::write(
        path.join("parent/main.yaml"),
        "version: 3\nrun: {provider: local, bin: module, companions: [child]}\n\
         owned_children: {driver: {}}\n",
    )?;
    let mut apply = Command::new(BIN)
        .args(["apply", "--detach", "--ready-timeout", "25"])
        .arg(path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    deployment.read("child.pid")?;
    let _alive = deployment.alive(&child)?;

    // The parent ends by itself once it has heard of its child.
    assert_eq!(deployment.read("child.ready")?, "ready");
    apply.wait()?;
    Ok(())
}

/// A report of a child that runs on another engine than `zenoh`.
fn another_engine(deployment: &Deployment, child: &str) -> String {
    json!({
        "version": 4, "engine": "link", "fingerprint_version": 2, "namespace": child,
        "endpoint_namespace": format!("{}/parent", deployment.name),
        "inputs": {}, "outputs": {},
    })
    .to_string()
}

#[test]
fn an_owned_child_that_reports_another_engine_is_stopped() -> Result<()> {
    a_child_is_stopped_for(Some("link"), "`link`")
}

/// A report that names no engine is told by that, not by what else is wrong with it.
#[test]
fn an_owned_child_that_reports_no_engine_is_stopped() -> Result<()> {
    a_child_is_stopped_for(None, "`none`")
}

fn a_child_is_stopped_for(engine: Option<&str>, named: &str) -> Result<()> {
    let deployment = Deployment::new("parent-of-another")?;
    let child = format!("{}/parent/owned/driver", deployment.name);
    let mut report: Value = serde_json::from_str(&another_engine(&deployment, &child))?;
    match engine {
        Some(engine) => report["engine"] = engine.into(),
        None => {
            report.as_object_mut().context("report")?.remove("engine");
        }
    }
    std::fs::write(
        deployment.root.path().join("child.report"),
        report.to_string(),
    )?;
    let apply = Command::new(BIN)
        .args(["apply", "--detach", "--ready-timeout", "25"])
        .arg(deployment.root.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    // As a child does, only once it runs.
    let pid = deployment.read("child.pid")?;
    let _alive = deployment.alive(&child)?;
    let applied = apply.wait_with_output()?;

    assert!(!applied.status.success());
    // The parent ends because its child was killed, not because `apply` gave up waiting.
    assert!(
        !stderr(&applied).contains("timed out"),
        "{}",
        stderr(&applied)
    );
    let said = deployment.read("child.ready")?;
    assert!(said.contains("`zenoh`") && said.contains(named), "{said}");
    deployment.read("parent.refused")?;
    let gone = Instant::now() + PATIENCE;
    while Path::new(&format!("/proc/{}", pid.trim())).exists() {
        ensure!(Instant::now() < gone, "the child is still running");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}
