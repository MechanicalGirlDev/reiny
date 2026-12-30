//! `reiny` itself as a module of a deployment: the launcher gives it the flags it gives every
//! module, in version 5 `--engine` and `--engine-config` among them.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use prost::Message;
use reiny::{Descriptor, MessageType};
use reiny_engine_zenoh::zenoh::{self, Wait};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");
const DEADLINE: Duration = Duration::from_secs(30);
const DESCRIPTOR: &[u8] = b"\x0a\x44\x0a\x09bag.proto\x12\x03bag\x22\x14\x0a\x05Probe\x12\x0b\x0a\x03seq\x18\x01\x20\x01\x28\x0d\x22\x14\x0a\x05Reply\x12\x0b\x0a\x03seq\x18\x01\x20\x01\x28\x0d\x62\x06proto3";

#[derive(Clone, PartialEq, Message)]
struct Probe {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

impl MessageType for Probe {
    const TYPE_NAME: &'static str = "bag.Probe";
    const SCHEMA_FINGERPRINT: u64 = 0x6be7_59d3_e446_4911;
    const DESCRIPTOR: Option<Descriptor> = Some(Descriptor {
        message: "bag.Probe",
        file_set: DESCRIPTOR,
    });
}

#[derive(Clone, PartialEq, Message)]
struct Reply {
    #[prost(uint32, tag = "1")]
    seq: u32,
}

impl MessageType for Reply {
    const TYPE_NAME: &'static str = "bag.Reply";
    const SCHEMA_FINGERPRINT: u64 = 0x3740_28ee_5cbf_c0cd;
    const DESCRIPTOR: Option<Descriptor> = Some(Descriptor {
        message: "bag.Reply",
        file_set: DESCRIPTOR,
    });
}

impl reiny::Service for Probe {
    type Response = Reply;
}

/// The peer of the commands: a server with `serve`, a subscriber with `listen`, otherwise a
/// publisher of one sample every 20 ms, the last one sent noted in `progress=`.
#[test]
#[ignore = "a module of the deployments below"]
fn publisher_module() -> Result<()> {
    let has = |wanted: &str| std::env::args().any(|arg| arg == wanted);
    let (serve, listen) = (has("serve"), has("listen"));
    let progress =
        std::env::args().find_map(|arg| arg.strip_prefix("progress=").map(PathBuf::from));
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let options = reiny::RuntimeOptions::from_args(
            "producer",
            reiny_engine_zenoh::ZenohOptions::default(),
        );
        let context = reiny::ModuleContext::open(options).await?;
        for (name, fingerprint) in [
            (Probe::TYPE_NAME, Probe::SCHEMA_FINGERPRINT),
            (Reply::TYPE_NAME, Reply::SCHEMA_FINGERPRINT),
        ] {
            let real = reiny_build::message_fingerprint(DESCRIPTOR, name)?;
            ensure!(
                real == Some(fingerprint),
                "fingerprint drift of {name}: {real:x?}"
            );
        }
        if serve {
            let mut server = context.rpc_server::<Probe>("ask")?;
            context.ready()?;
            loop {
                tokio::select! {
                    () = context.shutdown() => return Ok(()),
                    Some(request) = server.recv() => request.reply(Reply { seq: 1 }).await?,
                }
            }
        }
        if listen {
            let mut input = context.input::<Probe>("back")?;
            context.ready()?;
            loop {
                tokio::select! {
                    () = context.shutdown() => return Ok(()),
                    _ = input.recv() => {}
                }
            }
        }
        let progress = progress.context("progress=")?;
        let output = context.output::<Probe>("value")?;
        context.ready()?;
        for seq in 0.. {
            tokio::select! {
                () = context.shutdown() => break,
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
            output.send(Probe { seq }).await?;
            std::fs::write(progress.with_extension("new"), seq.to_string())?;
            std::fs::rename(progress.with_extension("new"), &progress)?;
        }
        Ok(())
    })
}

struct Port {
    name: &'static str,
    /// The source of an input; `None` is an output.
    from: Option<&'static str>,
    rpc: bool,
}

/// One module of a deployment: the CLI, or the peer above.
struct Call {
    name: &'static str,
    cli: bool,
    args: Vec<String>,
    ports: Vec<Port>,
    task: bool,
    restarts: bool,
}

impl Call {
    fn peer(name: &'static str, args: &[&str]) -> Self {
        Self {
            name,
            cli: false,
            args: args.iter().map(ToString::to_string).collect(),
            ports: Vec::new(),
            task: false,
            restarts: false,
        }
    }

    fn cli(name: &'static str, args: &[&str]) -> Self {
        let mut call = Self::peer(name, args);
        call.cli = true;
        call
    }

    fn port(mut self, name: &'static str, from: Option<&'static str>, rpc: bool) -> Self {
        self.ports.push(Port { name, from, rpc });
        self
    }

    fn takes(self, name: &'static str, from: &'static str) -> Self {
        self.port(name, Some(from), false)
    }

    fn gives(self, name: &'static str) -> Self {
        self.port(name, None, false)
    }

    fn task(mut self) -> Self {
        self.task = true;
        self
    }
}

struct Deployment {
    root: tempfile::TempDir,
    name: String,
    version: u32,
    endpoint: String,
    _router: zenoh::Session,
}

impl Drop for Deployment {
    fn drop(&mut self) {
        let _ = self.cli(&["stop"]);
    }
}

impl Deployment {
    fn new(version: u32) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let name = format!(
            "module-{}",
            root.path()
                .file_name()
                .context("directory")?
                .to_string_lossy()
                .trim_start_matches('.')
        );
        let mut config = zenoh::Config::default();
        for (key, value) in [
            ("listen/endpoints", "[\"tcp/127.0.0.1:0\"]"),
            ("scouting/multicast/enabled", "false"),
            ("mode", "\"router\""),
        ] {
            config
                .insert_json5(key, value)
                .map_err(anyhow::Error::msg)?;
        }
        let router = zenoh::open(config).wait().map_err(anyhow::Error::msg)?;
        let endpoint = router
            .info()
            .locators()
            .wait()
            .first()
            .context("locator")?
            .to_string();
        // Only this file says where the bus of the deployment is.
        // A client: the recorder asks for the schema once, as soon as its session is open, and
        // the router answers that from the start, a peer only after it has heard of the publisher.
        std::fs::write(
            root.path().join("zenoh.json"),
            json!({
                "mode": "client",
                "connect": {"endpoints": [endpoint]},
                "scouting": {"multicast": {"enabled": false}}
            })
            .to_string(),
        )?;
        std::fs::create_dir(root.path().join("bin"))?;
        let publisher = root.path().join("bin/publisher");
        std::fs::write(
            &publisher,
            format!(
                "#!/bin/sh\nexec '{}' --ignored --exact publisher_module --nocapture -- \"$@\"\n",
                std::env::current_exe()?.display()
            ),
        )?;
        std::fs::set_permissions(&publisher, std::fs::Permissions::from_mode(0o755))?;
        Ok(Self {
            root,
            name,
            version,
            endpoint,
            _router: router,
        })
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn progress(&self) -> String {
        format!("progress={}", self.path("progress").display())
    }

    fn describe(&self, calls: &[Call]) -> Result<()> {
        let progress = self.progress();
        let producer = Call::peer("producer", &[&progress]).gives("value");
        let mut modules = serde_json::Map::new();
        for module in std::iter::once(&producer).chain(calls) {
            let (provider, bin) = if module.cli {
                ("cli", "reiny")
            } else {
                ("local", "publisher")
            };
            let mut call = json!({"source": module.name});
            let mut leaf = if self.version == 3 {
                json!({"version": 3, "run": {"provider": provider, "bin": bin, "args": module.args}})
            } else {
                call["provider"] = provider.into();
                call["args"] = json!(module.args);
                if module.task {
                    call["kind"] = "task".into();
                }
                if module.restarts {
                    call["restart"] = "on_failure".into();
                }
                json!({"version": 5, "impl": {"bin": bin}})
            };
            for port in &module.ports {
                let side = if port.from.is_some() { "in" } else { "out" };
                if self.version == 3 {
                    ensure!(!port.rpc, "no RPC in the version 3 cases");
                    leaf[side][port.name] = json!({"type": "bag.Probe"});
                    call[side][port.name] = leaf[side][port.name].clone();
                    if let Some(from) = port.from {
                        call["in"][port.name]["from"] = from.into();
                    }
                } else {
                    leaf[side][port.name] = if port.rpc {
                        json!({"type": "bag.Probe", "response": "bag.Reply"})
                    } else {
                        "bag.Probe".into()
                    };
                    if let Some(from) = port.from {
                        call["in"][port.name] = from.into();
                    }
                }
            }
            modules.insert(module.name.into(), call);
            std::fs::create_dir_all(self.path(module.name))?;
            std::fs::write(
                self.path(module.name).join("main.yaml"),
                serde_yaml::to_string(&leaf)?,
            )?;
        }
        let cli = Path::new(BIN).parent().context("the CLI's directory")?;
        let root = if self.version == 3 {
            let provider = |bin_dir: &Path| {
                json!({"type": "process", "bin_dir": bin_dir, "zenoh_config": "zenoh.json",
                    "connect": [self.endpoint]})
            };
            json!({
                "version": 3, "deployment": self.name, "domain": self.name,
                "providers": {"local": provider(Path::new("bin")), "cli": provider(cli)},
                "modules": modules,
            })
        } else {
            json!({
                "version": 5, "deployment": self.name, "domain": self.name,
                "engine": "zenoh", "engine_config": "zenoh.json",
                "providers": {"local": {"bin_dir": "bin"}, "cli": {"bin_dir": cli}},
                "modules": modules,
            })
        };
        std::fs::write(self.path("main.yaml"), serde_yaml::to_string(&root)?)?;
        Ok(())
    }

    fn cli(&self, args: &[&str]) -> Result<Output> {
        Ok(Command::new(BIN)
            .args(args)
            .arg(self.root.path())
            .stdin(Stdio::null())
            .output()?)
    }

    /// What the CLI and the modules said, for a failure.
    fn said(&self, output: &Output) -> String {
        let mut said = String::from_utf8_lossy(&output.stderr).into_owned();
        let generations = self.path(".reiny/generations");
        let directories = |path: &Path| {
            std::fs::read_dir(path)
                .into_iter()
                .flatten()
                .flatten()
                .map(|entry| entry.path())
                .collect::<Vec<_>>()
        };
        for module in directories(&generations)
            .iter()
            .flat_map(|g| directories(g))
        {
            let log = std::fs::read_to_string(module.join("stderr.log")).unwrap_or_default();
            if !log.is_empty() {
                said.push_str(&log);
            }
        }
        said
    }

    fn apply(&self) -> Result<()> {
        let output = self.cli(&["apply", "--detach", "--ready-timeout", "30"])?;
        ensure!(output.status.success(), "apply: {}", self.said(&output));
        Ok(())
    }

    fn module(&self, name: &str) -> Result<Value> {
        let output = self.cli(&["status", "--json"])?;
        let status: Value = serde_json::from_slice(&output.stdout)
            .with_context(|| format!("status: {}", self.said(&output)))?;
        Ok(status["modules"][format!("{}/{name}", self.name)].clone())
    }

    fn published(&self) -> u32 {
        std::fs::read_to_string(self.path("progress"))
            .ok()
            .and_then(|text| text.parse().ok())
            .unwrap_or(0)
    }

    fn publish_on(&self, more: u32) -> Result<()> {
        let target = self.published() + more;
        let deadline = Instant::now() + DEADLINE;
        while self.published() < target {
            ensure!(Instant::now() < deadline, "the publisher stopped");
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }
}

fn recorder(out: &str) -> Call {
    Call::cli("recorder", &["bag", "record", "--out", out]).takes("value", "producer.value")
}

fn records_until_stopped(version: u32) -> Result<()> {
    let deployment = Deployment::new(version)?;
    // The recorder asks once for the schema, so the publisher is up first.
    deployment.describe(&[])?;
    deployment.apply()?;
    let bag = deployment.path("record.mcap");
    let out = bag.to_str().context("path")?;
    deployment.describe(&[recorder(out)])?;
    deployment.apply()?;
    let module = deployment.module("recorder")?;
    ensure!(module["phase"] == "ready", "{module}");
    deployment.publish_on(50)?;
    let output = deployment.cli(&["stop"])?;
    ensure!(
        output.status.success(),
        "stop: {}",
        deployment.said(&output)
    );

    // A file cut short has no summary.
    let bytes = std::fs::read(&bag)?;
    ensure!(
        mcap::Summary::read(&bytes)?.is_some(),
        "the file has no summary"
    );
    let mut samples = Vec::new();
    for message in mcap::MessageStream::new(&bytes)? {
        samples.push(Probe::decode(message?.data.as_ref())?.seq);
    }
    ensure!(samples.len() >= 50, "{} samples", samples.len());
    ensure!(
        samples.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "samples are missing: {samples:?}"
    );
    Ok(())
}

#[test]
fn a_recorder_in_version_3_records_until_stopped() -> Result<()> {
    records_until_stopped(3)
}

#[test]
fn a_recorder_in_version_5_records_until_stopped() -> Result<()> {
    records_until_stopped(5)
}

/// Every command that opens the bus, each as a module of one deployment of version 5.
#[test]
fn every_bus_command_runs_as_a_module_of_version_5() -> Result<()> {
    let deployment = Deployment::new(5)?;
    let server = || Call::peer("server", &["serve"]).port("ask", None, true);
    deployment.describe(&[server()])?;
    deployment.apply()?;
    let bag = deployment.path("record.mcap");
    let out = bag.to_str().context("path")?;
    deployment.describe(&[server(), recorder(out)])?;
    deployment.apply()?;
    deployment.publish_on(20)?;

    // Removing the recorder finishes its file, which `bag play` then replays.
    let task = |name, args: &[&str]| Call::cli(name, args).task();
    let info = format!("{}/producer", deployment.name);
    let map = format!(
        "reiny/v3/{0}/{0}/producer/@out/value/bag.Probe=replayed",
        deployment.name
    );
    let value = |name, command: &[&str]| Call::cli(name, command).takes("value", "producer.value");
    let mut calls = vec![
        server(),
        value("echo", &["topic", "echo", "value"]),
        value("hz", &["topic", "hz", "value"]),
        value("bw", &["topic", "bw", "value"]),
        task("topics", &["topic", "list"]),
        task("nodes", &["node", "list"]),
        task("node", &["node", "info", &info]),
        task("services", &["service", "list"]),
        task("call", &["service", "call", "ask", "{}"]).port("ask", Some("server.ask"), true),
    ];
    deployment.describe(&calls)?;
    deployment.apply()?;

    calls.push(task("play", &["bag", "play", out, "--force", "--map", &map]).gives("replayed"));
    calls.push(Call::peer("listener", &["listen"]).takes("back", "publish.value"));
    // It asks the bus for the schema of its listener once, and they start together.
    let mut publish = Call::cli("publish", &["topic", "pub", "value", "{}", "--rate", "10"]);
    publish.restarts = true;
    calls.push(publish.gives("value"));
    deployment.describe(&calls)?;
    deployment.apply()?;
    // A task ends by itself, everything else is Ready and stays.
    for call in &calls {
        let wanted = if call.task { "completed" } else { "ready" };
        let deadline = Instant::now() + DEADLINE;
        loop {
            let module = deployment.module(call.name)?;
            if module["phase"] == wanted {
                break;
            }
            ensure!(Instant::now() < deadline, "{}: {module}", call.name);
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    // There is no `reiny-link` peer here: the bridge takes the flags and gets as far as
    // waiting for one.
    calls.push(value("bridge", &["bridge", "udp", "127.0.0.1:0"]).gives("value"));
    deployment.describe(&calls)?;
    let output = deployment.cli(&["apply", "--detach", "--ready-timeout", "30"])?;
    let said = deployment.said(&output);
    ensure!(
        !output.status.success() && said.contains("waiting for link peer Hello"),
        "{said}"
    );
    Ok(())
}

/// The refusal comes with the arguments: nothing connects to the bus it is pointed at.
#[test]
fn another_engine_is_refused_before_a_session_is_opened() -> Result<()> {
    let bus = std::net::TcpListener::bind("127.0.0.1:0")?;
    bus.set_nonblocking(true)?;
    let endpoint = format!("tcp/{}", bus.local_addr()?);
    let commands: [&[&str]; 12] = [
        &["bag", "record"],
        &["bag", "play", "none.mcap"],
        &["topic", "list"],
        &["topic", "hz", "value"],
        &["topic", "bw", "value"],
        &["topic", "echo", "value"],
        &["topic", "pub", "value"],
        &["node", "list"],
        &["node", "info", "any"],
        &["service", "list"],
        &["service", "call", "ask"],
        &["bridge", "udp", "127.0.0.1:0"],
    ];
    for command in commands {
        let run = |more: &[&str]| {
            Command::new(BIN)
                .args(command)
                .args(["--connect", &endpoint, "--module-bindings", "none.json"])
                .args(more)
                .stdin(Stdio::null())
                .output()
        };
        let output = run(&["--engine", "local"])?;
        let said = String::from_utf8_lossy(&output.stderr);
        ensure!(
            output.status.code() == Some(2)
                && said.contains(
                    "this command runs on the engine `zenoh`, the deployment configures `local`"
                ),
            "{command:?}: {said}"
        );
        let output = run(&["--engine-config", "a.json", "--zenoh-config", "b.json"])?;
        let said = String::from_utf8_lossy(&output.stderr);
        ensure!(
            output.status.code() == Some(2) && said.contains("cannot be used with"),
            "{command:?}: {said}"
        );
    }
    // `bridge` has a subcommand: one flag may stand before it and the other behind it.
    for [before, behind] in [
        ["--zenoh-config", "--engine-config"],
        ["--engine-config", "--zenoh-config"],
    ] {
        let output = Command::new(BIN)
            .args([
                "bridge",
                "--connect",
                &endpoint,
                "--module-bindings",
                "none.json",
            ])
            .args([before, "a.json", "udp", "127.0.0.1:0", behind, "b.json"])
            .stdin(Stdio::null())
            .output()?;
        let said = String::from_utf8_lossy(&output.stderr);
        ensure!(
            output.status.code() == Some(2) && said.contains("cannot be used with"),
            "bridge {before} udp {behind}: {said}"
        );
    }
    ensure!(
        bus.accept().is_err(),
        "a refused command reached for the bus"
    );
    Ok(())
}
