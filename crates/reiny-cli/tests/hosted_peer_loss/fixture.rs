//! Real deployments of component hosts, and the observations made on them.

// Two test binaries share this module, and each uses a part of it.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};

use super::peer::Settings;

pub(crate) const DEADLINE: Duration = Duration::from_secs(60);
/// Longer than any command of these tests takes: an `apply` waits 40 s for readiness.
const COMMAND_DEADLINE: Duration = Duration::from_secs(120);
pub(crate) const PRODUCER: &str = "producer";
pub(crate) const CONSUMER: &str = "consumer";
pub(crate) const STEADY: &str = "steady";
pub(crate) const HOSTS: [&str; 3] = [PRODUCER, CONSUMER, STEADY];

#[derive(Clone)]
struct Report {
    value: Value,
    command: Arc<TcpStream>,
}

/// The latest report of every running component.
#[derive(Clone)]
pub(crate) struct Events {
    address: String,
    latest: Arc<Mutex<BTreeMap<String, Report>>>,
}

impl Events {
    pub(crate) fn listen() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let events = Self {
            address: listener.local_addr()?.to_string(),
            latest: Arc::default(),
        };
        let latest = Arc::clone(&events.latest);
        std::thread::spawn(move || {
            for stream in listener.incoming().map_while(Result::ok) {
                let latest = Arc::clone(&latest);
                std::thread::spawn(move || {
                    let Ok(command) = stream.try_clone().map(Arc::new) else {
                        return;
                    };
                    for line in BufReader::new(stream).lines().map_while(Result::ok) {
                        let Ok(value) = serde_json::from_str::<Value>(&line) else {
                            return;
                        };
                        let Some(namespace) = value["namespace"].as_str().map(str::to_owned) else {
                            return;
                        };
                        let report = Report {
                            value,
                            command: Arc::clone(&command),
                        };
                        latest
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .insert(namespace, report);
                    }
                });
            }
        });
        Ok(events)
    }

    fn report(&self, component: &str) -> Option<Report> {
        self.latest
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&format!("loss/{component}"))
            .cloned()
    }

    pub(crate) fn number(&self, component: &str, counter: &str, field: &str) -> u64 {
        self.report(component)
            .and_then(|report| report.value["counters"][counter][field].as_u64())
            .unwrap_or(0)
    }

    pub(crate) fn detail(&self, component: &str, counter: &str) -> String {
        self.report(component)
            .and_then(|report| {
                report.value["counters"][counter]["detail"]
                    .as_str()
                    .map(str::to_owned)
            })
            .unwrap_or_default()
    }

    pub(crate) fn pid(&self, component: &str) -> Option<u64> {
        self.report(component)?.value["pid"].as_u64()
    }

    /// The process of `component`, to signal it. Never a made-up number: `kill` with 0
    /// reaches the whole process group of the test.
    pub(crate) fn process(&self, component: &str) -> Result<u64> {
        self.pid(component)
            .with_context(|| format!("no process reported for {component}"))
    }

    pub(crate) fn stopped(&self, component: &str) -> bool {
        self.report(component)
            .is_some_and(|report| report.value["event"] == "stop")
    }

    /// End the component's process at once, without any shutdown.
    pub(crate) fn exit(&self, component: &str) -> Result<()> {
        let report = self.report(component).context("component never reported")?;
        (&*report.command).write_all(b"exit\n")?;
        Ok(())
    }

    /// Wait until every counter has grown by `more` successes. A process that took the place
    /// of the one reporting now counts from zero.
    pub(crate) fn grows(&self, counters: &[(&str, &str)], more: u64) -> Result<()> {
        let before: Vec<_> = counters
            .iter()
            .map(|(component, counter)| {
                (self.pid(component), self.number(component, counter, "ok"))
            })
            .collect();
        let behind = || -> Vec<_> {
            counters
                .iter()
                .zip(&before)
                .filter(|((component, counter), (pid, ok))| {
                    let base = if self.pid(component) == *pid { *ok } else { 0 };
                    self.number(component, counter, "ok") < base + more
                })
                .map(|((component, counter), _)| {
                    let failed = self.number(component, counter, "err");
                    let detail = self.detail(component, counter);
                    format!("{component} {counter}: {failed} errors, last {detail:?}")
                })
                .collect()
        };
        wait("growth", || Ok(behind().is_empty()))
            .with_context(|| format!("not growing: {:?}", behind()))
    }
}

pub(crate) fn wait(what: &str, mut done: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + DEADLINE;
    while !done()? {
        ensure!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

/// Runs `command` to its end. One that does not return fails the test with its name: without
/// this a run stood still for 20 minutes and said nothing.
pub(crate) fn run(command: &mut Command) -> Result<Output> {
    let child = command.spawn()?;
    let pid = child.id();
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || drop(sender.send(child.wait_with_output())));
    let Ok(output) = receiver.recv_timeout(COMMAND_DEADLINE) else {
        let killed = signal(pid.into(), "-KILL");
        bail!("{command:?} did not end within {COMMAND_DEADLINE:?} (kill: {killed:?})");
    };
    Ok(output?)
}

/// A loopback address of one `Net`'s own; Linux routes all of 127.0.0.0/8 to loopback.
fn private_loopback() -> Ipv4Addr {
    static NEXT: AtomicU8 = AtomicU8::new(1);
    let [.., high, low] = std::process::id().to_be_bytes();
    // The second octet stays clear of 127.0.0.0/16, where other programs listen.
    Ipv4Addr::new(127, high | 0x80, low, NEXT.fetch_add(1, Ordering::Relaxed))
}

/// What all deployments of one test share: one bus, one set of host addresses and one binary.
pub(crate) struct Net {
    pub(crate) events: Events,
    scratch: tempfile::TempDir,
    domain: String,
    listen: BTreeMap<&'static str, String>,
}

impl Net {
    /// Another build of the one binary that every host runs.
    pub(crate) fn rebuild(&self) -> Result<()> {
        let binary = self.scratch.path().join("bin/peer-host");
        let next = binary.with_extension("next");
        std::fs::copy(&binary, &next)?;
        std::fs::File::options()
            .append(true)
            .open(&next)?
            .write_all(b"\n")?;
        std::fs::rename(&next, &binary)?;
        Ok(())
    }

    pub(crate) fn new() -> Result<Self> {
        let executable = std::env::current_exe()?;
        let scratch = tempfile::Builder::new()
            .prefix("peer-loss-")
            .tempdir_in(executable.parent().context("test executable parent")?)?;
        std::fs::create_dir(scratch.path().join("bin"))?;
        std::fs::copy(&executable, scratch.path().join("bin/peer-host"))?;
        let domain = scratch
            .path()
            .file_name()
            .context("scratch name")?
            .to_string_lossy()
            .into_owned();
        // Held together so that the three ports differ. The hosts listen on them only later,
        // and on every start again, so they come from an address that nothing else binds: a
        // port released on 127.0.0.1 can be handed to any `:0` bind before a host takes it.
        let address = private_loopback();
        let reserved: Vec<_> = HOSTS
            .iter()
            .map(|_| TcpListener::bind((address, 0)))
            .collect::<std::io::Result<_>>()?;
        let listen = HOSTS
            .iter()
            .zip(&reserved)
            .map(|(host, socket)| Ok((*host, format!("tcp/{}", socket.local_addr()?))))
            .collect::<Result<_>>()?;
        Ok(Self {
            events: Events::listen()?,
            scratch,
            domain,
            listen,
        })
    }
}

impl Net {
    /// What a failed flow check leaves to judge by: every counter of the latest reports and
    /// every log of every deployment, which go with this `Net`.
    pub(crate) fn dump(&self) {
        let latest = self
            .events
            .latest
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (namespace, report) in latest.iter() {
            println!(
                "DUMP {namespace} pid={} counters={}",
                report.value["pid"], report.value["counters"]
            );
        }
        dump_logs(self.scratch.path());
    }
}

/// Print the end of every log below `directory`.
fn dump_logs(directory: &Path) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            dump_logs(&path);
        } else if path.extension().is_some_and(|it| it == "log")
            && let Ok(log) = std::fs::read(&path)
            && !log.is_empty()
        {
            let log = String::from_utf8_lossy(&log);
            let lines: Vec<_> = log.lines().collect();
            let last = lines[lines.len().saturating_sub(400)..].join("\n");
            println!("DUMP {}\n{last}", path.display());
        }
    }
}

pub(crate) fn ports(send: &[&str], recv: &[&str], call: &[&str], serve: &[&str]) -> Settings {
    let owned = |ports: &[&str]| ports.iter().map(|port| (*port).to_owned()).collect();
    Settings {
        send: owned(send),
        recv: owned(recv),
        call: owned(call),
        serve: owned(serve),
        ..Settings::default()
    }
}

#[derive(Clone)]
pub(crate) struct Part {
    pub(crate) name: &'static str,
    pub(crate) host: &'static str,
    pub(crate) settings: Settings,
    /// The wiring of its inputs.
    pub(crate) inputs: Value,
}

/// What a deployment declares.
#[derive(Clone)]
pub(crate) struct Layout {
    /// The hosts that take part in the bus. The others are silent stand-ins on an isolated
    /// transport, only there to complete the graph.
    pub(crate) real: Vec<&'static str>,
    pub(crate) parts: Vec<Part>,
    /// Hosts with `on_failure: suspend_deployment`.
    pub(crate) suspend: Vec<&'static str>,
    pub(crate) resource: bool,
    /// Written as version 4, which alone has resources.
    pub(crate) four: bool,
}

impl Layout {
    pub(crate) fn new(real: &[&'static str], other_schema: bool) -> Self {
        let part = |name, host, settings, inputs| Part {
            name,
            host,
            settings,
            inputs,
        };
        let mut layout = Self {
            real: real.to_vec(),
            parts: vec![
                part(
                    "source",
                    PRODUCER,
                    ports(&["data"], &["ack"], &[], &["calc"]),
                    json!({"ack": {"from": "receiver.ack"}}),
                ),
                part(
                    "receiver",
                    CONSUMER,
                    ports(&["ack"], &["data"], &["lost", "far"], &["near"]),
                    json!({
                        "data": {"from": "source.data"},
                        "lost": {"from": "source.calc"},
                        "far": {"from": "beat.calc"},
                    }),
                ),
                part(
                    "worker",
                    CONSUMER,
                    ports(&["work"], &["beat", "ack"], &["near"], &[]),
                    json!({
                        "beat": {"from": "beat.beat"},
                        "ack": {"from": "receiver.ack"},
                        "near": {"from": "receiver.near"},
                    }),
                ),
                part(
                    "beat",
                    STEADY,
                    ports(&["beat"], &["work"], &[], &["calc"]),
                    json!({"work": {"from": "worker.work"}}),
                ),
            ],
            suspend: Vec::new(),
            resource: false,
            four: false,
        };
        if other_schema {
            // The edges from `source`, on both of their ends.
            layout.part("source").settings.other = vec!["data".into(), "calc".into()];
            layout.part("receiver").settings.other = vec!["data".into(), "lost".into()];
        }
        layout
    }

    // A test names only the components it declared.
    #[allow(clippy::panic)]
    pub(crate) fn part(&mut self, name: &str) -> &mut Part {
        self.parts
            .iter_mut()
            .find(|part| part.name == name)
            .unwrap_or_else(|| panic!("no component {name}"))
    }
}

fn leaf(settings: &Settings, four: bool) -> Value {
    let stream = if four {
        json!({"type": "loss.Value"})
    } else {
        json!("loss.Value")
    };
    let mut rpc = json!({"type": "loss.Ask", "response": "loss.Answer"});
    if four {
        rpc["kind"] = "rpc".into();
    }
    let mut inputs = serde_json::Map::new();
    let mut outputs = serde_json::Map::new();
    for port in &settings.recv {
        inputs.insert(port.clone(), stream.clone());
    }
    for port in &settings.call {
        inputs.insert(port.clone(), rpc.clone());
    }
    for port in &settings.send {
        outputs.insert(port.clone(), stream.clone());
    }
    for port in &settings.serve {
        outputs.insert(port.clone(), rpc.clone());
    }
    let mut leaf = if four {
        json!({
            "version": 4,
            "component": {"factory": "node", "factory_revision": "1", "config": "settings.toml"},
        })
    } else {
        json!({"version": 5, "impl": {"component": "node", "revision": "1"}})
    };
    if !inputs.is_empty() {
        leaf["in"] = inputs.into();
    }
    if !outputs.is_empty() {
        leaf["out"] = outputs.into();
    }
    leaf
}

/// The root in version 5 of what `manifest` says in version 4.
fn five(layout: &Layout, manifest: &Value) -> Result<Value> {
    let mut providers = serde_json::Map::new();
    let mut hosts = serde_json::Map::new();
    for (name, host) in manifest["component_hosts"].as_object().context("hosts")? {
        let provider = &manifest["providers"][name];
        providers.insert(name.clone(), json!({"bin_dir": provider["bin_dir"]}));
        let mut host = host.clone();
        host["engine_config"] = provider["zenoh_config"].clone();
        hosts.insert(name.clone(), host);
    }
    let mut modules = serde_json::Map::new();
    for part in &layout.parts {
        let inputs: serde_json::Map<_, _> = part
            .inputs
            .as_object()
            .context("inputs")?
            .iter()
            .map(|(port, input)| (port.clone(), input["from"].clone()))
            .collect();
        modules.insert(
            part.name.into(),
            json!({
                "source": part.name, "host": part.host, "in": inputs,
                "config": format!("{}/settings.toml", part.name),
            }),
        );
    }
    Ok(json!({
        "version": 5,
        "deployment": manifest["deployment"],
        "domain": manifest["domain"],
        "engine": "zenoh",
        "providers": providers,
        "hosts": hosts,
        "modules": modules,
    }))
}

/// One deployment of a graph in its own directory, like one machine.
pub(crate) struct Deployment {
    root: PathBuf,
}

impl Deployment {
    pub(crate) fn start(
        net: &Net,
        label: &str,
        real: &[&'static str],
        other_schema: bool,
    ) -> Result<Self> {
        let deployment = Self::new(net, label)?;
        deployment.prepare(net, &Layout::new(real, other_schema))?;
        deployment.apply().map_err(|error| {
            let logs = HOSTS.map(|host| [host, &deployment.log_tail(host)].join("\n"));
            error.context(logs.join("\n"))
        })?;
        Ok(deployment)
    }

    pub(crate) fn new(net: &Net, label: &str) -> Result<Self> {
        let root = net.scratch.path().join(label);
        std::fs::create_dir(&root)?;
        std::fs::create_dir(root.join("tmp"))?;
        Ok(Self { root })
    }

    /// Write the manifests of `layout` and freeze them for the next `apply`.
    pub(crate) fn prepare(&self, net: &Net, layout: &Layout) -> Result<()> {
        let root = &self.root;
        let mut providers = serde_json::Map::new();
        let mut hosts = serde_json::Map::new();
        let mut placement = serde_json::Map::new();
        let mut modules = serde_json::Map::new();
        for part in &layout.parts {
            let host = part.host;
            let listening = layout.real.contains(&host);
            let listen: Vec<_> = listening
                .then(|| net.listen[host].clone())
                .into_iter()
                .collect();
            let connect: Vec<_> = HOSTS
                .iter()
                .filter(|peer| listening && **peer != host)
                .map(|peer| net.listen[peer].clone())
                .collect();
            std::fs::write(
                root.join(format!("{host}.json")),
                json!({
                    "connect": {"endpoints": connect},
                    "listen": {"endpoints": listen},
                    "scouting": {"multicast": {"enabled": false}},
                })
                .to_string(),
            )?;
            providers.insert(
                host.into(),
                json!({
                    "type": "process",
                    "bin_dir": net.scratch.path().join("bin"),
                    "zenoh_config": format!("{host}.json"),
                }),
            );
            let policy = if layout.suspend.contains(&host) {
                "suspend_deployment"
            } else {
                "report"
            };
            hosts.insert(
                host.into(),
                json!({"provider": host, "bin": "peer-host", "on_failure": policy}),
            );
            let component = part.name;
            placement.insert(format!("loss/{component}"), host.into());
            modules.insert(
                component.into(),
                json!({"source": component, "in": part.inputs}),
            );
            let directory = root.join(component);
            std::fs::create_dir_all(&directory)?;
            std::fs::write(
                directory.join("main.yaml"),
                serde_yaml::to_string(&leaf(&part.settings, layout.four))?,
            )?;
            let mut settings = part.settings.clone();
            if listening {
                settings.events.clone_from(&net.events.address);
            }
            std::fs::write(directory.join("settings.toml"), toml::to_string(&settings)?)?;
        }
        let mut manifest = json!({
            "version": 4,
            "deployment": "loss",
            "domain": net.domain,
            "providers": providers,
            "component_hosts": hosts,
            "placement": placement,
            "modules": modules,
        });
        if layout.resource {
            std::fs::write(root.join("table.bin"), b"table")?;
            manifest["providers"]["files"] = json!({"type": "artifact"});
            manifest["resources"] = json!({"table": {"type": "artifact.file", "provider": "files", "source": "table.bin"}});
        }
        if !layout.four {
            manifest = five(layout, &manifest)?;
        }
        std::fs::write(root.join("main.yaml"), serde_yaml::to_string(&manifest)?)?;
        let prepared = root.join("prepared.json");
        if prepared.exists() {
            std::fs::remove_file(&prepared)?;
        }
        self.cli(&[
            "prepare".as_ref(),
            root.as_os_str(),
            "--out".as_ref(),
            prepared.as_os_str(),
        ])?;
        Ok(())
    }

    /// Apply what was last prepared and wait for readiness; returns the diagnostics.
    pub(crate) fn apply(&self) -> Result<String> {
        let prepared = self.root.join("prepared.json");
        let output = self.cli(&[
            "apply".as_ref(),
            "--prepared".as_ref(),
            prepared.as_os_str(),
            "--detach".as_ref(),
            "--ready-timeout".as_ref(),
            "40".as_ref(),
        ])?;
        Ok(String::from_utf8_lossy(&output.stderr).into_owned())
    }

    /// [`Self::apply`] with `variables`, which an owner that it starts inherits.
    #[allow(dead_code, reason = "not every test that uses this fixture needs it")]
    pub(crate) fn apply_under(&self, variables: &[(&str, &Path)]) -> Result<()> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_reiny"));
        command
            .args(["apply", "--detach", "--ready-timeout", "40", "--prepared"])
            .arg(self.root.join("prepared.json"))
            .env("TMPDIR", self.root.join("tmp"))
            .envs(variables.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let status = run(&mut command)?.status;
        ensure!(status.success(), "reiny apply: {status}");
        Ok(())
    }

    fn cli(&self, arguments: &[&std::ffi::OsStr]) -> Result<Output> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_reiny"));
        command
            .args(arguments)
            // The owner lock of a deployment name is per temporary directory. Separate ones
            // let two deployments of one graph run side by side, like two machines.
            .env("TMPDIR", self.root.join("tmp"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let output = run(&mut command)?;
        if !output.status.success() {
            bail!(
                "reiny {arguments:?}: {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
        }
        Ok(output)
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn status(&self) -> Result<Value> {
        let output = self.cli(&["status".as_ref(), self.root.as_os_str(), "--json".as_ref()])?;
        Ok(serde_json::from_slice(&output.stdout)?)
    }

    pub(crate) fn stop(&self) -> Result<Value> {
        self.cli(&["stop".as_ref(), self.root.as_os_str()])?;
        self.status()
    }

    /// The bytes of every log of one host's process.
    pub(crate) fn log_bytes(&self, host: &str) -> Result<u64> {
        let status = self.status()?;
        let generation = status["component_hosts"][host]["generation"]
            .as_u64()
            .context("host generation")?;
        let directory = self
            .root
            .join(".reiny/generations")
            .join(status["owner_generation"].as_str().context("owner")?)
            .join(generation.to_string());
        ["stdout.log", "stderr.log"]
            .iter()
            .map(|file| Ok(std::fs::metadata(directory.join(file))?.len()))
            .sum()
    }

    pub(crate) fn log_tail(&self, host: &str) -> String {
        let find = || -> Result<String> {
            let status = self.status()?;
            let path = self
                .root
                .join(".reiny/generations")
                .join(status["owner_generation"].as_str().context("owner")?)
                .join(status["component_hosts"][host]["generation"].to_string())
                .join("stderr.log");
            let log = std::fs::read_to_string(path)?;
            let lines: Vec<_> = log.lines().rev().take(8).collect();
            Ok(lines.into_iter().rev().collect::<Vec<_>>().join("\n"))
        };
        find().unwrap_or_else(|error| format!("{error:#}"))
    }
}

impl Drop for Deployment {
    fn drop(&mut self) {
        // Reaps the hosts of a scenario that failed part way. A stopped one has no owner.
        match reiny_launch::DeploymentClient::find(&self.root) {
            Ok(Some(client)) => {
                if let Err(error) = client.stop() {
                    eprintln!("peer-loss cleanup of {}: {error:#}", self.root.display());
                }
            }
            Ok(None) => {}
            Err(error) => eprintln!("peer-loss cleanup of {}: {error:#}", self.root.display()),
        }
    }
}

pub(crate) fn rss_kib(pid: u64) -> Result<u64> {
    let path = Path::new("/proc").join(pid.to_string()).join("status");
    let status = std::fs::read_to_string(&path).with_context(|| {
        format!(
            "read the memory of process {pid}, which may have exited: {}",
            path.display()
        )
    })?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|line| line.split_whitespace().next())
        .context("VmRSS")?
        .parse()
        .context("VmRSS value")
}

pub(crate) fn signal(pid: u64, signal: &str) -> Result<()> {
    ensure!(pid > 1, "refusing to signal process {pid}");
    ensure!(
        Command::new("kill")
            .args([signal, &pid.to_string()])
            .status()?
            .success(),
        "kill {signal} {pid}"
    );
    Ok(())
}
