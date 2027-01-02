//! A deployment of ROS nodes and native modules under the real `reiny apply`, on a zenoh router of
//! the test on loopback, without discovery.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use reiny_engine_zenoh::zenoh::{self, Wait};
use serde_json::{Value, json};

pub(crate) const PATIENCE: Duration = Duration::from_secs(60);

/// For what this distribution does differently or does not have: each use says what.
pub(crate) const HUMBLE: bool = cfg!(feature = "humble");

pub(crate) const TEXT: &str = "std_msgs.msg.String";
pub(crate) const PATH: &str = "trajectory_msgs.msg.JointTrajectory";
pub(crate) const IMAGE: &str = "sensor_msgs.msg.Image";

/// The directory with `reiny`, `librmw_reiny.so` and `examples/native`.
pub(crate) fn built() -> PathBuf {
    let test = std::env::current_exe().unwrap();
    test.parent().unwrap().parent().unwrap().to_owned()
}

fn sources() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests")
}

fn run(command: &mut Command) {
    let output = command.output().unwrap();
    let text = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{command:?}: {text}");
}

/// The executables of all deployments, made once.
fn executables() -> &'static Path {
    static MADE: OnceLock<PathBuf> = OnceLock::new();
    MADE.get_or_init(|| {
        let bin = Path::new(env!("CARGO_TARGET_TMPDIR")).join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        // By a process of its own: this one would keep the file open for writing while it forks.
        for (program, source) in [
            ("py", sources().join("nodes/node.py")),
            ("py-graph", sources().join("nodes/graph.py")),
            ("py-services", sources().join("nodes/services.py")),
            ("native", built().join("examples/native")),
            ("native-services", built().join("examples/native-services")),
        ] {
            run(Command::new("install").arg(source).arg(bin.join(program)));
        }
        let ros = PathBuf::from(std::env::var("AMENT_PREFIX_PATH").expect("source ROS first"));
        for (program, source) in [
            ("cpp", "node.cpp"),
            ("cpp-services", "services.cpp"),
            ("direct", "direct.cpp"),
        ] {
            let mut compile = Command::new("g++");
            compile
                .args(["-std=c++17", "-O1", "-o"])
                .arg(bin.join(program));
            compile.arg(sources().join("nodes").join(source));
            for package in std::fs::read_dir(ros.join("include")).unwrap() {
                compile.arg("-I").arg(package.unwrap().path());
            }
            compile.arg("-L").arg(ros.join("lib"));
            for library in [
                "rclcpp",
                "rcl",
                "rmw_implementation",
                "rmw",
                "rcutils",
                "rcpputils",
                "tracetools",
                "rosidl_runtime_c",
                "rosidl_typesupport_c",
                "rosidl_typesupport_cpp",
                "std_msgs__rosidl_typesupport_cpp",
                "std_msgs__rosidl_typesupport_c",
                "std_msgs__rosidl_generator_c",
                "std_srvs__rosidl_typesupport_cpp",
                "rcl_interfaces__rosidl_typesupport_cpp",
                "rcl_interfaces__rosidl_typesupport_c",
                "rcl_interfaces__rosidl_generator_c",
                "sensor_msgs__rosidl_typesupport_cpp",
                "trajectory_msgs__rosidl_typesupport_cpp",
                "builtin_interfaces__rosidl_typesupport_cpp",
                "statistics_msgs__rosidl_typesupport_cpp",
                "libstatistics_collector",
            ] {
                compile.arg(format!("-l{library}"));
            }
            run(&mut compile);
        }
        for kind in ["py", "cpp", "native"] {
            // As a program that the background of a script starts: SIGINT is ignored.
            let script = bin.join(format!("{kind}-ignoring.sh"));
            let program = bin.join(kind);
            let text = format!(
                "#!/bin/sh\ntrap '' INT\nexec '{}' \"$@\"\n",
                program.display()
            );
            std::fs::write(&script, text).unwrap();
            run(Command::new("install")
                .arg(&script)
                .arg(bin.join(format!("{kind}-ignoring"))));
        }
        bin
    })
}

/// The fingerprints of `tests/proto` as `protoc` compiles it: what a native module is built with.
pub(crate) fn fingerprint(ty: &str) -> u64 {
    static MADE: OnceLock<Vec<u8>> = OnceLock::new();
    let set = MADE.get_or_init(|| {
        let set = Path::new(env!("CARGO_TARGET_TMPDIR")).join("messages.bin");
        let proto = sources().join("proto");
        let mut protoc = Command::new(protoc_bin_vendored::protoc_bin_path().unwrap());
        protoc
            .arg("--include_imports")
            .arg("-I")
            .arg(&proto)
            .arg("-o")
            .arg(&set);
        for file in [
            "std_msgs",
            "sensor_msgs",
            "trajectory_msgs",
            "std_srvs",
            "rcl_interfaces_srv",
        ] {
            protoc.arg(proto.join(format!("{file}.proto")));
        }
        run(&mut protoc);
        std::fs::read(set).unwrap()
    });
    reiny_build::message_fingerprint(set, ty).unwrap().unwrap()
}

/// One module: `py`, `cpp` or `native` (or `...-ignoring`) in a mode of `tests/nodes/node.py`.
pub(crate) struct Module {
    name: &'static str,
    program: &'static str,
    mode: &'static str,
    /// Topic and port, its type with the policies, and the ports an input reads.
    ports: Vec<(&'static str, Value, Option<Vec<String>>)>,
    /// The ROS names of ports that are not called after them.
    names: BTreeMap<&'static str, String>,
    call: Value,
}

pub(crate) fn module(name: &'static str, program: &'static str, mode: &'static str) -> Module {
    Module {
        name,
        program,
        mode,
        ports: Vec::new(),
        names: BTreeMap::new(),
        call: json!({}),
    }
}

impl Module {
    pub(crate) fn output(mut self, port: &'static str, ty: impl Into<Value>) -> Self {
        self.ports.push((port, ty.into(), None));
        self
    }

    pub(crate) fn input(mut self, port: &'static str, ty: impl Into<Value>, from: &[&str]) -> Self {
        let from = from
            .iter()
            .map(|from| {
                if from.contains('.') {
                    (*from).to_owned()
                } else {
                    format!("{from}.{port}")
                }
            })
            .collect();
        self.ports.push((port, ty.into(), Some(from)));
        self
    }

    pub(crate) fn call(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.call[key] = value.into();
        self
    }

    pub(crate) fn named(mut self, port: &'static str, name: impl Into<String>) -> Self {
        self.names.insert(port, name.into());
        self
    }

    /// All three topics.
    pub(crate) fn talks(self) -> Self {
        self.output("text", TEXT)
            .output("path", PATH)
            .output("image", IMAGE)
    }

    pub(crate) fn listens(self, from: &[&str]) -> Self {
        self.input("text", TEXT, from)
            .input("path", PATH, from)
            .input("image", IMAGE, from)
    }
}

pub(crate) struct Deployment {
    root: tempfile::TempDir,
    pub(crate) name: String,
    /// The router that the owner and every module connect to.
    router: zenoh::Session,
    /// What was seen on the bus: every key with data, and the presence of `@ready` with its time.
    seen: Arc<Mutex<BTreeMap<String, Instant>>>,
}

/// A router of its own process.
pub(crate) struct Router {
    process: Child,
    pub(crate) endpoint: String,
}

impl Router {
    pub(crate) fn start() -> Self {
        let notes = tempfile::tempdir().unwrap();
        let started = Command::new(executables().join("native"))
            .args(["router", notes.path().to_str().unwrap(), "router", ""])
            .spawn()
            .unwrap();
        let mut router = Self {
            process: started,
            endpoint: String::new(),
        };
        let file = notes.path().join("router.endpoint");
        let deadline = Instant::now() + PATIENCE;
        loop {
            let endpoint = std::fs::read_to_string(&file).unwrap_or_default();
            if let Some(endpoint) = endpoint.strip_suffix('\n') {
                endpoint.clone_into(&mut router.endpoint);
                return router;
            }
            assert!(Instant::now() < deadline, "no router");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub(crate) fn suspend(&self) {
        signal(i32::try_from(self.process.id()).unwrap(), libc::SIGSTOP);
    }
}

impl Drop for Router {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Deployment {
    pub(crate) fn new(modules: &[Module]) -> Self {
        Self::behind(None, modules)
    }

    #[allow(clippy::too_many_lines)] // one file after the other
    /// As `new`, with the router `endpoint` in place of the one in this process.
    pub(crate) fn behind(endpoint: Option<String>, modules: &[Module]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let unique = root
            .path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .to_lowercase();
        let name = format!("ros-{}", unique.trim_start_matches(['.', 't', 'm', 'p']));
        let scouting = json!({"multicast": {"enabled": false}, "gossip": {"enabled": false}});
        let mut config = zenoh::Config::default();
        for (key, value) in [
            ("mode", json!("router")),
            ("listen/endpoints", json!(["tcp/127.0.0.1:0"])),
            ("scouting", scouting.clone()),
        ] {
            config.insert_json5(key, &value.to_string()).unwrap();
        }
        let router = zenoh::open(config).wait().unwrap();
        let own = router.info().locators().wait().first().unwrap().to_string();
        let endpoint = endpoint.unwrap_or(own);
        let seen = Arc::new(Mutex::new(BTreeMap::new()));
        for pattern in ["reiny/**", "reiny/**/@out/**", "reiny/**/@in/**"] {
            let seen = Arc::clone(&seen);
            let data = router.declare_subscriber(pattern).callback(move |sample| {
                let key = sample.key_expr().to_string();
                seen.lock().unwrap().entry(key).or_insert_with(Instant::now);
            });
            data.background().wait().unwrap();
        }
        let ready = Arc::clone(&seen);
        let tokens = router.liveliness().declare_subscriber("reiny/**/@ready");
        let tokens = tokens.history(true).callback(move |sample| {
            let key = sample.key_expr().to_string();
            ready
                .lock()
                .unwrap()
                .entry(key)
                .or_insert_with(Instant::now);
        });
        tokens.background().wait().unwrap();

        let write = |file: &str, value: Value| {
            let path = root.path().join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, value.to_string()).unwrap();
        };
        write(
            "zenoh.json",
            json!({"mode": "client", "scouting": scouting, "connect": {"endpoints": [endpoint]}}),
        );
        std::fs::create_dir(root.path().join("notes")).unwrap();
        let mut calls = serde_json::Map::new();
        for module in modules {
            let mut leaf = json!({"version": 5, "impl": {"bin": module.program}});
            let mut wiring = serde_json::Map::new();
            for (port, ty, from) in &module.ports {
                let side = if from.is_some() { "in" } else { "out" };
                leaf[side][port] = ty.clone();
                if let Some(from) = from {
                    let one = || json!(from[0]);
                    wiring.insert(
                        (*port).into(),
                        if from.len() == 1 { one() } else { json!(from) },
                    );
                }
            }
            let notes = root.path().join("notes");
            let mut args = vec![module.mode.to_owned(), notes.display().to_string()];
            args.push(module.name.to_owned());
            if module.program.starts_with("native") {
                let types: &[&str] = if module.program == "native-services" {
                    &[
                        "std_srvs.srv.SetBool_Request",
                        "std_srvs.srv.SetBool_Response",
                        "rcl_interfaces.srv.SetParameters_Request",
                        "rcl_interfaces.srv.SetParameters_Response",
                    ]
                } else {
                    &[TEXT, PATH, IMAGE]
                };
                let prints: Vec<_> = types.iter().map(|ty| fingerprint(ty).to_string()).collect();
                args.push(prints.join(","));
            } else {
                let ports = module.ports.iter().map(|(port, ..)| {
                    let name = module.names.get(port).cloned();
                    (name.unwrap_or_else(|| format!("/{port}")), json!(port))
                });
                leaf["ros"] = Value::Object(ports.collect());
            }
            write(&format!("{}/main.yaml", module.name), leaf);
            let mut call = json!({"source": module.name, "args": args});
            if !wiring.is_empty() {
                call["in"] = Value::Object(wiring);
            }
            for (key, value) in module.call.as_object().unwrap() {
                call[key] = value.clone();
            }
            calls.insert(module.name.into(), call);
        }
        write(
            "deployment.yaml",
            json!({
                "version": 5, "deployment": name, "engine": "zenoh",
                "engine_config": "zenoh.json",
                "providers": {"local": {"bin_dir": executables()}},
                "modules": calls,
            }),
        );
        Self {
            root,
            name,
            router,
            seen,
        }
    }

    pub(crate) fn graph_config(&self) -> PathBuf {
        self.root.path().join("zenoh.json")
    }

    pub(crate) fn reiny(&self, arguments: &[&str]) -> Output {
        // ROS finds the middleware on its library path; the modules inherit that of the owner.
        let path = std::env::var("LD_LIBRARY_PATH").unwrap_or_default();
        Command::new(built().join("reiny"))
            .args(arguments)
            .current_dir(self.root.path())
            .env("LD_LIBRARY_PATH", format!("{}:{path}", built().display()))
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }

    /// Apply, and return once every module is ready.
    pub(crate) fn start(modules: &[Module]) -> Self {
        let deployment = Self::new(modules);
        let output = deployment.apply();
        let text = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(output.status.success(), "{text}\n{}", deployment.logs());
        deployment
    }

    pub(crate) fn apply(&self) -> Output {
        self.reiny(&["apply", ".", "--detach", "--ready-timeout", "60"])
    }

    /// The lines that `module` wrote about `what`.
    pub(crate) fn notes(&self, module: &str, what: &str) -> Vec<String> {
        let file = self
            .root
            .path()
            .join("notes")
            .join(format!("{module}.{what}"));
        let text = std::fs::read_to_string(file).unwrap_or_default();
        text.lines().map(str::to_owned).collect()
    }

    /// The memory that `module` holds, in MiB.
    pub(crate) fn resident(&self, module: &str) -> u64 {
        let path = format!("/proc/{}/status", self.pid(module));
        let status = std::fs::read_to_string(path).unwrap();
        let line = status.lines().find_map(|line| line.strip_prefix("VmRSS:"));
        let size = line.unwrap().trim().trim_end_matches(" kB");
        size.parse::<u64>().unwrap() / 1024
    }

    /// Let the nodes in mode `gated` go on to their `rmw_init`.
    pub(crate) fn open_the_gate(&self) {
        std::fs::write(self.root.path().join("notes/gate.open"), "").unwrap();
    }

    pub(crate) fn eventually(&self, what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + PATIENCE;
        while !done() {
            assert!(
                Instant::now() < deadline,
                "{what}: not reached\n{}",
                self.logs()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub(crate) fn state(&self) -> Value {
        let text = std::fs::read(self.root.path().join(".reiny/state.json")).unwrap_or_default();
        serde_json::from_slice(&text).unwrap_or_default()
    }

    /// The process that `module` runs as now.
    pub(crate) fn pid(&self, module: &str) -> i32 {
        self.eventually("the process id", || !self.notes(module, "pid").is_empty());
        self.notes(module, "pid").last().unwrap().parse().unwrap()
    }

    /// Everything the processes of this deployment have written to their logs.
    pub(crate) fn logs(&self) -> String {
        let mut text = String::new();
        let mut directories = vec![self.root.path().join(".reiny/generations")];
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    directories.push(path);
                } else if path.extension().is_some_and(|end| end == "log") {
                    let log = std::fs::read(&path).unwrap_or_default();
                    let log = String::from_utf8_lossy(&log);
                    let _ = write!(text, "--- {}\n{log}\n", path.display());
                }
            }
        }
        text
    }

    /// What has been published on the bus, as `module/port`.
    pub(crate) fn published(&self) -> Vec<String> {
        let prefix = format!("reiny/v3/{0}/{0}/", self.name);
        let seen = self.seen.lock().unwrap();
        let data = seen.keys().filter(|key| !key.ends_with("@ready"));
        data.map(|key| {
            let rest = key.strip_prefix(&prefix).unwrap_or(key);
            rest.rsplit_once('/').unwrap().0.replace("/@out", "")
        })
        .collect()
    }

    pub(crate) fn router(&self) -> &zenoh::Session {
        &self.router
    }

    /// What `@schema` of `endpoint` answers for `ty`.
    pub(crate) fn described(&self, endpoint: &str, ty: &str) -> Vec<u8> {
        let key = format!("reiny/v3/{0}/{0}/{endpoint}/@schema/{ty}", self.name);
        let reply = self.router.get(&key).wait().unwrap().recv();
        let reply = reply.expect("an answer on the schema key");
        reply.result().unwrap().payload().to_bytes().into_owned()
    }

    /// When `module` announced its readiness.
    pub(crate) fn ready_since(&self, module: &str) -> Option<Instant> {
        let key = format!("reiny/v3/{0}/{0}/{module}/@ready", self.name);
        self.seen.lock().unwrap().get(&key).copied()
    }

    /// `reiny stop`, and how long after its start each process was gone.
    pub(crate) fn stop(&self, modules: &[&str]) -> (Output, Vec<Duration>) {
        let pids: Vec<_> = modules.iter().map(|module| self.pid(module)).collect();
        let start = Instant::now();
        std::thread::scope(|scope| {
            let stop = scope.spawn(|| self.reiny(&["stop", "."]));
            let gone = gone(&pids, start);
            (stop.join().unwrap(), gone)
        })
    }

    pub(crate) fn kill_owner(&self, modules: &[&str]) -> Vec<Duration> {
        let pids: Vec<_> = modules.iter().map(|module| self.pid(module)).collect();
        let owner = self.state()["owner_pid"].as_i64().unwrap();
        let start = Instant::now();
        kill(i32::try_from(owner).unwrap());
        gone(&pids, start)
    }
}

impl Drop for Deployment {
    fn drop(&mut self) {
        self.reiny(&["stop", "."]);
        let _ = self.router.close().wait();
    }
}

/// How long after `start` each of `pids` had ended.
pub(crate) fn gone(pids: &[i32], start: Instant) -> Vec<Duration> {
    let mut ended = vec![None; pids.len()];
    while ended.contains(&None) {
        assert!(
            start.elapsed() < PATIENCE,
            "still running: {pids:?} {ended:?}"
        );
        for (pid, ended) in pids.iter().zip(&mut ended) {
            // A process that nobody has reaped yet has ended too.
            let status = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
            let state = status.rsplit_once(") ").map(|(_, rest)| rest.as_bytes()[0]);
            if ended.is_none() && matches!(state, None | Some(b'Z' | b'X')) {
                *ended = Some(start.elapsed());
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    ended.into_iter().flatten().collect()
}

pub(crate) fn kill(pid: i32) {
    signal(pid, libc::SIGKILL);
}

pub(crate) fn signal(pid: i32, signal: libc::c_int) {
    // SAFETY: sends a signal to a process of this test and touches no memory.
    assert_eq!(unsafe { libc::kill(pid, signal) }, 0);
}
