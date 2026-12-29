//! Real processes given `--engine`: a binary built with another engine ends with an error that
//! names both, and nothing ever connects to the listener it was pointed at. With the right id
//! the same setup does connect, so the silence means something.
//!
//! The test binary runs itself as the module and as the component host.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::io::Read;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use reiny::RuntimeOptions;
use reiny::component::process::protocol::{
    GraphGeneration, HostGeneration, HostId, Nonce, OwnerGeneration, PreparedDigest,
    SessionIdentity,
};
use reiny::component::process::{Bootstrap, ProcessHost, ProcessLimits, ProcessRegistry};
use reiny_engine_zenoh::ZenohOptions;

const ROLE: &str = "REINY_ENGINE_CHECK_ROLE";
const OWNER: &str = "REINY_ENGINE_CHECK_OWNER";
const PATIENCE: Duration = Duration::from_secs(30);

fn main() -> reiny::Result<()> {
    match std::env::var(ROLE).ok().as_deref() {
        Some("module") => module(),
        Some("host") => host(),
        _ => {
            for role in ["module", "host"] {
                refuses_another_engine(role);
                connects_with_its_own(role);
                println!("{role}: ok");
            }
            Ok(())
        }
    }
}

fn module() -> reiny::Result<()> {
    let options = RuntimeOptions::from_args("checked", ZenohOptions::default());
    reiny::run_with(options, |_| async {
        println!("the program ran");
        Ok(())
    })
}

fn host() -> reiny::Result<()> {
    let address: SocketAddr = std::env::var(OWNER)?.parse()?;
    let bootstrap = Bootstrap {
        address,
        identity: SessionIdentity {
            owner_generation: OwnerGeneration(1),
            graph_generation: GraphGeneration(1),
            host_id: HostId("checked".into()),
            host_generation: HostGeneration(1),
            graph_digest: PreparedDigest("graph".into()),
            bundle_digest: PreparedDigest("bundle".into()),
        },
        nonce: Nonce::new([7; 32]),
    };
    ProcessHost::run(
        bootstrap,
        ProcessRegistry::new(),
        ProcessLimits::default(),
        Some(Box::new(ZenohOptions::default())),
    )?;
    Ok(())
}

/// Start this binary as `role`, pointed at `listener`, under `--engine engine`.
fn start(role: &str, engine: &str, listener: &TcpListener) -> Child {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "engine-check-{}-{role}-{engine}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let address = listener.local_addr().unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .env(ROLE, role)
        .env(OWNER, address.to_string())
        .env_remove("REINY_MODULE_REPORT")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .args(["--engine", engine]);
    if role == "module" {
        let config = directory.join("zenoh.json");
        std::fs::write(
            &config,
            format!(
                r#"{{"mode":"client","connect":{{"endpoints":["tcp/{address}"]}},"scouting":{{"multicast":{{"enabled":false}}}}}}"#
            ),
        )
        .unwrap();
        let bindings = directory.join("bindings.json");
        std::fs::write(
            &bindings,
            r#"{"version":3,"namespace":"checked","endpoint_namespace":"checked","inputs":{},"outputs":{}}"#,
        )
        .unwrap();
        command
            .arg("--engine-config")
            .arg(config)
            .arg("--module-bindings")
            .arg(bindings);
    }
    command.spawn().unwrap()
}

fn listener() -> TcpListener {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    listener
}

fn refuses_another_engine(role: &str) {
    let listener = listener();
    let mut child = start(role, "another", &listener);
    let deadline = Instant::now() + PATIENCE;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            child.kill().unwrap();
            panic!("{role}: did not end");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut said = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut said)
        .unwrap();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut said)
        .unwrap();
    // An ordinary start error, not a status of its own.
    assert_eq!(status.code(), Some(1), "{role}: {said}");
    assert!(
        said.contains(
            "engine mismatch: this binary was built with `zenoh`, the deployment configures `another`"
        ),
        "{role}: {said}"
    );
    assert!(!said.contains("the program ran"), "{said}");
    let untouched = listener.accept().map(|(_, peer)| peer);
    assert!(untouched.is_err(), "{role} connected: {untouched:?}");
}

fn connects_with_its_own(role: &str) {
    let listener = listener();
    let mut child = start(role, "zenoh", &listener);
    let deadline = Instant::now() + PATIENCE;
    while listener.accept().is_err() {
        if Instant::now() > deadline || child.try_wait().unwrap().is_some() {
            child.kill().unwrap();
            let output = child.wait_with_output().unwrap();
            panic!("{role} never connected: {output:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    child.kill().unwrap();
    child.wait().unwrap();
}
