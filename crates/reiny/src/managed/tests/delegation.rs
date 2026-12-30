use super::*;
use crate::OwnedChild;
use crate::bindings::PortDelegation;
use crate::engine::READY_CHUNK;
use crate::managed::owned::delegated_bindings;
use crate::runtime::tests::{CHILD_CONFIG, FakeSource};
use std::process::Stdio;

mod names;
mod report;

/// The name of an owned child is one per domain and process, and these tests run side by side.
fn domain(directory: &Directory) -> String {
    directory
        .0
        .file_name()
        .expect("name")
        .to_string_lossy()
        .into_owned()
}

fn options_in(
    directory: &Directory,
    bus: Arc<dyn Engine>,
    binding: ModuleBindings,
) -> RuntimeOptions {
    let mut options = options(bus, binding);
    options.domain = domain(directory);
    options
}

fn host_bindings() -> ModuleBindings {
    let mut binding = bindings(SENDER);
    binding
        .inputs
        .insert("incoming".into(), input("deployment/source"));
    binding.outputs.insert(
        "outgoing".into(),
        OutputBinding {
            contract: contract("test.Probe"),
        },
    );
    binding.children.insert(
        "driver".into(),
        PortDelegation {
            inputs: vec!["incoming".into()],
            outputs: vec!["outgoing".into()],
        },
    );
    binding.executables = vec!["helper".into()];
    binding
}

// The child OS process blocks on a pipe retained by the fixture, not Child::stdin, which
// Tokio's Child::wait closes before reaping. Its managed endpoints use a real Local
// engine in this test process, so process exit and bus readiness can be exercised independently.
async fn spawn_fixture(
    bus: Arc<Local>,
    directory: &Directory,
    binding: ModuleBindings,
) -> (ModuleContext, OwnedChild, std::io::PipeWriter) {
    let mut host = ModuleContext::open(options_in(directory, bus, binding))
        .await
        .expect("host");
    let (child, hold_stdin, _) = spawn_helper(&mut host, directory);
    (host, child, hold_stdin)
}

fn spawn_helper(
    host: &mut ModuleContext,
    directory: &Directory,
) -> (OwnedChild, std::io::PipeWriter, tokio::process::Command) {
    let (mut command, hold_stdin) = helper_command(host, directory);
    let child = host
        .spawn_owned_child("driver", &mut command, &directory.0)
        .expect("spawn owned");
    (child, hold_stdin, command)
}

/// The command of the helper, which blocks until the pipe returned beside it is dropped.
fn helper_command(
    host: &mut ModuleContext,
    directory: &Directory,
) -> (tokio::process::Command, std::io::PipeWriter) {
    host.module.bundle_dir = Some(directory.0.clone());
    #[cfg(windows)]
    let source = PathBuf::from(std::env::var_os("SystemRoot").expect("Windows directory"))
        .join("System32/cmd.exe");
    #[cfg(not(windows))]
    let source = PathBuf::from("/bin/sh");
    let destination = directory.0.join(if cfg!(windows) {
        "helper.exe"
    } else {
        "helper"
    });
    if !destination.exists() {
        stage(&source, &destination);
    }
    let executable = host.artifact("helper").expect("declared artifact");
    let mut command = tokio::process::Command::new(executable);
    #[cfg(windows)]
    command.args(["/D", "/C", "set", "/P", "reiny_fixture="]);
    #[cfg(not(windows))]
    command.args(["-c", "read reiny_fixture"]);
    let (stdin, hold_stdin) = std::io::pipe().expect("fixture input pipe");
    command
        .stdin(Stdio::from(stdin))
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    (command, hold_stdin)
}

/// Copy an executable without this process ever holding a write descriptor for it. A test
/// running on another thread may fork while such a descriptor is open; the fork keeps it until
/// its own exec, and executing the copy in that window fails with `ETXTBSY`.
fn stage(source: &std::path::Path, destination: &std::path::Path) {
    #[cfg(unix)]
    assert!(
        std::process::Command::new("cp")
            .arg(source)
            .arg(destination)
            .status()
            .expect("run cp")
            .success(),
        "stage helper"
    );
    #[cfg(not(unix))]
    std::fs::copy(source, destination).expect("stage helper");
}

async fn open_child(bus: Arc<Local>, directory: &Directory) -> ModuleContext {
    let child_bindings: ModuleBindings = serde_json::from_slice(
        &std::fs::read(directory.0.join("driver/bindings.json")).expect("child bindings"),
    )
    .expect("parse child bindings");
    let mut opts = options_in(directory, bus, child_bindings);
    opts.module_report_path = Some(directory.0.join("driver/report.json"));
    ModuleContext::open(opts).await.expect("child context")
}

async fn announce_child_ready(bus: &Local, child: &ModuleContext) {
    let domain = child.domain.clone();
    let namespace = &child
        .module
        .bindings
        .as_ref()
        .expect("child bindings")
        .namespace;
    let (_watch, mut events) = watch_ready(bus, &domain, namespace);
    child.ready().expect("child initialization complete");
    let key = Key::module(&domain, Some(namespace), READY_CHUNK);
    assert_eq!(
        timeout(PATIENCE, events.recv())
            .await
            .expect("child ready token delivered"),
        Some(Presence::Joined(key))
    );
}

fn watch_ready(
    bus: &Local,
    domain: &str,
    namespace: &str,
) -> (
    crate::engine::Guard,
    tokio::sync::mpsc::UnboundedReceiver<Presence>,
) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let key = Key::module(domain, Some(namespace), READY_CHUNK);
    let guard = bus
        .watch_alive(
            &key,
            Box::new(move |event| {
                let _ = tx.send(event);
            }),
        )
        .expect("readiness watch");
    (guard, rx)
}

#[tokio::test]
async fn owned_child_receives_the_engine_source_configuration() {
    // Given a host whose engine comes from a source that configures children.
    let directory = Directory::new();
    let binding = host_bindings();
    let mut options = RuntimeOptions::new(&binding.namespace, FakeSource);
    options.domain = domain(&directory);
    options.module_bindings = Some(binding);
    options.module_report_path = None;
    let mut host = ModuleContext::open(options).await.expect("host");

    // When it spawns an owned child.
    let (mut child, _stdin, command) = spawn_helper(&mut host, &directory);

    // Then the configuration is written and named on the child's command line.
    let path = directory.0.join("driver/fake.conf");
    let args: Vec<_> = command.as_std().get_args().collect();
    let flag = args
        .iter()
        .position(|arg| *arg == "--fake-config")
        .expect("engine configuration flag");
    assert_eq!(args.get(flag + 1), Some(&path.as_os_str()));
    assert_eq!(
        std::fs::read_to_string(&path).expect("child configuration"),
        CHILD_CONFIG
    );
    timeout(PATIENCE, child.kill())
        .await
        .expect("reap")
        .expect("status");
}

#[tokio::test]
async fn a_host_given_engine_passes_both_engine_arguments_to_owned_children() {
    // Given a host that its launcher started with --engine.
    let directory = Directory::new();
    let binding = host_bindings();
    let mut options = RuntimeOptions::new(&binding.namespace, FakeSource);
    options.domain = domain(&directory);
    options.module_bindings = Some(binding);
    options.module_report_path = None;
    options.configured_engine = Some("local".into());
    let mut host = ModuleContext::open(options).await.expect("host");

    let (mut child, _stdin, command) = spawn_helper(&mut host, &directory);

    // Then the child is given the id, and the configuration under the engine-neutral flag.
    let path = directory.0.join("driver/fake.conf");
    let args: Vec<_> = command.as_std().get_args().collect();
    let value = |flag: &str| {
        let at = args.iter().position(|arg| *arg == flag);
        at.and_then(|at| args.get(at + 1).copied())
    };
    assert_eq!(value("--engine"), Some("local".as_ref()));
    assert_eq!(value("--engine-config"), Some(path.as_os_str()));
    assert_eq!(value("--fake-config"), None);
    timeout(PATIENCE, child.kill())
        .await
        .expect("reap")
        .expect("status");
}

#[tokio::test]
async fn delegation_is_exclusive_and_child_runtime_identity_is_distinct() {
    let bus = Arc::new(Local::new());
    let binding = host_bindings();
    let child_binding = delegated_bindings(&binding, "driver").expect("delegation");
    assert_eq!(child_binding.namespace, format!("{SENDER}/owned/driver"));
    assert_eq!(child_binding.endpoint_namespace, SENDER);
    assert!(child_binding.children.is_empty());
    assert_eq!(child_binding.executables, binding.executables);
    let host = ModuleContext::open(options(bus.clone(), binding))
        .await
        .expect("host");
    assert!(host.input::<Probe>("incoming").is_err());
    assert!(host.output::<Probe>("outgoing").is_err());
    assert!(host.ready().is_err());
    let child = ModuleContext::open(options(bus.clone(), child_binding))
        .await
        .expect("child");
    let output = child.output::<Probe>("outgoing").expect("child output");
    let mut incoming = {
        let receiver = consumer(bus).await;
        receiver.input::<Probe>("incoming").expect("receiver")
    };
    output.send(Probe { value: 8 }).await.expect("child send");
    let envelope = timeout(PATIENCE, incoming.recv_envelope())
        .await
        .expect("receive")
        .expect("sample");
    assert_eq!(
        (envelope.source.as_str(), envelope.value.value),
        (SENDER, 8)
    );
    assert!(child.output::<Probe>("undeclared").is_err());
}

#[tokio::test]
async fn host_requires_child_report_and_live_readiness_then_withdraws_on_port_loss() {
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let (mut host, mut process, _stdin) =
        spawn_fixture(bus.clone(), &directory, host_bindings()).await;
    host.module.report_path = Some(directory.0.join("host-report.json"));
    let child = open_child(bus.clone(), &directory).await;
    let incoming = child.input::<Probe>("incoming").expect("child input");
    let output = child.output::<Probe>("outgoing").expect("child output");
    assert!(host.ready().is_err());
    announce_child_ready(&bus, &child).await;
    // The token alone cannot satisfy the host: the child report must be accepted first.
    assert!(host.ready().is_err());
    timeout(PATIENCE, process.wait_ready())
        .await
        .expect("bounded child readiness")
        .expect("validated report");
    let (_watch, mut events) = watch_ready(&bus, &domain(&directory), SENDER);
    host.ready().expect("host initialization complete");
    let key = Key::module(&domain(&directory), Some(SENDER), READY_CHUNK);
    assert_eq!(
        timeout(PATIENCE, events.recv()).await.expect("joined"),
        Some(Presence::Joined(key.clone()))
    );
    let report: ModuleReport = serde_json::from_slice(
        &std::fs::read(directory.0.join("host-report.json")).expect("host report"),
    )
    .expect("parse report");
    assert_eq!(report.namespace, SENDER);
    assert_eq!(report.endpoint_namespace, SENDER);
    assert_eq!(
        report.outputs["outgoing"].endpoint,
        crate::bindings::PortEndpoint::Output {
            address: endpoint(SENDER, "outgoing"),
        }
    );
    assert_eq!(report.outputs["outgoing"].schema, Probe::SCHEMA_FINGERPRINT);
    assert_eq!(report.outputs["outgoing"].contract, contract("test.Probe"));
    // The watch predates the child handle loss; no timer luck determines the assertion.
    drop(output);
    assert_eq!(
        timeout(PATIENCE, events.recv())
            .await
            .expect("host readiness withdrawn"),
        Some(Presence::Left(key))
    );
    timeout(PATIENCE, host.shutdown())
        .await
        .expect("host failed");
    timeout(PATIENCE, process.wait())
        .await
        .expect("child reaped")
        .expect("exit evidence");
    assert!(host.ready().is_err());
    drop(incoming);
}

#[tokio::test]
async fn process_exit_with_a_stale_child_token_withdraws_host_readiness() {
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let (host, mut process, _stdin) = spawn_fixture(bus.clone(), &directory, host_bindings()).await;
    let child = open_child(bus.clone(), &directory).await;
    let _incoming = child.input::<Probe>("incoming").expect("input");
    let _outgoing = child.output::<Probe>("outgoing").expect("output");
    announce_child_ready(&bus, &child).await;
    timeout(PATIENCE, process.wait_ready())
        .await
        .expect("bounded readiness")
        .expect("report");
    let (_watch, mut events) = watch_ready(&bus, &domain(&directory), SENDER);
    host.ready().expect("host ready");
    let key = Key::module(&domain(&directory), Some(SENDER), READY_CHUNK);
    assert_eq!(
        timeout(PATIENCE, events.recv()).await.expect("joined"),
        Some(Presence::Joined(key.clone()))
    );
    let _status = timeout(PATIENCE, process.kill())
        .await
        .expect("kill reaps")
        .expect("exit status");
    assert_eq!(
        timeout(PATIENCE, events.recv()).await.expect("left"),
        Some(Presence::Left(key))
    );
    assert!(host.ready().is_err());
    assert_ne!(
        bus.alive(
            &Key::module(&domain(&directory), Some(process.namespace()), READY_CHUNK),
            PATIENCE
        )
        .await
        .expect("stale token")
        .len(),
        0
    );
}

#[tokio::test]
async fn a_child_that_ends_marks_the_hosts_withdrawal() {
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let (mut host, mut process, _stdin) =
        spawn_fixture(bus.clone(), &directory, host_bindings()).await;
    host.module.report_path = Some(directory.0.join("host-report.json"));
    let child = open_child(bus.clone(), &directory).await;
    let _incoming = child.input::<Probe>("incoming").expect("input");
    let _outgoing = child.output::<Probe>("outgoing").expect("output");
    announce_child_ready(&bus, &child).await;
    timeout(PATIENCE, process.wait_ready())
        .await
        .expect("bounded readiness")
        .expect("report");
    host.ready().expect("host ready");
    let mark = directory.0.join("host-report.json.withdrawn");
    assert!(!mark.exists());

    let _status = timeout(PATIENCE, process.kill())
        .await
        .expect("kill reaps")
        .expect("exit status");

    assert!(mark.exists());
}

#[tokio::test]
async fn a_child_that_loses_readiness_marks_the_hosts_withdrawal() {
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let (mut host, mut process, _stdin) =
        spawn_fixture(bus.clone(), &directory, host_bindings()).await;
    host.module.report_path = Some(directory.0.join("host-report.json"));
    let child = open_child(bus.clone(), &directory).await;
    let _incoming = child.input::<Probe>("incoming").expect("input");
    let _outgoing = child.output::<Probe>("outgoing").expect("output");
    announce_child_ready(&bus, &child).await;
    timeout(PATIENCE, process.wait_ready())
        .await
        .expect("bounded readiness")
        .expect("report");
    host.ready().expect("host ready");

    drop(child);
    timeout(PATIENCE, host.shutdown())
        .await
        .expect("host failed");

    assert!(directory.0.join("host-report.json.withdrawn").exists());
}

#[tokio::test]
async fn a_ready_child_cannot_substitute_a_report_from_another_namespace() {
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let (host, mut process, _stdin) = spawn_fixture(bus.clone(), &directory, host_bindings()).await;
    let child = open_child(bus, &directory).await;
    let _incoming = child.input::<Probe>("incoming").expect("input");
    let _outgoing = child.output::<Probe>("outgoing").expect("output");
    child.ready().expect("child ready");
    let path = directory.0.join("driver/report.json");
    let mut report: ModuleReport =
        serde_json::from_slice(&std::fs::read(&path).expect("report")).expect("parse");
    report.namespace = SENDER.into();
    std::fs::write(path, serde_json::to_vec(&report).expect("serialize")).expect("wrong identity");
    assert!(
        timeout(PATIENCE, process.wait_ready())
            .await
            .expect("bounded validation")
            .is_err()
    );
    assert!(host.ready().is_err());
    timeout(PATIENCE, process.kill())
        .await
        .expect("reap")
        .expect("status");
}

#[tokio::test]
async fn artifacts_require_a_staged_allowlisted_path_and_delegation_is_not_repeatable() {
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let (host, mut child, _stdin) = spawn_fixture(bus, &directory, host_bindings()).await;
    assert!(host.artifact("not-declared").is_err());
    assert!(host.artifact("../helper").is_err());
    let mut command = tokio::process::Command::new(host.artifact("helper").expect("helper"));
    assert!(
        host.spawn_owned_child("driver", &mut command, &directory.0)
            .is_err()
    );
    assert!(
        host.spawn_owned_child("undeclared", &mut command, &directory.0)
            .is_err()
    );
    let mut command = tokio::process::Command::new("helper");
    assert!(
        host.spawn_owned_child("driver", &mut command, &directory.0)
            .is_err()
    );
    timeout(PATIENCE, child.kill())
        .await
        .expect("reap")
        .expect("status");
}

#[tokio::test]
async fn host_shutdown_delivers_child_stop_before_enforcing_process_reaping() {
    // Given a real blocked process and its distinct managed control endpoint.
    let directory = Directory::new();
    let bus = Arc::new(Local::new());
    let (host, mut process, _stdin) = spawn_fixture(bus.clone(), &directory, host_bindings()).await;
    let child = open_child(bus, &directory).await;
    // When the host receives cooperative shutdown.
    host.shutdown_now();
    // Then the child's SDK observes stop before the noncooperative OS fixture is reaped.
    timeout(PATIENCE, child.shutdown())
        .await
        .expect("child stop delivered");
    timeout(PATIENCE, process.wait())
        .await
        .expect("bounded reaping")
        .expect("reaped process");
}

// The runtime drops the supervisor, which kills the child: its pid may be reused after that, so a
// later forced exit must not signal it.
#[cfg(unix)]
#[test]
fn a_child_dropped_with_its_runtime_leaves_the_forced_exit_list() {
    let directory = Directory::new();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let (_host, child, _stdin) = runtime.block_on(spawn_fixture(
        Arc::new(Local::new()),
        &directory,
        host_bindings(),
    ));
    runtime.block_on(tokio::task::yield_now());
    assert!(crate::managed::owned::is_listed(child.id()));
    drop(runtime);
    assert!(!crate::managed::owned::is_listed(child.id()));
}

// Once a child is reaped its pid may be reused, so a forced exit must not signal it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_reaped_child_leaves_the_forced_exit_list() {
    let directory = Directory::new();
    let (_host, mut child, stdin) =
        spawn_fixture(Arc::new(Local::new()), &directory, host_bindings()).await;
    assert!(crate::managed::owned::is_listed(child.id()));
    // The fixture exits by itself once its input ends.
    drop(stdin);
    timeout(PATIENCE, child.wait())
        .await
        .expect("bounded exit")
        .expect("reaped");
    assert!(!crate::managed::owned::is_listed(child.id()));
}
