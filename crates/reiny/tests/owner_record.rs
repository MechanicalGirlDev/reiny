//! What a module records about itself for the deployment that started it. Each case runs in a
//! child process (this test binary re-executed with `RECORD_MODE`).

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reiny::bindings::{MODULE_BINDINGS_VERSION, ModuleBindings};
use reiny::engine::Local;
use reiny::{RuntimeOptions, run_with};

const MODE: &str = "RECORD_MODE";

fn options() -> RuntimeOptions {
    RuntimeOptions::new("m", Arc::new(Local::new()))
        .with_domain("record".into())
        .with_bindings(ModuleBindings {
            version: MODULE_BINDINGS_VERSION,
            namespace: "m".into(),
            endpoint_namespace: "m".into(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            children: BTreeMap::new(),
            executables: Vec::new(),
        })
        .without_tracing()
        .without_module_report()
}

/// The child-process side. A no-op when the suite runs normally.
#[test]
fn helper() {
    if std::env::var_os(MODE).is_none() {
        return;
    }
    run_with(options(), |cloudy| async move {
        eprintln!("RECORD-TEST up");
        cloudy.shutdown().await;
        Ok(())
    })
    .unwrap();
}

struct Module(Child);

impl Drop for Module {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Module {
    fn start(environment: &[(&str, &str)]) -> Self {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "helper", "--nocapture", "--test-threads=1"])
            .env(MODE, "module")
            .env_remove("REINY_OWNER_TOKEN")
            .env_remove("REINY_OWNER_RECORDS")
            .envs(environment.iter().copied())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        assert!(
            lines.any(|line| line.unwrap() == "RECORD-TEST up"),
            "the module did not come up"
        );
        // Keep draining, so that a warning cannot block the module.
        std::thread::spawn(move || lines.for_each(drop));
        Self(child)
    }

    fn end(&mut self) {
        assert!(
            Command::new("kill")
                .args(["-TERM", &self.0.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        assert!(self.0.wait().unwrap().success());
    }
}

fn directory(root: &Path, name: &str) -> PathBuf {
    let path = root.join(name);
    std::fs::create_dir(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    path
}

fn files(directory: &Path) -> Vec<String> {
    let mut files: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    files
}

/// The record is written beside the start, not before it.
fn wait_for_records(directory: &Path, count: usize) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let found = files(directory);
        let whole = |name: &String| Path::new(name).extension().is_some_and(|end| end == "json");
        if found.len() == count && found.iter().all(whole) {
            return found;
        }
        assert!(Instant::now() < deadline, "{found:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn modules_record_themselves_and_take_their_records_with_them() {
    let root = tempfile::tempdir().unwrap();
    let directories = [
        directory(root.path(), "root"),
        directory(root.path(), "shared"),
    ];
    let list = format!("{}\n{}", directories[0].display(), directories[1].display());
    let environment = [
        ("REINY_OWNER_TOKEN", "t"),
        ("REINY_OWNER_RECORDS", list.as_str()),
    ];
    // Two at once, into the same directories.
    let mut first = Module::start(&environment);
    let mut second = Module::start(&environment);
    let records = wait_for_records(&directories[0], 2);
    assert_eq!(wait_for_records(&directories[1], 2), records);
    let text = std::fs::read_to_string(directories[0].join(&records[0])).unwrap();
    for part in ["\"module\":\"m\"", "\"token\":\"t\"", "\"boot_id\""] {
        assert!(text.contains(part), "{text}");
    }
    first.end();
    assert_eq!(files(&directories[0]).len(), 1);
    assert_eq!(files(&directories[1]).len(), 1);
    // A killed module cannot take it along.
    second.0.kill().unwrap();
    second.0.wait().unwrap();
    assert_eq!(files(&directories[0]).len(), 1);
}

#[test]
fn nothing_is_written_outside_a_deployment_or_into_an_open_directory() {
    let root = tempfile::tempdir().unwrap();
    let records = directory(root.path(), "records");
    let text = records.to_str().unwrap();

    // Looked at while the modules run: what a module wrote it would remove at its end. The
    // writing is beside the start, so give it time to happen.
    let settle = || std::thread::sleep(Duration::from_secs(1));
    let mut without_token = Module::start(&[("REINY_OWNER_RECORDS", text)]);
    let mut without_directories = Module::start(&[("REINY_OWNER_TOKEN", "t")]);
    settle();
    assert_eq!(files(&records), Vec::<String>::new());
    without_token.end();
    without_directories.end();

    // A record that cannot be made costs the record and nothing else.
    std::fs::set_permissions(&records, std::fs::Permissions::from_mode(0o777)).unwrap();
    let missing = root.path().join("missing");
    let list = format!("{text}\n{}", missing.display());
    let mut module = Module::start(&[("REINY_OWNER_TOKEN", "t"), ("REINY_OWNER_RECORDS", &list)]);
    settle();
    assert_eq!(files(&records), Vec::<String>::new());
    module.end();
    assert!(!missing.exists());
}
