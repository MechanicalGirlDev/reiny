//! A YAML key written twice must be an error, not a silent choice of one of them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;

use reiny_launch::DeploymentPlan;

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

const PROVIDERS: &str =
    "version: 3\ndeployment: robot\nproviders:\n  process: {type: process, bin_dir: bin}\n";

/// Load a deployment of `main.yaml` next to a source and a sink, and require an error
/// that names `file` and `key`.
fn rejects(main: &str, file: &str, key: &str) {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let root = dir.path();
    write(
        root,
        "source/main.yaml",
        "version: 3\nout: {state: {type: a.State}}\nrun: {provider: process, bin: source}\n",
    );
    write(
        root,
        "sink/main.yaml",
        "version: 3\nin: {state: {type: a.State}}\nrun: {provider: process, bin: sink}\n",
    );
    write(root, "main.yaml", main);
    let error = DeploymentPlan::load(root, false)
        .map(|plan| format!("accepted: {:?}", plan.connections))
        .expect_err(main)
        .to_string();
    assert!(
        error.contains(file) && error.contains(&format!("duplicate entry with key \"{key}\"")),
        "{error}"
    );
}

#[test]
fn a_module_name() {
    rejects(
        &format!("{PROVIDERS}modules:\n  motor: {{source: source}}\n  motor: {{source: sink}}\n"),
        "main.yaml",
        "motor",
    );
}

#[test]
fn an_input_connection() {
    rejects(
        &format!(
            "{PROVIDERS}modules:\n  real: {{source: source}}\n  sim: {{source: source}}\n  sink:\n    source: sink\n    in:\n      state: {{from: real.state}}\n      state: {{from: sim.state}}\n"
        ),
        "main.yaml",
        "state",
    );
}

#[test]
fn a_port_declaration() {
    rejects(
        &format!(
            "{PROVIDERS}run: {{provider: process, bin: node}}\nout:\n  state: {{type: a.State, retention: last}}\n  state: {{type: a.State}}\n"
        ),
        "main.yaml",
        "state",
    );
}

#[test]
fn a_key_of_instance_configuration() {
    rejects(
        &format!(
            "{PROVIDERS}modules:\n  motor:\n    source: source\n    config: {{limit: 1, limit: 100}}\n"
        ),
        "main.yaml",
        "limit",
    );
}

#[test]
fn a_git_lock_entry() {
    let record = format!(
        "{{url: /nowhere, ref: main, path: ., commit: {}}}",
        "0".repeat(40)
    );
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    write(
        dir.path(),
        "main.yaml",
        &format!("{PROVIDERS}run: {{provider: process, bin: node}}\n"),
    );
    write(
        dir.path(),
        "lock.yaml",
        &format!("version: 1\nmodules:\n  robot/cam: {record}\n  robot/cam: {record}\n"),
    );
    let error = DeploymentPlan::load(dir.path(), false)
        .map(|_| ())
        .expect_err("accepted a lockfile with two pins for one module");
    let error = format!("{error:#}");
    assert!(
        error.contains("lock.yaml") && error.contains("duplicate entry with key \"robot/cam\""),
        "{error}"
    );
}
