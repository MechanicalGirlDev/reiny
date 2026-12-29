//! Which file of a directory is the deployment root.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::Path;

use reiny_launch::{DeploymentPlan, check_manifest};

fn root(name: &str) -> String {
    format!(
        "version: 3\ndeployment: {name}\nproviders:\n  process: {{type: process, bin_dir: bin}}\n\
         modules:\n  node: {{source: node, in: {{}}, out: {{}}}}\n"
    )
}

/// A directory with a module to call and no root yet.
fn directory() -> tempfile::TempDir {
    let directory = tempfile::tempdir().unwrap();
    write(
        directory.path(),
        "node/main.yaml",
        "version: 3\nin: {}\nout: {}\nrun: {provider: process, bin: idle}\n",
    );
    directory
}

fn write(directory: &Path, name: &str, text: &str) {
    let path = directory.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn loaded(directory: &Path) -> String {
    let plan = DeploymentPlan::load(directory, false).unwrap();
    let file = plan.root_manifest.file_name().unwrap().to_string_lossy();
    format!("{file} {}", plan.deployment)
}

fn refused(directory: &Path) -> String {
    DeploymentPlan::load(directory, false)
        .unwrap_err()
        .to_string()
}

#[test]
fn deployment_yaml_is_the_root_and_main_yaml_without_it() {
    let directory = directory();
    let path = directory.path();
    write(path, "main.yaml", &root("main"));
    assert_eq!(loaded(path), "main.yaml main");

    // A module definition beside the root: no conflict.
    write(
        path,
        "main.yaml",
        "version: 3\nin: {}\nout: {}\nrun: {provider: process, bin: idle}\n",
    );
    write(path, "deployment.yaml", &root("chosen"));
    assert_eq!(loaded(path), "deployment.yaml chosen");
    write(path, "main.yaml", "not: [yaml");
    assert_eq!(loaded(path), "deployment.yaml chosen");
}

#[test]
fn two_roots_in_a_directory_are_refused_by_name() {
    let directory = directory();
    let path = directory.path();
    write(path, "main.yaml", &root("main"));
    write(path, "deployment.yaml", &root("other"));
    for error in [refused(path), check_manifest(path).unwrap_err().to_string()] {
        assert!(
            error.contains("deployment.yaml") && error.contains("main.yaml"),
            "{error}"
        );
    }
    // Named, either is used as given.
    for (file, name) in [("main.yaml", "main"), ("deployment.yaml", "other")] {
        assert_eq!(loaded(&path.join(file)), format!("{file} {name}"));
    }
}

#[test]
fn the_selected_file_must_declare_a_deployment() {
    let directory = directory();
    let path = directory.path();
    write(path, "main.yaml", &root("main"));
    write(path, "deployment.yaml", "version: 3\nin: {}\nout: {}\n");
    // A file of something else by that name, too: say how the root can still be loaded.
    for foreign in [
        "version: 3\nin: {}\nout: {}\n",
        "apiVersion: apps/v1\nkind: Deployment\n",
        "a: 1\n---\nb: 2\n",
    ] {
        write(path, "deployment.yaml", foreign);
        let error = refused(path);
        let named = format!("name {} to load it", path.join("main.yaml").display());
        assert!(
            error.contains("deployment.yaml") && error.contains(&named),
            "{foreign}: {error}"
        );
    }
    // Without another root, the file itself is what is wrong.
    std::fs::remove_file(path.join("main.yaml")).unwrap();
    write(path, "deployment.yaml", "version: 3\nin: {}\nout: {}\n");
    let error = refused(path);
    assert!(error.contains("requires deployment"), "{error}");
}
