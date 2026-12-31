//! The places of the CLI that look for a deployment's root, with a `deployment.yaml` alone.

use std::path::Path;
use std::process::{Command, Output};

use anyhow::{Result, ensure};

const BIN: &str = env!("CARGO_BIN_EXE_reiny");

/// A root with one prebuilt module, so that nothing needs to be built or started.
fn root(directory: &Path) -> Result<()> {
    std::fs::create_dir(directory.join("bin"))?;
    std::fs::copy(
        std::env::current_exe()?,
        directory
            .join("bin")
            .join(format!("worker{}", std::env::consts::EXE_SUFFIX)),
    )?;
    std::fs::write(
        directory.join("deployment.yaml"),
        "version: 5\ndeployment: d\nengine: zenoh\nproviders: {p: {bin_dir: bin}}\n\
         modules: {node: {source: node}}\n",
    )?;
    std::fs::create_dir(directory.join("node"))?;
    std::fs::write(
        directory.join("node/main.yaml"),
        "version: 5\nimpl: {bin: worker}\n",
    )?;
    Ok(())
}

fn succeeded(output: &Output) -> Result<()> {
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

/// A `main.yaml` with `deployment` beside it would make the directory have two roots.
#[test]
fn init_writes_nothing_beside_a_deployment_yaml() -> Result<()> {
    let directory = tempfile::tempdir()?;
    root(directory.path())?;
    let before = std::fs::read_dir(directory.path())?.count();

    let output = Command::new(BIN)
        .args(["init", "--name", "demo"])
        .current_dir(directory.path())
        .output()?;

    let said = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(said.contains("deployment.yaml"), "{said}");
    assert_eq!(
        std::fs::read_dir(directory.path())?.count(),
        before,
        "{said}"
    );
    Ok(())
}

#[test]
fn a_renamed_binary_serves_the_deployment_yaml_beside_it() -> Result<()> {
    let directory = tempfile::tempdir()?;
    std::fs::write(
        directory.path().join("deployment.yaml"),
        "version: 5\ndeployment: d\nengine: zenoh\nmodules: {x: {source: absent-source}}\n",
    )?;
    let robot = directory
        .path()
        .join(format!("robot{}", std::env::consts::EXE_SUFFIX));
    if std::fs::hard_link(BIN, &robot).is_err() {
        std::fs::copy(BIN, &robot)?;
    }

    // It gets as far as loading the deployment, which fails.
    let output = Command::new(&robot).output()?;

    let said = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(said.contains("absent-source"), "{said}");
    Ok(())
}

#[test]
fn build_takes_the_deployment_yaml_of_the_working_directory() -> Result<()> {
    let directory = tempfile::tempdir()?;
    root(directory.path())?;

    succeeded(
        &Command::new(BIN)
            .arg("build")
            .current_dir(directory.path())
            .output()?,
    )
}

#[test]
fn check_finds_a_deployment_yaml_above_it() -> Result<()> {
    let directory = tempfile::tempdir()?;
    root(directory.path())?;
    let below = directory.path().join("below");
    std::fs::create_dir(&below)?;

    succeeded(&Command::new(BIN).arg("check").current_dir(below).output()?)
}

#[test]
fn a_bundle_of_a_deployment_yaml_root_has_one_root() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("source");
    std::fs::create_dir(&source)?;
    root(&source)?;
    let out = directory.path().join("bundle");

    succeeded(
        &Command::new(BIN)
            .args(["bundle", "deployment.yaml", "--out"])
            .arg(&out)
            .current_dir(&source)
            .output()?,
    )?;

    assert!(out.join("deployment.yaml").is_file());
    assert!(!out.join("main.yaml").exists());
    reiny_launch::DeploymentPlan::load(&out, false)?;
    Ok(())
}

/// With a `main.yaml` already there, `init` writes no second root.
#[test]
fn init_goes_on_where_both_files_are() -> Result<()> {
    let directory = tempfile::tempdir()?;
    root(directory.path())?;
    let main = "version: 5\nimpl: {bin: worker}\n";
    std::fs::write(directory.path().join("main.yaml"), main)?;

    let output = Command::new(BIN)
        .args(["init", "--name", "demo"])
        .env("CARGO", "true")
        .current_dir(directory.path())
        .output()?;

    succeeded(&output)?;
    assert_eq!(
        std::fs::read_to_string(directory.path().join("main.yaml"))?,
        main
    );
    Ok(())
}
