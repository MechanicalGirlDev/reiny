//! A bundle of a version 5 deployment: what it holds, and that it loads as the deployment
//! it was made of when that is gone.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use reiny_launch::DeploymentPlan;

use super::{bundle, write};

/// A leaf with a config of its own and engine settings of its own, and a composite that
/// calls one definition twice.
fn fixture(root: &Path) -> Result<()> {
    write(
        &root.join("main.yaml"),
        "version: 5\ndeployment: robot\nengine: zenoh\nengine_config: shared.json\n\
         providers: {built: {bin_dir: installed}}\nmodules:\n  \
         solo: {source: apps/solo, config: configs/solo.json, config_assets: [../assets/a.bin],\n         \
         args: [--fast], restart: on_failure, engine_config: own.json}\n  \
         pair: {source: apps/pair}\n",
    )?;
    write(
        &root.join("apps/solo/main.yaml"),
        "version: 5\nimpl: {bin: worker}\n# as written\n",
    )?;
    write(
        &root.join("apps/pair/main.yaml"),
        "version: 5\nmodules: {a: {source: ../echo}, b: {source: ../echo}}\n",
    )?;
    write(
        &root.join("apps/echo/main.yaml"),
        "version: 5\nimpl: {bin: worker}\n",
    )?;
    write(&root.join("apps/echo/deployment.yaml"), "not part of it")?;
    write(&root.join("shared.json"), "{\"shared\":1}")?;
    write(&root.join("own.json"), "{\"own\":1}")?;
    write(&root.join("configs/solo.json"), "{\"solo\":1}")?;
    write(&root.join("assets/a.bin"), "asset")?;
    let worker = root.join("installed/worker");
    write(&worker, "#!/bin/sh\nexit 0\n")?;
    std::fs::set_permissions(&worker, std::fs::Permissions::from_mode(0o755))?;
    write(&root.join("installed/beside.so"), "library")?;
    Ok(())
}

#[test]
fn a_bundle_of_version_5_loads_as_its_deployment_did() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    fixture(&root)?;
    let before = DeploymentPlan::load(&root, false)?;
    let output = workspace.path().join("bundled");

    bundle::bundle(&root, &output, None, false)?;
    std::fs::rename(&root, workspace.path().join("gone"))?;

    assert!(output.join("deployment.yaml").is_file());
    assert!(!output.join("main.yaml").exists() && !output.join("sources").exists());
    for call in ["solo", "pair"] {
        ensure!(
            output.join("bin").join(call).join("beside.so").is_file(),
            "{call}"
        );
    }
    assert_eq!(
        std::fs::read_to_string(output.join("modules/solo/main.yaml"))?,
        "version: 5\nimpl: {bin: worker}\n# as written\n"
    );
    assert!(!output.join("modules/pair/a/deployment.yaml").exists());
    let after = DeploymentPlan::load(&output, false)?;
    assert!(before.same_runtime_bindings(&after));
    let node = |name: &str| {
        after
            .nodes
            .iter()
            .find(|node| node.namespace == format!("robot/{name}"))
            .with_context(|| name.to_owned())
    };
    let settings = |name: &str| -> Result<String> {
        let path = node(name)?
            .engine_config
            .as_ref()
            .context("engine_config")?;
        ensure!(
            path.starts_with(output.canonicalize()?),
            "{}",
            path.display()
        );
        Ok(std::fs::read_to_string(path)?)
    };
    assert_eq!(settings("solo")?, "{\"own\":1}");
    assert_eq!(settings("pair/a")?, "{\"shared\":1}");
    let solo = node("solo")?;
    assert_eq!(solo.run.args, ["--fast"]);
    assert_eq!(
        solo.run.restart,
        before
            .nodes
            .iter()
            .find(|n| n.namespace == solo.namespace)
            .context("solo")?
            .run
            .restart
    );
    let config = after.workspace_path(solo.run.config.as_ref().context("config")?);
    assert_eq!(std::fs::read_to_string(&config)?, "{\"solo\":1}");
    let prepared = after.prepare()?;
    prepared.verify()?;

    // A bundle can be bundled again.
    let again = workspace.path().join("again");
    bundle::bundle(&output, &again, None, false)?;
    assert!(before.same_runtime_bindings(&DeploymentPlan::load(&again, false)?));
    Ok(())
}

/// What goes into the directory of a call, and what the root of a bundle no longer says.
#[test]
fn a_bundle_of_version_5_takes_libraries_and_directories_along() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    fixture(&root)?;
    // A program with libraries, a directory beside it, and no call that takes the settings
    // of the root.
    std::fs::copy("/bin/true", root.join("installed/worker"))?;
    write(&root.join("installed/models/a.bin"), "model")?;
    write(
        &root.join("installed/.reiny-bundle.json"),
        r#"{"v":1,"files":["worker","beside.so","models/a.bin"]}"#,
    )?;
    let manifest = std::fs::read_to_string(root.join("main.yaml"))?.replace(
        "pair: {source: apps/pair}",
        "pair: {source: apps/solo, engine_config: own.json}",
    );
    write(&root.join("main.yaml"), &manifest)?;
    let output = workspace.path().join("bundled");

    bundle::bundle(&root, &output, None, true)?;

    let call = output.join("bin/solo");
    assert_eq!(std::fs::read_to_string(call.join("models/a.bin"))?, "model");
    let libraries = std::fs::read_dir(&call)?
        .filter_map(std::result::Result::ok)
        .any(|entry| entry.file_name().to_string_lossy().starts_with("libc.so"));
    assert!(libraries, "no C library in {}", call.display());
    let written: serde_yaml::Value =
        serde_yaml::from_str(&std::fs::read_to_string(output.join("deployment.yaml"))?)?;
    assert!(written.get("engine_config").is_none(), "{written:?}");

    for name in ["deployment.yaml", "configs"] {
        let other = workspace.path().join(name);
        let error = bundle::bundle(&root, &other, Some(name), false)
            .err()
            .context(name)?;
        assert!(format!("{error:#}").contains("launcher"), "{error:#}");
    }
    Ok(())
}
