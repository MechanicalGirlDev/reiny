use std::{fs, path::Path};

use anyhow::{Context, Result};

use super::{DeploymentPlan, PrepareOptions, PreparedDeployment};

#[cfg(unix)]
mod builds;
mod integrity;
mod metadata;

fn write(root: &Path, name: &str, bytes: &str) -> Result<()> {
    let path = root.join(name);
    fs::create_dir_all(path.parent().context("fixture parent")?)?;
    fs::write(path, bytes)?;
    Ok(())
}

fn fixture() -> Result<(tempfile::TempDir, DeploymentPlan)> {
    let root = tempfile::tempdir()?;
    write(
        root.path(),
        "main.yaml",
        r"version: 5
deployment: robot
engine: zenoh
engine_config: zenoh.json5
providers:
  local: {bin_dir: bin}
hosts:
  sensors: {bin: host}
  control: {bin: host}
modules:
  sensor: {source: sensor, host: sensors, config: configs/sensor/config.yaml, config_assets: [data.bin]}
  controller:
    source: controller
    host: control
    config: configs/controller/config.yaml
    config_assets: [../assets/table.bin]
    in: {state: sensor.state}
",
    )?;
    write(
        root.path(),
        "sensor/main.yaml",
        r"version: 5
impl: {component: sensor, revision: 'sensor-v1'}
out: {state: {type: robot.State, retention: last}}
",
    )?;
    write(
        root.path(),
        "controller/main.yaml",
        r"version: 5
impl: {component: controller, revision: 'controller-v2'}
in: {state: {type: robot.State, replay: last}}
",
    )?;
    write(root.path(), "configs/sensor/config.yaml", "sensor config")?;
    write(root.path(), "configs/sensor/data.bin", "sensor asset")?;
    write(
        root.path(),
        "configs/controller/config.yaml",
        "controller config",
    )?;
    write(root.path(), "configs/assets/table.bin", "controller asset")?;
    write(root.path(), "zenoh.json5", "{}")?;
    write(
        root.path(),
        &format!("bin/host{}", std::env::consts::EXE_SUFFIX),
        "host executable",
    )?;
    write(root.path(), "bin/runtime.dll", "runtime dependency")?;
    let plan = DeploymentPlan::load(root.path(), false)?;
    Ok((root, plan))
}

fn stage(plan: &DeploymentPlan) -> Result<PreparedDeployment> {
    Ok(plan.prepare_with(&PrepareOptions {
        build_cache: Some(plan.root.join(".private-build")),
        ..PrepareOptions::default()
    })?)
}

#[test]
fn frozen_hosted_instances_survive_source_edits_and_removal() -> Result<()> {
    let (root, plan) = fixture()?;
    let prepared = stage(&plan)?;
    let output = root.path().join("prepared.json");
    prepared.write_file(&output)?;
    write(root.path(), "configs/sensor/config.yaml", "changed config")?;
    write(root.path(), "configs/assets/table.bin", "changed asset")?;
    fs::remove_dir_all(root.path().join("bin"))?;
    fs::remove_dir_all(root.path().join("configs"))?;
    fs::remove_file(root.path().join("zenoh.json5"))?;

    let loaded = PreparedDeployment::load_file(&output)?;

    assert!(loaded.nodes.is_empty());
    assert_eq!(
        loaded.component_hosts["sensors"].instances,
        ["robot/sensor"]
    );
    assert_eq!(
        loaded.component_hosts["control"].instances,
        ["robot/controller"]
    );
    for host in loaded.component_hosts.values() {
        assert_eq!(fs::read_to_string(&host.executable)?, "host executable");
        assert_eq!(
            fs::read_to_string(host.bundle_dir.join("runtime.dll"))?,
            "runtime dependency"
        );
        assert_eq!(
            fs::read_to_string(host.engine_config.as_ref().context("transport")?)?,
            "{}"
        );
    }
    let controller = &loaded.components[0];
    let sensor = &loaded.components[1];
    assert_eq!(controller.component.factory_revision, "controller-v2");
    assert_eq!(controller.bindings, plan.components[0].bindings);
    assert_eq!(sensor.bindings, plan.components[1].bindings);
    assert_ne!(controller.config_dir, sensor.config_dir);
    assert_eq!(
        fs::read_to_string(controller.component.config.as_ref().context("config")?)?,
        "controller config"
    );
    assert_eq!(
        fs::read_to_string(
            controller
                .config_dir
                .as_ref()
                .context("origin")?
                .join("../assets/table.bin")
        )?,
        "controller asset"
    );
    assert_eq!(
        fs::read_to_string(sensor.component.config.as_ref().context("config")?)?,
        "sensor config"
    );
    assert_eq!(
        fs::read_to_string(
            sensor
                .config_dir
                .as_ref()
                .context("origin")?
                .join("data.bin")
        )?,
        "sensor asset"
    );
    Ok(())
}

#[test]
fn missing_current_sources_never_fall_back_to_old_host_artifacts() -> Result<()> {
    let (root, plan) = fixture()?;
    let prepared = stage(&plan)?;
    fs::remove_file(
        root.path()
            .join(format!("bin/host{}", std::env::consts::EXE_SUFFIX)),
    )?;

    let error = stage(&plan)
        .err()
        .context("missing current executable must fail")?;

    assert!(error.to_string().contains("prebuilt executable is missing"));
    prepared.verify()?;
    Ok(())
}

/// What a release before version 5 prepared is refused as its manifests are.
#[test]
fn a_prepared_file_of_version_3_or_4_is_refused_with_the_way_on() -> Result<()> {
    let (root, plan) = fixture()?;
    let path = root.path().join("prepared.json");
    stage(&plan)?.write_file(&path)?;
    let envelope: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
    for version in [1, 2] {
        // With what 0.12 writes and this release does not know.
        let mut old = envelope.clone();
        old["version"] = version.into();
        old["deployment"]["resources"] = serde_json::json!({});
        for host in old["deployment"]["component_hosts"]
            .as_object_mut()
            .context("hosts")?
            .values_mut()
        {
            host["provider"]["zenoh_config"] = serde_json::Value::Null;
            host["provider"]["connect"] = serde_json::json!([]);
        }
        fs::write(&path, serde_json::to_vec(&old)?)?;
        let error = PreparedDeployment::load_file(&path)
            .err()
            .context("an old prepared file was loaded")?
            .to_string();
        assert!(
            error.contains(&format!("is version {version}"))
                && error.contains("version 3 or 4 deployment")
                && error.contains(crate::MIGRATION),
            "{error}"
        );
    }
    Ok(())
}
