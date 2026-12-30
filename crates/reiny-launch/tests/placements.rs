//! Hosted plans resolve real manifests without granting process execution.

use std::fs;
use std::path::Path;

use reiny_core::bindings::{ENGINE_BINDINGS_VERSION, EndpointAddress};
use reiny_launch::DeploymentPlan;

mod placements {
    mod invalid;
    mod local;
    mod preparation;
}

fn write(root: &Path, name: &str, text: &str) -> anyhow::Result<()> {
    let path = root.join(name);
    fs::create_dir_all(
        path.parent()
            .ok_or_else(|| anyhow::anyhow!("fixture parent"))?,
    )?;
    fs::write(path, text)?;
    Ok(())
}

const ROOT: &str = r"version: 5
deployment: robot
engine: zenoh
providers:
  local: {bin_dir: absent-binaries}
hosts:
  sensors: {bin: sensor-host}
  control: {bin: control-host}
modules:
  left: {source: sensor, host: sensors}
  right: {source: sensor, host: sensors}
  controller:
    source: controller
    host: control
    in:
      state: [right.state, left.state]
";
const SENSOR: &str = r"version: 5
impl: {component: sensor, revision: '1'}
out:
  state: {type: robot.State, retention: last}
";
const CONTROLLER: &str = r"version: 5
impl: {component: controller, revision: '2'}
in:
  state: {type: robot.State, replay: last}
";

fn fixture() -> anyhow::Result<tempfile::TempDir> {
    let root = tempfile::tempdir()?;
    write(root.path(), "main.yaml", ROOT)?;
    write(root.path(), "sensor/main.yaml", SENSOR)?;
    write(root.path(), "controller/main.yaml", CONTROLLER)?;
    Ok(root)
}

#[test]
fn hosted_plan_preserves_exact_sources_in_declared_order() -> anyhow::Result<()> {
    let root = fixture()?;

    let plan = DeploymentPlan::load(&root.path().join("main.yaml"), false)?;

    assert!(plan.nodes.is_empty());
    assert_eq!(
        plan.components
            .iter()
            .map(|node| (node.namespace.as_str(), node.host.as_str()))
            .collect::<Vec<_>>(),
        [
            ("robot/controller", "control"),
            ("robot/left", "sensors"),
            ("robot/right", "sensors"),
        ]
    );
    let consumer = &plan.components[0];
    assert_eq!(
        consumer.bindings.inputs["state"].sources,
        [
            EndpointAddress {
                namespace: "robot/right".into(),
                port: "state".into()
            },
            EndpointAddress {
                namespace: "robot/left".into(),
                port: "state".into()
            },
        ]
    );
    assert_eq!(plan.connections.len(), 2);
    for node in &plan.components {
        assert_eq!(node.bindings.version, ENGINE_BINDINGS_VERSION);
        assert_eq!(node.bindings.endpoint_namespace, node.namespace);
        assert_eq!(node.bindings.executables, Vec::<String>::new());
        assert!(node.bindings.children.is_empty());
    }
    Ok(())
}

#[test]
fn planning_does_not_run_host_builders_or_require_their_outputs() -> anyhow::Result<()> {
    let root = fixture()?;
    // Of a provider that builds, with nothing to build.
    write(
        root.path(),
        "main.yaml",
        &ROOT.replace("{bin_dir: absent-binaries}", "{cargo: {}}"),
    )?;

    let plan = DeploymentPlan::load(root.path(), false)?;

    assert_eq!(plan.component_hosts.len(), 2);
    assert!(!root.path().join(".reiny/build").exists());
    Ok(())
}

#[test]
fn component_configs_keep_each_callers_origin_and_asset_selection() -> anyhow::Result<()> {
    let root = fixture()?;
    write(root.path(), "instances/left.yaml", "left")?;
    write(root.path(), "instances/right.yaml", "right")?;
    let calls = ROOT
        .replace(
            "left: {source: sensor, host: sensors}",
            "left: {source: sensor, host: sensors, config: instances/left.yaml, config_assets: []}",
        )
        .replace(
            "right: {source: sensor, host: sensors}",
            "right: {source: sensor, host: sensors, config: instances/right.yaml, \
             config_assets: [../assets/right.bin]}",
        );
    write(root.path(), "main.yaml", &calls)?;
    write(root.path(), "assets/right.bin", "right asset")?;

    let plan = DeploymentPlan::load(root.path(), false)?;

    let directory = root.path().canonicalize()?;
    assert_eq!(
        plan.components[1].component.config,
        Some(directory.join("instances/left.yaml"))
    );
    assert_eq!(
        plan.components[2].component.config,
        Some(directory.join("instances/right.yaml"))
    );
    assert_eq!(
        plan.components[1].component.config_assets,
        Vec::<std::path::PathBuf>::new()
    );
    assert_eq!(
        plan.components[2].component.config_assets,
        [Path::new("../assets/right.bin")]
    );
    Ok(())
}
