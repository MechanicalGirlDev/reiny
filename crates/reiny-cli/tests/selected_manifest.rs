//! Explicit root selection through the CLI, without starting a deployment.

use std::fs;
use std::process::Command;

use anyhow::{Context, Result, ensure};
use reiny_launch::DeploymentPlan;

/// The directory has two roots, so it stands for neither.
fn assert_refused_as_two_roots(root: &std::path::Path) -> Result<()> {
    let refused = Command::new(env!("CARGO_BIN_EXE_reiny"))
        .current_dir(root)
        .args(["plan", "."])
        .output()?;
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success());
    assert!(
        said.contains("deployment.yaml") && said.contains("main.yaml"),
        "{said}"
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)] // one deployment, from plan to bundle
fn selected_root_controls_plan_check_and_bundle() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("source");
    fs::create_dir_all(root.join("installed"))?;
    fs::create_dir(root.join("settings"))?;
    fs::create_dir(root.join("worker"))?;
    fs::write(
        root.join("worker/main.yaml"),
        "version: 5\nimpl: {bin: worker}\n",
    )?;
    let root = root.canonicalize()?;
    fs::copy(
        std::env::current_exe()?,
        root.join("installed")
            .join(format!("worker{}", std::env::consts::EXE_SUFFIX)),
    )?;
    for name in ["main", "deployment", "alternative"] {
        fs::write(
            root.join(format!("settings/{name}.yaml")),
            format!("value: {name}"),
        )?;
        fs::write(root.join(format!("settings/{name}.bin")), name)?;
        fs::write(
            root.join(format!("{name}.yaml")),
            format!(
                "version: 5\ndeployment: {name}\nengine: zenoh\nproviders:\n  {name}: {{bin_dir: installed}}\nmodules:\n  {name}: {{source: worker, config: settings/{name}.yaml, config_assets: [{name}.bin]}}\n"
            ),
        )?;
    }
    // Of a provider that builds, with nothing to build: `plan` and `check` do not ask Cargo.
    let alternative = root.join("alternative.yaml");
    let declaration = fs::read_to_string(&alternative)?;
    fs::write(
        alternative,
        declaration.replace("{bin_dir: installed}", "{cargo: {}}"),
    )?;
    assert_refused_as_two_roots(&root)?;
    // Distinct documents in one directory cannot fall back to one another.
    for (input, selected) in [
        ("main.yaml", "main"),
        ("deployment.yaml", "deployment"),
        ("alternative.yaml", "alternative"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_reiny"))
            .current_dir(&root)
            .args(["plan", input, "--json"])
            .output()?;
        ensure!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let plan: serde_json::Value = serde_json::from_slice(&output.stdout)?;
        assert_eq!(plan["deployment"], selected);
        assert_eq!(plan["nodes"][0]["run"]["provider"], selected);
        assert_eq!(
            plan["root_manifest"].as_str(),
            root.join(format!("{selected}.yaml")).to_str()
        );
        assert_eq!(plan["module_sources"][selected].as_str(), root.to_str());
        assert_eq!(
            plan["nodes"][0]["run"]["config"].as_str(),
            root.join(format!("settings/{selected}.yaml")).to_str()
        );
        assert_eq!(
            plan["nodes"][0]["run"]["config_assets"][0],
            format!("{selected}.bin")
        );
        let checked = Command::new(env!("CARGO_BIN_EXE_reiny"))
            .current_dir(&root)
            .args(["check", input])
            .output()?;
        ensure!(
            checked.status.success(),
            "{}",
            String::from_utf8_lossy(&checked.stderr)
        );
    }

    fs::remove_file(root.join("main.yaml"))?;
    let destination = workspace.path().join("bundle");
    let bundled = Command::new(env!("CARGO_BIN_EXE_reiny"))
        .current_dir(&root)
        .args(["bundle", "deployment.yaml", "--out"])
        .arg(&destination)
        .output()?;
    ensure!(
        bundled.status.success(),
        "{}",
        String::from_utf8_lossy(&bundled.stderr)
    );
    fs::remove_dir_all(&root)?;
    let plan = DeploymentPlan::load(&destination, false)?;
    assert_eq!(plan.deployment, "deployment");
    let prepared = plan.prepare()?;
    let config = prepared.nodes[0].run.config.as_ref().context("config")?;
    assert_eq!(fs::read_to_string(config)?, "value: deployment");
    assert_eq!(
        fs::read_to_string(
            config
                .parent()
                .context("config parent")?
                .join("deployment.bin")
        )?,
        "deployment"
    );
    Ok(())
}

#[test]
fn explicit_runtime_check_never_substitutes_a_sibling_manifest_or_catalog() -> Result<()> {
    let root = tempfile::tempdir()?;
    fs::write(
        root.path().join("main.yaml"),
        "version: 5\nimpl: {bin: absent}\n",
    )?;
    // `plan` takes the file for a root, `check` for a module.
    for (text, planned, checked) in [
        (
            "version: 5\n",
            "a root needs `deployment:`",
            "missing field `impl`",
        ),
        (
            "version: 5\nschema: {project: {name: catalog}}\n",
            "a root needs `deployment:`",
            "unknown field `schema`",
        ),
    ] {
        fs::write(root.path().join("deployment.yaml"), text)?;
        for (command, why) in [("plan", planned), ("check", checked)] {
            let output = Command::new(env!("CARGO_BIN_EXE_reiny"))
                .current_dir(root.path())
                .args([command, "deployment.yaml"])
                .output()?;
            let said = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success());
            assert!(said.contains(why), "{command}: {said}");
        }
    }
    Ok(())
}
