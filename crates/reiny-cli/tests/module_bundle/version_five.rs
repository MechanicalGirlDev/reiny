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

/// One module of this test binary, so that the bundle has a program that says what it is.
fn single(root: &Path, call: &str) -> Result<()> {
    write(
        &root.join("main.yaml"),
        &format!(
            "version: 5\ndeployment: robot\nengine: zenoh\nproviders: {{built: {{bin_dir: installed}}}}\n\
             modules:\n  arm: {{source: apps/arm{call}}}\n"
        ),
    )?;
    write(
        &root.join("apps/arm/main.yaml"),
        "version: 5\nimpl: {bin: worker}\n",
    )?;
    std::fs::create_dir_all(root.join("installed"))?;
    std::fs::copy(std::env::current_exe()?, root.join("installed/worker"))?;
    Ok(())
}

#[test]
fn a_bundled_program_runs_and_keeps_config_relative_assets_without_its_sources() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    single(
        &root,
        ", config: configs/arm.json, config_assets: [../assets/calibration.bin, main.yaml]",
    )?;
    write(
        &root.join("configs/arm.json"),
        r#"{"asset":"../assets/calibration.bin","ordinary":"not/a/path"}"#,
    )?;
    write(&root.join("configs/main.yaml"), "value: included-config")?;
    write(&root.join("assets/calibration.bin"), "calibration")?;
    write(
        &root.join("installed/fixture.dll"),
        "runtime library fixture",
    )?;
    let output = workspace.path().join("bundled");

    bundle::bundle(&root, &output, None, false)?;
    std::fs::remove_dir_all(&root)?;

    let prepared = DeploymentPlan::load(&output, false)?.prepare()?;
    let node = prepared.nodes.first().context("node")?;
    let config = node.run.config.as_ref().context("config")?;
    ensure!(config.canonicalize()?.starts_with(output.canonicalize()?));
    let value: serde_json::Value = serde_json::from_slice(&std::fs::read(config)?)?;
    let directory = config.parent().context("config parent")?;
    let asset = directory.join(value["asset"].as_str().context("asset reference")?);
    assert_eq!(std::fs::read_to_string(asset)?, "calibration");
    assert_eq!(value["ordinary"], "not/a/path");
    assert!(directory.join("main.yaml").is_file());
    let beside = node.executable.parent().context("executable parent")?;
    assert_eq!(
        std::fs::read_to_string(beside.join("fixture.dll"))?,
        "runtime library fixture"
    );
    let result = std::process::Command::new(&node.executable)
        .arg("--list")
        .current_dir(&node.module_dir)
        .output()?;
    assert!(result.status.success());
    assert!(String::from_utf8(result.stdout)?.contains(
        "a_bundled_program_runs_and_keeps_config_relative_assets_without_its_sources: test"
    ));
    Ok(())
}

#[test]
fn a_config_from_outside_the_deployment_is_frozen_into_the_bundle() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    single(&root, ", config: ../outside.json")?;
    let external = workspace.path().join("outside.json");
    write(&external, "{}")?;
    let output = workspace.path().join("bundled");

    bundle::bundle(&root, &output, None, false)?;
    std::fs::remove_dir_all(&root)?;
    std::fs::remove_file(external)?;

    let prepared = DeploymentPlan::load(&output, false)?.prepare()?;
    let config = prepared.nodes[0].run.config.as_ref().context("config")?;
    assert_eq!(std::fs::read_to_string(config)?, "{}");
    Ok(())
}

#[test]
fn an_existing_output_is_not_overwritten_by_a_bundle() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    single(&root, "")?;
    let output = workspace.path().join("bundled");
    write(&output.join("keep"), "unchanged")?;

    let error = bundle::bundle(&root, &output, None, false)
        .err()
        .context("bundled over it")?;

    assert!(
        format!("{error:#}").contains("must be an empty directory"),
        "{error:#}"
    );
    assert_eq!(std::fs::read_to_string(output.join("keep"))?, "unchanged");
    Ok(())
}

#[test]
fn a_bundle_inside_a_module_directory_does_not_hold_itself() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    single(&root, "")?;
    let output = root.join("apps/arm/distribution/bundle");

    bundle::bundle(&root, &output, None, false)?;

    assert!(!output.join("modules/arm/distribution/bundle").exists());
    assert_eq!(DeploymentPlan::load(&output, false)?.nodes.len(), 1);
    Ok(())
}

#[test]
fn a_bundle_of_version_5_writes_the_same_manifests_twice() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    fixture(&root)?;
    let first = workspace.path().join("first");
    let second = workspace.path().join("second");

    bundle::bundle(&root, &first, None, false)?;
    bundle::bundle(&root, &second, None, false)?;

    for manifest in [
        "deployment.yaml",
        "modules/solo/main.yaml",
        "modules/pair/main.yaml",
        "modules/pair/a/main.yaml",
        "modules/pair/b/main.yaml",
    ] {
        assert_eq!(
            std::fs::read(first.join(manifest)).context(manifest)?,
            std::fs::read(second.join(manifest)).context(manifest)?,
            "{manifest}"
        );
    }
    Ok(())
}

#[test]
fn leaves_of_one_binary_name_keep_their_own_builds() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    write(
        &root.join("main.yaml"),
        "version: 5\ndeployment: twins\nengine: zenoh\nproviders: {built: {cargo: {profile: dev}}}\n\
         modules:\n  first: {source: definitions/first}\n  second: {source: definitions/second}\n",
    )?;
    for name in ["first", "second"] {
        let directory = root.join("definitions").join(name);
        write(
            &directory.join("main.yaml"),
            "version: 5\nimpl: {bin: worker}\n",
        )?;
        write(
            &directory.join("Cargo.toml"),
            &format!(
                "[workspace]\n[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2024\"\n\
                 [[bin]]\nname = \"worker\"\npath = \"src/main.rs\"\n"
            ),
        )?;
        write(
            &directory.join("src/main.rs"),
            &format!("fn main() {{ println!(\"{name}\"); }}\n"),
        )?;
        let locked = std::process::Command::new(env!("CARGO"))
            .args(["generate-lockfile", "--offline"])
            .current_dir(&directory)
            .output()?;
        ensure!(locked.status.success(), "{name}: no lock file");
    }
    let output = workspace.path().join("bundled");

    bundle::bundle(&root, &output, None, false)?;
    std::fs::remove_dir_all(&root)?;

    for node in DeploymentPlan::load(&output, false)?.prepare()?.nodes {
        let expected = node.namespace.strip_prefix("twins/").context("namespace")?;
        let result = std::process::Command::new(&node.executable).output()?;
        assert!(result.status.success());
        assert_eq!(String::from_utf8(result.stdout)?.trim(), expected);
    }
    Ok(())
}

/// A module that lies where a fetched checkout lies goes into the bundle like any other,
/// without what its repository and Cargo keep beside it.
#[test]
fn a_module_in_the_cache_is_carried_without_repository_and_build_state() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    single(&root, "")?;
    let module = ".reiny/cache/git/checkouts/revision/module";
    let manifest = std::fs::read_to_string(root.join("main.yaml"))?.replace("apps/arm", module);
    write(&root.join("main.yaml"), &manifest)?;
    let module = root.join(module);
    write(
        &module.join("main.yaml"),
        "version: 5\nimpl: {bin: worker}\n",
    )?;
    write(&module.join("data"), "checkout asset")?;
    write(&module.join(".git/ignored"), "repository state")?;
    write(&module.join("target/.rustc_info.json"), "{}")?;
    let output = workspace.path().join("bundled");

    bundle::bundle(&root, &output, None, false)?;
    std::fs::remove_dir_all(&root)?;

    let carried = output.join("modules/arm");
    assert_eq!(
        std::fs::read_to_string(carried.join("data"))?,
        "checkout asset"
    );
    assert!(!carried.join(".git").exists());
    assert!(!carried.join("target").exists());
    DeploymentPlan::load(&output, false)?.prepare()?;
    Ok(())
}

#[test]
fn bundling_warns_if_an_earlier_bundle_is_copied_with_a_leaf() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    fixture(&root)?;
    std::fs::rename(root.join("main.yaml"), root.join("deployment.yaml"))?;
    let old = root.join("apps/solo/dist");
    bundle::bundle(&root, &old, None, false)?;
    let new = workspace.path().join("new");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_reiny"))
        .arg("bundle")
        .arg(&root)
        .arg("--out")
        .arg(&new)
        .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    let nested = new.join("modules/solo/dist");
    assert_eq!(
        std::fs::read(nested.join("deployment.yaml"))?,
        std::fs::read(old.join("deployment.yaml"))?
    );
    assert!(nested.join("reiny").is_file());
    assert!(
        stderr
            .lines()
            .any(|line| { line.contains("warning:") && line.contains(&*old.to_string_lossy()) }),
        "{stderr}"
    );
    Ok(())
}

#[test]
fn a_ros_leaf_keeps_its_topic_table_and_permissions_in_a_bundle_and_prepared_file() -> Result<()> {
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    write(
        &root.join("deployment.yaml"),
        "version: 5\ndeployment: d\nengine: zenoh\nproviders: {built: {bin_dir: installed}}\n\
         modules: {leaf: {source: leaf, undeclared_topics: open}}\n",
    )?;
    let worker = root.join("installed/worker");
    write(&worker, "#!/bin/sh\nexit 0\n")?;
    std::fs::set_permissions(&worker, std::fs::Permissions::from_mode(0o755))?;
    write(
        &root.join("leaf/main.yaml"),
        "version: 5\nimpl: {bin: worker}\nout: {value: p.Value}\nros: {/actual/topic: value}\n",
    )?;
    let output = workspace.path().join("bundled");
    bundle::bundle(&root, &output, None, false)?;
    std::fs::rename(&root, workspace.path().join("gone"))?;
    let prepared = DeploymentPlan::load(&output, false)?.prepare()?;
    let file = workspace.path().join("prepared.json");
    prepared.write_file(&file)?;
    let loaded = reiny_launch::PreparedDeployment::load_file(&file)?;
    let run = serde_json::to_value(&loaded.nodes[0].run)?;
    assert_eq!(
        run["ros"]["topics"],
        serde_json::json!({"/actual/topic": "value"})
    );
    assert_eq!(run["ros"]["undeclared_topics"], "open");
    Ok(())
}
