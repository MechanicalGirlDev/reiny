//! Parsed deployment contracts and executable relocation regressions.

#[cfg(unix)]
#[path = "module_bundle/version_five.rs"]
mod version_five;

#[cfg(all(windows, target_env = "msvc"))]
#[path = "module_bundle/native_runtime.rs"]
mod native_runtime;

mod bundle {
    pub(super) fn bundle(
        config: &std::path::Path,
        out: &std::path::Path,
        launcher: Option<&str>,
        include_system: bool,
    ) -> anyhow::Result<()> {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_reiny"));
        command.arg("bundle").arg(config).arg("--out").arg(out);
        if let Some(launcher) = launcher {
            command.arg("--launcher").arg(launcher);
        }
        if include_system {
            command.arg("--include-system");
        }
        let output = command.output()?;
        anyhow::ensure!(
            output.status.success(),
            "bundle failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }
}

use std::path::Path;

use anyhow::{Context, Result};

fn write(path: &Path, text: &str) -> Result<()> {
    std::fs::create_dir_all(path.parent().context("fixture path has no parent")?)?;
    std::fs::write(path, text)?;
    Ok(())
}

/// Windows finds the DLLs of a program beside it: the bundle has to carry them.
#[cfg(windows)]
#[test]
fn bundle_loads_native_runtime_libraries_when_original_binary_directory_is_removed() -> Result<()> {
    use std::path::PathBuf;
    use std::process::Command;

    use anyhow::ensure;
    use reiny_launch::DeploymentPlan;

    // Given a real executable dynamically linked to the compiler's native std DLL.
    let workspace = tempfile::tempdir()?;
    let root = workspace.path().join("original");
    let project = root.join("project");
    write(
        &project.join("Cargo.toml"),
        "[workspace]\n[package]\nname = \"worker\"\nversion = \"0.0.0\"\nedition = \"2024\"\n",
    )?;
    write(
        &project.join("src/main.rs"),
        "fn main() { println!(\"native runtime loaded\"); }\n",
    )?;
    let status = Command::new("cargo")
        .current_dir(&project)
        .args(["build", "--quiet"])
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("CARGO_TARGET_DIR")
        .env("RUSTFLAGS", "-C prefer-dynamic")
        .status()?;
    ensure!(
        status.success(),
        "building dynamically linked fixture failed"
    );
    let libraries = Command::new("rustc")
        .current_dir(&project)
        .args(["--print", "target-libdir"])
        .output()?;
    ensure!(
        libraries.status.success(),
        "resolving native standard library directory failed"
    );
    let lib_dir = PathBuf::from(String::from_utf8(libraries.stdout)?.trim());
    let installed = root.join("installed");
    std::fs::create_dir_all(&installed)?;
    std::fs::copy(
        project.join("target/debug/worker.exe"),
        installed.join("worker.exe"),
    )?;
    let mut runtime_names = Vec::new();
    for entry in std::fs::read_dir(lib_dir)? {
        let entry = entry?;
        if entry
            .path()
            .extension()
            .is_some_and(|extension| extension == "dll")
        {
            std::fs::copy(entry.path(), installed.join(entry.file_name()))?;
            runtime_names.push(entry.file_name());
        }
    }
    ensure!(
        !runtime_names.is_empty(),
        "compiler shipped no native runtime DLL"
    );
    write(
        &root.join("main.yaml"),
        "version: 5\ndeployment: native\nengine: zenoh\nproviders: {process: {bin_dir: installed}}\n\
         modules: {app: {source: app}}\n",
    )?;
    write(
        &root.join("app/main.yaml"),
        "version: 5\nimpl: {bin: worker}\n",
    )?;
    let output = workspace.path().join("bundle");

    // When the executable and DLLs are bundled and their original directory disappears.
    bundle::bundle(&root, &output, None, false)?;
    std::fs::remove_dir_all(root)?;

    // Then Windows loads the DLL beside the immutable staged executable, without PATH.
    let prepared = DeploymentPlan::load(&output, false)?.prepare()?;
    let node = prepared
        .nodes
        .first()
        .context("native executable missing")?;
    for name in runtime_names {
        assert!(
            node.executable
                .parent()
                .context("executable parent")?
                .join(name)
                .is_file()
        );
    }
    let result = Command::new(&node.executable).env("PATH", "").output()?;
    assert!(result.status.success());
    assert_eq!(
        String::from_utf8(result.stdout)?.trim(),
        "native runtime loaded"
    );
    Ok(())
}
