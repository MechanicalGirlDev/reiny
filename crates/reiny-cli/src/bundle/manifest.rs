use super::{
    Context, DeploymentPlan, Path, PathBuf, Result, collect_libs, copy_config_tree,
    copy_executable, copy_file, ensure, is_runtime_library,
};

pub(super) fn bundle_config(config: &Path, cache: &Path, out: &Path) -> Result<PathBuf> {
    let relative = config
        .strip_prefix(cache)
        .context("prepared config is outside the immutable config cache")?;
    let bundle = relative
        .components()
        .next()
        .context("config bundle has no address")?;
    let source = cache.join(bundle.as_os_str());
    let destination = out.join("configs").join(bundle.as_os_str());
    copy_config_tree(&source, &destination)?;
    Ok(PathBuf::from("configs").join(relative))
}

pub(super) fn finalize_bundle(
    plan: &DeploymentPlan,
    out: &Path,
    launcher_name: &str,
    include_system: bool,
) -> Result<()> {
    let bundled = DeploymentPlan::load(out, false).context("checking the bundle")?;
    ensure!(
        plan.same_runtime_bindings(&bundled),
        "bundle changed module namespaces or runtime bindings"
    );
    if let Some(namespace) = bundled.missing_installed_binary() {
        anyhow::bail!("bundled executable missing for {namespace}");
    }
    bundled
        .prepare()
        .context("verifying bundled runtime files")?;
    // Loading a local deployment can create resolver state; it is not a bundle input.
    if out.join(".reiny").exists() {
        std::fs::remove_dir_all(out.join(".reiny"))?;
    }
    let exe = std::env::current_exe().context("resolving launcher executable")?;
    let destination = out.join(format!("{launcher_name}{}", std::env::consts::EXE_SUFFIX));
    copy_executable(&exe, &destination)?;
    let mut libs = Vec::new();
    collect_libs(&exe, None, include_system, &mut libs)?;
    for lib in libs {
        copy_file(
            &lib,
            &out.join(lib.file_name().context("launcher library has no name")?),
        )?;
    }
    if let Some(parent) = exe.parent() {
        for entry in std::fs::read_dir(parent)? {
            let entry = entry?;
            if entry.path().is_file() && is_runtime_library(&entry.path()) {
                copy_file(&entry.path(), &out.join(entry.file_name()))?;
            }
        }
    }
    Ok(())
}
