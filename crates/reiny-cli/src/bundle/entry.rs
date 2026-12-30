use super::{Component, Context, Path, Result, ensure, finalize_bundle};

/// Bundle a deployment and its launcher without flattening its invocation tree.
pub(crate) fn bundle_with_control(
    config: &Path,
    out: &Path,
    launcher: Option<&str>,
    include_system: bool,
    control: &crate::control::Control,
) -> Result<()> {
    let options = crate::preparecmd::BuildOptions::default();
    let plan = crate::preparecmd::load(config, &options, control)
        .with_context(|| format!("loading deployment {}", config.display()))?;
    ensure_exportable(&plan)?;
    let launcher_name = launcher.unwrap_or("reiny");
    ensure!(
        !launcher_name.is_empty()
            && launcher_name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-.".contains(&byte))
            && Path::new(launcher_name).components().count() == 1
            && matches!(
                Path::new(launcher_name).components().next(),
                Some(Component::Normal(_))
            )
            && ![
                "main.yaml",
                "deployment.yaml",
                "configs",
                "sources",
                "modules",
                "bin",
            ]
            .contains(&launcher_name),
        "launcher must be a plain executable name"
    );
    // Never merge with another bundle or replace an existing executable.
    ensure!(
        !out.exists() || (out.is_dir() && std::fs::read_dir(out)?.next().is_none()),
        "bundle output must be an empty directory: {}",
        out.display()
    );
    std::fs::create_dir_all(out)?;
    let out = out.canonicalize()?;
    ensure!(
        out != plan.workspace_path(""),
        "bundle output cannot be the deployment root"
    );
    let prepared = crate::preparecmd::materialize(
        &plan,
        &options,
        control,
        &crate::preparecmd::Protocol::new(None),
    )
    .context("preparing deployment artifacts")?;

    super::calls::write(&plan, &prepared, &out, include_system, control)?;
    control.check()?;
    finalize_bundle(&plan, &out, launcher_name, include_system)?;
    control.check()?;
    out!("bundled {} into {}", plan.deployment, out.display());
    Ok(())
}

fn ensure_exportable(plan: &reiny_launch::DeploymentPlan) -> Result<()> {
    ensure!(
        !plan.has_hosted_components(),
        "hosted component bundle export is not supported; use the verified prepared deployment"
    );
    Ok(())
}
