use super::{BuildOptions, Context, Control, DeploymentPlan, Path, Result};

pub(crate) fn load(
    path: &Path,
    options: &BuildOptions,
    control: &Control,
) -> Result<DeploymentPlan> {
    let mut plan = control.resolve_deployment(path)?;
    plan.ensure_preparable()?;
    let bin_dir = options
        .bin_dir
        .as_ref()
        .map(std::fs::canonicalize)
        .transpose()
        .context("resolving binary directory")?;
    plan.apply_build_overrides(bin_dir.as_deref(), options.release);
    Ok(plan)
}
