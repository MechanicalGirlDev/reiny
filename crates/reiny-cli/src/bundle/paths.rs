use super::{Context, Path, PathBuf, Result};

pub(super) fn instance_path(namespace: &str, deployment: &str) -> Result<PathBuf> {
    if namespace == deployment {
        return Ok(PathBuf::new());
    }
    let suffix = namespace
        .strip_prefix(&format!("{deployment}/"))
        .context("instance namespace outside deployment")?;
    Ok(PathBuf::from("modules").join(suffix))
}

pub(super) fn relative_path(from: &Path, to: &Path) -> PathBuf {
    let common = from
        .components()
        .zip(to.components())
        .take_while(|(a, b)| a == b)
        .count();
    let mut result = PathBuf::new();
    for _ in from.components().skip(common) {
        result.push("..");
    }
    for component in to.components().skip(common) {
        result.push(component.as_os_str());
    }
    if result.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        result
    }
}
