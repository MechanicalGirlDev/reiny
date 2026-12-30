use std::collections::BTreeSet;

use anyhow::{Result, bail, ensure};
use reiny_core::bindings::{ENGINE_BINDINGS_VERSION, MODULE_BINDINGS_VERSION};

use super::PreparedModule;

pub(crate) fn validate_legacy(
    deployment: &str,
    domain: &str,
    nodes: &[PreparedModule],
    engine: Option<&str>,
) -> Result<()> {
    // A plan that names its engine is one that an older program has to refuse.
    let version = engine.map_or(MODULE_BINDINGS_VERSION, |_| ENGINE_BINDINGS_VERSION);
    ensure!(
        !deployment.is_empty() && !domain.is_empty(),
        "empty deployment identity"
    );
    let mut names = BTreeSet::new();
    for node in nodes {
        node.run.validate(&node.namespace)?;
        ensure!(
            names.insert(&node.namespace),
            "duplicate module namespace {}",
            node.namespace
        );
        ensure!(
            node.namespace.starts_with(&format!("{deployment}/")) || node.namespace == deployment,
            "module namespace is outside deployment"
        );
        ensure!(
            node.bindings.version == version
                && node.bindings.namespace == node.namespace
                && node.bindings.endpoint_namespace == node.namespace,
            "invalid module bindings identity"
        );
        ensure!(!node.fingerprint.is_empty(), "missing prepared fingerprint");
        ensure!(
            node.executable.is_absolute() && node.executable.is_file(),
            "prepared executable is missing: {}",
            node.executable.display()
        );
        ensure!(
            node.bundle_dir.is_absolute()
                && node.bundle_dir.is_dir()
                && node.executable.parent() == Some(node.bundle_dir.as_path())
                && std::fs::canonicalize(&node.executable)?.parent()
                    == Some(std::fs::canonicalize(&node.bundle_dir)?.as_path()),
            "prepared executable is outside its exact bundle directory"
        );
        match (&node.run.config, &node.config_dir) {
            (Some(config), Some(directory)) => {
                ensure!(
                    directory.is_absolute()
                        && directory.is_dir()
                        && config.is_absolute()
                        && config.is_file()
                        && config.parent() == Some(directory.as_path()),
                    "prepared config is outside its exact config directory"
                );
            }
            (None, None) => {}
            (Some(_), None) | (None, Some(_)) => {
                bail!("prepared config directory does not match application config")
            }
        }
        ensure!(
            node.module_dir.is_absolute() && node.module_dir.is_dir(),
            "invalid module directory"
        );
    }
    Ok(())
}
