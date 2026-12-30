//! Which Cargo build makes the binaries of a version 5 module or host.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result};

use super::Inputs;
use crate::CancelToken;
use crate::artifacts::{BuildSpec, CargoBuild, Environment};
use crate::bins::{self, Located, Origin};

/// What is known of a module or host whose binaries are looked for.
pub(super) struct Member<'a> {
    /// The name of its provider.
    pub(super) provider: &'a str,
    /// Empty for a `cargo` provider.
    pub(super) bin_dir: &'a Path,
    /// The directory of its leaf, or of the root for a host.
    pub(super) from: &'a Path,
    pub(super) checkout: Option<&'a Path>,
    pub(super) bins: &'a BTreeSet<String>,
}

/// The build and the package of each binary; `None` for versions 3 and 4, and where there
/// is a `bin_dir`.
pub(super) fn build(
    inputs: &Inputs<'_>,
    member: &Member<'_>,
    environment: &Environment,
    cancel: &CancelToken,
) -> Result<Option<(BuildSpec, BTreeMap<String, String>)>> {
    if inputs.engine.is_none() {
        return Ok(None);
    }
    let origin = if member.bin_dir.as_os_str().is_empty() {
        Origin::Cargo
    } else {
        Origin::BinDir(member.bin_dir)
    };
    let names: Vec<_> = member.bins.iter().map(String::as_str).collect();
    let located = bins::locate(
        &origin,
        member.from,
        member.checkout,
        &names,
        environment,
        cancel,
    )?;
    let Located::Cargo(workspace) = located else {
        return Ok(None);
    };
    let profile = inputs
        .cargo_profiles
        .get(member.provider)
        .context("cargo provider has no profile")?;
    let directory = workspace
        .manifest
        .parent()
        .context("Cargo.toml has no directory")?;
    let spec = BuildSpec::Cargo(CargoBuild {
        cwd: Some(directory.to_path_buf()),
        manifest: workspace.manifest.clone(),
        package: None,
        profile: profile.clone(),
        target: None,
        features: Vec::new(),
        default_features: true,
        // The lock file is the user's: version 5 builds it as it is.
        locked: true,
        env: BTreeMap::new(),
    });
    Ok(Some((spec, workspace.packages)))
}
