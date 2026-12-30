//! Where the binaries of a version 5 leaf come from: a `bin_dir`, or the Cargo workspace
//! around the leaf.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::Deserialize;

use crate::artifacts::{self, Environment};
use crate::checkout::inside;
use crate::progress::CancelToken;
use crate::runner::{self, Stream};

/// What the provider of a leaf says about its binaries.
pub(crate) enum Origin<'a> {
    /// Built by somebody else: Cargo is never asked.
    BinDir(&'a Path),
    /// Built from the workspace around the leaf.
    Cargo,
}

/// Where [`locate`] found them.
pub(crate) enum Located {
    Prebuilt(
        #[cfg_attr(
            not(test),
            expect(dead_code, reason = "preparation takes the directory as declared")
        )]
        PathBuf,
    ),
    Cargo(Workspace),
}

/// One Cargo workspace holding every binary asked for.
pub(crate) struct Workspace {
    /// Its root `Cargo.toml`.
    pub(crate) manifest: PathBuf,
    /// The package of each binary.
    pub(crate) packages: BTreeMap<String, String>,
}

/// Find `bins`, a leaf's binary and its companions, from the directory `from` of the leaf
/// (of the root, for a component host). `checkout` is the Git checkout `from` is in.
pub(crate) fn locate(
    origin: &Origin<'_>,
    from: &Path,
    checkout: Option<&Path>,
    bins: &[&str],
    environment: &Environment,
    cancel: &CancelToken,
) -> Result<Located> {
    match origin {
        Origin::BinDir(directory) => Ok(Located::Prebuilt(directory.to_path_buf())),
        Origin::Cargo => workspace(from, checkout, bins, environment, cancel).map(Located::Cargo),
    }
}

#[derive(Deserialize)]
struct Metadata {
    /// With `--no-deps`, the members of the workspace.
    packages: Vec<Package>,
    workspace_root: PathBuf,
}

#[derive(Deserialize)]
struct Package {
    name: String,
    manifest_path: PathBuf,
    targets: Vec<Target>,
}

#[derive(Deserialize)]
struct Target {
    name: String,
    kind: Vec<String>,
    #[serde(default, rename = "required-features")]
    required_features: Vec<String>,
}

fn workspace(
    from: &Path,
    checkout: Option<&Path>,
    bins: &[&str],
    environment: &Environment,
    cancel: &CancelToken,
) -> Result<Workspace> {
    let checkout = checkout
        .map(std::fs::canonicalize)
        .transpose()
        .context("canonicalize the Git checkout")?;
    let checkout = checkout.as_deref();
    let manifest = nearest_manifest(from, checkout)?;
    let metadata = metadata(&manifest, checkout.is_some(), environment, cancel)?;
    let root = within(checkout, &metadata.workspace_root)?;
    let mut packages = BTreeMap::new();
    for bin in bins.iter().copied().collect::<BTreeSet<_>>() {
        validate_executable_name(bin)?;
        let found: Vec<_> = metadata
            .packages
            .iter()
            .flat_map(|package| package.targets.iter().map(move |target| (package, target)))
            .filter(|(_, target)| target.name == bin && target.kind.iter().any(|k| k == "bin"))
            .collect();
        let [(package, target)] = found[..] else {
            if found.is_empty() {
                bail!("no bin target `{bin}` in the workspace {}", root.display());
            }
            let candidates: Vec<_> = found
                .iter()
                .map(|(package, _)| {
                    format!("`{}` ({})", package.name, package.manifest_path.display())
                })
                .collect();
            bail!(
                "bin target `{bin}` is in more than one package: {}",
                candidates.join(", ")
            );
        };
        ensure!(
            target.required_features.is_empty(),
            "bin target `{bin}` has required-features, which a `cargo` provider does not enable"
        );
        // A workspace may list members that lie elsewhere.
        within(checkout, &package.manifest_path)?;
        packages.insert(bin.to_owned(), package.name.clone());
    }
    Ok(Workspace {
        manifest: root.join("Cargo.toml"),
        packages,
    })
}

/// `path` resolved, refused if `checkout` is set and it lies outside.
fn within(checkout: Option<&Path>, path: &Path) -> Result<PathBuf> {
    let context = || format!("resolving {}", path.display());
    let Some(root) = checkout else {
        return path.canonicalize().with_context(context);
    };
    inside(root, path).with_context(context)?.ok_or_else(|| {
        anyhow!(
            "{} is outside the Git checkout {}",
            path.display(),
            root.display()
        )
    })
}

/// The first `Cargo.toml` upward from `from`, not above the root of `checkout`.
fn nearest_manifest(from: &Path, checkout: Option<&Path>) -> Result<PathBuf> {
    let from = from
        .canonicalize()
        .with_context(|| format!("resolving {}", from.display()))?;
    if let Some(root) = checkout {
        ensure!(
            from.starts_with(root),
            "{} leaves the Git checkout {}",
            from.display(),
            root.display()
        );
    }
    let manifest = from
        .ancestors()
        .take_while(|dir| checkout.is_none_or(|root| dir.starts_with(root)))
        .map(|dir| dir.join("Cargo.toml"))
        .find(|manifest| manifest.is_file());
    let Some(manifest) = manifest else {
        let bound = checkout.map_or_else(String::new, |root| {
            format!(" inside the Git checkout {}", root.display())
        });
        bail!("no Cargo.toml at or above {}{bound}", from.display());
    };
    within(checkout, &manifest)?;
    Ok(manifest)
}

fn metadata(
    manifest: &Path,
    fetched: bool,
    environment: &Environment,
    cancel: &CancelToken,
) -> Result<Metadata> {
    let directory = manifest.parent().context("Cargo.toml has no directory")?;
    let mut command = Command::new(artifacts::cargo_program(environment));
    command
        .current_dir(artifacts::cargo_path(directory))
        .env_clear()
        .envs(environment)
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .arg("--manifest-path")
        .arg(artifacts::cargo_path(manifest).as_os_str());
    let (mut json, mut said) = (String::new(), String::new());
    let status = runner::run(command, cancel, |stream, line| {
        let into = if stream == Stream::Stdout {
            &mut json
        } else {
            &mut said
        };
        into.push_str(line);
        into.push('\n');
        Ok(())
    })?;
    if !status.success() {
        let hint = artifacts::nested_workspace_hint(fetched, &said);
        bail!(
            "cargo metadata for {} failed ({status}):\n{}{hint}",
            manifest.display(),
            said.trim_end()
        );
    }
    serde_json::from_str(&json).context("reading the output of cargo metadata")
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;

pub(crate) fn validate_executable_name(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name != "."
            && name != ".."
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-.".contains(&byte)),
        "invalid executable name {name}"
    );
    ensure!(
        std::env::consts::EXE_SUFFIX.is_empty()
            || !name.to_lowercase().ends_with(std::env::consts::EXE_SUFFIX),
        "logical executable name must not include the platform suffix: {name}"
    );
    Ok(())
}
