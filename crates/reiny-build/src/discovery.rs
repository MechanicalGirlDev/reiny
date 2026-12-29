//! Build-time discovery deliberately ignores runtime providers and composition.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use super::Manifest;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogManifest {
    version: u32,
    schema: Manifest,
}

/// `serde_yaml::from_str` that rejects a key written twice. A typed map would keep
/// the last one; reading a `Value` first does not.
pub(super) fn parse_yaml<T: serde::de::DeserializeOwned>(text: &str) -> serde_yaml::Result<T> {
    serde_yaml::from_str::<serde_yaml::Value>(text)?;
    serde_yaml::from_str(text)
}

/// `reiny_core::SOURCE_ROOT_ENV`, written out because the catalog search also builds without
/// the feature that brings `reiny-core`; a test keeps the two equal.
pub(super) const SOURCE_ROOT_ENV: &str = "REINY_SOURCE_ROOT";

/// The checkout this build is bounded by, if any.
pub(super) fn source_root() -> Option<PathBuf> {
    // Only a build script has `OUT_DIR`; see `rerun_if_changed`.
    if std::env::var_os("OUT_DIR").is_some() {
        println!("cargo:rerun-if-env-changed={SOURCE_ROOT_ENV}");
    }
    let root = std::env::var_os(SOURCE_ROOT_ENV).filter(|root| !root.is_empty());
    root.map(PathBuf::from)
}

/// Whether `path`, with symlinks and `..` resolved, lies in `root`.
fn contains(root: &Path, path: &Path) -> Result<bool> {
    // A relative start ends its ancestors with the empty path, which names no directory.
    let path = if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    };
    let resolve = |path: &Path| {
        std::fs::canonicalize(path)
            .with_context(|| format!("{SOURCE_ROOT_ENV}: resolving {}", path.display()))
    };
    Ok(resolve(path)?.starts_with(resolve(root)?))
}

/// Refuse `path`, named in a file of `from`, if `from` is in the checkout and `path` is not.
/// A package outside it, such as a registry dependency, is not bounded.
pub(super) fn keep_in_checkout(checkout: Option<&Path>, from: &Path, path: &Path) -> Result<()> {
    if let Some(root) = checkout
        && contains(root, from)?
    {
        anyhow::ensure!(
            contains(root, path)?,
            "{} leaves the Git checkout {}",
            path.display(),
            root.display()
        );
    }
    Ok(())
}

/// Find the nearest ancestor schema.yaml, without reading runtime manifests.
pub(super) fn find_manifest(start: &Path) -> Result<(PathBuf, Manifest)> {
    find_manifest_within(start, source_root().as_deref())
}

/// [`find_manifest`] for a build from the Git checkout at `checkout`, if any. The search of
/// a package inside it ends at its root; a package elsewhere, such as a registry
/// dependency, searches as before.
pub(super) fn find_manifest_within(
    start: &Path,
    checkout: Option<&Path>,
) -> Result<(PathBuf, Manifest)> {
    let checkout = match checkout {
        Some(root) if contains(root, start)? => Some(root),
        _ => None,
    };
    for dir in start.ancestors() {
        if let Some(root) = checkout
            && !contains(root, dir)?
        {
            break;
        }
        let candidate = dir.join("schema.yaml");
        if candidate.is_file() {
            keep_in_checkout(checkout, dir, &candidate)?;
            super::rerun_if_changed(&candidate);
            return Ok((candidate.clone(), parse_manifest(&candidate)?));
        }
    }
    bail!(
        "schema.yaml not found in {} or any parent directory{}",
        start.display(),
        checkout.map_or_else(String::new, |root| format!(
            " inside the Git checkout {}",
            root.display()
        ))
    )
}

/// A dependency must provide its own public catalog, not inherit another one.
pub(super) fn parse_manifest(path: &Path) -> Result<Manifest> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let manifest: CatalogManifest =
        super::parse_yaml(&text).with_context(|| format!("parsing {}", path.display()))?;
    if manifest.version != super::TYPE_CATALOG_VERSION {
        bail!(
            "{}: unsupported schema.yaml version {} (expected {})",
            path.display(),
            manifest.version,
            super::TYPE_CATALOG_VERSION
        );
    }
    Ok(manifest.schema)
}
