//! What a file inside a fetched Git checkout may name. Version 5 rules: the loader of
//! versions 3 and 4 does not apply them, because it loads such references today.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, ensure};

/// `path` with symlinks and `..` resolved, or `None` if it then lies outside `root`.
pub(crate) fn inside(root: &Path, path: &Path) -> std::io::Result<Option<PathBuf>> {
    let root = std::fs::canonicalize(root)?;
    let path = std::fs::canonicalize(path)?;
    Ok(path.starts_with(&root).then_some(path))
}

/// The directory of a local `source` written in a file of `base`, which is inside `checkout`.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the version 5 loader is not there yet")
)]
pub(crate) fn local_source(
    namespace: &str,
    checkout: &Path,
    base: &Path,
    written: &Path,
) -> Result<PathBuf> {
    let leaves = || {
        anyhow!(
            "{namespace}: source '{}' leaves the Git checkout",
            written.display()
        )
    };
    let context = || format!("{namespace}: source '{}'", written.display());
    let directory = inside(checkout, &base.join(written))
        .with_context(context)?
        .ok_or_else(leaves)?;
    // The manifest that is read from there may itself be a link.
    let manifest = directory.join("main.yaml");
    if manifest.symlink_metadata().is_ok()
        && inside(checkout, &manifest).with_context(context)?.is_none()
    {
        return Err(leaves());
    }
    Ok(directory)
}

/// Refuse a Git `url` of a fetched manifest unless it is remote by its form. Hosts are not
/// looked at, so a loopback URL still reaches a repository of this machine.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the version 5 loader is not there yet")
)]
pub(crate) fn fetched_url(namespace: &str, url: &str) -> Result<()> {
    let remote = match url.split_once("://") {
        Some((scheme, _)) => matches!(scheme, "https" | "http" | "ssh" | "git"),
        // `user@host:path`. Without the user, or with `::`, Git may take it for a path or
        // for a remote helper.
        None => url.split_once(':').is_some_and(|(host, path)| {
            host.contains('@') && !host.contains(['/', '\\']) && !path.starts_with(':')
        }),
    };
    ensure!(
        remote,
        "{namespace}: a fetched manifest may not reference a local Git repository"
    );
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
