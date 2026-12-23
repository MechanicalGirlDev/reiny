//! A stop, noted where an `apply` that has not reached the owner sees it.

use std::path::{Path, PathBuf};

use anyhow::Result;

use super::{atomic_json, nonce};

/// Notices a stop asked for after [`Self::watch`].
pub struct StopRequests {
    path: PathBuf,
    seen: Option<Vec<u8>>,
}

impl StopRequests {
    /// Watch the deployment at `root` from now on.
    #[must_use]
    pub fn watch(root: &Path) -> Self {
        let path = note(root);
        let seen = std::fs::read(&path).ok();
        Self { path, seen }
    }

    /// Whether a stop has been asked for since [`Self::watch`].
    #[must_use]
    pub fn arrived(&self) -> bool {
        std::fs::read(&self.path).is_ok_and(|now| self.seen.as_ref() != Some(&now))
    }

    /// Note a stop of the deployment at `root`. A root without a `.reiny` directory has
    /// neither an owner nor an `apply` to tell.
    pub fn record(root: &Path) -> Result<()> {
        if !root.join(".reiny").is_dir() {
            return Ok(());
        }
        atomic_json(&note(root), &nonce()?)
    }
}

fn note(root: &Path) -> PathBuf {
    root.join(".reiny/stop-request")
}
