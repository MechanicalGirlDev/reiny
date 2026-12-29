//! A stop, noted where an `apply` that has not reached the owner sees it.

use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, sync_channel};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};

use super::nonce;

/// How long a stop that has been answered waits for its note to be written.
const WRITE_WAIT: Duration = Duration::from_secs(5);

/// Notices a stop asked for after [`Self::watch`].
pub struct StopNotice {
    path: PathBuf,
    seen: Option<Vec<u8>>,
    ahead: bool,
}

impl StopNotice {
    /// Watch the deployment at `root` from now on.
    #[must_use]
    pub fn watch(root: &Path) -> Self {
        let path = note(root);
        let seen = read(&path);
        Self {
            path,
            seen,
            ahead: false,
        }
    }

    /// As [`Self::watch`], for a root that was learnt only after `since`: a stop noted
    /// from then on has arrived already. Goes by the note's modification time.
    /// Shared with `reiny-cli`, not part of the API.
    #[doc(hidden)]
    #[must_use]
    pub fn watch_since(root: &Path, since: SystemTime) -> Self {
        let mut notice = Self::watch(root);
        let written = std::fs::metadata(&notice.path).and_then(|file| file.modified());
        if let Ok(written) = written
            && written >= since
        {
            notice.seen = None;
            notice.ahead = written > SystemTime::now();
        }
        notice
    }

    /// Whether the note that [`Self::watch_since`] counts is dated later than now was, as
    /// after a clock was set back: every watch counts it until it is written again.
    /// Shared with `reiny-cli`, not part of the API.
    #[doc(hidden)]
    #[must_use]
    pub fn dated_ahead(&self) -> bool {
        self.ahead
    }

    /// Whether a stop has been asked for since [`Self::watch`].
    #[must_use]
    pub fn arrived(&self) -> bool {
        read(&self.path).is_some_and(|now| self.seen.as_ref() != Some(&now))
    }
}

/// Reading anything but a file may block, and the owner reads this from its loop.
fn read(path: &Path) -> Option<Vec<u8>> {
    std::fs::metadata(path)
        .ok()
        .filter(std::fs::Metadata::is_file)?;
    std::fs::read(path).ok()
}

/// A note being written on a thread of its own: not even a file system that hangs may
/// hold back the stop it goes with.
pub(super) struct Note(Result<Receiver<Result<()>>>);

impl Note {
    /// Note a stop of the deployment at `root`. A root without a `.reiny` directory has
    /// neither an owner nor an `apply` to tell.
    pub(super) fn leave(root: &Path) -> Self {
        let root = root.to_owned();
        let (sender, receiver) = sync_channel(1);
        let spawned = std::thread::Builder::new()
            .name("reiny-stop-note".into())
            .spawn(move || {
                if sender.send(write(&root)).is_err() {
                    tracing::debug!("nobody waited for the stop note");
                }
            })
            .context("starting to write the stop note");
        Self(spawned.map(|_| receiver))
    }

    /// Let the note be written before the process may exit, for a bounded time.
    pub(super) fn wait(self) {
        let written = self.0.and_then(|receiver| {
            receiver
                .recv_timeout(WRITE_WAIT)
                .context("the stop note was not written in time")?
        });
        if let Err(error) = written {
            tracing::warn!("an apply in progress may not notice this stop: {error:#}");
        }
    }
}

/// Without `fsync`: only processes that run now look at it, and waiting for a disk would
/// delay them.
fn write(root: &Path) -> Result<()> {
    if root.join(".reiny").is_dir() {
        std::fs::write(note(root), nonce()?)?;
    }
    Ok(())
}

fn note(root: &Path) -> PathBuf {
    root.join(".reiny/stop-request")
}
