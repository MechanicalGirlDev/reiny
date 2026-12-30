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

    /// Where the note is dated later than now, if [`Self::watch_since`] counted it so: it
    /// then counts for every later `apply` too, until a stop writes it anew.
    /// Shared with `reiny-cli`, not part of the API.
    #[doc(hidden)]
    #[must_use]
    pub fn dated_ahead(&self) -> Option<&Path> {
        self.ahead.then_some(self.path.as_path())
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A root with a note dated `at`.
    fn noted(at: SystemTime) -> Result<tempfile::TempDir> {
        let root = tempfile::tempdir()?;
        std::fs::create_dir(root.path().join(".reiny"))?;
        let file = std::fs::File::create(note(root.path()))?;
        std::io::Write::write_all(&mut &file, b"stop")?;
        file.set_modified(at)?;
        Ok(root)
    }

    #[test]
    fn a_note_counts_by_its_date() -> Result<()> {
        let now = SystemTime::now();
        let hour = Duration::from_secs(3600);
        for (written, since, arrived, ahead) in [
            (now - hour, now, false, false),
            (now - hour, now - hour, true, false),
            (now - hour, now - hour * 2, true, false),
            (now + hour, now, true, true),
        ] {
            let root = noted(written)?;
            let notice = StopNotice::watch_since(root.path(), since);
            assert_eq!(notice.arrived(), arrived, "{written:?} since {since:?}");
            assert_eq!(notice.dated_ahead().is_some(), ahead, "{written:?}");
            assert!(!StopNotice::watch(root.path()).arrived());
        }
        let root = tempfile::tempdir()?;
        assert!(!StopNotice::watch_since(root.path(), now).arrived());
        Ok(())
    }
}
