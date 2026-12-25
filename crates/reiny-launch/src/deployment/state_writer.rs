//! What a running owner saves, written on a thread of its own: a disk that does not answer
//! must hold back neither a stop nor the owner's loop.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{Receiver, sync_channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use super::{BTreeMap, Context, Duration, FileLock, Instant, Path, PathBuf, Result};

/// How long the loop gives a disk that keeps up, before it goes on without it.
const PATIENCE: Duration = Duration::from_millis(100);
/// How long the owner waits for a disk where it cannot go on without it.
pub(super) const SAVE_LIMIT: Duration = Duration::from_secs(10);

type Job = Box<dyn FnOnce(&Path) -> Result<()> + Send>;

#[derive(Default)]
struct Queue {
    /// By file: only the newest content that waits is of any use.
    next: BTreeMap<PathBuf, Job>,
    handed: u64,
    written: u64,
    /// `written` as of the last writes that all succeeded.
    succeeded: u64,
    /// While something is unwritten: since when the disk has finished nothing.
    stalled_since: Option<Instant>,
    /// Why a write failed, until someone asks.
    error: Option<anyhow::Error>,
    closed: bool,
    /// The deployment's locks, handed over by an owner that ended before all was written.
    /// The thread ends after the last write, and they go with the queue.
    locks: Vec<FileLock>,
}

#[derive(Default)]
struct Shared {
    queue: Mutex<Queue>,
    changed: Condvar,
}

impl Shared {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn work(&self) {
        let mut queue = self.queue();
        loop {
            if queue.next.is_empty() {
                if queue.closed {
                    return;
                }
                queue = self
                    .changed
                    .wait(queue)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            }
            let jobs = std::mem::take(&mut queue.next);
            let handed = queue.handed;
            drop(queue);
            let mut failed = None;
            for (path, write) in jobs {
                // The thread goes on: a dead one would look like a disk that never answers.
                let written =
                    catch_unwind(AssertUnwindSafe(|| write(&path))).unwrap_or_else(|_| {
                        Err(anyhow::anyhow!("writing {} panicked", path.display()))
                    });
                if let Err(error) = written {
                    failed = Some(error);
                }
            }
            queue = self.queue();
            queue.written = handed;
            queue.stalled_since = (handed < queue.handed).then(Instant::now);
            match failed {
                Some(error) => queue.error = Some(error),
                None => queue.succeeded = handed,
            }
            self.changed.notify_all();
        }
    }
}

/// The thread is not joined: it may never come back from the disk.
pub(super) struct StateWriter(Arc<Shared>);

impl Drop for StateWriter {
    fn drop(&mut self) {
        self.0.queue().closed = true;
        self.0.changed.notify_all();
    }
}

impl StateWriter {
    pub(super) fn new() -> Result<Self> {
        let shared = Arc::new(Shared::default());
        let working = Arc::clone(&shared);
        std::thread::Builder::new()
            .name("reiny-state".into())
            .spawn(move || working.work())
            .context("starting the state writer")?;
        Ok(Self(shared))
    }

    /// Have `write` save the file at `path`, in place of what still waits to be saved there.
    pub(super) fn write(
        &self,
        path: PathBuf,
        write: impl FnOnce(&Path) -> Result<()> + Send + 'static,
    ) {
        let mut queue = self.0.queue();
        queue.next.insert(path, Box::new(write));
        queue.handed += 1;
        queue.stalled_since.get_or_insert_with(Instant::now);
        self.0.changed.notify_all();
    }

    /// Run `job` on the writer's thread, which a disk that hangs may hold for good, and hand
    /// back what it gives. What nobody waits for any more is dropped there.
    pub(super) fn ask<T: Send + 'static>(
        &self,
        path: PathBuf,
        job: impl FnOnce(&Path) -> T + Send + 'static,
    ) -> Receiver<T> {
        let (sender, answer) = sync_channel(1);
        self.write(path, move |path| {
            drop(sender.send(job(path)));
            Ok(())
        });
        answer
    }

    /// Whether something handed over is still unwritten.
    pub(super) fn behind(&self) -> bool {
        let queue = self.0.queue();
        queue.written < queue.handed
    }

    /// Whether everything handed over is in its file: nothing waits and nothing failed. A
    /// failure still counts after [`Self::failure`] has told it.
    pub(super) fn saved(&self) -> bool {
        let queue = self.0.queue();
        queue.succeeded >= queue.handed && queue.error.is_none()
    }

    /// Whether the disk has finished nothing for so long that it is not waited for.
    pub(super) fn stalled(&self) -> bool {
        let queue = self.0.queue();
        queue
            .stalled_since
            .is_some_and(|since| since.elapsed() >= SAVE_LIMIT)
    }

    /// Wait until everything handed over is written, but no longer than `limit`.
    pub(super) fn wait(&self, limit: Duration) -> bool {
        let queue = self.0.queue();
        let (queue, _) = self
            .0
            .changed
            .wait_timeout_while(queue, limit, |queue| queue.written < queue.handed)
            .unwrap_or_else(PoisonError::into_inner);
        queue.written >= queue.handed
    }

    /// Give a disk that keeps up the time to write what it was just handed.
    pub(super) fn wait_briefly(&self) {
        self.wait(PATIENCE);
    }

    /// Wait for everything handed over, unless the disk has already been waited for in vain.
    pub(super) fn flush(&self) -> bool {
        self.wait(if self.stalled() {
            Duration::ZERO
        } else {
            SAVE_LIMIT
        })
    }

    /// Let go of the deployment's `locks` once nothing is left to write. A write the disk
    /// still holds would land on the files of a new owner, so none may start until then.
    pub(super) fn release(&self, locks: Vec<FileLock>) {
        let mut queue = self.0.queue();
        if queue.written < queue.handed {
            queue.locks = locks;
        }
    }

    /// The failed write that [`Self::failure`] has yet to tell, which stays for it.
    pub(super) fn failing(&self) -> Option<String> {
        self.0
            .queue()
            .error
            .as_ref()
            .map(|error| format!("{error:#}"))
    }

    /// The error of a write that failed, told once.
    pub(super) fn failure(&self) -> Result<()> {
        match self.0.queue().error.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::{channel, sync_channel};

    use anyhow::{bail, ensure};

    use super::*;

    const SOON: Duration = Duration::from_secs(5);

    #[test]
    fn only_the_newest_content_that_waits_is_written() -> Result<()> {
        let writer = StateWriter::new()?;
        let (release, blocked) = sync_channel::<()>(1);
        let (started, taken) = sync_channel(1);
        writer.write("other".into(), move |_| {
            started.send(())?;
            Ok(blocked.recv()?)
        });
        // What is handed over from here on waits.
        taken.recv_timeout(SOON)?;
        let (sender, written) = channel();
        for content in [1, 2] {
            let sender = sender.clone();
            writer.write("state".into(), move |_| Ok(sender.send(content)?));
        }

        release.send(())?;

        ensure!(writer.wait(SOON), "not written");
        assert_eq!(written.try_iter().collect::<Vec<_>>(), [2]);
        Ok(())
    }

    #[test]
    fn a_write_that_panics_is_a_failure_and_the_next_one_is_written() -> Result<()> {
        let writer = StateWriter::new()?;
        writer.write("record".into(), |_| {
            std::panic::resume_unwind(Box::new("a bug in the write"))
        });
        ensure!(writer.wait(SOON), "not tried");
        writer.write("state".into(), |_| Ok(()));
        ensure!(writer.wait(SOON), "not written");

        assert!(writer.failure().is_err());
        Ok(())
    }

    #[test]
    fn a_failure_is_kept_until_someone_asks() -> Result<()> {
        let writer = StateWriter::new()?;
        writer.write("record".into(), |_| bail!("full"));
        ensure!(writer.wait(SOON), "not tried");
        writer.write("state".into(), |_| Ok(()));
        ensure!(writer.wait(SOON), "not written");

        assert!(writer.failure().is_err());
        assert!(writer.failure().is_ok());
        Ok(())
    }
}
