//! What the SDK does to files and logs on the way of releasing, stopping and ending a module. A
//! disk that hangs must not hold up the program's own cleanup, so both happen on threads of
//! their own, which are waited for only so long.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::shutdown::Shutdown;

/// How long the program is held up for a disk or a log.
pub(crate) const PATIENCE: Duration = Duration::from_millis(500);
/// How long a release is held up once shutdown is requested: the owner kills the process 2 s
/// after it asked, and the cleanup needs that time.
pub(super) const WHILE_STOPPING: Duration = Duration::from_millis(100);

type Job = Box<dyn FnOnce() + Send>;

/// One thread for the report of each module and its marks: what is done to them is done in the
/// order it was asked for, so a mark that hangs cannot appear after a later `ready` removed it.
static QUEUES: Mutex<BTreeMap<PathBuf, Sender<Job>>> = Mutex::new(BTreeMap::new());

/// Do `job` after those handed over earlier for `mark`; its result arrives once it is done.
pub(super) fn start<T: Send + 'static>(
    mark: &Path,
    job: impl FnOnce() -> T + Send + 'static,
) -> io::Result<Receiver<T>> {
    let (done, result) = mpsc::sync_channel(1);
    let mut queues = QUEUES.lock().unwrap_or_else(PoisonError::into_inner);
    let queue = match queues.entry(mark.to_owned()) {
        Entry::Occupied(running) => running.into_mut(),
        Entry::Vacant(vacant) => {
            let (queue, jobs) = mpsc::channel::<Job>();
            std::thread::Builder::new()
                .name("reiny-files".into())
                .spawn(move || jobs.into_iter().for_each(|job| job()))?;
            vacant.insert(queue)
        }
    };
    queue
        .send(Box::new(move || drop(done.send(job()))))
        .map_err(|_| io::Error::other("the file thread has ended"))?;
    Ok(result)
}

/// Create a mark, keeping what is in it, and add a byte: by the length the deployment owner
/// tells a later withdrawal from an earlier one.
pub(super) fn create(mark: &Path) -> io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    let mut file = options.create(true).append(true).open(mark)?;
    add_to(&mut file, |file| file.write_all(b"."));
    Ok(())
}

/// The mark stands once it is there, so a full disk fails nothing. It is emptied then, which
/// takes no space, so that it still differs from what it was.
fn add_to(file: &mut File, write: impl FnOnce(&mut File) -> io::Result<()>) {
    if write(file).is_err() {
        drop(file.set_len(0));
    }
}

/// Wait for `result` as long as it takes, but only [`PATIENCE`] once shutdown is requested.
pub(super) fn wait_unless_stopping<T>(
    result: &Receiver<T>,
    shutdown: &Shutdown,
) -> anyhow::Result<T> {
    let mut stopping = None;
    loop {
        match result.recv_timeout(Duration::from_millis(20)) {
            Ok(done) => return Ok(done),
            Err(RecvTimeoutError::Disconnected) => anyhow::bail!("the file thread has ended"),
            Err(RecvTimeoutError::Timeout) => {}
        }
        if shutdown.is_triggered() {
            let since = *stopping.get_or_insert_with(Instant::now);
            anyhow::ensure!(
                since.elapsed() < PATIENCE,
                "module is shutting down, and the disk does not answer"
            );
        }
    }
}

/// Log on a thread of its own, and wait for that only `patience` long: the log is a file as
/// well.
pub(crate) fn log_aside(patience: Duration, log: impl FnOnce() + Send + 'static) {
    let subscriber = tracing::dispatcher::get_default(Clone::clone);
    let (done, logged) = mpsc::channel::<()>();
    let line = move || {
        tracing::dispatcher::with_default(&subscriber, log);
        drop(done);
    };
    // Without a thread the line is lost, which is better than a program that stands.
    if std::thread::Builder::new().spawn(line).is_ok() {
        let _ = logged.recv_timeout(patience);
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn each_withdrawal_adds_a_byte_to_the_mark() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let mark = directory.path().join("mark");
        for length in 1..=3 {
            create(&mark)?;
            assert_eq!(std::fs::metadata(&mark)?.len(), length);
        }
        Ok(())
    }

    #[test]
    fn a_full_disk_leaves_a_mark_of_another_length() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let mark = directory.path().join("mark");
        create(&mark)?;
        let mut file = std::fs::OpenOptions::new().append(true).open(&mark)?;
        add_to(&mut file, |_| Err(io::ErrorKind::StorageFull.into()));
        assert_eq!(std::fs::metadata(&mark)?.len(), 0);
        // Every write to this one fails for lack of space.
        let full = directory.path().join("full");
        std::os::unix::fs::symlink("/dev/full", &full)?;
        if cfg!(target_os = "linux") {
            create(&full)?;
        }
        Ok(())
    }
}
