//! A withdrawal of readiness that could not be marked. The deployment owner cannot tell it from
//! a lost connection and would leave a module that goes on running, so the module does itself
//! what the owner does on seeing the mark: it asks itself to stop, and ends.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use super::files;
use crate::shutdown::Shutdown;

/// How long the owner gives a module that withdrew its readiness to end or be ready again.
const WITHDRAWN_GRACE: Duration = Duration::from_secs(2);
/// How long the owner takes at the most to stop a module that it finds marked: its grace, the
/// grace of the stop, and a second.
const OWNER_STOP: Duration = Duration::from_secs(5);
/// How long the last try to mark may hold up the end; a disk that is back needs far less.
const LAST_TRY: Duration = Duration::from_millis(100);

/// The result of marking, once the disk has answered.
pub(super) type Marking = Receiver<io::Result<()>>;

fn marked(marking: &Marking, within: Duration) -> bool {
    matches!(marking.recv_timeout(within), Ok(Ok(())))
}

fn mark_job(mark: &Path) -> Option<Marking> {
    let path = mark.to_owned();
    files::start(mark, move || files::create(&path)).ok()
}

/// The contexts of this process that are, or were, ready under one mark.
#[derive(Default)]
struct Readiness {
    /// How many are ready: the owner sees the module ready while one of them is.
    living: usize,
    /// How often a report has been handed over to be written: a module that is becoming, or
    /// has been, ready again is neither marked nor ended.
    published: u64,
    /// Whether one of them was ever ready.
    ever: bool,
}

static READINESS: Mutex<BTreeMap<PathBuf, Readiness>> = Mutex::new(BTreeMap::new());

fn readiness<T>(mark: &Path, of: impl FnOnce(&mut Readiness) -> T) -> T {
    let mut all = READINESS.lock().unwrap_or_else(PoisonError::into_inner);
    of(all.entry(mark.to_owned()).or_default())
}

/// A report is about to be written: called before it is queued, so that a mark queued later is
/// seen to be out of date and one queued earlier is removed by it.
pub(super) fn handed_over(mark: &Path) {
    readiness(mark, |readiness| readiness.published += 1);
}

pub(super) fn announced(mark: &Path) {
    readiness(mark, |readiness| {
        readiness.living += 1;
        readiness.ever = true;
    });
}

/// One context lets its readiness go. `Some` if none is left, to be handed to
/// [`end_unless_ready_again`].
pub(super) fn withdrawn(mark: &Path) -> Option<u64> {
    readiness(mark, |readiness| {
        readiness.living = readiness.living.saturating_sub(1);
        (readiness.living == 0).then_some(readiness.published)
    })
}

/// A `ready` under way is being withdrawn before it has announced anything.
pub(super) fn unannounced(mark: &Path) -> Option<u64> {
    readiness(mark, |readiness| {
        (readiness.living == 0).then_some(readiness.published)
    })
}

/// A `ready` has failed. `Some` if the module was ready before and nobody is now: the report
/// that it handed over has made nobody ready.
pub(super) fn abandoned(mark: &Path) -> Option<u64> {
    readiness(mark, |readiness| {
        (readiness.living == 0 && readiness.ever).then_some(readiness.published)
    })
}

/// End this process unless it has ended, or published readiness again since `last`, in the time
/// the owner would have given it. Cleanup runs, as `shutdown` is requested first. A mark that
/// can be written after all leaves the module to the owner, whose stop it then is.
pub(super) fn end_unless_ready_again(
    mark: &Path,
    shutdown: &Shutdown,
    last: u64,
    withdrawn: Instant,
    marking: Option<Marking>,
) {
    let (mark, shutdown) = (mark.to_owned(), shutdown.clone());
    let watching = std::thread::Builder::new()
        .name("reiny-unmarked".into())
        .spawn(move || {
            std::thread::sleep(WITHDRAWN_GRACE.saturating_sub(withdrawn.elapsed()));
            // Looked at again before every write of a mark and before the end.
            let again = {
                let mark = mark.clone();
                move || readiness(&mark, |readiness| readiness.published) != last
            };
            // A disk that was only slow has the mark by now.
            let late = |marking: &Option<Marking>| {
                marking
                    .as_ref()
                    .is_some_and(|marking| marked(marking, Duration::ZERO))
            };
            if again() || late(&marking) {
                return;
            }
            super::owned::stop_then_end(
                "reiny-unmarked-stop",
                move || shutdown.give_up(),
                || (),
                move || {
                    // Once more: the owner stops a module that it finds marked, and does not
                    // restart it. Ended here if it has not by then.
                    let marked_now = late(&marking) || {
                        // Queued under the lock: a report handed over later removes it.
                        let again = readiness(&mark, |readiness| {
                            (readiness.published == last).then(|| mark_job(&mark))
                        });
                        let Some(job) = again else { return };
                        job.is_some_and(|job| marked(&job, LAST_TRY))
                    };
                    if marked_now {
                        std::thread::sleep(OWNER_STOP);
                    }
                    if !again() {
                        end(&mark);
                    }
                },
            );
        });
    if let Err(error) = watching {
        tracing::error!(%error, "this module cannot end itself; stop it by hand");
    }
}

/// With the owned children. Unlike the owner's stop of the process group, this leaves their
/// children and ordinary subprocesses.
#[cfg(not(test))]
fn end(_mark: &Path) {
    super::owned::exit_now(1);
}

/// Tests share one process, which must go on.
#[cfg(test)]
pub(super) static ENDED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

#[cfg(test)]
fn end(mark: &Path) {
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    ended.push(mark.to_owned());
}
