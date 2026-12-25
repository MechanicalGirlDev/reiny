//! A withdrawal of readiness, and the mark that tells the deployment owner of it. Without the
//! mark the owner cannot tell it from a lost connection and would leave a module that goes on
//! running, so the module does itself what the owner does on seeing the mark: it asks itself
//! to stop, and ends. What is to be done, and when, is decided in [`super::decision`]; here it
//! is done.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use super::decision::{Event, State, Step};
use super::files;
use crate::shutdown::Shutdown;

/// How often time is looked at while a withdrawal is open.
const TICK: Duration = Duration::from_millis(20);

/// The result of marking, once the disk has answered.
pub(super) type Marking = Receiver<io::Result<()>>;

#[derive(Default)]
struct Entry {
    state: State,
    /// Of the contexts that have withdrawn since one was last ready.
    withdrawn: Vec<Shutdown>,
    watched: bool,
}

static ENTRIES: Mutex<BTreeMap<PathBuf, Entry>> = Mutex::new(BTreeMap::new());
static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);

fn entry<T>(mark: &Path, of: impl FnOnce(&mut Entry) -> T) -> T {
    let mut entries = ENTRIES.lock().unwrap_or_else(PoisonError::into_inner);
    of(entries.entry(mark.to_owned()).or_default())
}

/// Do what `step` says. `true` if the process is to end, which the caller does without a lock.
fn perform(mark: &Path, entry: &mut Entry, step: Step, marking: &mut Option<Marking>) -> bool {
    match step {
        Step::Write => {
            let (answer, answered) = mpsc::sync_channel(1);
            let path = mark.to_owned();
            let queued = files::start(mark, move || {
                let written = files::create(&path);
                let event = if written.is_ok() {
                    Event::Written
                } else {
                    Event::NotWritten
                };
                tell(&path, event);
                drop(answer.send(written));
            });
            match queued {
                Ok(_) => *marking = Some(answered),
                // Without the file thread no answer comes.
                Err(_) => {
                    entry.state.step(Event::NotWritten, STARTED.elapsed());
                }
            }
        }
        Step::Remove => {
            let path = mark.to_owned();
            // Not waited for: it runs after whatever was asked of the disk before it. An owner
            // reads a mark only while the module's token is gone.
            drop(files::start(mark, move || {
                if std::fs::remove_file(&path).is_ok() {
                    tell(&path, Event::Removed);
                }
            }));
        }
        Step::Ask => ask(&entry.withdrawn),
        Step::End => return true,
        Step::Nothing => {}
    }
    false
}

/// Take in `event` and do what follows from it, then watch the time if that alone can change
/// something.
pub(super) fn tell_as(mark: &Path, event: Event, asked_by: Option<&Shutdown>) -> Option<Marking> {
    let mut marking = None;
    let end = entry(mark, |entry| {
        let now = STARTED.elapsed();
        let mut step = entry.state.step(event, now);
        if event == Event::Announced {
            entry.withdrawn.clear();
        }
        if let Some(shutdown) = asked_by
            && entry.state.is_withdrawn()
        {
            entry.withdrawn.push(shutdown.clone());
        }
        let mut end = false;
        while step != Step::Nothing {
            end |= perform(mark, entry, step, &mut marking);
            step = entry.state.step(Event::Tick, now);
        }
        if !entry.watched && !entry.state.idle() {
            entry.watched = watch(mark);
        }
        end
    });
    // Outside the lock, as ending waits for a child that is being started and every other
    // withdrawal takes the lock. Not if a context has become ready meanwhile.
    #[cfg(test)]
    if end {
        ready_before_the_end(mark);
    }
    if end && entry(mark, |entry| entry.state.still_ends()) {
        self::end(mark);
    }
    marking
}

pub(super) fn tell(mark: &Path, event: Event) {
    drop(tell_as(mark, event, None));
}

fn watch(mark: &Path) -> bool {
    let mark = mark.to_owned();
    let watching = std::thread::Builder::new()
        .name("reiny-unmarked".into())
        .spawn(move || {
            loop {
                std::thread::sleep(TICK);
                tell(&mark, Event::Tick);
                let done = entry(&mark, |entry| {
                    entry.watched = !entry.state.idle();
                    !entry.watched
                });
                if done {
                    return;
                }
            }
        });
    if let Err(error) = &watching {
        let error = error.to_string();
        files::log_aside(Duration::ZERO, move || {
            tracing::error!(error, "this module cannot end itself; stop it by hand");
        });
    }
    watching.is_ok()
}

/// The stop that the owner would ask for. On threads of their own: the wakers of the
/// shutdown's waiters run in the call and may never return.
fn ask(withdrawn: &[Shutdown]) {
    for shutdown in withdrawn {
        let stop = shutdown.clone();
        let asking = std::thread::Builder::new()
            .name("reiny-unmarked-stop".into())
            .spawn(move || stop.give_up());
        if asking.is_err() {
            shutdown.give_up();
        }
    }
}

/// A call of `ready` that has handed its report over. Dropped without having announced, it
/// says so.
pub(super) struct Attempt(Option<PathBuf>);

impl Attempt {
    pub(super) fn new(mark: &Path) -> Self {
        Self(Some(mark.to_owned()))
    }

    pub(super) fn announced(mut self) {
        self.0 = None;
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        if let Some(mark) = &self.0 {
            tell(mark, Event::GivenUp);
        }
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

/// The marks for which a context becomes ready between the decision to end and the end.
#[cfg(test)]
pub(super) static READY_BEFORE_END: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

#[cfg(test)]
fn ready_before_the_end(mark: &Path) {
    let mut marks = READY_BEFORE_END
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let found = marks.iter().position(|it| it == mark);
    let found = found.map(|at| marks.swap_remove(at));
    drop(marks);
    if found.is_some() {
        tell(mark, Event::Announced);
    }
}

/// An end that does not return until its sender goes, as one does that waits for a start.
#[cfg(test)]
pub(super) static HELD: Mutex<BTreeMap<PathBuf, Receiver<()>>> = Mutex::new(BTreeMap::new());

#[cfg(test)]
fn end(mark: &Path) {
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    ended.push(mark.to_owned());
    drop(ended);
    let held = HELD
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(mark);
    if let Some(held) = held {
        let _ = held.recv_timeout(Duration::from_secs(20));
    }
}
