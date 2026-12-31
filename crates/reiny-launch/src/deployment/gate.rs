//! Nothing is started while a process of the generation before is still there.
//!
//! ```text
//!  owner ── flock ──▶ <module>.lock ◀── inherited by the process and by what it starts
//!                          │
//!  before a start:  lock free, and no process left in the group recorded in the file?
//!                          ├─ yes ─▶ spawn
//!                          └─ no  ─▶ wait, then refuse; nothing is signalled
//! ```
//!
//! Each process has two such files, one below the root and one beside the deployment's
//! global owner lock. The lock is held for as long as any copy of the descriptor is open,
//! so it needs neither a process ID nor a signal. A program that closed the descriptor is
//! still found while it stays in the process group (Linux), which the child itself writes
//! into the file between `fork` and `exec`. The files are never removed: one that is
//! unlinked while somebody holds it would be free under its old name.
//!
//! All of it runs beside the owner loop, which asks and goes on.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError};
use std::time::{Duration, Instant};

use super::Command;

#[cfg_attr(unix, path = "gate/unix.rs")]
#[cfg_attr(not(unix), path = "gate/other.rs")]
mod platform;

/// How long what is left of the generation before may take to end: the owner's lease
/// needs up to about 4 s.
pub(super) const LIMIT: Duration = Duration::from_secs(8);
/// Past this beyond the limit the check itself hangs.
const SILENCE: Duration = Duration::from_secs(2);
/// How long the loop waits for the first answer, which comes at once from a disk that works.
const FIRST: Duration = Duration::from_millis(250);

/// The answer to whether something may be started.
pub(super) enum Answer {
    Free(Locks),
    /// Ask again.
    Wait,
    /// Why not; nothing starts by itself afterwards.
    Refused(Refusal),
}

/// Why a start is refused, and for which of the names asked about where that can be told.
pub(super) struct Refusal {
    pub(super) name: Option<String>,
    pub(super) why: String,
}

impl Refusal {
    fn of_the_check(why: &str) -> Self {
        Self {
            name: None,
            why: cannot_tell(why),
        }
    }
}

/// The locks of processes that are about to be started. The owner drops them right after
/// the spawn: from then on only the process holds them.
#[derive(Default)]
pub(super) struct Locks {
    #[cfg(unix)]
    held: BTreeMap<String, Vec<std::os::fd::OwnedFd>>,
}

impl Locks {
    /// Let the process that `command` starts for `name`, and no other, inherit its lock.
    pub(super) fn hand_to(&self, name: &str, command: &mut Command) {
        #[cfg(unix)]
        if let Some(files) = self.held.get(name) {
            platform::hand_to(files, command);
        }
        #[cfg(not(unix))]
        let _ = (name, command);
    }
}

enum Report {
    Held,
    Done(Result<Locks, Refusal>),
}

struct Asked {
    answer: Receiver<Report>,
    until: Instant,
    cancel: Arc<AtomicBool>,
}

impl Drop for Asked {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Release);
    }
}

pub(super) struct Gate {
    directories: [PathBuf; 2],
    pub(super) limit: Duration,
    /// The checks under way, by what was asked.
    asked: BTreeMap<(Vec<String>, bool), Asked>,
    /// A new check was not answered in time, and none has been since: the loop does not
    /// wait for another, or a disk that hangs would hold it once for each module.
    silent: bool,
    /// The checks started from now on never answer.
    #[cfg(test)]
    hang: bool,
}

impl Gate {
    pub(super) fn new(directories: [PathBuf; 2]) -> Self {
        Self {
            directories,
            limit: LIMIT,
            asked: BTreeMap::new(),
            silent: false,
            #[cfg(test)]
            hang: false,
        }
    }

    /// Whether the processes `names` may be started; with `everything` also whether nothing
    /// at all of the deployment is left. Never waits for what is left.
    pub(super) fn ask(&mut self, names: &[String], everything: bool) -> Answer {
        if cfg!(not(unix)) {
            return Answer::Free(Locks::default());
        }
        let key = (names.to_vec(), everything);
        let mut wait = Duration::ZERO;
        if !self.asked.contains_key(&key) {
            match self.check(names.to_vec(), everything) {
                Ok(asked) => self.asked.insert(key.clone(), asked),
                Err(error) => return Answer::Refused(Refusal::of_the_check(&error)),
            };
            if !self.silent {
                wait = FIRST;
            }
        }
        let Some(asked) = self.asked.get(&key) else {
            return Answer::Wait;
        };
        let report = match asked.answer.recv_timeout(wait) {
            Ok(Report::Held) => asked.answer.try_recv(),
            Ok(done) => Ok(done),
            Err(RecvTimeoutError::Timeout) => {
                self.silent |= !wait.is_zero();
                Err(TryRecvError::Empty)
            }
            Err(RecvTimeoutError::Disconnected) => Err(TryRecvError::Disconnected),
        };
        self.silent &= report.is_err();
        let answer = match report {
            Ok(Report::Done(Ok(locks))) => Answer::Free(locks),
            Ok(Report::Done(Err(why))) => Answer::Refused(why),
            Err(TryRecvError::Disconnected) => {
                Answer::Refused(Refusal::of_the_check("the check ended"))
            }
            Ok(Report::Held) | Err(TryRecvError::Empty) if Instant::now() < asked.until => {
                return Answer::Wait;
            }
            Ok(Report::Held) | Err(TryRecvError::Empty) => {
                Answer::Refused(Refusal::of_the_check(&format!(
                    "the disk does not answer at {} or {}",
                    self.directories[0].display(),
                    self.directories[1].display()
                )))
            }
        };
        self.asked.remove(&key);
        answer
    }

    /// Make the next answer about `name` alone a refusal.
    #[cfg(test)]
    pub(super) fn refuse_next(&mut self, name: &str) {
        let (sender, answer) = std::sync::mpsc::channel();
        let _ = sender.send(Report::Done(Err(Refusal::of_the_check("a test"))));
        self.asked.insert(
            (vec![name.to_owned()], false),
            Asked {
                answer,
                until: Instant::now() + self.limit,
                cancel: Arc::default(),
            },
        );
    }

    /// Give up the checks under way.
    pub(super) fn clear(&mut self) {
        self.asked.clear();
    }

    fn check(&self, names: Vec<String>, everything: bool) -> Result<Asked, String> {
        let (sender, answer) = std::sync::mpsc::channel();
        let cancel = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::clone(&cancel);
        let directories = self.directories.clone();
        let limit = self.limit;
        #[cfg(test)]
        let hang = self.hang;
        std::thread::Builder::new()
            .name("reiny-gate".into())
            .spawn(move || {
                let end = Instant::now() + limit;
                let mut told = false;
                #[cfg(test)]
                while hang && !cancelled.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(10));
                }
                while !cancelled.load(Ordering::Acquire) {
                    let looked = platform::look(&directories, &names, everything);
                    let done = match looked {
                        Ok(locks) => Ok(locks),
                        Err(blocker) if Instant::now() >= end => Err(blocker.refusal()),
                        Err(_) => {
                            if !told {
                                told = true;
                                // Nobody listens once the check is given up.
                                let _ = sender.send(Report::Held);
                            }
                            std::thread::sleep(Duration::from_millis(50));
                            continue;
                        }
                    };
                    let _ = sender.send(Report::Done(done));
                    return;
                }
            })
            .map_err(|error| format!("starting the check: {error}"))?;
        Ok(Asked {
            answer,
            until: Instant::now() + self.limit + SILENCE,
            cancel,
        })
    }
}

#[cfg(unix)]
pub(super) fn stop_lines(root: &std::path::Path) -> Vec<String> {
    let root = root.to_owned();
    let scan_root = root.clone();
    let (sender, answer) = std::sync::mpsc::channel();
    let end = Instant::now() + FIRST;
    let _ = std::thread::Builder::new()
        .name("reiny-stop-look".into())
        .spawn(move || {
            // The stopped owner may still be unwinding; do not scan a new deployment.
            while matches!(super::root_is_owned(&scan_root), Ok(true)) && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(5));
            }
            if Instant::now() < end {
                let lines = platform::stop_lines(&scan_root.join(".reiny/alive"));
                if matches!(super::root_is_owned(&scan_root), Ok(false)) {
                    let _ = sender.send(lines);
                }
            }
        });
    let remaining = || end.saturating_duration_since(Instant::now());
    match answer.recv_timeout(remaining().saturating_sub(Duration::from_millis(15))) {
        Ok(lines) => return lines,
        Err(RecvTimeoutError::Disconnected) => return Vec::new(),
        Err(RecvTimeoutError::Timeout) => {}
    }
    // The scan might be stuck on disk. Check for a new owner independently within the deadline.
    let (sender, owner) = std::sync::mpsc::channel();
    let _ = std::thread::Builder::new().spawn(move || {
        let _ = sender.send(matches!(super::root_is_owned(&root), Ok(false)));
    });
    match answer.recv_timeout(remaining()) {
        Ok(lines) => lines,
        Err(RecvTimeoutError::Timeout) if owner.try_recv() == Ok(true) => vec![
            "reiny could not finish looking for processes of the previous run within 250 ms; some may still be running and driving hardware".into(),
        ],
        Err(_) => Vec::new(),
    }
}

#[cfg(not(unix))]
pub(super) fn stop_lines(_: &std::path::Path) -> Vec<String> {
    Vec::new()
}

fn cannot_tell(why: &str) -> String {
    format!(
        "reiny cannot tell whether a process of the previous run is still there ({why}); once \
         that works, run `reiny apply` again"
    )
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
