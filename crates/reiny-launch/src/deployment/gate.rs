//! Nothing is started while a process of the generation before is still there.
//!
//! ```text
//!  owner ── flock ──▶ <module>.lock ◀── inherited by the process and by what it starts
//!                          │
//!  before a start:  lock free, and no process left in the group recorded in the file?
//!                          ├─ yes ─▶ spawn
//!                          └─ no  ─▶ wait ─▶ refuse at 8 s if still held
//!                                      └─ first start only: after 5 s, end verified leftovers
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
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::Command;

#[cfg_attr(unix, path = "gate/unix.rs")]
#[cfg_attr(not(unix), path = "gate/other.rs")]
mod platform;

pub(super) const LIMIT: Duration = Duration::from_secs(8);
// Leave the default host cleanup budget intact, then give each TERM two seconds before KILL.
#[cfg(unix)]
const OWNER_LOSS_GRACE: Duration = Duration::from_secs(5);
#[cfg(unix)]
const TERM_GRACE: Duration = Duration::from_secs(2);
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
    cancel: Arc<Mutex<bool>>,
}

impl Drop for Asked {
    fn drop(&mut self) {
        *self
            .cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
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
    pub(super) initial_cleanup: bool,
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
            initial_cleanup: false,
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
        self.initial_cleanup = false;
    }

    fn check(&self, names: Vec<String>, everything: bool) -> Result<Asked, String> {
        let (sender, answer) = std::sync::mpsc::channel();
        let cancel = Arc::new(Mutex::new(false));
        let cancelled = Arc::clone(&cancel);
        let directories = self.directories.clone();
        let limit = self.limit;
        let cleanup = everything && self.initial_cleanup;
        #[cfg(target_os = "linux")]
        let mut sweep = cleanup.then(platform::StartCleanup::default);
        #[cfg(test)]
        let hang = self.hang;
        std::thread::Builder::new()
            .name("reiny-gate".into())
            .spawn(move || {
                let end = Instant::now() + limit;
                let active = || cancelled.lock().is_ok_and(|flag| !*flag);
                let mut told = false;
                #[cfg(test)]
                while hang && active() {
                    std::thread::sleep(Duration::from_millis(10));
                }
                while active() {
                    #[cfg(target_os = "linux")]
                    let remaining = sweep.as_mut().and_then(platform::StartCleanup::reap);
                    let looked = platform::look(&directories, &names, everything);
                    #[cfg(target_os = "linux")]
                    let looked = looked.and_then(|locks| remaining.map_or(Ok(locks), Err));
                    let done = match looked {
                        Ok(locks) => Ok(locks),
                        Err(blocker) if Instant::now() >= end => Err(blocker.refusal()),
                        Err(blocker) => {
                            if !told {
                                told = true;
                                // Nobody listens once the check is given up.
                                let _ = sender.send(Report::Held);
                            }
                            #[cfg(target_os = "linux")]
                            if let Some(sweep) = &mut sweep {
                                sweep.signal(&directories, &blocker, end, &cancelled);
                            }
                            let _ = (cleanup, blocker);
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

type Cleanup = Result<Vec<String>, Vec<String>>;

#[cfg(unix)]
enum CleanupReport {
    End(Instant),
    Seen(Vec<String>, bool),
    Done(Cleanup),
}

#[cfg(unix)]
fn finished(failed: bool, lines: Vec<String>) -> Cleanup {
    if failed { Err(lines) } else { Ok(lines) }
}

#[cfg(unix)]
pub(super) fn stop_leftovers(root: &std::path::Path, confirmed: Option<&str>) -> Cleanup {
    let root = root.to_owned();
    let confirmed = confirmed.map(str::to_owned);
    let answered = confirmed.is_some();
    let (send, answer) = std::sync::mpsc::sync_channel(0);
    let short = Instant::now() + FIRST;
    let mut end = short + Duration::from_secs(6);
    let first = if answered { short } else { end };
    let _ = std::thread::Builder::new()
        .name("reiny-stop-look".into())
        .spawn(move || {
            let (first, end, grace) = if cfg!(target_os = "linux")
                && !answered
                && super::client::last_status(&root)
                    .is_ok_and(|state| state.is_some_and(|s| !s.component_hosts.is_empty()))
            {
                let end = end + OWNER_LOSS_GRACE.saturating_sub(TERM_GRACE);
                // If the caller timed out reading the state, do not start cleanup later.
                if send.send(CleanupReport::End(end)).is_err() {
                    return;
                }
                (end, end, OWNER_LOSS_GRACE)
            } else {
                (first, end, TERM_GRACE)
            };
            let result =
                platform::stop_leftovers(&root, confirmed.as_deref(), first, end, grace, &send);
            let _ = send.send(CleanupReport::Done(result));
        });
    let mut deadline = first;
    let (mut lines, mut stuck) = (Vec::new(), false);
    loop {
        match answer.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(CleanupReport::End(longer)) => {
                end = longer;
                deadline = end;
            }
            Ok(CleanupReport::Seen(seen, verified)) => {
                lines = seen;
                stuck = verified;
                deadline = end;
            }
            Ok(CleanupReport::Done(Err(mut errors))) => {
                errors.retain(|line| !lines.contains(line));
                lines.append(&mut errors);
                return Err(lines);
            }
            Ok(CleanupReport::Done(result)) => return result,
            Err(_) => {
                lines.push("reiny could not finish checking or ending processes of the previous run; some may still drive hardware".into());
                return finished(!answered || stuck, lines);
            }
        }
    }
}

#[cfg(not(unix))]
pub(super) fn stop_leftovers(_: &std::path::Path, _: Option<&str>) -> Cleanup {
    Ok(Vec::new())
}

fn cannot_tell(why: &str) -> String {
    format!(
        "reiny cannot tell whether a process of the previous run is still there ({why}); once \
         that works, run `reiny apply` again"
    )
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
