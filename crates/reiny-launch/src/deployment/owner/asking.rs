//! What the bus says of a module. The loop asks in place while it can afford to wait. While
//! something is being stopped it must not be waiting when a kill is due, and once a round has
//! used up its [`ROUND`] it waits no more: a module is then asked by a thread of its own:
//!
//! ```text
//! loop ──> one thread per module ── ready() ──> bus
//!  ^                │  not ready: read the mark
//!  └── its newest answer, taken without waiting ──┘
//! ```
//!
//! A bus or a disk that hangs holds only the thread of the module concerned. The loop lets go of
//! a thread at the end of a round that did not ask it, and the thread ends at the first answer
//! it cannot hand over. The owner's end waits for every thread, so one that reads a mark from a
//! disk that hangs holds that end until the disk returns.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, TryRecvError, sync_channel};
use std::thread::Scope;
use std::time::{Duration, Instant};

use super::{BTreeMap, Context, DeploymentPhase, ModuleObserver, Owner, Result, readiness};

/// The longest one round of the loop waits for answers, all modules together: the question that
/// does not come back within it is the only one waited for, so that a silent bus costs a round
/// one wait however many modules there are.
const ROUND: Duration = Duration::from_millis(250);
/// Between two questions of a thread.
const PAUSE: Duration = Duration::from_millis(100);

#[derive(Clone, Copy)]
pub(super) enum Heard {
    Ready,
    /// With whether the SDK's mark was there after the answer.
    NotReady {
        marked: bool,
    },
    /// The question was given up.
    Nothing,
}

pub(super) type Answers = Receiver<Result<Heard>>;
/// Starts asking about the module of a name, whose report is at a path.
pub(super) type Ask<'a> = Box<dyn FnMut(String, PathBuf) -> Answers + 'a>;

fn ask(observer: &dyn ModuleObserver, name: &str, report: &Path) -> Result<Heard> {
    match observer.ready(name) {
        Ok(true) => Ok(Heard::Ready),
        Ok(false) => Ok(Heard::NotReady {
            marked: readiness::withdrawn(report),
        }),
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|it| it.kind() == ErrorKind::TimedOut) =>
        {
            Ok(Heard::Nothing)
        }
        Err(error) => Err(error),
    }
}

/// One question, answered before this returns: for a loop that nothing waits for.
pub(super) fn in_place(observer: &dyn ModuleObserver) -> Ask<'_> {
    Box::new(move |name, report| {
        let (answer, answers) = sync_channel(1);
        // The receiver is at hand.
        drop(answer.send(ask(observer, &name, &report)));
        answers
    })
}

/// Questions from a thread of `scope` until the answers are dropped.
pub(super) fn beside<'scope>(
    scope: &'scope Scope<'scope, '_>,
    observer: &'scope dyn ModuleObserver,
) -> Ask<'scope> {
    // Said once, not at every tick the loop tries again.
    let mut failed = false;
    Box::new(move |name, report| {
        let (answer, answers) = sync_channel(1);
        let thread = std::thread::Builder::new().name("reiny-ready".into());
        let spawned = thread.spawn_scoped(scope, move || {
            while answer.send(ask(observer, &name, &report)).is_ok() {
                std::thread::sleep(PAUSE);
            }
        });
        // Without a thread the answers are disconnected, and the loop tries again.
        if let Err(error) = &spawned
            && !failed
        {
            tracing::warn!(%error, "cannot ask for readiness beside the loop");
        }
        failed = spawned.is_err();
        answers
    })
}

/// What the bus's answer says: whether the module is ready, and whether it is not because it
/// withdrew the readiness itself. `heard` is `None` while a question is under way; `was_ready`
/// and `withdrawn` are what was concluded before.
///
/// A mark beside a ready module says nothing. Without an answer nothing new is concluded: a
/// withdrawal that the bus has borne out goes on counting, and nothing else does.
pub(super) fn meaning(heard: Option<Heard>, was_ready: bool, withdrawn: bool) -> (bool, bool) {
    match heard {
        Some(Heard::Ready) => (true, false),
        Some(Heard::NotReady { marked }) => (false, marked),
        Some(Heard::Nothing) => (false, withdrawn),
        None => (was_ready && !withdrawn, withdrawn),
    }
}

impl Owner<'_> {
    /// Before the modules are asked about, one after another.
    pub(super) fn start_round(&mut self) {
        self.wait_until = Instant::now() + ROUND;
        self.asked_beside.clear();
    }

    /// Lets go of the threads that this round did not ask: what they would say is old by the
    /// time they are wanted again.
    pub(super) fn end_round(&mut self) {
        self.askers
            .retain(|report, _| self.asked_beside.contains(report));
    }

    /// [`meaning`] of what the bus says of the running process of `name`. The loop asks in
    /// place, and waits, only while nothing is being stopped and its round has time left.
    pub(super) fn readiness(&mut self, name: &str, report: &Path) -> Result<(bool, bool)> {
        let process = self.children.get(name).context("missing owned process")?;
        let withdrawn = process.has_withdrawn();
        let phase = self.status.modules.get(name).map(|module| module.phase);
        let heard = if self.retiring.busy() || Instant::now() >= self.wait_until {
            self.asked_beside.insert(report.to_owned());
            newest(&mut self.askers, &mut self.ask, name, report)?
        } else {
            let heard = ask(self.observer, name, report)?;
            // A question given up at once was given up before: no time, but no answer either.
            if matches!(heard, Heard::Nothing) {
                self.wait_until = Instant::now();
            }
            Some(heard)
        };
        let was_ready = phase == Some(DeploymentPhase::Ready);
        Ok(meaning(heard, was_ready, withdrawn))
    }
}

/// The answer that has arrived for the process of `report`, if one has. Never waits. A new
/// process has a new report, so nothing said of its predecessor counts for it.
fn newest(
    askers: &mut BTreeMap<PathBuf, Answers>,
    start: &mut Ask<'_>,
    name: &str,
    report: &Path,
) -> Result<Option<Heard>> {
    let mut answer = askers.get(report).map(Receiver::try_recv);
    if matches!(answer, None | Some(Err(TryRecvError::Disconnected))) {
        let answers = start(name.to_owned(), report.to_owned());
        answer = Some(answers.try_recv());
        askers.insert(report.to_owned(), answers);
    }
    answer.and_then(std::result::Result::ok).transpose()
}
