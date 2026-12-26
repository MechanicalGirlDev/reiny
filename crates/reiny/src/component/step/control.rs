use std::sync::{
    Arc, Mutex, MutexGuard, OnceLock,
    atomic::{AtomicBool, Ordering},
};

use tokio::sync::{Notify, watch};

use super::{CancelStatus, StepRunError, StepRunId};
use crate::component::deadline::Deadline;
use crate::step::{ClockPhase, ClockSnapshot, StepFailureKind, StepId, StepReceipt};

mod admission;
mod clock;
pub(in crate::component) mod driver;
pub(super) mod handles;
mod resolution;

pub(super) use resolution::ControlledCommit;

#[cfg(test)]
use super::StepStartError;
#[cfg(test)]
use crate::step::Commit;
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
#[path = "tests/gate.rs"]
mod tests;

#[cfg(test)]
impl Gate {
    /// An active gate and the clock a step component would watch.
    pub(in crate::component) fn watched()
    -> crate::Result<(std::sync::Arc<Self>, watch::Receiver<ClockSnapshot>)> {
        let scheduler = crate::step::StepScheduler::new(super::tests::graph(), Duration::ZERO)?;
        let gate = Self::new(scheduler.clock());
        gate.activate();
        let clock = gate.subscribe();
        Ok((gate, clock))
    }
}

pub(super) type RunResult = Result<Arc<StepReceipt>, StepRunError>;

pub(super) struct Run {
    pub id: StepRunId,
    pub tick: StepId,
    pub deadline: Deadline,
    cancelled: AtomicBool,
    result: OnceLock<RunResult>,
}

struct State {
    ready: bool,
    stopped: bool,
    sequence: u64,
    clock: Arc<ClockSnapshot>,
    active: Option<Arc<Run>>,
}

/// One ordering point for host stop, cancellation, admission and scheduler commit.
///
/// No notifications, user code, allocation or disposal occur while `state` is held.
/// Watch publication samples the canonical state in its own update closure, then
/// releases both locks before waking observers.
pub(crate) struct Gate {
    state: Mutex<State>,
    clock_tx: watch::Sender<ClockSnapshot>,
    lost: AtomicBool,
    changed: Notify,
}

impl Gate {
    pub(super) fn new(mut clock: ClockSnapshot) -> Arc<Self> {
        clock.phase = ClockPhase::Starting;
        let (clock_tx, _) = watch::channel(clock.clone());
        Arc::new(Self {
            state: Mutex::new(State {
                ready: false,
                stopped: false,
                sequence: 0,
                clock: Arc::new(clock),
                active: None,
            }),
            clock_tx,
            lost: AtomicBool::new(false),
            changed: Notify::new(),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>, StepFailureKind> {
        match self.state.lock() {
            Ok(state) if !self.gone() => Ok(state),
            Ok(state) => {
                drop(state);
                Err(StepFailureKind::WorkerLost)
            }
            Err(error) => {
                // Never clear poison or resume a partially applied transaction.
                drop(error.into_inner());
                self.disappear();
                Err(StepFailureKind::WorkerLost)
            }
        }
    }

    pub(super) fn gone(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }

    pub(super) fn disappear(&self) {
        self.lost.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }

    pub(crate) fn stop(&self) {
        self.mark_stop();
        self.changed.notify_waiters();
        self.publish();
    }

    /// Event sources call this before publishing their retained stop/loss signal.
    /// Their ordinary worker observer owns wakeups and group cleanup.
    pub(crate) fn mark_stop(&self) {
        if let Ok(mut state) = self.lock() {
            state.stopped = true;
        }
    }

    pub(crate) fn activate(&self) {
        if let Ok(mut state) = self.lock()
            && !state.stopped
        {
            state.ready = true;
        }
        self.publish();
    }

    fn reason(state: &State, run: &Run) -> Option<StepFailureKind> {
        if state.stopped {
            Some(StepFailureKind::HostStopped)
        } else if run.cancelled.load(Ordering::Relaxed) {
            Some(StepFailureKind::Cancelled)
        } else if run.deadline.expired() {
            Some(StepFailureKind::TimedOut)
        } else {
            None
        }
    }

    pub(super) fn interruption(&self, run: &Run) -> Option<StepFailureKind> {
        match self.lock() {
            Ok(state) => Self::reason(&state, run),
            Err(kind) => Some(kind),
        }
    }

    pub(super) async fn interrupted(&self, run: &Run) -> StepFailureKind {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(kind) = self.interruption(run) {
                return kind;
            }
            tokio::select! {
                () = notified => {}
                () = run.deadline.elapsed() => {}
            }
        }
    }

    pub(super) async fn stopped(&self) {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.lock().map_or(true, |state| state.stopped) {
                return;
            }
            notified.await;
        }
    }
}

impl crate::shutdown::StopHook for Gate {
    fn mark_stop(&self) {
        Gate::mark_stop(self);
    }
}
