use std::sync::{Arc, atomic::Ordering};

use super::{CancelStatus, Gate, Run, RunResult, StepRunError};
use crate::step::{ClockSnapshot, Commit, StepFailureKind, StepReceipt};

impl Gate {
    pub(in crate::component::step) fn cancel(&self, run: &Run) -> CancelStatus {
        let state = match self.lock() {
            Ok(state) => state,
            Err(_) if run.result.get().is_some() => return CancelStatus::Finished,
            Err(_) => return CancelStatus::SupervisorGone,
        };
        let status = if run.result.get().is_some() {
            CancelStatus::Finished
        } else if run.cancelled.swap(true, Ordering::Relaxed) {
            CancelStatus::AlreadyRequested
        } else {
            CancelStatus::Requested
        };
        drop(state);
        self.changed.notify_waiters();
        status
    }

    pub(in crate::component::step) fn finish(
        &self,
        run: &Run,
        result: RunResult,
        clock: ClockSnapshot,
    ) {
        let clock = Arc::new(clock);
        let Ok(state) = self.lock() else {
            return;
        };
        self.resolve(state, run, result, clock);
    }

    pub(in crate::component::step) fn retained_result(&self, run: &Run) -> Option<RunResult> {
        run.result.get().cloned().or_else(|| {
            self.gone()
                .then_some(Err(StepRunError::SupervisorGone { tick: run.tick }))
        })
    }

    pub(in crate::component::step) async fn wait_result(&self, run: &Run) -> RunResult {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(result) = self.retained_result(run) {
                return result;
            }
            notified.await;
        }
    }

    fn commit<T>(
        &self,
        run: &Run,
        receipt: &Arc<StepReceipt>,
        clock: &Arc<ClockSnapshot>,
        apply: impl FnOnce() -> T,
    ) -> Result<T, StepFailureKind> {
        let success = Ok(receipt.clone());
        let ready = clock.clone();
        let state = self.lock()?;
        // The monotonic deadline is checked at the actual linearization point.
        if let Some(kind) = Self::reason(&state, run) {
            return Err(kind);
        }
        let retired = apply();
        self.resolve(state, run, success, ready);
        Ok(retired)
    }

    fn resolve(
        &self,
        mut state: std::sync::MutexGuard<'_, super::State>,
        run: &Run,
        result: RunResult,
        clock: Arc<ClockSnapshot>,
    ) {
        let retired_clock = std::mem::replace(&mut state.clock, clock);
        let retired_run = state.active.take();
        let duplicate = run.result.set(result);
        drop(state);
        drop((retired_clock, retired_run, duplicate));
        self.changed.notify_waiters();
        self.publish();
    }
}

pub(in crate::component::step) struct ControlledCommit<'a> {
    pub gate: &'a Gate,
    pub run: &'a Run,
}

impl Commit for ControlledCommit<'_> {
    fn commit<T>(
        &self,
        receipt: &Arc<StepReceipt>,
        clock: &Arc<ClockSnapshot>,
        apply: impl FnOnce() -> T,
    ) -> Result<T, StepFailureKind> {
        self.gate.commit(self.run, receipt, clock, apply)
    }
}
