use std::{sync::Arc, time::Duration};

use tokio::sync::{mpsc, watch};

use crate::component::step::{CancelStatus, StepRunError, StepRunId, StepStartError};
use crate::step::{ClockSnapshot, Plan, StepId, StepReceipt, StepRequest};

use super::{Gate, Run, driver::Request};

/// Cloneable admission capability for one host-owned scheduler.
#[derive(Clone)]
pub struct StepHandle {
    pub(in crate::component::step) gate: Arc<Gate>,
    pub(in crate::component::step) requests: mpsc::UnboundedSender<Request>,
    pub(in crate::component::step) plan: Arc<Plan>,
    pub(in crate::component::step) local: bool,
}

impl StepHandle {
    /// Read the canonical clock, including a stop not yet delivered to the driver.
    #[must_use]
    pub fn clock(&self) -> ClockSnapshot {
        self.gate.clock()
    }

    /// Subscribe to retained clock changes; intermediate phases may coalesce.
    #[must_use]
    pub fn subscribe_clock(&self) -> watch::Receiver<ClockSnapshot> {
        self.gate.subscribe()
    }

    /// Validate and synchronously reserve the global slot, without waiting.
    pub fn try_step(
        &self,
        request: StepRequest,
        timeout: Duration,
    ) -> Result<StepRun, StepStartError> {
        self.try_step_with_timeout(request, Some(timeout))
    }

    /// Reserve a local attempt with an optional wall-clock budget.
    ///
    /// `None` installs no deadline at admission, dispatch or commit. Cancellation
    /// and host stop still use the same gate. Handles from `ManagedStepSession`
    /// require a finite budget and reject `None` with `InvalidTimeout`.
    pub fn try_step_with_timeout(
        &self,
        request: StepRequest,
        timeout: Option<Duration>,
    ) -> Result<StepRun, StepStartError> {
        if timeout.is_none() && !self.local {
            return Err(StepStartError::InvalidTimeout);
        }
        let run = self.gate.start(&request, timeout, &self.plan)?;
        if self
            .requests
            .send(Request {
                run: run.clone(),
                request,
            })
            .is_err()
        {
            self.gate.disappear();
            return Err(StepStartError::SupervisorGone);
        }
        Ok(StepRun {
            gate: self.gate.clone(),
            run,
        })
    }
}

/// Repeatable observation and explicit cancellation of an accepted attempt.
///
/// Dropping this object or a `wait` future does not cancel execution.
pub struct StepRun {
    gate: Arc<Gate>,
    run: Arc<Run>,
}

impl StepRun {
    pub(in crate::component) fn retained_result(
        &self,
    ) -> Option<Result<Arc<StepReceipt>, StepRunError>> {
        self.gate.retained_result(&self.run)
    }

    /// Distinct acceptance identity, even for a pre-dispatch retry.
    #[must_use]
    pub fn id(&self) -> StepRunId {
        self.run.id
    }

    /// Logical tick requested by this attempt.
    #[must_use]
    pub fn tick(&self) -> StepId {
        self.run.tick
    }

    /// Serialize a cancellation request against bookkeeping commit.
    #[must_use]
    pub fn cancel(&self) -> CancelStatus {
        self.gate.cancel(&self.run)
    }

    /// Await the retained result. This does not wait for host cleanup.
    pub async fn wait(&self) -> Result<Arc<StepReceipt>, StepRunError> {
        self.gate.wait_result(&self.run).await
    }
}
