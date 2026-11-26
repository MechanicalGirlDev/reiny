//! Deterministic, local logical-time execution over explicitly wired protobuf values.
//!
//! Step routes are separate from ordinary stream/RPC bindings. Successful advancement
//! commits scheduler bookkeeping only: component state and external effects cannot be
//! rolled back. A failure after dispatch permanently faults this scheduler's epoch.

mod errors;
mod execution;
mod graph;
mod plan;
mod request;
mod scheduler;
mod status;

pub use crate::step_value::{StepType, StepValue, StepValueError};
pub(crate) use execution::{Commit, catch_node};
pub(crate) use plan::{Plan, PlanRoute};

pub use errors::StepRequestError;
pub use graph::{StepGraph, StepInput, StepOutput, StepPlanError, StepSchema, StepSource};
pub use request::StepRequest;
pub use scheduler::StepScheduler;
pub use status::{
    ClockPhase, ClockSnapshot, EpochId, NodeError, SchedulerError, StepExecutor, StepFailure,
    StepFailureKind, StepFuture, StepId, StepInputs, StepOutputs, StepReceipt, StepTick,
};

#[cfg(test)]
mod tests;
