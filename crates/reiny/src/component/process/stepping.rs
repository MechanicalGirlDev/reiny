//! Negotiated step protocol, independent of the ordinary process lifecycle.

use super::{
    ProcessError, ProcessRegistry, SessionResources, codec, connection, preparation, protocol,
    terminal,
};

mod step_budget;
mod step_client;
mod step_owner;
mod step_plan;
mod step_replay;
mod step_wire;
mod steps;
mod wire_graph;
mod wire_schema;
mod wire_values;

#[cfg(test)]
mod step_tests;

pub use step_client::{ProcessStepClient, ProcessStepStartError};
pub use step_owner::{ProcessStepOwner, ProcessStepPeer};
pub use step_plan::{ProcessStepPlan, ProcessStepSeed, ProcessStepSource};
pub(super) use steps::serve;

pub(super) fn validate_schema(schema: &crate::step::StepSchema) -> Result<(), ProcessError> {
    use wire_schema::{export_schema, import_schema};
    import_schema(export_schema(schema)).map(drop)
}
