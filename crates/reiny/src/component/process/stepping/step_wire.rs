//! Typed process-step value and failure conversion.

use super::{
    ProcessError,
    protocol::{
        FailureCode,
        step::{StepFailureCode, WireStepFailure},
    },
};
use crate::step::StepFailureKind;

pub(super) fn invalid() -> ProcessError {
    ProcessError::new(FailureCode::Assignment)
}

pub(super) fn export_failure(kind: StepFailureKind, message: String) -> WireStepFailure {
    let code = match kind {
        StepFailureKind::NodeError => StepFailureCode::NodeError,
        StepFailureKind::NodePanicked => StepFailureCode::NodePanicked,
        StepFailureKind::InvalidOutputs => StepFailureCode::InvalidOutputs,
        StepFailureKind::Cancelled => StepFailureCode::Cancelled,
        StepFailureKind::TimedOut => StepFailureCode::TimedOut,
        StepFailureKind::HostStopped => StepFailureCode::HostStopped,
        StepFailureKind::WorkerLost | StepFailureKind::AdvanceDropped => {
            StepFailureCode::WorkerLost
        }
    };
    WireStepFailure { code, message }
}

pub(super) fn import_failure(failure: WireStepFailure) -> crate::component::step::DispatchFailure {
    let kind = match failure.code {
        StepFailureCode::NodeError => StepFailureKind::NodeError,
        StepFailureCode::NodePanicked => StepFailureKind::NodePanicked,
        StepFailureCode::InvalidOutputs => StepFailureKind::InvalidOutputs,
        StepFailureCode::Cancelled => StepFailureKind::Cancelled,
        StepFailureCode::TimedOut => StepFailureKind::TimedOut,
        StepFailureCode::HostStopped => StepFailureKind::HostStopped,
        StepFailureCode::WorkerLost => StepFailureKind::WorkerLost,
    };
    crate::component::step::DispatchFailure {
        kind,
        message: failure.message,
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        wire_graph::{import_graph, plan_digest},
        wire_schema::{export_type, import_type},
        wire_values::import_values,
    };
    use crate::component::process::protocol::step::{MAX_VALUE_BYTES, WireStepType, WireValue};
    use crate::{encoded::EncodedType, step::StepType};
    use std::collections::BTreeMap;
    #[test]
    fn finalized_digest_binds_initial_logical_time_and_protocol_negotiation_is_exact()
    -> crate::Result<()> {
        let graph = super::super::protocol::step::WireGraph {
            nodes: BTreeMap::new(),
            inputs: Vec::new(),
        };
        assert_ne!(
            plan_digest(&graph, std::time::Duration::ZERO.into())?,
            plan_digest(&graph, std::time::Duration::from_secs(1).into())?
        );
        assert!(
            super::super::codec::decode::<super::super::protocol::step::StepProtocol>(b"2")
                .is_err()
        );
        Ok(())
    }
    #[test]
    fn wire_semantics_are_owned_and_protobuf_decode_identity_is_separate() -> crate::Result<()> {
        let ty = StepType::from_encoded_type(EncodedType::new(
            "test.Value",
            crate::SCHEMA_FINGERPRINT_VERSION,
            1,
        )?)?
        .with_semantics(BTreeMap::from([("units".into(), "rad".into())]))?;
        let imported = import_type(export_type(&ty))?;
        assert_eq!(imported, ty);
        let mut erased = export_type(&ty);
        erased.assertions.clear();
        assert_ne!(import_type(erased)?, ty);
        let mut wrong = export_type(&ty);
        wrong.fingerprint_version += 1;
        assert!(import_type(wrong).is_err());
        Ok(())
    }
    #[test]
    fn wire_bounds_and_duplicate_routes_are_rejected() {
        let ty = WireStepType {
            type_name: "test.Value".into(),
            fingerprint_version: crate::SCHEMA_FINGERPRINT_VERSION,
            fingerprint: 1,
            assertions: BTreeMap::new(),
        };
        assert!(
            import_values(BTreeMap::from([(
                "x".into(),
                WireValue {
                    ty,
                    bytes: vec![0; MAX_VALUE_BYTES + 1]
                }
            )]))
            .is_err()
        );
        let route = super::super::protocol::step::WireRoute {
            instance: "node".into(),
            port: "x".into(),
            source: super::super::protocol::step::WireSource::External,
        };
        let graph = super::super::protocol::step::WireGraph {
            nodes: BTreeMap::new(),
            inputs: vec![route.clone(), route],
        };
        assert!(import_graph(graph).is_err());
        assert!(super::super::codec::decode::<WireStepType>(br#"{"type_name":"x","fingerprint_version":2,"fingerprint":1,"assertions":{"a":"b","a":"c"}}"#).is_err());
    }
}
