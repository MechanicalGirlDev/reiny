use std::collections::BTreeMap;

use crate::component::process::protocol::step::{MAX_ENTRIES, WireSchema, WireStepType};
use crate::{
    encoded::EncodedType,
    step::{StepSchema, StepType},
};

use super::{ProcessError, step_wire::invalid};

pub(super) fn export_type(ty: &StepType) -> WireStepType {
    WireStepType {
        type_name: ty.type_name().into(),
        fingerprint_version: ty.fingerprint_version(),
        fingerprint: ty.fingerprint(),
        assertions: ty.semantics().clone(),
    }
}

pub(super) fn import_type(ty: WireStepType) -> Result<StepType, ProcessError> {
    let encoded = EncodedType::new(ty.type_name, ty.fingerprint_version, ty.fingerprint)
        .map_err(|_| invalid())?;
    StepType::from_encoded_type(encoded)
        .map_err(|_| invalid())?
        .with_semantics(ty.assertions)
        .map_err(|_| invalid())
}

pub(super) fn export_schema(schema: &StepSchema) -> WireSchema {
    WireSchema {
        inputs: schema
            .inputs
            .iter()
            .map(|(k, v)| (k.clone(), export_type(v)))
            .collect(),
        outputs: schema
            .outputs
            .iter()
            .map(|(k, v)| (k.clone(), export_type(v)))
            .collect(),
    }
}

pub(super) fn import_schema(schema: WireSchema) -> Result<StepSchema, ProcessError> {
    fn ports(
        ports: BTreeMap<String, WireStepType>,
    ) -> Result<BTreeMap<String, StepType>, ProcessError> {
        if ports.len() > MAX_ENTRIES {
            return Err(invalid());
        }
        ports
            .into_iter()
            .map(|(name, ty)| {
                crate::bindings::validate_port_name(&name).map_err(|_| invalid())?;
                Ok((name, import_type(ty)?))
            })
            .collect()
    }
    Ok(StepSchema {
        inputs: ports(schema.inputs)?,
        outputs: ports(schema.outputs)?,
    })
}
