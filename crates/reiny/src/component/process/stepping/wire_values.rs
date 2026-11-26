use std::collections::BTreeMap;

use crate::component::process::protocol::step::{MAX_ENTRIES, MAX_VALUE_BYTES, WireValue};
use crate::step::{StepInputs, StepOutputs, StepType, StepValue};

use super::{
    ProcessError,
    step_wire::invalid,
    wire_schema::{export_type, import_type},
};

pub(super) fn export_values(
    values: StepOutputs,
) -> Result<BTreeMap<String, WireValue>, ProcessError> {
    if values.len() > MAX_ENTRIES {
        return Err(invalid());
    }
    values
        .into_iter()
        .map(|(port, value)| {
            if value.as_encoded().len() > MAX_VALUE_BYTES {
                return Err(invalid());
            }
            Ok((
                port,
                WireValue {
                    ty: export_type(value.step_type()),
                    bytes: value.as_encoded().into(),
                },
            ))
        })
        .collect()
}

pub(super) fn import_values(
    values: BTreeMap<String, WireValue>,
) -> Result<StepInputs, ProcessError> {
    if values.len() > MAX_ENTRIES {
        return Err(invalid());
    }
    values
        .into_iter()
        .map(|(port, value)| {
            if value.bytes.len() > MAX_VALUE_BYTES {
                return Err(invalid());
            }
            Ok((
                port,
                StepValue::from_encoded(import_type(value.ty)?, value.bytes),
            ))
        })
        .collect()
}

pub(super) fn check_values(
    schema: &BTreeMap<String, StepType>,
    values: &StepInputs,
) -> Result<(), ProcessError> {
    if schema.len() != values.len()
        || schema
            .iter()
            .any(|(p, t)| values.get(p).is_none_or(|v| v.step_type() != t))
    {
        return Err(invalid());
    }
    Ok(())
}
