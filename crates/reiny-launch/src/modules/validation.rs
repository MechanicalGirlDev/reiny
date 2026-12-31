use super::{
    BTreeMap, Declaration, ModuleError, ProviderKind, ProviderSpec, invalid, validate_contract,
    validate_name, validate_port_names,
};
use reiny_core::bindings::misdelegated_port;

pub(super) fn validate_module(
    namespace: &str,
    declaration: &Declaration,
    providers: &BTreeMap<String, ProviderSpec>,
) -> Result<(), ModuleError> {
    validate_definition(namespace, declaration)?;
    if let Some(run) = &declaration.run {
        run.validate(namespace)?;
        providers
            .get(&run.provider)
            .filter(|provider| provider.kind == ProviderKind::Process)
            .ok_or_else(|| {
                invalid(
                    namespace,
                    format!("unknown process provider '{}'", run.provider),
                )
            })?;
    }
    Ok(())
}

fn validate_definition(namespace: &str, declaration: &Declaration) -> Result<(), ModuleError> {
    if [
        declaration.run.is_some(),
        declaration.component.is_some(),
        !declaration.modules.is_empty(),
    ]
    .into_iter()
    .filter(|present| *present)
    .count()
        != 1
    {
        return Err(invalid(
            namespace,
            "write at least one call under `modules`",
        ));
    }
    for (name, inputs) in &declaration.modules {
        validate_name(name, "module")?;
        for port in inputs.keys() {
            validate_name(port, "port")?;
        }
    }
    validate_port_names(&declaration.inputs)?;
    validate_port_names(&declaration.outputs)?;
    for port in declaration.inputs.values() {
        validate_contract(namespace, &port.contract, true)?;
    }
    if let Some(run) = &declaration.run {
        run.validate_names(namespace)?;
    }
    if let Some(component) = &declaration.component {
        component.validate(namespace)?;
    }
    if declaration.run.is_some() || declaration.component.is_some() {
        for port in declaration.outputs.values() {
            validate_contract(namespace, &port.contract, false)?;
        }
    }
    if !declaration.owned_children.is_empty() && declaration.run.is_none() {
        return Err(invalid(namespace, "owned_children requires run"));
    }
    for name in declaration.owned_children.keys() {
        validate_name(name, "owned child")?;
    }
    if let Some((name, port)) = misdelegated_port(
        &declaration.owned_children,
        &declaration.inputs,
        &declaration.outputs,
    ) {
        return Err(invalid(
            namespace,
            format!("owned child '{name}' has undefined or multiply delegated port '{port}'"),
        ));
    }
    Ok(())
}
