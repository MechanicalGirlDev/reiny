use super::{
    BTreeMap, Declaration, ModuleCall, ModuleError, PortConnection, ProviderKind, ProviderSpec,
    ReceiveBuffer, Replay, invalid, validate_contract, validate_name, validate_port_names,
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

fn validate_calls(
    namespace: &str,
    calls: &BTreeMap<String, ModuleCall>,
) -> Result<(), ModuleError> {
    for (name, call) in calls {
        validate_name(name, "module")?;
        let child = format!("{namespace}/{name}");
        for port in call.inputs.keys().chain(call.outputs.keys()) {
            validate_name(port, "port")?;
        }
        for input in call.inputs.values() {
            if input.from.is_none() {
                return Err(invalid(&child, "caller inputs require from"));
            }
        }
        for output in call.outputs.values() {
            if output.from.is_some() {
                return Err(invalid(
                    &child,
                    "caller output contracts cannot contain from",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn validate_definition(
    namespace: &str,
    declaration: &Declaration,
) -> Result<(), ModuleError> {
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
            "module requires exactly one of run, component or nonempty modules",
        ));
    }
    if declaration.build.is_some() && declaration.run.is_none() {
        return Err(invalid(namespace, "build requires run"));
    }
    validate_calls(namespace, &declaration.modules)?;
    validate_port_names(&declaration.inputs)?;
    validate_port_names(&declaration.outputs)?;
    for port in declaration.inputs.values() {
        validate_contract(namespace, &port.contract(), true)?;
        if port.from.is_some() {
            return Err(invalid(
                namespace,
                "module inputs are supplied by their caller, not by from",
            ));
        }
    }
    if let Some(run) = &declaration.run {
        run.validate_names(namespace)?;
    }
    if let Some(component) = &declaration.component {
        component.validate(namespace)?;
    }
    if declaration.run.is_some() || declaration.component.is_some() {
        validate_executable_outputs(namespace, declaration)?;
    } else {
        for port in declaration.inputs.values() {
            if port.replay != Replay::Live || port.buffer != ReceiveBuffer::Fifo {
                return Err(invalid(
                    namespace,
                    "composite inputs forward contracts; receive policy belongs to the executable app",
                ));
            }
        }
        for port in declaration.outputs.values() {
            if port.from.is_none() {
                return Err(invalid(namespace, "composite outputs require from"));
            }
            PortConnection::try_from(port.clone())?;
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

fn validate_executable_outputs(
    namespace: &str,
    declaration: &Declaration,
) -> Result<(), ModuleError> {
    for port in declaration.outputs.values() {
        validate_contract(namespace, &port.contract(), false)?;
        if port.from.is_some() {
            return Err(invalid(
                namespace,
                "executable outputs cannot forward another module",
            ));
        }
    }
    Ok(())
}
