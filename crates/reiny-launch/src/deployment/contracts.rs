use super::{
    Context, DeploymentStatus, ModuleReport, PortEndpoint, PreparedDeployment, PreparedModule,
    Replay, Result, Retention, ensure,
};

pub(super) fn validate_report(node: &PreparedModule, report: &ModuleReport) -> Result<()> {
    for binding in node.bindings.inputs.values() {
        crate::modules::validate_contract(&node.namespace, &binding.contract, true)?;
    }
    for binding in node.bindings.outputs.values() {
        crate::modules::validate_contract(&node.namespace, &binding.contract, false)?;
    }
    reiny_core::bindings::validate_report(&node.bindings, report)
        .with_context(|| format!("invalid readiness report for {}", node.namespace))
}

pub(super) fn validate_connections(
    desired: &PreparedDeployment,
    deployment: &DeploymentStatus,
) -> Result<()> {
    for node in &desired.nodes {
        if node.bindings.inputs.is_empty() {
            continue;
        }
        let report = deployment
            .modules
            .get(&node.namespace)
            .and_then(|status| status.report.as_ref())
            .context("missing ready module report")?;
        for (port, input) in &node.bindings.inputs {
            let actual = report.inputs.get(port).context("missing actual input")?;
            ensure!(
                !input.sources.is_empty(),
                "input {}/{port} has no sources",
                node.namespace
            );
            for address in &input.sources {
                let namespace = &address.namespace;
                let source = deployment
                    .modules
                    .get(namespace)
                    .and_then(|status| status.report.as_ref())
                    .with_context(|| {
                        format!(
                            "input {}/{port} has no ready source {namespace}",
                            node.namespace
                        )
                    })?;
                let output = source.outputs.get(&address.port).with_context(|| {
                    format!(
                        "source {namespace} does not implement output {}",
                        address.port
                    )
                })?;
                ensure!(
                    output.endpoint
                        == PortEndpoint::Output {
                            address: address.clone()
                        },
                    "source output identity mismatch for {namespace}/{}",
                    address.port
                );
                ensure!(
                    actual.type_name == output.type_name
                        && actual.schema == output.schema
                        && actual.response == output.response,
                    "schema mismatch for {}/{port} from {namespace}/{}",
                    node.namespace,
                    address.port
                );
                ensure!(
                    actual.contract.kind == output.contract.kind
                        && (actual.contract.replay != Replay::Last
                            || output.contract.retention == Retention::Last),
                    "effective policy mismatch for {}/{port} from {namespace}/{}",
                    node.namespace,
                    address.port
                );
            }
        }
    }
    Ok(())
}
