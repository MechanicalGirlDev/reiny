use reiny_core::bindings::EndpointAddress;

use super::{
    Context, DeploymentStatus, ModuleReport, PortEndpoint, PreparedDeployment, PreparedModule,
    Replay, Result, Retention, ensure,
};

/// Fail unless the process uses the engine `expected`, which a version 5 deployment names.
pub(super) fn check_engine(
    namespace: &str,
    expected: Option<&str>,
    report: &ModuleReport,
) -> Result<()> {
    let Some(expected) = expected else {
        return Ok(());
    };
    match report.engine.as_deref() {
        Some(reported) if reported == expected => Ok(()),
        Some(reported) => anyhow::bail!(
            "{namespace}: deployment configures engine `{expected}`, module reported \
             `{reported}`; build its program with the `{expected}` engine, or change `engine` \
             in the root manifest"
        ),
        None => anyhow::bail!(
            "{namespace}: deployment configures engine `{expected}`, module reported no engine \
             id (built before v5); rebuild it with this release of reiny"
        ),
    }
}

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

/// An input that cannot receive what it declares, and the modules at its two ends.
pub(super) struct Mismatch {
    pub(super) modules: Vec<String>,
    pub(super) error: String,
}

/// Every mismatched connection; a connection without both reports counts as one.
pub(super) fn connection_mismatches(
    desired: &PreparedDeployment,
    deployment: &DeploymentStatus,
) -> Vec<Mismatch> {
    let mut mismatches = Vec::new();
    for node in &desired.nodes {
        for (port, input) in &node.bindings.inputs {
            if input.sources.is_empty() {
                mismatches.push(Mismatch {
                    modules: vec![node.namespace.clone()],
                    error: format!("input {}/{port} has no sources", node.namespace),
                });
            }
            for address in &input.sources {
                if let Err(error) = check_connection(node, port, address, deployment) {
                    let mut modules = vec![node.namespace.clone(), address.namespace.clone()];
                    modules.retain(|name| deployment.modules.contains_key(name));
                    mismatches.push(Mismatch {
                        modules,
                        error: format!("{error:#}"),
                    });
                }
            }
        }
    }
    mismatches
}

/// Whether every input of `node` passes against the reports of its sources.
pub(super) fn inputs_pass(node: &PreparedModule, deployment: &DeploymentStatus) -> bool {
    node.bindings.inputs.iter().all(|(port, input)| {
        !input.sources.is_empty()
            && input
                .sources
                .iter()
                .all(|address| check_connection(node, port, address, deployment).is_ok())
    })
}

fn check_connection(
    node: &PreparedModule,
    port: &str,
    address: &EndpointAddress,
    deployment: &DeploymentStatus,
) -> Result<()> {
    let actual = deployment
        .modules
        .get(&node.namespace)
        .and_then(|status| status.report.as_ref())
        .context("missing ready module report")?
        .inputs
        .get(port)
        .context("missing actual input")?;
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
    Ok(())
}
