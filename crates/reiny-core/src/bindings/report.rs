//! Compiled report admission and closed, exact-address graph validation.

/// The report version of reiny 0.12, which names no engine.
const ENGINELESS_REPORT_VERSION: u32 = 3;

use super::{
    EndpointAddress, EndpointContract, MODULE_REPORT_VERSION, ModuleBindings, ModuleReport,
    PortEndpoint, PortKind, PortReport, Replay, ReportEntry, ReportError, ReportErrorCode as Code,
    ReportPortSide, Retention,
};
use alloc::{collections::BTreeMap, format};

/// Validate a compiled report against its resolved bindings, including owned children.
///
/// Bindings and identities are checked first, then inputs followed by outputs.
/// Each direction checks its exact port set before contents in lexical name order.
/// Sources must retain their declared order. Fingerprints are compared at graph
/// edges, since bindings do not contain compiled schemas.
///
/// # Errors
/// Returns the first malformed binding, identity, port, or compiled type.
pub fn validate_report(
    bindings: &ModuleBindings,
    report: &ModuleReport,
) -> Result<(), ReportError> {
    validate_identity(bindings, report)?;
    let entry = ReportEntry { bindings, report };
    validate_ports(&entry, ReportPortSide::Input)?;
    validate_ports(&entry, ReportPortSide::Output)
}

/// Also the reports of reiny 0.12, so that its binaries still start under this owner.
fn is_known_version(report: &ModuleReport) -> bool {
    match report.version {
        MODULE_REPORT_VERSION => report.engine.as_ref().is_some_and(|id| !id.is_empty()),
        ENGINELESS_REPORT_VERSION => report.engine.is_none(),
        _ => false,
    }
}

fn validate_identity(bindings: &ModuleBindings, report: &ModuleReport) -> Result<(), ReportError> {
    let error = |code, detail| ReportError::new(code, Some(&bindings.namespace), detail);
    bindings
        .validate()
        .map_err(|failure| error(Code::InvalidBindings, format!("{failure}")))?;
    for (valid, code, detail) in [
        (
            is_known_version(report),
            Code::ReportVersion,
            "unsupported report version",
        ),
        (
            report.fingerprint_version == crate::SCHEMA_FINGERPRINT_VERSION,
            Code::FingerprintVersion,
            "unsupported fingerprint version",
        ),
        (
            report.namespace == bindings.namespace,
            Code::Namespace,
            "report namespace differs from bindings",
        ),
        (
            report.endpoint_namespace == bindings.endpoint_namespace,
            Code::EndpointNamespace,
            "report endpoint namespace differs from bindings",
        ),
    ] {
        if !valid {
            return Err(error(code, detail.into()));
        }
    }
    Ok(())
}

fn validate_ports(entry: &ReportEntry<'_>, side: ReportPortSide) -> Result<(), ReportError> {
    let bindings = entry.bindings;
    let (input, actual) = match side {
        ReportPortSide::Input => (true, &entry.report.inputs),
        ReportPortSide::Output => (false, &entry.report.outputs),
    };
    let error = |code, name: &str, detail: &str| {
        ReportError::new(code, Some(&bindings.namespace), detail.into()).at(side, name)
    };
    let inputs = bindings
        .inputs
        .iter()
        .filter(|_| input)
        .map(|(name, binding)| (name, &binding.contract, Some(binding.sources.as_slice())));
    let outputs = bindings
        .outputs
        .iter()
        .filter(|_| !input)
        .map(|(name, binding)| (name, &binding.contract, None));
    let declared = inputs.chain(outputs);
    let missing = declared
        .clone()
        .find(|(name, _, _)| !actual.contains_key(*name))
        .map(|(name, _, _)| name);
    let extra = actual.keys().find(|name| match side {
        ReportPortSide::Input => !bindings.inputs.contains_key(*name),
        ReportPortSide::Output => !bindings.outputs.contains_key(*name),
    });
    if let Some(name) = missing.into_iter().chain(extra).min() {
        return Err(error(
            Code::PortSet,
            name,
            "declared and compiled port sets differ",
        ));
    }
    for (name, contract, sources) in declared {
        let port = &actual[name];
        validate_port(port, contract, sources, &bindings.endpoint_namespace, name)
            .map_err(|(code, detail)| error(code, name, detail))?;
    }
    Ok(())
}

type Mismatch = (Code, &'static str);

fn validate_port(
    port: &PortReport,
    contract: &EndpointContract,
    sources: Option<&[EndpointAddress]>,
    namespace: &str,
    name: &str,
) -> Result<(), Mismatch> {
    let endpoint_matches = match (&port.endpoint, sources) {
        (PortEndpoint::Input { sources: actual }, Some(expected)) => actual == expected,
        (PortEndpoint::Output { address }, None) => {
            address.namespace == namespace && address.port == name
        }
        (PortEndpoint::Input { .. }, None) | (PortEndpoint::Output { .. }, Some(_)) => false,
    };
    if !endpoint_matches {
        return Err((Code::Endpoint, "compiled endpoint differs from its binding"));
    }
    if port.contract != *contract {
        return Err((
            Code::Contract,
            "effective contract differs from its declaration",
        ));
    }
    if port.type_name != contract.type_name {
        return Err((Code::Type, "compiled message or request name differs"));
    }
    match (
        contract.kind,
        contract.response.as_ref(),
        port.response.as_ref(),
    ) {
        (PortKind::Stream, None, None) => Ok(()),
        (PortKind::Rpc, Some(expected), Some(response)) if *expected == response.type_name => {
            Ok(())
        }
        (PortKind::Stream | PortKind::Rpc, _, _) => {
            Err((Code::Response, "compiled response shape or name differs"))
        }
    }
}

/// Validate a closed graph of top-level, aggregated compiled module reports.
///
/// Each entry is validated in slice order before duplicate namespaces and graph
/// membership are checked. Edges follow entry order, lexical input order, then
/// declared source order. Owned children must be validated individually and
/// aggregated into the parent report; external sources are never inferred by type.
///
/// # Errors
/// Returns the first invalid report, unsupported member, duplicate namespace, or
/// missing or incompatible exact source output.
pub fn validate_graph(entries: &[ReportEntry<'_>]) -> Result<(), ReportError> {
    if entries.is_empty() {
        return Err(ReportError::new(
            Code::EmptyGraph,
            None,
            "a closed graph requires a module".into(),
        ));
    }
    for entry in entries {
        validate_report(entry.bindings, entry.report)?;
    }
    let modules = index_members(entries)?;
    for entry in entries {
        validate_sources(entry, &modules)?;
    }
    Ok(())
}

fn index_members<'a>(
    entries: &[ReportEntry<'a>],
) -> Result<BTreeMap<&'a str, &'a ModuleReport>, ReportError> {
    let mut modules = BTreeMap::new();
    for entry in entries {
        let bindings = entry.bindings;
        let error = |code, detail| ReportError::new(code, Some(&bindings.namespace), detail);
        if bindings.namespace != bindings.endpoint_namespace {
            return Err(error(
                Code::UnsupportedGraphMember,
                "aggregate an owned child's report into its parent".into(),
            ));
        }
        if modules
            .insert(bindings.namespace.as_str(), entry.report)
            .is_some()
        {
            return Err(error(
                Code::DuplicateNamespace,
                "module namespace is repeated".into(),
            ));
        }
    }
    Ok(modules)
}

fn validate_sources(
    entry: &ReportEntry<'_>,
    modules: &BTreeMap<&str, &ModuleReport>,
) -> Result<(), ReportError> {
    for (name, binding) in &entry.bindings.inputs {
        let input = &entry.report.inputs[name];
        for address in &binding.sources {
            let error = |(code, detail)| {
                ReportError::on_input_edge(code, &entry.bindings.namespace, name, address, detail)
            };
            let source = modules
                .get(address.namespace.as_str())
                .ok_or_else(|| error((Code::MissingSourceModule, "source module is absent")))?;
            let output = source
                .outputs
                .get(&address.port)
                .ok_or_else(|| error((Code::MissingSourcePort, "source output is absent")))?;
            validate_edge(input, output).map_err(error)?;
        }
    }
    Ok(())
}

fn validate_edge(input: &PortReport, output: &PortReport) -> Result<(), Mismatch> {
    if input.type_name != output.type_name {
        return Err((Code::Type, "source message or request name differs"));
    }
    if input.schema != output.schema {
        return Err((
            Code::Schema,
            "source message or request fingerprint differs",
        ));
    }
    if input.contract.kind != output.contract.kind {
        return Err((Code::Policy, "source endpoint kind differs"));
    }
    if input.contract.semantics != output.contract.semantics {
        return Err((Code::Semantics, "source semantic assertions differ"));
    }
    validate_edge_response(input, output)?;
    match (input.contract.replay, output.contract.retention) {
        (Replay::Last, Retention::Volatile) => {
            Err((Code::Policy, "source does not retain replayable samples"))
        }
        (Replay::Live, Retention::Volatile | Retention::Last) | (Replay::Last, Retention::Last) => {
            Ok(())
        }
    }
}

fn validate_edge_response(input: &PortReport, output: &PortReport) -> Result<(), Mismatch> {
    match (&input.response, &output.response) {
        (None, None) => Ok(()),
        (Some(expected), Some(actual)) => {
            if expected.type_name != actual.type_name {
                return Err((Code::Response, "source response name differs"));
            }
            if expected.schema != actual.schema {
                return Err((Code::Schema, "source response fingerprint differs"));
            }
            Ok(())
        }
        (None, Some(_)) | (Some(_), None) => Err((Code::Response, "source response shape differs")),
    }
}

#[cfg(test)]
#[expect(
    clippy::unwrap_used,
    reason = "test fixtures and assertions fail by panicking"
)]
mod tests;
