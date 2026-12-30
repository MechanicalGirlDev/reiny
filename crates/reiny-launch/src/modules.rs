//! Strict module manifests and engine-neutral endpoint resolution.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use reiny_core::bindings::{
    EndpointAddress, EndpointContract, InputBinding, MODULE_BINDINGS_VERSION,
    MODULE_MANIFEST_VERSION, ModuleBindings, OutputBinding, PortDelegation, PortKind, QosProfile,
    ReceiveBuffer, Replay, Retention,
};
use serde::{Deserialize, Serialize};

use crate::acquire::{GitSource, SourceResolver};
use crate::artifacts::BuildSpec;

mod bindings;
mod connect;
mod declaration;
mod hosted;
mod load;
mod manifest;
mod model;
mod placement;
mod plan;
mod types;
mod v5;
mod validation;

use declaration::Declaration;
pub(crate) use hosted::{
    ComponentHost, ComponentHostSpec, ComponentModule, ComponentSpec, ComponentTransport,
};
pub use manifest::ModuleManifest;
pub use model::*;
pub use plan::check_manifest;
pub use types::*;
use validation::{validate_definition, validate_module};

#[derive(Clone)]
struct ResolvedRoute {
    source: PortAddress,
    via: Vec<PortAddress>,
    contract: EndpointContract,
}

impl std::fmt::Display for PortAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}.{}.{}",
            self.namespace,
            if self.input { "in" } else { "out" },
            self.name
        )
    }
}

struct Instance {
    dir: PathBuf,
    declaration: Declaration,
    providers: BTreeMap<String, ProviderSpec>,
}

struct Loader {
    resolver: SourceResolver,
    instances: BTreeMap<String, Instance>,
    source_stack: Vec<PathBuf>,
}

/// Where the move from versions 3 and 4 is described. Every refusal of such a file names it.
/// Shared with `reiny-cli`, not part of the API.
#[doc(hidden)]
pub const MIGRATION: &str = "\"Moving from versions 3 and 4 to version 5\" in \
     https://github.com/MechanicalGirlDev/reiny/blob/main/CHANGELOG.md";

/// The names a directory's deployment root may have, the preferred first.
/// Shared with `reiny-cli`, not part of the API.
#[doc(hidden)]
pub const ROOT_MANIFESTS: [&str; 2] = ["deployment.yaml", "main.yaml"];

/// The manifest that `directory` stands for: its `deployment.yaml`, else its `main.yaml`,
/// else none. Two that both declare a deployment are refused.
/// Shared with `reiny-cli`, not part of the API.
#[doc(hidden)]
pub fn root_manifest(directory: &Path) -> Result<Option<PathBuf>, ModuleError> {
    let [preferred, other] = ROOT_MANIFESTS.map(|name| directory.join(name));
    if !preferred.is_file() {
        return Ok(other.is_file().then_some(other));
    }
    // An unreadable file declares nothing here; loading the selected one says why, unless
    // the other one is a root and the selected one only shares its name.
    let declares = |path: &Path| {
        std::fs::read_to_string(path).is_ok_and(|text| {
            serde_yaml::from_str::<serde_yaml::Value>(&text)
                .is_ok_and(|value| value.get("deployment").is_some())
        })
    };
    let other_declares = declares(&other);
    if other_declares && !declares(&preferred) {
        return Err(invalid(
            directory.display().to_string(),
            format!(
                "{} is read first and requires deployment, which it does not declare or it \
                 cannot be read; fix it, or name {} to load it",
                preferred.display(),
                other.display()
            ),
        ));
    }
    if declares(&preferred) && other_declares {
        return Err(invalid(
            directory.display().to_string(),
            format!(
                "both {} and {} declare a deployment; name one of them",
                preferred.display(),
                other.display()
            ),
        ));
    }
    Ok(Some(preferred))
}

fn manifest_path(path: &Path) -> Result<PathBuf, ModuleError> {
    let path = if path.is_dir() {
        // Without either, reading `main.yaml` says what is missing.
        root_manifest(path)?.unwrap_or_else(|| path.join("main.yaml"))
    } else {
        path.to_path_buf()
    };
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let directory = std::fs::canonicalize(directory).map_err(|source| ModuleError::Io {
        path: directory.to_path_buf(),
        source,
    })?;
    Ok(directory.join(
        path.file_name()
            .ok_or_else(|| invalid(path.display().to_string(), "manifest path has no filename"))?,
    ))
}

/// `bundle` gives every executable a provider slot of its own that starts with this.
/// Shared with `reiny-cli`, not part of the API.
#[doc(hidden)]
pub const BUNDLE_SLOT_PREFIX: &str = "__bundle_";

fn read_manifest(path: &Path) -> Result<ModuleManifest, ModuleError> {
    let text = std::fs::read_to_string(path).map_err(|source| ModuleError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    // A typed map keeps the last of two equal keys; reading a `Value` first rejects them.
    serde_yaml::from_str::<serde_yaml::Value>(&text)
        .and_then(|_| serde_yaml::from_str(&text))
        .map_err(|source| ModuleError::Yaml {
            path: path.to_path_buf(),
            source,
        })
}

fn invalid(module: impl Into<String>, message: impl Into<String>) -> ModuleError {
    ModuleError::Invalid {
        module: module.into(),
        message: message.into(),
    }
}

fn validate_name(name: &str, kind: &str) -> Result<(), ModuleError> {
    if !reiny_core::bindings::is_manifest_name(name) {
        return Err(invalid(
            name,
            format!("invalid {kind} name; use letters, digits, '_' or '-'"),
        ));
    }
    Ok(())
}

fn validate_port_names(ports: &BTreeMap<String, PortSpec>) -> Result<(), ModuleError> {
    for name in ports.keys() {
        validate_name(name, "port")?;
    }
    Ok(())
}

fn absolute(base: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    }
}

fn check_type(port: &str, expected: &PortSpec, actual: &PortConnection) -> Result<(), ModuleError> {
    if actual.type_name.is_empty() || expected.type_name == actual.type_name {
        Ok(())
    } else {
        Err(ModuleError::TypeMismatch {
            port: port.to_string(),
            expected: expected.type_name.clone(),
            actual: actual.type_name.clone(),
        })
    }
}

fn resolve_endpoint(
    address: &PortAddress,
    edges: &BTreeMap<PortAddress, Vec<PortAddress>>,
    terminals: &BTreeMap<PortAddress, EndpointContract>,
    active: &mut BTreeSet<PortAddress>,
    resolved: &mut BTreeMap<PortAddress, Vec<ResolvedRoute>>,
) -> Result<Vec<ResolvedRoute>, ModuleError> {
    if let Some(routes) = resolved.get(address) {
        return Ok(routes.clone());
    }
    let mut routes = Vec::new();
    if let Some(contract) = terminals.get(address) {
        routes.push(ResolvedRoute {
            source: address.clone(),
            via: Vec::new(),
            contract: contract.clone(),
        });
    } else {
        if !active.insert(address.clone()) {
            return Err(ModuleError::Cycle(address.to_string()));
        }
        let sources = edges
            .get(address)
            .ok_or_else(|| invalid(address.to_string(), "port has no executable publisher"))?;
        for source in sources {
            for mut route in resolve_endpoint(source, edges, terminals, active, resolved)? {
                if source != &route.source {
                    route.via.insert(0, source.clone());
                }
                routes.push(route);
            }
        }
        active.remove(address);
    }
    resolved.insert(address.clone(), routes.clone());
    Ok(routes)
}

fn validate_connection(namespace: &str, port: &PortSpec) -> Result<(), ModuleError> {
    if !port.semantics.is_empty()
        || port.kind != PortKind::Stream
        || port.response.is_some()
        || port.qos != QosProfile::Default
        || port.retention != Retention::Volatile
        || port.replay != Replay::Live
        || port.buffer != ReceiveBuffer::Fifo
    {
        return Err(invalid(
            namespace,
            "callers connect app-owned endpoints; they cannot redefine endpoint policy",
        ));
    }
    Ok(())
}

pub(crate) fn validate_contract(
    namespace: &str,
    contract: &EndpointContract,
    input: bool,
) -> Result<(), ModuleError> {
    contract
        .validate(input)
        .map_err(|error| invalid(namespace, error.to_string()))
}

fn check_contract(
    port: &str,
    expected: &EndpointContract,
    actual: &EndpointContract,
) -> Result<(), ModuleError> {
    if !expected.type_name.is_empty()
        && (expected.type_name != actual.type_name
            || expected.kind != actual.kind
            || expected.response != actual.response)
    {
        return Err(ModuleError::TypeMismatch {
            port: port.to_string(),
            expected: format!(
                "{:?} {} {:?}",
                expected.kind, expected.type_name, expected.response
            ),
            actual: format!(
                "{:?} {} {:?}",
                actual.kind, actual.type_name, actual.response
            ),
        });
    }
    Ok(())
}
