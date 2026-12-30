use super::{
    ArtifactResource, BTreeMap, BTreeSet, ComponentModule, ExecutableModule, Loader, ModuleError,
    PortAddress, PortSources, ResolvedConnection, check_contract, invalid, resolve_endpoint,
};

pub(super) const FAN_IN_TWICE: &str = "duplicate endpoint in fan-in";

pub(super) struct ConnectedModules {
    pub(super) nodes: Vec<ExecutableModule>,
    pub(super) components: Vec<ComponentModule>,
    pub(super) resources: Vec<ArtifactResource>,
}

impl Loader {
    pub(super) fn reference(
        &self,
        namespace: &str,
        text: &str,
    ) -> Result<PortAddress, ModuleError> {
        let error = |message: &str| ModuleError::Reference {
            module: namespace.to_string(),
            reference: text.to_string(),
            message: message.to_string(),
        };
        let (owner, name) = text
            .split_once('.')
            .ok_or_else(|| error("use sibling.port or in.port"))?;
        if name.contains('.') {
            return Err(error(
                "module shared_types and absolute paths are not public references",
            ));
        }
        let instance = self
            .instances
            .get(namespace)
            .ok_or_else(|| error("unknown module"))?;
        if owner == "in" {
            if !instance.declaration.inputs.contains_key(name) {
                return Err(error("input is not declared"));
            }
            Ok(PortAddress {
                namespace: namespace.to_string(),
                input: true,
                name: name.to_string(),
            })
        } else {
            instance
                .declaration
                .modules
                .get(owner)
                .ok_or_else(|| error("sibling module is not declared"))?;
            let child = self
                .instances
                .get(&format!("{namespace}/{owner}"))
                .ok_or_else(|| error("sibling module is not resolved"))?;
            if !child.declaration.outputs.contains_key(name) {
                return Err(error("sibling output is not declared by its app"));
            }
            Ok(PortAddress {
                namespace: format!("{namespace}/{owner}"),
                input: false,
                name: name.to_string(),
            })
        }
    }

    pub(super) fn connect(
        &self,
        placement: &BTreeMap<String, String>,
        connections: &mut Vec<ResolvedConnection>,
    ) -> Result<ConnectedModules, ModuleError> {
        let mut edges = BTreeMap::new();
        let mut port_types = BTreeMap::new();
        let mut terminals = BTreeMap::new();
        for (namespace, instance) in &self.instances {
            for (name, port) in &instance.declaration.inputs {
                port_types.insert(
                    PortAddress {
                        namespace: namespace.clone(),
                        input: true,
                        name: name.clone(),
                    },
                    port.contract(),
                );
            }
            for (name, port) in &instance.declaration.outputs {
                let address = PortAddress {
                    namespace: namespace.clone(),
                    input: false,
                    name: name.clone(),
                };
                port_types.insert(address.clone(), port.contract());
                if instance.declaration.run.is_some() || instance.declaration.component.is_some() {
                    terminals.insert(address, port.contract());
                } else if let Some(from) = &port.from {
                    let sources = self.references(namespace, &address, from)?;
                    edges.insert(address, sources);
                }
            }
            for (child, call) in &instance.declaration.modules {
                for (name, port) in &call.inputs {
                    let from = port
                        .from
                        .as_ref()
                        .ok_or_else(|| invalid(namespace, "missing input reference"))?;
                    let address = PortAddress {
                        namespace: format!("{namespace}/{child}"),
                        input: true,
                        name: name.clone(),
                    };
                    let sources = self.references(namespace, &address, from)?;
                    edges.insert(address, sources);
                }
            }
        }
        let mut resolved = BTreeMap::new();
        for address in port_types.keys() {
            resolve_endpoint(
                address,
                &edges,
                &terminals,
                &mut BTreeSet::new(),
                &mut resolved,
            )?;
        }
        for destination in edges.keys() {
            let expected = port_types
                .get(destination)
                .ok_or_else(|| invalid(destination.to_string(), "unknown destination"))?;
            for route in &resolved[destination] {
                check_contract(&destination.to_string(), expected, &route.contract)?;
                if destination.input && expected.semantics != route.contract.semantics {
                    return Err(invalid(
                        destination.to_string(),
                        "source semantic assertions differ",
                    ));
                }
            }
        }
        let mut nodes = Vec::new();
        let mut components = Vec::new();
        let mut resources = Vec::new();
        for (namespace, instance) in &self.instances {
            resources.extend(instance.resources(namespace)?);
            if let Some(node) = instance.executable(namespace, &resolved, connections)? {
                nodes.push(node);
            }
            if let Some(spec) = &instance.declaration.component {
                let mut component = spec.clone();
                instance.resolve_config(&mut component.config, namespace)?;
                components.push(ComponentModule {
                    namespace: namespace.clone(),
                    module_dir: instance.dir.clone(),
                    component,
                    host: placement[namespace].clone(),
                    bindings: instance.bindings(namespace, &resolved, connections)?,
                });
            }
        }
        if nodes.is_empty() && components.is_empty() {
            return Err(invalid("deployment", "no executable modules are declared"));
        }
        Ok(ConnectedModules {
            nodes,
            components,
            resources,
        })
    }

    fn references(
        &self,
        namespace: &str,
        at: &PortAddress,
        sources: &PortSources,
    ) -> Result<Vec<PortAddress>, ModuleError> {
        if sources.references().is_empty() {
            return Err(invalid(
                at.to_string(),
                "fan-in requires at least one source",
            ));
        }
        let mut unique = BTreeSet::new();
        sources
            .references()
            .iter()
            .map(|text| {
                let address = self.reference(namespace, text)?;
                if !unique.insert(address.clone()) {
                    return Err(invalid(at.to_string(), FAN_IN_TWICE));
                }
                Ok(address)
            })
            .collect()
    }
}
