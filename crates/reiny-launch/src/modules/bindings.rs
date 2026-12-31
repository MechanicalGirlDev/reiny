use super::{
    BTreeMap, EndpointAddress, ExecutableModule, InputBinding, Instance, MODULE_BINDINGS_VERSION,
    ModuleBindings, ModuleError, OutputBinding, PathBuf, PortAddress, PortKind, Replay,
    ResolvedConnection, ResolvedRoute, Retention, absolute, invalid,
};

pub(super) const ONE_ENDPOINT: &str = "RPC inputs require exactly one endpoint";
pub(super) const REPLAY_LAST: &str = "replay last requires retained output";
pub(super) const ALIASED: &str = "multiple aliases resolve to the same publisher";

impl Instance {
    pub(super) fn bindings(
        &self,
        namespace: &str,
        resolved: &BTreeMap<PortAddress, Vec<ResolvedRoute>>,
        connections: &mut Vec<ResolvedConnection>,
    ) -> Result<ModuleBindings, ModuleError> {
        let mut inputs = BTreeMap::new();
        for (name, port) in &self.declaration.inputs {
            let address = PortAddress {
                namespace: namespace.to_string(),
                input: true,
                name: name.clone(),
            };
            let endpoints = &resolved[&address];
            let contract = port.contract.clone();
            if contract.kind == PortKind::Rpc && endpoints.len() != 1 {
                return Err(invalid(address.to_string(), ONE_ENDPOINT));
            }
            let mut sources = Vec::new();
            for route in endpoints {
                if contract.replay == Replay::Last && route.contract.retention != Retention::Last {
                    return Err(invalid(address.to_string(), REPLAY_LAST));
                }
                let source = EndpointAddress {
                    namespace: route.source.namespace.clone(),
                    port: route.source.name.clone(),
                };
                if sources.contains(&source) {
                    return Err(invalid(address.to_string(), ALIASED));
                }
                sources.push(source);
                connections.push(ResolvedConnection {
                    source: route.source.clone(),
                    destination: address.clone(),
                    via: route.via.clone(),
                    contract: route.contract.clone(),
                });
            }
            inputs.insert(name.clone(), InputBinding { sources, contract });
        }
        let outputs = self
            .declaration
            .outputs
            .iter()
            .map(|(name, port)| {
                (
                    name.clone(),
                    OutputBinding {
                        contract: port.contract.clone(),
                    },
                )
            })
            .collect();
        Ok(ModuleBindings {
            version: MODULE_BINDINGS_VERSION,
            namespace: namespace.to_string(),
            endpoint_namespace: namespace.to_string(),
            inputs,
            outputs,
            children: self.declaration.owned_children.clone(),
            executables: self
                .declaration
                .run
                .iter()
                .flat_map(|run| {
                    std::iter::once(run.bin.clone()).chain(run.companions.iter().cloned())
                })
                .collect(),
        })
    }

    pub(super) fn executable(
        &self,
        namespace: &str,
        resolved: &BTreeMap<PortAddress, Vec<ResolvedRoute>>,
        connections: &mut Vec<ResolvedConnection>,
    ) -> Result<Option<ExecutableModule>, ModuleError> {
        let Some(run) = &self.declaration.run else {
            return Ok(None);
        };
        let mut run = run.clone();
        self.resolve_config(&mut run.config, namespace)?;
        let provider = self
            .providers
            .get(&run.provider)
            .ok_or_else(|| invalid(namespace, "unknown executable provider"))?
            .clone();
        Ok(Some(ExecutableModule {
            engine_config: None,
            namespace: namespace.to_string(),
            module_dir: self.dir.clone(),
            run,
            build: None,
            provider,
            bindings: self.bindings(namespace, resolved, connections)?,
        }))
    }

    pub(super) fn resolve_config(
        &self,
        config: &mut Option<PathBuf>,
        namespace: &str,
    ) -> Result<(), ModuleError> {
        if let Some(config) = config {
            *config = absolute(&self.dir, config);
            if !config.is_file() {
                return Err(invalid(
                    namespace,
                    format!("configuration file not found: {}", config.display()),
                ));
            }
        }
        Ok(())
    }
}
