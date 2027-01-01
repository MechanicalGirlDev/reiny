//! One call and everything below it: a leaf becomes one module declaration, a composite
//! one for itself and one for each of its calls.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use reiny_core::bindings::{EndpointContract, Leaf, LeafImpl, PortKind};
use serde_yaml::Value;

use super::grammar::{Call, Composite, Definition, read_definition};
use super::{Scope, Translation};
use crate::modules::{
    ComponentSpec, Declaration, Instance, ModuleError, PortSources, PortSpec, RosModule, RunSpec,
    UndeclaredTopics, absolute, invalid, validate_module, validate_name,
};

impl Translation<'_> {
    /// Read what a call names and keep its instances.
    pub(super) fn call(
        &mut self,
        name: &str,
        call: &Call,
    ) -> Result<BTreeMap<String, PortSources>, ModuleError> {
        validate_name(name, "module")?;
        let at = format!("modules.{name}");
        if self.scope.root_call.is_some() {
            self.only(
                &at,
                call,
                &[],
                "a call in a composite may write only source and in",
            )?;
        }
        let namespace = format!("{}/{name}", self.scope.namespace);
        let (dir, checkout) = self.source(&at, &namespace, &call.source)?;
        let path = dir.join("main.yaml");
        if self.open.contains(&path) {
            return Err(self.error(format!(
                "{at}.source leads back to {}, which is being read; a definition cannot call \
                 itself",
                path.display()
            )));
        }
        // Before the file is read, so that its errors are known to be of a fetched one.
        if let Some(checkout) = &checkout {
            self.checkouts.insert(namespace.clone(), checkout.clone());
        }
        let definition = read_definition(&path).map_err(|error| match error {
            ModuleError::Yaml { path, source } => invalid(
                path.display().to_string(),
                format!("{at} ({namespace}): {source}"),
            ),
            error => error,
        })?;
        self.files.insert(namespace.clone(), path.clone());
        match definition {
            Definition::Leaf(leaf) => {
                self.connections(&at, call, &leaf.inputs.keys().collect(), &path)?;
                self.leaf(&at, namespace, call, leaf, dir, &path)?;
            }
            Definition::Composite(composite) => {
                self.connections(&at, call, &BTreeSet::new(), &path)?;
                let scope = Scope {
                    file: path,
                    dir,
                    namespace,
                    checkout,
                    root_call: self
                        .scope
                        .root_call
                        .clone()
                        .or_else(|| Some(name.to_owned())),
                    provider: self.scope.provider.clone(),
                };
                self.composite(&at, call, &composite, scope)?;
            }
        }
        self.sources(&at, call)
    }

    /// Refuse the keys of a call that do not apply where it is written.
    fn only(&self, at: &str, call: &Call, allowed: &[&str], why: &str) -> Result<(), ModuleError> {
        let written = [
            ("provider", call.provider.is_some()),
            ("restart", call.restart.is_some()),
            ("on_failure", call.on_failure.is_some()),
            ("kind", call.kind.is_some()),
            ("config", call.config.is_some()),
            ("config_assets", call.config_assets.is_some()),
            ("args", call.args.is_some()),
            ("engine_config", call.engine_config.is_some()),
            ("host", call.host.is_some()),
            ("undeclared_topics", call.undeclared_topics.is_some()),
        ];
        match written
            .iter()
            .find(|(key, written)| *written && !allowed.contains(key))
        {
            Some((key, _)) => Err(self.error(format!(
                "{at}.{key} is not allowed: {why}. Remove it, or call the module from the root \
                 to set it"
            ))),
            None => Ok(()),
        }
    }

    fn composite(
        &mut self,
        at: &str,
        call: &Call,
        composite: &Composite,
        mut scope: Scope,
    ) -> Result<(), ModuleError> {
        let of_root = self.scope.root_call.is_none();
        if of_root {
            let why = format!(
                "{} is a composite, to which only source and provider apply",
                scope.file.display()
            );
            self.only(at, call, &["provider"], &why)?;
            if call.provider.is_some() {
                scope.provider = Some(self.provider(at, call.provider.as_ref())?);
            }
        }
        if composite.modules.is_empty() {
            return Err(invalid(
                scope.file.display().to_string(),
                "write at least one call under `modules`",
            ));
        }
        let namespace = scope.namespace.clone();
        let (dir, path) = (scope.dir.clone(), scope.file.clone());
        self.open.push(path.clone());
        let outer = std::mem::replace(&mut self.scope, scope);
        let mut declaration = Declaration::default();
        for (name, call) in &composite.modules {
            let call = self.call(name, call)?;
            declaration.modules.insert(name.clone(), call);
        }
        for (port, written) in &composite.out {
            declaration
                .outputs
                .insert(port.clone(), self.forwarded(&namespace, port, written)?);
        }
        self.scope = outer;
        self.open.pop();
        self.insert(namespace, dir, declaration, &path)
    }

    /// One `out` of a composite, which only forwards. Called while its file is the scope.
    fn forwarded(
        &self,
        namespace: &str,
        port: &str,
        written: &Value,
    ) -> Result<PortSpec, ModuleError> {
        let from = port_sources(written).ok_or_else(|| {
            self.error(format!(
                "out.{port}: write `{port}: child.port`, or a list of two or more"
            ))
        })?;
        if let PortSources::Many(references) = &from
            && references
                .iter()
                .any(|reference| self.is_rpc(namespace, reference))
        {
            return Err(self.error(format!(
                "out.{port}: an RPC output names one server; write one `child.port`, not a list"
            )));
        }
        Ok(PortSpec {
            contract: EndpointContract::default(),
            from: Some(from),
        })
    }

    /// Whether the `child.port` below `namespace` ends at an RPC server. A wrong reference
    /// is left to the connection check.
    fn is_rpc(&self, namespace: &str, reference: &str) -> bool {
        let Some((child, port)) = reference.split_once('.') else {
            return false;
        };
        let namespace = format!("{namespace}/{child}");
        let port = self
            .instances
            .get(&namespace)
            .and_then(|instance| instance.declaration.outputs.get(port));
        port.is_some_and(|port| match &port.from {
            Some(from) => from
                .references()
                .iter()
                .any(|reference| self.is_rpc(&namespace, reference)),
            None => port.contract.kind == PortKind::Rpc,
        })
    }

    fn leaf(
        &mut self,
        at: &str,
        namespace: String,
        call: &Call,
        leaf: Leaf,
        dir: PathBuf,
        leaf_path: &Path,
    ) -> Result<(), ModuleError> {
        let mut declaration = Declaration {
            inputs: ports(&leaf.inputs),
            outputs: ports(&leaf.outputs),
            ..Declaration::default()
        };
        if leaf.ros.is_none() && call.undeclared_topics.is_some() {
            return Err(self.error(format!(
                "{at}.undeclared_topics requires a ROS leaf; {} has no ros key",
                leaf_path.display()
            )));
        }
        if leaf.ros.is_some() {
            for (key, written) in [
                ("host", call.host.is_some()),
                ("config", call.config.is_some()),
                ("config_assets", call.config_assets.is_some()),
            ] {
                if written {
                    return Err(self.error(format!(
                        "{at}.{key} is not supported for a ROS leaf ({})",
                        leaf_path.display()
                    )));
                }
            }
        }
        // Paths of a call are the root's; `config_assets` stay beside the chosen config.
        let config = call
            .config
            .as_ref()
            .map(|config| absolute(self.root, config));
        if let Some(config) = config.as_ref().filter(|config| !config.is_file()) {
            return Err(self.error(format!(
                "{at}.config: configuration file not found: {}",
                config.display()
            )));
        }
        let config_assets = call.config_assets.clone().unwrap_or_default();
        match leaf.implementation {
            LeafImpl::Bin {
                bin,
                companions,
                owned_children,
            } => {
                declaration.owned_children = owned_children;
                let run = self.run(at, &namespace, call, leaf_path)?;
                declaration.run = Some(RunSpec {
                    bin,
                    companions,
                    config,
                    config_assets,
                    ros: leaf.ros.map(|topics| RosModule {
                        topics,
                        undeclared_topics: if call.undeclared_topics.is_some() {
                            UndeclaredTopics::Open
                        } else {
                            UndeclaredTopics::Strict
                        },
                    }),
                    ..run
                });
            }
            LeafImpl::Component {
                component,
                revision,
            } => {
                if self.scope.root_call.is_some() {
                    return Err(self.error(format!(
                        "{namespace}: a component inside a composite cannot be placed; call it \
                         from the root"
                    )));
                }
                let host = self.assigned_host(at, call)?;
                self.placement.insert(namespace.clone(), host);
                declaration.component = Some(ComponentSpec {
                    factory: component,
                    factory_revision: revision,
                    config,
                    config_assets,
                });
            }
        }
        self.insert(namespace, dir, declaration, leaf_path)
    }

    /// What a call of a binary says about running it.
    fn run(
        &mut self,
        at: &str,
        namespace: &str,
        call: &Call,
        leaf_path: &Path,
    ) -> Result<RunSpec, ModuleError> {
        if call.host.is_some() {
            return Err(self.error(format!(
                "{at}.host is for a component and {} is a binary; remove `host`",
                leaf_path.display()
            )));
        }
        let written = call.provider.as_ref().or(self.scope.provider.as_ref());
        let provider = self.provider(at, written)?;
        if let Some(engine_config) = self.engine_config(call.engine_config.as_ref()) {
            self.node_engine_configs
                .insert(namespace.to_owned(), engine_config);
        }
        Ok(RunSpec {
            kind: call.kind.unwrap_or_default(),
            provider,
            bin: String::new(),
            companions: Vec::new(),
            config: None,
            config_assets: Vec::new(),
            args: call.args.clone().unwrap_or_default(),
            restart: call.restart.unwrap_or_default(),
            on_failure: call.on_failure.unwrap_or_default(),
            ros: None,
        })
    }

    /// The host of a call of a component, which may say nothing that is a fact of a host.
    fn assigned_host(&self, at: &str, call: &Call) -> Result<String, ModuleError> {
        for (key, written) in [
            ("provider", call.provider.is_some()),
            ("restart", call.restart.is_some()),
            ("on_failure", call.on_failure.is_some()),
            ("kind", call.kind.is_some()),
            ("args", call.args.is_some()),
            ("engine_config", call.engine_config.is_some()),
        ] {
            if written {
                return Err(self.error(format!(
                    "{at}.{key} does not apply to a component; it is a fact of its host, so \
                     write it in `hosts` or remove it"
                )));
            }
        }
        let host = call.host.as_ref().ok_or_else(|| {
            self.error(format!(
                "{at} is a component and needs `host:` with an entry of `hosts`"
            ))
        })?;
        if !self.declared.hosts.contains_key(host) {
            return Err(self.error(format!(
                "{at}.host names the unknown host `{host}`; declare it in `hosts`"
            )));
        }
        Ok(host.clone())
    }

    /// `in` of a call connects exactly the inputs of its leaf.
    fn connections(
        &self,
        at: &str,
        call: &Call,
        declared: &BTreeSet<&String>,
        definition: &Path,
    ) -> Result<(), ModuleError> {
        let written: BTreeSet<_> = call.r#in.keys().collect();
        if written == *declared {
            return Ok(());
        }
        let list = |names: Vec<&&String>| {
            names
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        Err(self.error(format!(
            "{at}.in must connect exactly the inputs of {}: add [{}], remove [{}]",
            definition.display(),
            list(declared.difference(&written).collect()),
            list(written.difference(declared).collect()),
        )))
    }

    /// `port: child.port`, or a list of two or more of them.
    fn sources(&self, at: &str, call: &Call) -> Result<BTreeMap<String, PortSources>, ModuleError> {
        call.r#in
            .iter()
            .map(|(port, value)| {
                let from = port_sources(value).ok_or_else(|| {
                    self.error(format!(
                        "{at}.in.{port}: write `{port}: child.port`, or a list of two or more"
                    ))
                })?;
                Ok((port.clone(), from))
            })
            .collect()
    }

    /// Keep an instance after the checks that all versions share.
    fn insert(
        &mut self,
        namespace: String,
        dir: PathBuf,
        declaration: Declaration,
        definition: &Path,
    ) -> Result<(), ModuleError> {
        validate_module(&namespace, &declaration, &self.providers)
            .map_err(|error| invalid(definition.display().to_string(), error.to_string()))?;
        let providers = self.providers.clone();
        self.instances.insert(
            namespace,
            Instance {
                dir,
                declaration,
                providers,
            },
        );
        Ok(())
    }
}

/// `child.port`, or a list of two or more of them.
fn port_sources(written: &Value) -> Option<PortSources> {
    match written {
        Value::String(source) => Some(PortSources::One(source.clone())),
        Value::Sequence(sources) if sources.len() >= 2 => sources
            .iter()
            .map(|source| source.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
            .map(PortSources::Many),
        _ => None,
    }
}

fn ports(ports: &BTreeMap<String, EndpointContract>) -> BTreeMap<String, PortSpec> {
    ports
        .iter()
        .map(|(name, contract)| {
            let port = PortSpec {
                contract: contract.clone(),
                from: None,
            };
            (name.clone(), port)
        })
        .collect()
}
