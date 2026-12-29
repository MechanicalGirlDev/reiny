//! A version 5 deployment: a root and the leaves it calls, translated into the module
//! declarations that the loader of versions 3 and 4 connects and checks, so that the two
//! mean the same plan.
//!
//! Read here: a root, local sources and leaves. Composites and Git sources are not yet.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use reiny_core::bindings::{EndpointContract, Leaf, LeafImpl};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_yaml::Value;

use super::{
    ComponentHostSpec, ComponentSpec, ComponentTransport, DeploymentPlan, FailurePolicy, Instance,
    Loader, ModuleCall, ModuleError, ModuleManifest, ModuleSource, PortConnection, PortSources,
    PortSpec, ProviderKind, ProviderSpec, RestartPolicy, RunKind, RunSpec, SourceResolver,
    absolute, invalid, manifest_path, validate_manifest, validate_name,
};

/// A version 5 deployment as far as loading takes it.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "version 5 preparation is not there yet")
)]
#[derive(Debug)]
pub(crate) struct Loaded {
    /// What versions 3 and 4 also say. A module of a `cargo` provider has no build yet.
    pub(crate) plan: DeploymentPlan,
    /// The engine id every binary of the deployment has to be built with.
    pub(crate) engine: String,
    /// The engine settings of each executable module that has some, by namespace.
    pub(crate) node_engine_configs: BTreeMap<String, PathBuf>,
    /// The same for each component host, by host name.
    pub(crate) host_engine_configs: BTreeMap<String, PathBuf>,
    /// The profile of each `cargo` provider; the other providers have a `bin_dir`.
    pub(crate) cargo_profiles: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Root {
    #[serde(rename = "version")]
    _version: u32,
    deployment: String,
    #[serde(default)]
    domain: Option<String>,
    #[serde(default)]
    engine: Option<String>,
    #[serde(default)]
    engine_config: Option<PathBuf>,
    #[serde(default)]
    providers: BTreeMap<String, Provider>,
    #[serde(default)]
    hosts: BTreeMap<String, Host>,
    modules: BTreeMap<String, Call>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Provider {
    #[serde(default)]
    bin_dir: Option<PathBuf>,
    #[serde(default)]
    cargo: Option<Cargo>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cargo {
    #[serde(default)]
    profile: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Host {
    bin: String,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    engine_config: Option<PathBuf>,
    #[serde(default)]
    on_failure: Option<FailurePolicy>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    source: Value,
    #[serde(default)]
    r#in: BTreeMap<String, Value>,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    host: Option<String>,
    #[serde(default)]
    restart: Option<RestartPolicy>,
    #[serde(default)]
    on_failure: Option<FailurePolicy>,
    #[serde(default)]
    kind: Option<RunKind>,
    #[serde(default)]
    config: Option<PathBuf>,
    #[serde(default)]
    config_assets: Option<Vec<PathBuf>>,
    #[serde(default)]
    args: Option<Vec<String>>,
    #[serde(default)]
    engine_config: Option<PathBuf>,
}

/// Load the version 5 root at `path`, or that of the directory `path`, and its leaves.
/// Nothing is built and Cargo is not asked.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "no command reads version 5 yet")
)]
pub(crate) fn load(path: &Path) -> Result<Loaded, ModuleError> {
    let path = manifest_path(path)?;
    let root = path
        .parent()
        .ok_or_else(|| invalid(path.display().to_string(), "manifest has no directory"))?
        .to_path_buf();
    let file = path.display().to_string();
    let declared: Root = read_root(&path)?;
    let engine = declared
        .engine
        .clone()
        .filter(|engine| !engine.trim().is_empty())
        .ok_or_else(|| {
            invalid(
                &file,
                "write `engine:` with the id of the engine, e.g. zenoh",
            )
        })?;
    validate_name(&declared.deployment, "deployment")?;
    let domain = declared
        .domain
        .clone()
        .unwrap_or_else(|| declared.deployment.clone());
    validate_name(&domain, "domain")?;

    let mut translation = Translation::new(&root, &file, &declared)?;
    for (name, call) in &declared.modules {
        translation.call(name, call)?;
    }
    for (name, host) in &declared.hosts {
        translation.host(name, host)?;
    }
    translation.finish(path, domain, engine)
}

fn parse_error(path: &Path) -> impl Fn(serde_yaml::Error) -> ModuleError {
    |source| ModuleError::Yaml {
        path: path.to_path_buf(),
        source,
    }
}

/// The file as data, refused if it is of an older version, and its text.
fn read(path: &Path, old: &str) -> Result<(Value, String), ModuleError> {
    let text = std::fs::read_to_string(path).map_err(|source| ModuleError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    // Reading a `Value` first also rejects a key written twice.
    let value: Value = serde_yaml::from_str(&text).map_err(parse_error(path))?;
    match value.get("version").and_then(Value::as_u64) {
        Some(5) => match valueless(&value) {
            // Read as left out, `on_failure: ~` would drop what its author meant to say.
            Some(key) => Err(invalid(
                path.display().to_string(),
                format!("`{key}` has no value: write one or leave the key out"),
            )),
            None => Ok((value, text)),
        },
        Some(version @ (3 | 4)) => Err(invalid(
            path.display().to_string(),
            format!(
                "this file is version {version} and a version 5 deployment reads version 5: \
                 write `version: 5` and {old} (docs/design/manifest-v5.md, sections 5 and 9)"
            ),
        )),
        _ => Err(invalid(path.display().to_string(), "write `version: 5`")),
    }
}

/// The first key, or list entry, that is written without a value.
fn valueless(value: &Value) -> Option<String> {
    let below = |key: &str, value: &Value| {
        if value.is_null() {
            return Some(key.to_owned());
        }
        valueless(value).map(|rest| format!("{key}.{rest}"))
    };
    match value {
        Value::Mapping(map) => map
            .iter()
            .find_map(|(key, value)| below(key.as_str().unwrap_or("?"), value)),
        Value::Sequence(entries) => entries
            .iter()
            .enumerate()
            .find_map(|(index, value)| below(&index.to_string(), value)),
        _ => None,
    }
}

fn typed<T: DeserializeOwned>(path: &Path, text: &str) -> Result<T, ModuleError> {
    serde_yaml::from_str(text).map_err(parse_error(path))
}

fn read_root(path: &Path) -> Result<Root, ModuleError> {
    let (value, text) = read(
        path,
        "move `run`, `in` and `out` to the leaf of each module",
    )?;
    let file = path.display().to_string();
    if value.get("deployment").is_none() {
        return Err(invalid(file, "a root needs `deployment:`"));
    }
    if let Some(key) = ["impl", "in", "out"]
        .into_iter()
        .find(|key| value.get(*key).is_some())
    {
        return Err(invalid(
            file,
            format!(
                "a root has no `{key}`: a root and a leaf are two files, so write it in the \
                 main.yaml of a directory that `modules` calls"
            ),
        ));
    }
    typed(path, &text)
}

fn read_leaf(path: &Path) -> Result<Leaf, ModuleError> {
    let (value, text) = read(
        path,
        "`impl: {bin: ...}` or `impl: {component: ..., revision: ...}` in place of `run` or \
         `component`, with `in` and `out` as before but without `kind`",
    )?;
    let file = path.display().to_string();
    if value.get("deployment").is_some() {
        return Err(invalid(
            file,
            "this is a root; a `source` is a directory with a leaf",
        ));
    }
    if value.get("modules").is_some() {
        return Err(invalid(
            file,
            "composite definitions are not read yet; call each module from the root",
        ));
    }
    typed(path, &text)
}

struct Translation<'a> {
    root: &'a Path,
    file: &'a str,
    declared: &'a Root,
    providers: BTreeMap<String, ProviderSpec>,
    cargo_profiles: BTreeMap<String, String>,
    instances: BTreeMap<String, Instance>,
    calls: BTreeMap<String, ModuleCall>,
    hosts: BTreeMap<String, ComponentHostSpec>,
    placement: BTreeMap<String, String>,
    node_engine_configs: BTreeMap<String, PathBuf>,
    host_engine_configs: BTreeMap<String, PathBuf>,
}

impl<'a> Translation<'a> {
    fn new(root: &'a Path, file: &'a str, declared: &'a Root) -> Result<Self, ModuleError> {
        let mut providers = BTreeMap::new();
        let mut cargo_profiles = BTreeMap::new();
        for (name, provider) in &declared.providers {
            validate_name(name, "provider")?;
            let bin_dir = match (&provider.bin_dir, &provider.cargo) {
                (Some(bin_dir), None) => bin_dir.as_path(),
                (None, Some(cargo)) => {
                    let profile = cargo.profile.as_deref().unwrap_or("release");
                    cargo_profiles.insert(name.clone(), profile.to_owned());
                    Path::new(".")
                }
                _ => {
                    return Err(invalid(
                        file,
                        format!("providers.{name} needs exactly one of bin_dir or cargo"),
                    ));
                }
            };
            let spec = ProviderSpec {
                kind: ProviderKind::Process,
                bin_dir: absolute(root, bin_dir),
                zenoh_config: None,
                connect: Vec::new(),
            };
            providers.insert(name.clone(), spec);
        }
        Ok(Self {
            root,
            file,
            declared,
            providers,
            cargo_profiles,
            instances: BTreeMap::new(),
            calls: BTreeMap::new(),
            hosts: BTreeMap::new(),
            placement: BTreeMap::new(),
            node_engine_configs: BTreeMap::new(),
            host_engine_configs: BTreeMap::new(),
        })
    }

    fn error(&self, message: String) -> ModuleError {
        invalid(self.file, message)
    }

    /// The provider that `at.provider` names, or the only one there is.
    fn provider(&self, at: &str, written: Option<&String>) -> Result<String, ModuleError> {
        let names = self.providers.keys().cloned().collect::<Vec<_>>();
        match written {
            Some(name) if self.providers.contains_key(name) => Ok(name.clone()),
            Some(name) => Err(self.error(format!(
                "{at}.provider names the unknown provider `{name}`; write one of: {}",
                names.join(", ")
            ))),
            None if names.len() == 1 => Ok(names[0].clone()),
            None => Err(self.error(format!(
                "{at} needs `provider:`; write one of the entries of `providers`: {}",
                names.join(", ")
            ))),
        }
    }

    fn engine_config(&self, written: Option<&PathBuf>) -> Option<PathBuf> {
        written
            .or(self.declared.engine_config.as_ref())
            .map(|path| absolute(self.root, path))
    }

    fn call(&mut self, name: &str, call: &Call) -> Result<(), ModuleError> {
        validate_name(name, "module")?;
        let at = format!("modules.{name}");
        let source = match &call.source {
            Value::String(source) => absolute(self.root, Path::new(source)),
            Value::Mapping(_) => {
                return Err(self.error(format!(
                    "{at}.source: Git sources are not read yet; write a directory"
                )));
            }
            _ => return Err(self.error(format!("{at}.source must be a directory"))),
        };
        let dir = std::fs::canonicalize(&source)
            .map_err(|error| self.error(format!("{at}.source: {}: {error}", source.display())))?;
        let leaf_path = dir.join("main.yaml");
        let leaf = read_leaf(&leaf_path)?;
        self.connections(&at, call, &leaf, &leaf_path)?;

        let namespace = format!("{}/{name}", self.declared.deployment);
        let mut manifest = manifest(3);
        manifest.inputs = ports(&leaf.inputs);
        manifest.outputs = ports(&leaf.outputs);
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
                manifest.owned_children = owned_children;
                let run = self.run(&at, &namespace, call, &leaf_path)?;
                manifest.run = Some(RunSpec {
                    bin,
                    companions,
                    config,
                    config_assets,
                    ..run
                });
            }
            LeafImpl::Component {
                component,
                revision,
            } => {
                let host = self.assigned_host(&at, call)?;
                self.placement.insert(namespace.clone(), host);
                manifest.version = 4;
                manifest.component = Some(ComponentSpec {
                    factory: component,
                    factory_revision: revision,
                    config,
                    config_assets,
                });
            }
        }
        self.insert(namespace, dir, manifest, &leaf_path)?;
        self.calls.insert(
            name.to_owned(),
            ModuleCall {
                source: ModuleSource::Local(source),
                providers: BTreeMap::new(),
                inputs: self.sources(&at, call)?,
                outputs: BTreeMap::new(),
                config: None,
                config_assets: None,
                args: None,
            },
        );
        Ok(())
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
        let provider = self.provider(at, call.provider.as_ref())?;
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
        leaf: &Leaf,
        leaf_path: &Path,
    ) -> Result<(), ModuleError> {
        let written: BTreeSet<_> = call.r#in.keys().collect();
        let declared: BTreeSet<_> = leaf.inputs.keys().collect();
        if written == declared {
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
            leaf_path.display(),
            list(declared.difference(&written).collect()),
            list(written.difference(&declared).collect()),
        )))
    }

    /// `port: child.port`, or a list of two or more of them.
    fn sources(
        &self,
        at: &str,
        call: &Call,
    ) -> Result<BTreeMap<String, PortConnection>, ModuleError> {
        call.r#in
            .iter()
            .map(|(port, value)| {
                let from = match value {
                    Value::String(source) => Some(PortSources::One(source.clone())),
                    Value::Sequence(sources) if sources.len() >= 2 => sources
                        .iter()
                        .map(|source| source.as_str().map(str::to_owned))
                        .collect::<Option<Vec<_>>>()
                        .map(PortSources::Many),
                    _ => None,
                };
                let from = from.ok_or_else(|| {
                    self.error(format!(
                        "{at}.in.{port}: write `{port}: child.port`, or a list of two or more"
                    ))
                })?;
                let connection = PortConnection {
                    type_name: String::new(),
                    from: Some(from),
                };
                Ok((port.clone(), connection))
            })
            .collect()
    }

    /// Keep an instance after the checks that all versions share.
    fn insert(
        &mut self,
        namespace: String,
        dir: PathBuf,
        manifest: ModuleManifest,
        leaf_path: &Path,
    ) -> Result<(), ModuleError> {
        validate_manifest(&namespace, &manifest, &self.providers, false)
            .map_err(|error| invalid(leaf_path.display().to_string(), error.to_string()))?;
        let providers = self.providers.clone();
        self.instances.insert(
            namespace,
            Instance {
                dir,
                manifest,
                providers,
            },
        );
        Ok(())
    }

    fn host(&mut self, name: &str, host: &Host) -> Result<(), ModuleError> {
        let provider = self.provider(&format!("hosts.{name}"), host.provider.as_ref())?;
        if let Some(engine_config) = self.engine_config(host.engine_config.as_ref()) {
            self.host_engine_configs
                .insert(name.to_owned(), engine_config);
        }
        self.hosts.insert(
            name.to_owned(),
            ComponentHostSpec {
                provider,
                bin: host.bin.clone(),
                transport: ComponentTransport::default(),
                build: None,
                restart: RestartPolicy::default(),
                on_failure: host.on_failure.unwrap_or_default(),
            },
        );
        Ok(())
    }

    fn finish(
        mut self,
        root_manifest: PathBuf,
        domain: String,
        engine: String,
    ) -> Result<Loaded, ModuleError> {
        let deployment = self.declared.deployment.clone();
        let hosted = !self.hosts.is_empty() || !self.placement.is_empty();
        let mut declared = manifest(if hosted { 4 } else { 3 });
        declared.deployment = Some(deployment.clone());
        declared.modules = std::mem::take(&mut self.calls);
        declared.component_hosts = hosted.then(|| std::mem::take(&mut self.hosts));
        declared.placement = hosted.then(|| std::mem::take(&mut self.placement));
        let file = self.file.to_owned();
        let named = |error: ModuleError| invalid(&file, error.to_string());
        validate_manifest(&deployment, &declared, &self.providers, true).map_err(named)?;
        self.instances.insert(
            deployment.clone(),
            Instance {
                dir: self.root.to_path_buf(),
                manifest: declared,
                providers: self.providers,
            },
        );
        let mut resolver = SourceResolver::open(self.root, false)?;
        resolver.manifest = Some(root_manifest.clone());
        let loader = Loader {
            resolver,
            instances: self.instances,
            source_stack: Vec::new(),
        };
        let plan = loader
            .assemble(self.root.to_path_buf(), root_manifest, deployment, domain)
            .map_err(named)?;
        Ok(Loaded {
            plan,
            engine,
            node_engine_configs: self.node_engine_configs,
            host_engine_configs: self.host_engine_configs,
            cargo_profiles: self.cargo_profiles,
        })
    }
}

fn manifest(version: u32) -> ModuleManifest {
    ModuleManifest {
        version,
        deployment: None,
        domain: None,
        providers: BTreeMap::new(),
        modules: BTreeMap::new(),
        run: None,
        component: None,
        component_hosts: None,
        placement: None,
        build: None,
        inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
        resources: BTreeMap::new(),
        owned_children: BTreeMap::new(),
    }
}

fn ports(ports: &BTreeMap<String, EndpointContract>) -> BTreeMap<String, PortSpec> {
    ports
        .iter()
        .map(|(name, contract)| {
            let port = PortSpec {
                semantics: contract.semantics.clone(),
                type_name: contract.type_name.clone(),
                from: None,
                kind: contract.kind,
                response: contract.response.clone(),
                qos: contract.qos,
                retention: contract.retention,
                replay: contract.replay,
                buffer: contract.buffer,
            };
            (name.clone(), port)
        })
        .collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
