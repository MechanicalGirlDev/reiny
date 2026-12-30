//! A version 5 deployment: a root and the leaves it calls, translated into the module
//! declarations that the loader of versions 3 and 4 connects and checks, so that the two
//! mean the same plan.
//!
//! `grammar` reads the files, `source` finds what a `source` names, `calls` says what a
//! call means, `explain` says where a shared check failed; this module does the root.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

mod calls;
mod explain;
mod grammar;
mod source;

use grammar::{Host, Root, read_root};

use super::{
    ComponentHostSpec, ComponentTransport, DeploymentPlan, Instance, Loader, ModuleCall,
    ModuleError, ModuleManifest, ProviderKind, ProviderSpec, RestartPolicy, SourceResolver,
    absolute, invalid, manifest_path, validate_manifest, validate_name,
};
use crate::CancelToken;

/// A version 5 deployment as far as loading takes it.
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
    /// The root of the Git checkout of each instance that is in one, by namespace.
    pub(crate) checkouts: BTreeMap<String, PathBuf>,
}

/// The file whose calls are being read.
struct Scope {
    file: PathBuf,
    dir: PathBuf,
    namespace: String,
    /// Set inside a fetched repository, which nothing it names may leave.
    checkout: Option<PathBuf>,
    /// The call of the root that a composite file is read below.
    root_call: Option<String>,
    /// The `provider` of that call, for every binary below it.
    provider: Option<String>,
}

/// Whether the file at `path` declares version 5. What anything else is, also a file that
/// cannot be read, is for the loader of versions 3 and 4 to say.
pub(super) fn declares_version_5(path: &Path) -> bool {
    // Only of a file: reading a pipe here would leave nothing for the loader.
    path.is_file()
        && std::fs::read_to_string(path).is_ok_and(|text| {
            serde_yaml::from_str::<serde_yaml::Value>(&text).is_ok_and(|value| {
                value.get("version").and_then(serde_yaml::Value::as_u64) == Some(5)
            })
        })
}

/// What `reiny check` asks of a version 5 file: a root is loaded as `plan` loads it, a leaf
/// or a composite is read for itself.
pub(super) fn check(path: &Path) -> Result<Option<DeploymentPlan>, ModuleError> {
    if grammar::declares_deployment(path)? {
        return read_deployment(path, false, None).map(|loaded| Some(loaded.into_plan()));
    }
    grammar::read_definition(path).map(|_| None)
}

impl Loaded {
    /// The plan as the public loader gives it.
    pub(super) fn into_plan(self) -> DeploymentPlan {
        let Self {
            mut plan,
            engine,
            mut node_engine_configs,
            mut host_engine_configs,
            cargo_profiles,
            checkouts,
        } = self;
        plan.engine = Some(engine);
        plan.cargo_profiles = cargo_profiles;
        plan.checkouts = checkouts;
        for node in &mut plan.nodes {
            node.engine_config = node_engine_configs.remove(&node.namespace);
        }
        for (name, host) in &mut plan.component_hosts {
            host.engine_config = host_engine_configs.remove(name);
        }
        // A program of an older reiny ends on these before it opens the bus.
        let nodes = plan.nodes.iter_mut().map(|node| &mut node.bindings);
        let components = plan
            .components
            .iter_mut()
            .map(|component| &mut component.bindings);
        for bindings in nodes.chain(components) {
            bindings.version = reiny_core::bindings::ENGINE_BINDINGS_VERSION;
        }
        plan
    }
}

#[cfg(test)]
fn load(path: &Path, update: bool) -> Result<Loaded, ModuleError> {
    read_deployment(path, update, None)
}

/// Load the version 5 root at `path`, or that of the directory `path`, and what it calls.
/// Nothing is built and Cargo is not asked; Git refs move only with `update`.
pub(super) fn read_deployment(
    path: &Path,
    update: bool,
    cancel: Option<&CancelToken>,
) -> Result<Loaded, ModuleError> {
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

    let mut resolver = match cancel {
        Some(cancel) => SourceResolver::open_with(&root, update, cancel)?,
        None => SourceResolver::open(&root, update)?,
    };
    resolver.manifest = Some(path.clone());
    let mut translation = Translation::new(&root, &path, &declared, resolver)?;
    let called = translation.declare();
    let checkouts = translation.checkouts.clone();
    called
        .and_then(|()| translation.finish(&path, domain, engine))
        .map_err(|error| fetched_hint(error, &checkouts))
}

/// A file in a fetched repository is not put right where it has been read.
fn fetched_hint(error: ModuleError, checkouts: &BTreeMap<String, PathBuf>) -> ModuleError {
    const HINT: &str = "; a fetched file is changed in its repository, and `reiny update` \
                        then moves the pin";
    let fetched = |file: &Path| checkouts.values().any(|root| file.starts_with(root));
    match error {
        ModuleError::Invalid { module, message } if fetched(Path::new(&module)) => {
            ModuleError::Invalid {
                module,
                message: message + HINT,
            }
        }
        ModuleError::Yaml { path, source } if fetched(&path) => {
            invalid(path.display().to_string(), format!("{source}{HINT}"))
        }
        error => error,
    }
}

struct Translation<'a> {
    root: &'a Path,
    declared: &'a Root,
    resolver: SourceResolver,
    scope: Scope,
    /// The definition files being read, outermost first.
    open: Vec<PathBuf>,
    /// The file that defines each instance.
    files: BTreeMap<String, PathBuf>,
    checkouts: BTreeMap<String, PathBuf>,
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
    fn new(
        root: &'a Path,
        file: &Path,
        declared: &'a Root,
        resolver: SourceResolver,
    ) -> Result<Self, ModuleError> {
        let mut providers = BTreeMap::new();
        let mut cargo_profiles = BTreeMap::new();
        for (name, provider) in &declared.providers {
            validate_name(name, "provider")?;
            let bin_dir = match (&provider.bin_dir, &provider.cargo) {
                (Some(bin_dir), None) => Some(bin_dir.as_path()),
                (None, Some(cargo)) => {
                    let profile = cargo.profile.as_deref().unwrap_or("release");
                    cargo_profiles.insert(name.clone(), profile.to_owned());
                    None
                }
                _ => {
                    return Err(invalid(
                        file.display().to_string(),
                        format!("providers.{name} needs exactly one of bin_dir or cargo"),
                    ));
                }
            };
            let spec = ProviderSpec {
                kind: ProviderKind::Process,
                bin_dir: bin_dir.map_or_else(PathBuf::new, |bin_dir| absolute(root, bin_dir)),
                zenoh_config: None,
                connect: Vec::new(),
            };
            providers.insert(name.clone(), spec);
        }
        Ok(Self {
            root,
            declared,
            resolver,
            scope: Scope {
                file: file.to_path_buf(),
                dir: root.to_path_buf(),
                namespace: declared.deployment.clone(),
                checkout: None,
                root_call: None,
                provider: None,
            },
            open: vec![file.to_path_buf()],
            files: BTreeMap::from([(declared.deployment.clone(), file.to_path_buf())]),
            checkouts: BTreeMap::new(),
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

    /// Read all that the root says.
    fn declare(&mut self) -> Result<(), ModuleError> {
        let declared = self.declared;
        for (name, call) in &declared.modules {
            let call = self.call(name, call)?;
            self.calls.insert(name.clone(), call);
        }
        for (name, host) in &declared.hosts {
            self.host(name, host)?;
        }
        Ok(())
    }

    /// An error in the file that is being read.
    fn error(&self, message: String) -> ModuleError {
        invalid(self.scope.file.display().to_string(), message)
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
            None => {
                // Only a call of the root can say it, also for a binary far below one.
                let (file, at) = match &self.scope.root_call {
                    Some(call) => (&self.open[0], format!("modules.{call}")),
                    None => (&self.scope.file, at.to_owned()),
                };
                Err(invalid(
                    file.display().to_string(),
                    format!(
                        "{at} needs `provider:`; write one of the entries of `providers`: {}",
                        names.join(", ")
                    ),
                ))
            }
        }
    }

    fn engine_config(&self, written: Option<&PathBuf>) -> Option<PathBuf> {
        written
            .or(self.declared.engine_config.as_ref())
            .map(|path| absolute(self.root, path))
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
        root_manifest: &Path,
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
        validate_manifest(&deployment, &declared, &self.providers, true)
            .map_err(|error| explain::explain(error, &self.files, root_manifest))?;
        self.instances.insert(
            deployment.clone(),
            Instance {
                dir: self.root.to_path_buf(),
                manifest: declared,
                providers: self.providers,
            },
        );
        let loader = Loader {
            resolver: self.resolver,
            instances: self.instances,
            source_stack: Vec::new(),
        };
        let plan = loader
            .assemble(
                self.root.to_path_buf(),
                root_manifest.to_path_buf(),
                deployment,
                domain,
            )
            .map_err(|error| explain::explain(error, &self.files, root_manifest))?;
        Ok(Loaded {
            plan,
            engine,
            node_engine_configs: self.node_engine_configs,
            host_engine_configs: self.host_engine_configs,
            cargo_profiles: self.cargo_profiles,
            checkouts: self.checkouts,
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod composite_tests;
#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
