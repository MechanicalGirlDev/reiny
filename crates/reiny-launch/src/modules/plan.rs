use super::{
    BTreeMap, BuildSpec, ComponentHostSpec, DeploymentPlan, EndpointContract, Loader,
    ModuleBindings, ModuleError, ModuleManifest, Path, PathBuf, PortAddress, ProviderSpec,
    ResolvedConnection, SourceResolver, absolute, invalid, manifest_path, read_manifest, v5,
    validate_definition, validate_name,
};

impl DeploymentPlan {
    /// Load an explicit runtime manifest, or a directory's root: its `deployment.yaml`,
    /// else its `main.yaml`.
    ///
    /// No build or executable module is run. `update` explicitly refreshes Git refs.
    pub fn load(path: &Path, update: bool) -> Result<Self, ModuleError> {
        Self::load_with(path, update, &crate::CancelToken::default()).map_err(|error| match error {
            crate::PrepareError::Failed(error) => error
                .downcast::<ModuleError>()
                .unwrap_or_else(ModuleError::Acquisition),
            error => ModuleError::Acquisition(error.into()),
        })
    }

    /// Resolve declarations and pinned Git sources with cancellable acquisition.
    /// This never invokes any builder.
    pub fn load_with(
        path: &Path,
        update: bool,
        cancel: &crate::CancelToken,
    ) -> Result<Self, crate::PrepareError> {
        cancel.check()?;
        let result = (|| {
            let path = manifest_path(path)?;
            if v5::declares_version_5(&path) {
                return v5::read_deployment(&path, update, Some(cancel)).map(v5::Loaded::into_plan);
            }
            let manifest = read_manifest(&path)?;
            Self::resolve(path, manifest, update, Some(cancel))
        })();
        if cancel.is_cancelled() {
            Err(crate::PrepareError::Cancelled)
        } else {
            result.map_err(|error| crate::PrepareError::Failed(error.into()))
        }
    }

    fn resolve(
        root_manifest: PathBuf,
        manifest: ModuleManifest,
        update: bool,
        cancel: Option<&crate::CancelToken>,
    ) -> Result<Self, ModuleError> {
        let root = root_manifest
            .parent()
            .ok_or_else(|| {
                invalid(
                    root_manifest.display().to_string(),
                    "manifest has no directory",
                )
            })?
            .to_path_buf();
        let deployment = manifest.deployment.clone().ok_or_else(|| {
            invalid(
                root.display().to_string(),
                "root runtime manifest requires deployment",
            )
        })?;
        validate_name(&deployment, "deployment")?;
        let domain = manifest
            .domain
            .clone()
            .unwrap_or_else(|| deployment.clone());
        validate_name(&domain, "domain")?;
        if !manifest.inputs.is_empty() {
            return Err(invalid(&deployment, "root inputs have no supplying parent"));
        }
        let mut providers = manifest.providers.clone();
        for (name, provider) in &mut providers {
            validate_name(name, "provider")?;
            provider.bin_dir = absolute(&root, &provider.bin_dir);
            if let Some(config) = &mut provider.zenoh_config {
                *config = absolute(&root, config);
            }
        }
        let mut resolver = match cancel {
            Some(cancel) => SourceResolver::open_with(&root, update, cancel)?,
            None => SourceResolver::open(&root, update)?,
        };
        resolver.manifest = Some(root_manifest.clone());
        let mut loader = Loader {
            resolver,
            instances: BTreeMap::new(),
            source_stack: Vec::new(),
        };
        let component_hosts = manifest.component_hosts.clone().unwrap_or_default();
        let placement = manifest.placement.clone().unwrap_or_default();
        loader.visit(&deployment, &root, manifest, providers, true)?;
        loader.assemble(
            root,
            root_manifest,
            deployment,
            domain,
            &component_hosts,
            placement,
        )
    }
}

impl Loader {
    /// Place, connect and check the instances of a deployment that have been read.
    pub(super) fn assemble(
        mut self,
        root: PathBuf,
        root_manifest: PathBuf,
        deployment: String,
        domain: String,
        component_hosts: &BTreeMap<String, ComponentHostSpec>,
        placement: BTreeMap<String, String>,
    ) -> Result<DeploymentPlan, ModuleError> {
        let loader = &mut self;
        let component_hosts = loader.component_hosts(&deployment, component_hosts)?;
        let placement = loader.components(&deployment, &component_hosts, placement)?;
        let mut connections = Vec::new();
        let connected = loader.connect(&placement, &mut connections)?;
        for component in &connected.components {
            for source in component
                .bindings
                .inputs
                .values()
                .flat_map(|input| &input.sources)
            {
                let source_host = placement.get(&source.namespace).ok_or_else(|| {
                    invalid(&component.namespace, "hosted source outside placement")
                })?;
                if source_host != &component.host
                    && [source_host, &component.host].iter().any(|host| {
                        component_hosts[*host].spec.transport == super::ComponentTransport::Local
                    })
                {
                    return Err(invalid(
                        &component.namespace,
                        "edge crosses a local-only host boundary",
                    ));
                }
            }
        }
        let module_sources = loader
            .instances
            .iter()
            .map(|(name, instance)| (name.clone(), instance.dir.clone()))
            .collect();
        loader.resolver.finish()?;
        Ok(DeploymentPlan {
            root,
            root_manifest,
            deployment,
            domain,
            engine: None,
            cargo_profiles: BTreeMap::new(),
            checkouts: BTreeMap::new(),
            module_sources,
            nodes: connected.nodes,
            components: connected.components,
            component_hosts,
            connections,
            resources: connected.resources,
        })
    }
}

impl DeploymentPlan {
    /// Return the authored manifest for a resolved instance.
    ///
    /// Root selection is explicit; child sources retain the `main.yaml` convention.
    /// Unknown namespaces return `None`. [`Self::module_sources`] remains directories.
    #[must_use]
    pub fn manifest_path(&self, namespace: &str) -> Option<PathBuf> {
        self.module_sources
            .get(namespace)
            .map(|directory| self.authored_manifest(namespace, directory))
    }

    fn authored_manifest(&self, namespace: &str, directory: &Path) -> PathBuf {
        if namespace == self.deployment {
            self.root_manifest.clone()
        } else {
            directory.join("main.yaml")
        }
    }

    /// Iterate resolved instances as (namespace, source directory, authored manifest).
    pub fn module_instances(&self) -> impl Iterator<Item = (&str, &Path, PathBuf)> {
        self.module_sources.iter().map(|(namespace, directory)| {
            (
                namespace.as_str(),
                directory.as_path(),
                self.authored_manifest(namespace, directory),
            )
        })
    }

    /// Resolve workspace-relative paths against the deployment root.
    #[must_use]
    pub fn workspace_path(&self, path: impl AsRef<Path>) -> PathBuf {
        self.root.join(path)
    }

    /// Change the installed binary directory only for targets without a build,
    /// and force the Cargo release profile only for targets with a Cargo build.
    pub fn apply_build_overrides(&mut self, bin_dir: Option<&Path>, release: bool) {
        fn configure(
            provider: &mut ProviderSpec,
            build: &mut Option<BuildSpec>,
            bin_dir: Option<&Path>,
            release: bool,
        ) {
            match build {
                None => {
                    if let Some(dir) = bin_dir {
                        dir.clone_into(&mut provider.bin_dir);
                    }
                }
                Some(BuildSpec::Cargo(build)) if release => {
                    "release".clone_into(&mut build.profile);
                }
                Some(_) => {}
            }
        }
        for node in &mut self.nodes {
            configure(&mut node.provider, &mut node.build, bin_dir, release);
        }
        if release {
            for profile in self.cargo_profiles.values_mut() {
                "release".clone_into(profile);
            }
        }
        for host in self.component_hosts.values_mut() {
            configure(&mut host.provider, &mut host.spec.build, bin_dir, release);
        }
    }

    /// The deployment name and its counts of native executables and resolved resources.
    #[must_use]
    pub fn summary(&self) -> (&str, usize, usize) {
        (&self.deployment, self.nodes.len(), self.resources.len())
    }

    /// Whether this plan declares component instances or process hosts.
    #[must_use]
    pub fn has_hosted_components(&self) -> bool {
        !self.components.is_empty() || !self.component_hosts.is_empty()
    }

    /// Verify that relocation preserved native module namespaces and exact bindings.
    #[must_use]
    pub fn same_runtime_bindings(&self, other: &Self) -> bool {
        self.nodes
            .iter()
            .map(|node| (&node.namespace, &node.bindings))
            .eq(other
                .nodes
                .iter()
                .map(|node| (&node.namespace, &node.bindings)))
    }

    /// Report the first native module whose provider does not contain its executable.
    #[must_use]
    pub fn missing_installed_binary(&self) -> Option<&str> {
        self.nodes.iter().find_map(|node| {
            let binary = node.provider.bin_dir.join(format!(
                "{}{}",
                node.run.bin,
                std::env::consts::EXE_SUFFIX
            ));
            (!binary.is_file()).then_some(node.namespace.as_str())
        })
    }

    /// Describe native processes as (namespace, binary, requires build, bindings).
    pub fn native_processes(&self) -> impl Iterator<Item = (&str, &str, bool, &ModuleBindings)> {
        self.nodes.iter().map(|node| {
            (
                node.namespace.as_str(),
                node.run.bin.as_str(),
                // A version 5 `cargo` provider has no directory to find the binary in.
                node.build.is_some() || node.provider.bin_dir.as_os_str().is_empty(),
                &node.bindings,
            )
        })
    }

    /// Describe the root-owned hosts by name and declared binary.
    pub fn host_executables(&self) -> impl Iterator<Item = (&str, &str)> {
        self.component_hosts
            .iter()
            .map(|(name, host)| (name.as_str(), host.spec.bin.as_str()))
    }

    /// Describe hosted instances as (namespace, factory, factory revision, host name).
    pub fn component_placements(&self) -> impl Iterator<Item = (&str, &str, &str, &str)> {
        self.components.iter().map(|component| {
            (
                component.namespace.as_str(),
                component.component.factory.as_str(),
                component.component.factory_revision.as_str(),
                component.host.as_str(),
            )
        })
    }

    /// Describe the file to materialize at each resource address.
    pub fn resource_origins(&self) -> impl Iterator<Item = (&str, &Path)> {
        self.resources
            .iter()
            .map(|resource| (resource.address.as_str(), resource.source.as_path()))
    }

    /// The concrete sources and alias hops for an input, in declared fan-in order.
    pub fn routes_to<'a>(
        &'a self,
        namespace: &'a str,
        port: &'a str,
    ) -> impl Iterator<Item = &'a ResolvedConnection> + 'a {
        self.connections.iter().filter(move |route| {
            route.destination.namespace == namespace && route.destination.name == port
        })
    }

    /// Project the connection graph onto modules for flow diagrams.
    ///
    /// Alias hops and the receiving input names are deliberately omitted here.
    pub fn module_flows(&self) -> impl Iterator<Item = (&PortAddress, &EndpointContract, &str)> {
        self.connections.iter().map(|route| {
            (
                &route.source,
                &route.contract,
                route.destination.namespace.as_str(),
            )
        })
    }
}

/// Check a runtime definition, resolving it when it declares a deployment root.
///
/// Reusable app definitions are checked without requiring a caller's providers or
/// sources. Deployment roots use the same resolver as [`DeploymentPlan::load`],
/// without building artifacts or starting processes. Schema catalogs are not read.
pub fn check_manifest(path: &Path) -> Result<Option<DeploymentPlan>, ModuleError> {
    let path = manifest_path(path)?;
    if v5::declares_version_5(&path) {
        return v5::check(&path);
    }
    let manifest = read_manifest(&path)?;
    if manifest.deployment.is_some() {
        DeploymentPlan::resolve(path, manifest, false, None).map(Some)
    } else {
        let name = path.display().to_string();
        if manifest.has_root_settings() {
            return Err(invalid(&name, "root settings require deployment"));
        }
        validate_definition(&name, &manifest.declaration(&name)?)?;
        Ok(None)
    }
}
