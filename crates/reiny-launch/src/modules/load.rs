use super::{
    BTreeMap, BTreeSet, BUNDLE_SLOT_PREFIX, Instance, Loader, ModuleCall, ModuleError,
    ModuleManifest, ModuleSource, Path, PortAddress, ProviderSpec, absolute, check_type, invalid,
    read_manifest, validate_module, validate_name,
};

impl Loader {
    pub(super) fn visit(
        &mut self,
        namespace: &str,
        dir: &Path,
        manifest: ModuleManifest,
        providers: BTreeMap<String, ProviderSpec>,
        root: bool,
    ) -> Result<(), ModuleError> {
        let dir = std::fs::canonicalize(dir).map_err(|source| ModuleError::Io {
            path: dir.to_path_buf(),
            source,
        })?;
        if self.source_stack.contains(&dir) {
            return Err(ModuleError::Cycle(format!("source {}", dir.display())));
        }
        if !root && manifest.has_root_settings() {
            return Err(invalid(
                namespace,
                "deployment, domain, providers, component_hosts and placement belong to the root",
            ));
        }
        let mut declaration = manifest.declaration(namespace)?;
        validate_module(namespace, &declaration, &providers)?;
        self.resolver.check_cancelled()?;
        if let Some(build) = &mut declaration.build {
            build.resolve_paths(&dir);
        }
        self.source_stack.push(dir.clone());
        for (name, call) in &declaration.modules {
            let child_namespace = format!("{namespace}/{name}");
            let child_dir = match &call.source {
                ModuleSource::Local(path) => absolute(&dir, path),
                ModuleSource::Git(source) => {
                    self.resolver.resolve(&child_namespace, &dir, source)?
                }
            };
            let mut child = read_manifest(&child_dir.join("main.yaml"))?;
            if call.inputs.keys().ne(child.inputs.keys()) {
                return Err(invalid(
                    &child_namespace,
                    "caller must connect exactly the child's declared inputs",
                ));
            }
            for (name, port) in &call.inputs {
                check_type(
                    &format!("{child_namespace}.in.{name}"),
                    &child.inputs[name],
                    port,
                )?;
            }
            for (name, port) in &call.outputs {
                let declared = child.outputs.get(name).ok_or_else(|| {
                    invalid(&child_namespace, format!("child has no output '{name}'"))
                })?;
                check_type(&format!("{child_namespace}.out.{name}"), declared, port)?;
            }
            if call.config.is_some() || call.config_assets.is_some() || call.args.is_some() {
                let (config, assets) = match (&mut child.run, &mut child.component) {
                    (Some(run), None) => {
                        if let Some(args) = &call.args {
                            run.args.clone_from(args);
                        }
                        (&mut run.config, &mut run.config_assets)
                    }
                    (None, Some(component)) => {
                        if call.args.is_some() {
                            return Err(invalid(
                                &child_namespace,
                                "component instances do not accept args",
                            ));
                        }
                        (&mut component.config, &mut component.config_assets)
                    }
                    (None, None) | (Some(_), Some(_)) => {
                        return Err(invalid(
                            &child_namespace,
                            "instance overrides require exactly one executable or component leaf",
                        ));
                    }
                };
                if let Some(selected) = &call.config {
                    *config = Some(absolute(&dir, selected));
                }
                if let Some(config_assets) = &call.config_assets {
                    assets.clone_from(config_assets);
                }
            }
            let mut child_providers = providers.clone();
            for (slot, name) in &call.providers {
                validate_name(slot, "provider slot")?;
                let provider = providers.get(name).ok_or_else(|| {
                    invalid(namespace, format!("unknown provider mapping '{name}'"))
                })?;
                child_providers.insert(slot.clone(), provider.clone());
            }
            self.visit(&child_namespace, &child_dir, child, child_providers, false)?;
            self.check_mapped_slots(&child_namespace, call)?;
        }
        self.source_stack.pop();
        self.instances.insert(
            namespace.to_string(),
            Instance {
                dir,
                declaration,
                providers,
            },
        );
        Ok(())
    }

    /// A mapping the called module never looks up would leave it on the inherited
    /// provider, for instance a simulator where hardware was meant.
    fn check_mapped_slots(&self, namespace: &str, call: &ModuleCall) -> Result<(), ModuleError> {
        let used = self.used_slots(namespace);
        // `bundle` renames every executable's slot and keeps the mappings it replaced,
        // so those of a module that uses such a slot cannot be judged.
        if used.iter().any(|slot| slot.starts_with(BUNDLE_SLOT_PREFIX)) {
            return Ok(());
        }
        let Some(unused) = call
            .providers
            .keys()
            .find(|slot| !used.contains(slot.as_str()))
        else {
            return Ok(());
        };
        let used: Vec<_> = used.iter().map(|slot| format!("'{slot}'")).collect();
        let used = if used.is_empty() {
            "none".to_owned()
        } else {
            used.join(", ")
        };
        Err(invalid(
            namespace,
            format!(
                "the call maps provider slot '{unused}', which this module does not use; it uses {used}"
            ),
        ))
    }

    /// The slots a resolved module looks up in what its caller gives it: its own and,
    /// under the caller's names, those of the modules below it.
    fn used_slots(&self, namespace: &str) -> BTreeSet<&str> {
        let declaration = &self.instances[namespace].declaration;
        let mut slots: BTreeSet<&str> = declaration
            .run
            .iter()
            .map(|run| run.provider.as_str())
            .chain(
                declaration
                    .resources
                    .values()
                    .map(|res| res.provider.as_str()),
            )
            .collect();
        for (name, call) in &declaration.modules {
            for slot in self.used_slots(&format!("{namespace}/{name}")) {
                slots.insert(call.providers.get(slot).map_or(slot, String::as_str));
            }
        }
        slots
    }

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
}
