//! The bundle of a version 5 deployment. A leaf says nothing about how it runs, so the
//! root of the bundle says it, as the root of the deployment did.

use serde_yaml::Value;

use super::nodes::{needed_libs, write_bundle_files};
use super::{
    BTreeMap, BTreeSet, Context, Path, PathBuf, Result, bundle_config, copy_config_tree,
    copy_executable, copy_file, copy_tree, ensure, instance_path, relative_path, wrapped_native,
};

/// The files that the modules below one call of the root have beside their binaries, by
/// the name in the shared directory: where each comes from, and whether it is started.
#[derive(Default)]
pub(super) struct Files(BTreeMap<PathBuf, (PathBuf, bool)>);

impl Files {
    pub(super) fn add(&mut self, name: PathBuf, source: PathBuf, started: bool) -> Result<()> {
        let Some((first, start)) = self.0.get_mut(&name) else {
            self.0.insert(name, (source, started));
            return Ok(());
        };
        ensure!(
            std::fs::read(&*first)? == std::fs::read(&source)?,
            "bundle file collision: {} and {} differ and would both be {}; call these \
             modules from the root separately",
            first.display(),
            source.display(),
            name.display()
        );
        *start |= started;
        Ok(())
    }

    fn add_tree(&mut self, name: &Path, source: &Path) -> Result<()> {
        if !source.is_dir() {
            return self.add(name.to_owned(), source.to_owned(), false);
        }
        for entry in std::fs::read_dir(source)? {
            let entry = entry?;
            self.add_tree(&name.join(entry.file_name()), &entry.path())?;
        }
        Ok(())
    }

    fn copy(&self, directory: &Path) -> Result<()> {
        for (name, (source, started)) in &self.0 {
            if *started {
                copy_executable(source, &directory.join(name))?;
            } else {
                copy_file(source, &directory.join(name))?;
            }
        }
        write_bundle_files(directory)
    }
}

pub(super) fn write(
    plan: &reiny_launch::DeploymentPlan,
    prepared: &reiny_launch::PreparedDeployment,
    out: &Path,
    include_system: bool,
    control: &crate::control::Control,
) -> Result<()> {
    let nodes: BTreeMap<_, _> = prepared
        .nodes
        .iter()
        .map(|node| (node.namespace.as_str(), node))
        .collect();
    let mut left_out = BTreeSet::new();
    let mut root = None;
    for (namespace, source, manifest) in plan.module_instances() {
        control.check()?;
        if namespace == plan.deployment {
            root = Some(manifest);
            continue;
        }
        let instance = instance_path(namespace, &plan.deployment)?;
        let destination = out.join(&instance);
        if nodes.contains_key(namespace) {
            let omit = &reiny_launch::ROOT_MANIFESTS;
            copy_tree(source, &destination, out, omit, &mut left_out)?;
            copy_file(&manifest, &destination.join("main.yaml"))?;
        } else {
            let mut composite = read(&manifest)?;
            for (name, call) in calls(&mut composite)? {
                let child = instance_path(&format!("{namespace}/{name}"), &plan.deployment)?;
                set(call, "source", &relative_path(&instance, &child))?;
            }
            save(&destination.join("main.yaml"), &composite)?;
        }
    }
    for directory in &left_out {
        err!("left out of the bundle: {}", directory.display());
    }
    let mut root = read(&root.context("root instance missing")?)?;
    write_root(plan, prepared, out, include_system, &mut root)?;
    save(&out.join("deployment.yaml"), &root)
}

/// Rewrite the root for the bundle, and put there what it names.
fn write_root(
    plan: &reiny_launch::DeploymentPlan,
    prepared: &reiny_launch::PreparedDeployment,
    out: &Path,
    include_system: bool,
    root: &mut Value,
) -> Result<()> {
    let cache = plan.workspace_path(".reiny/config");
    let mut providers = serde_yaml::Mapping::new();
    // The frozen settings of a module that takes those of the root.
    let mut shared = None;
    for (name, call) in calls(root)? {
        let namespace = format!("{}/{name}", plan.deployment);
        set(call, "source", &Path::new("modules").join(&name))?;
        let mut files = Files::default();
        let mut below = false;
        for node in &prepared.nodes {
            let own = node.namespace == namespace;
            if !own && !node.namespace.starts_with(&format!("{namespace}/")) {
                continue;
            }
            below = true;
            add_node(&mut files, node, include_system)?;
            let settings = node.engine_config.as_deref();
            if call.get("engine_config").is_none() {
                shared = shared.or(settings);
            } else if own {
                let settings = settings.context("frozen engine_config missing")?;
                set(
                    call,
                    "engine_config",
                    &bundle_config(settings, &cache, out)?,
                )?;
            }
            if own && call.get("config").is_some() {
                let (config, source) = node
                    .run
                    .config
                    .as_ref()
                    .zip(node.config_bundle_dir.as_ref())
                    .context("frozen config missing")?;
                let destination = PathBuf::from("configs")
                    .join(source.file_name().context("config bundle has no address")?);
                copy_config_tree(source, &out.join(&destination))?;
                let entry = config.strip_prefix(source)?;
                set(call, "config", &destination.join(entry))?;
            }
        }
        if below {
            let directory = Path::new("bin").join(&name);
            files.copy(&out.join(&directory))?;
            let mut provider = Value::Mapping(serde_yaml::Mapping::new());
            set(&mut provider, "bin_dir", &directory)?;
            providers.insert(name.clone().into(), provider);
            set(call, "provider", Path::new(&name))?;
        }
    }
    let settings = shared
        .map(|shared| bundle_config(shared, &cache, out))
        .transpose()?;
    let map = root.as_mapping_mut().context("root is not a mapping")?;
    map.insert("providers".into(), Value::Mapping(providers));
    match settings {
        Some(settings) => {
            map.insert("engine_config".into(), serde_yaml::to_value(settings)?);
        }
        None => {
            map.remove("engine_config");
        }
    }
    Ok(())
}

/// What the directory of `node` holds, and the libraries its binary needs.
fn add_node(
    files: &mut Files,
    node: &reiny_launch::PreparedModule,
    include_system: bool,
) -> Result<()> {
    let directory = node
        .executable
        .parent()
        .context("executable has no directory")?;
    // Bundling a bundle: every wrapper in the directory, not only that of this node, stands
    // for the native file beside it, which is wrapped again.
    let entries = std::fs::read_dir(directory)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    let natives: BTreeSet<_> = entries
        .iter()
        .filter_map(|path| wrapped_native(path))
        .collect();
    for path in entries {
        if natives.contains(&path) {
            continue;
        }
        let name = PathBuf::from(path.file_name().context("entry has no name")?);
        if let Some(native) = wrapped_native(&path) {
            files.add(name, native, true)?;
        } else if path == node.executable {
            files.add(name, path, true)?;
        } else {
            files.add_tree(&name, &path)?;
        }
    }
    let wrapped = wrapped_native(&node.executable);
    for lib in needed_libs(&node.executable, wrapped.as_deref(), include_system)? {
        let name = lib.file_name().context("library has no name")?;
        files.add(name.into(), lib.clone(), false)?;
    }
    Ok(())
}

fn read(path: &Path) -> Result<Value> {
    serde_yaml::from_slice(&std::fs::read(path)?)
        .with_context(|| format!("reading {}", path.display()))
}

fn save(path: &Path, value: &Value) -> Result<()> {
    std::fs::create_dir_all(path.parent().context("manifest has no parent")?)?;
    std::fs::write(path, serde_yaml::to_string(value)?)?;
    Ok(())
}

/// The calls of a root or composite, by name.
fn calls(manifest: &mut Value) -> Result<Vec<(String, &mut Value)>> {
    manifest
        .get_mut("modules")
        .and_then(Value::as_mapping_mut)
        .context("manifest has no modules")?
        .iter_mut()
        .map(|(name, call)| Ok((name.as_str().context("module name")?.to_owned(), call)))
        .collect()
}

fn set(mapping: &mut Value, key: &str, path: &Path) -> Result<()> {
    mapping
        .as_mapping_mut()
        .context("not a mapping")?
        .insert(key.into(), serde_yaml::to_value(path)?);
    Ok(())
}
