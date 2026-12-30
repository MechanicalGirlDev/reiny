use super::{
    BTreeMap, Completed, Context, Inputs, Member, Output, PathBuf, PreparedDeployment,
    PreparedModule, Result, Slot, prepared,
};

pub(super) fn assemble(
    inputs: &Inputs<'_>,
    root: PathBuf,
    outputs: Vec<Completed<'_>>,
) -> Result<PreparedDeployment> {
    if !inputs.components.is_empty() {
        return super::hosted_assembly::assemble(inputs, root, outputs);
    }
    let mut nodes = Vec::with_capacity(inputs.nodes.len());
    for node in inputs.nodes {
        nodes.push(PreparedModule {
            namespace: node.namespace.clone(),
            module_dir: node.module_dir.clone(),
            executable: PathBuf::new(),
            bundle_dir: PathBuf::new(),
            config_dir: None,
            config_bundle_dir: None,
            run: node.run.clone(),
            provider: node.provider.clone(),
            bindings: node.bindings.clone(),
            fingerprint: String::new(),
            engine_config: None,
        });
    }
    let mut resources = BTreeMap::new();
    for Completed { members, output } in outputs {
        match output {
            Output::Build(built) => {
                for member in members {
                    let Member::Module(index) = member else {
                        anyhow::bail!("hosted artifact in legacy assembly");
                    };
                    let node = &mut nodes[*index];
                    node.executable = built
                        .executables
                        .get(&node.run.bin)
                        .context("missing prepared executable")?
                        .clone();
                    node.bundle_dir = node
                        .executable
                        .parent()
                        .context("bundle directory")?
                        .to_owned();
                    // A version 5 `cargo` provider has no directory of its own.
                    if node.provider.bin_dir.as_os_str().is_empty() {
                        node.provider.bin_dir = node.bundle_dir.clone();
                    }
                }
            }
            Output::Config { path, bundle, slot } => {
                for member in members {
                    let Member::Module(index) = member else {
                        anyhow::bail!("hosted config in legacy assembly");
                    };
                    let node = &mut nodes[*index];
                    match slot {
                        Slot::Zenoh => node.provider.zenoh_config = Some(path.clone()),
                        Slot::Engine => node.engine_config = Some(path.clone()),
                        Slot::App => {
                            node.run.config = Some(path.clone());
                            node.config_dir =
                                Some(path.parent().context("config parent")?.to_owned());
                            node.config_bundle_dir = Some(bundle.clone());
                        }
                    }
                }
            }
            Output::Resource { address, path } => {
                resources.insert(address, path);
            }
        }
    }
    for node in &mut nodes {
        node.fingerprint = prepared::fingerprint(node, inputs.domain, inputs.engine)?;
    }
    let prepared = PreparedDeployment {
        root,
        deployment: inputs.deployment.to_owned(),
        domain: inputs.domain.to_owned(),
        nodes,
        components: Vec::new(),
        component_hosts: BTreeMap::new(),
        resources,
        engine: inputs.engine.map(str::to_owned),
    };
    Ok(prepared)
}
