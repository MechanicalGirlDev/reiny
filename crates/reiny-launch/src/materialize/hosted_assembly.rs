use crate::prepared::{PreparedComponent, PreparedComponentHost};

use super::{
    BTreeMap, Completed, Context, Inputs, Member, Output, PathBuf, PreparedDeployment, Result,
    Slot, prepared,
};
use std::path::Path;

pub(super) fn assemble(
    inputs: &Inputs<'_>,
    root: PathBuf,
    outputs: Vec<Completed<'_>>,
) -> Result<PreparedDeployment> {
    let mut hosts: BTreeMap<_, _> = inputs
        .component_hosts
        .iter()
        .map(|(name, host)| {
            let mut instances: Vec<_> = inputs
                .components
                .iter()
                .filter(|component| &component.host == name)
                .map(|component| component.namespace.clone())
                .collect();
            instances.sort();
            (
                name.clone(),
                PreparedComponentHost {
                    module_dir: host.module_dir.clone(),
                    executable: PathBuf::new(),
                    bundle_dir: PathBuf::new(),
                    spec: host.spec.clone(),
                    provider: host.provider.clone(),
                    instances,
                    fingerprint: String::new(),
                    engine_config: None,
                },
            )
        })
        .collect();
    let mut components: Vec<_> = inputs
        .components
        .iter()
        .map(|component| PreparedComponent {
            namespace: component.namespace.clone(),
            module_dir: component.module_dir.clone(),
            component: component.component.clone(),
            host: component.host.clone(),
            config_dir: None,
            config_bundle_dir: None,
            bindings: component.bindings.clone(),
            fingerprint: String::new(),
        })
        .collect();
    let mut resources = BTreeMap::new();
    for Completed { members, output } in outputs {
        match output {
            Output::Build(built) => {
                for member in members {
                    let Member::Host(name) = member else {
                        anyhow::bail!("non-host build in hosted assembly");
                    };
                    let host = hosts.get_mut(name).context("unknown build host")?;
                    host.executable = built
                        .executables
                        .get(&host.spec.bin)
                        .context("missing exact host executable")?
                        .clone();
                    host.bundle_dir = host.executable.parent().context("host bundle")?.to_owned();
                    host.provider.bin_dir = host.bundle_dir.clone();
                }
            }
            Output::Config { path, bundle, slot } => {
                assign_config(&mut hosts, &mut components, members, &path, &bundle, slot)?;
            }
            Output::Resource { address, path } => {
                resources.insert(address, path);
            }
        }
    }
    for (name, host) in &mut hosts {
        host.fingerprint = prepared::host_fingerprint(name, host, inputs.domain, inputs.engine)?;
    }
    for component in &mut components {
        let host = hosts.get(&component.host).context("unassigned component")?;
        component.fingerprint =
            prepared::component_fingerprint(component, &host.fingerprint, inputs.domain)?;
    }
    Ok(PreparedDeployment {
        root,
        deployment: inputs.deployment.to_owned(),
        domain: inputs.domain.to_owned(),
        nodes: Vec::new(),
        components,
        component_hosts: hosts,
        resources,
        engine: inputs.engine.map(str::to_owned),
    })
}

/// Give a frozen config to the hosts or components that share it.
fn assign_config(
    hosts: &mut BTreeMap<String, PreparedComponentHost>,
    components: &mut [PreparedComponent],
    members: &[Member],
    path: &Path,
    bundle: &Path,
    slot: Slot,
) -> Result<()> {
    for member in members {
        match member {
            Member::Host(name) => {
                let host = hosts.get_mut(name).context("unknown config host")?;
                let into = if slot == Slot::Engine {
                    &mut host.engine_config
                } else {
                    &mut host.provider.zenoh_config
                };
                *into = Some(path.to_owned());
            }
            Member::Component(index) => {
                let component = &mut components[*index];
                component.component.config = Some(path.to_owned());
                component.config_dir = Some(path.parent().context("config origin")?.to_owned());
                component.config_bundle_dir = Some(bundle.to_owned());
            }
            Member::Module(_) => anyhow::bail!("legacy config in hosted assembly"),
        }
    }
    Ok(())
}
