use super::{
    BTreeMap, BTreeSet, BuildRequest, Context, Environment, Group, GroupKind, Inputs, Member, Path,
    PathBuf, Result, Work, artifacts, ensure,
};

pub(super) fn validate_plan(inputs: &Inputs<'_>) -> Result<()> {
    ensure!(
        inputs.nodes.is_empty()
            || (inputs.components.is_empty() && inputs.component_hosts.is_empty()),
        "mixed hosted and legacy deployment"
    );
    ensure!(
        inputs.components.is_empty() == inputs.component_hosts.is_empty(),
        "incomplete hosted deployment"
    );
    let mut names = BTreeSet::new();
    let mut hosts = BTreeSet::new();
    for component in inputs.components {
        ensure!(
            names.insert(&component.namespace),
            "duplicate component placement"
        );
        ensure!(
            inputs.component_hosts.contains_key(&component.host),
            "unknown component host"
        );
        hosts.insert(&component.host);
    }
    ensure!(
        hosts.len() == inputs.component_hosts.len(),
        "unused component host"
    );
    for host in inputs.component_hosts.values() {
        ensure!(
            host.spec.restart == crate::RestartPolicy::Manual
                && host.provider.kind == crate::ProviderKind::Process,
            "hosted components require a process provider and manual recovery"
        );
    }
    Ok(())
}

pub(super) fn groups(
    inputs: &Inputs<'_>,
    base: &Path,
    environment: &Environment,
) -> Result<(BTreeMap<String, Group>, Vec<Group>)> {
    let mut builds: BTreeMap<String, Group> = BTreeMap::new();
    let mut configs = Vec::new();
    for (name, host) in inputs.component_hosts {
        artifacts::validate_executable_name(&host.spec.bin)?;
        let (id, kind, work) = if let Some(spec) = &host.spec.build {
            let request = BuildRequest::new(spec, &host.module_dir, base, environment)?;
            ensure!(
                request.declares_output(&host.spec.bin),
                "host {name}: command output does not declare {}",
                host.spec.bin
            );
            (
                format!("host-build-{}", request.key),
                request.kind(),
                Work::Build(Box::new(request)),
            )
        } else {
            let directory = host
                .provider
                .bin_dir
                .canonicalize()
                .context("host prebuilt directory")?;
            ensure!(
                directory
                    .join(artifacts::executable_name(&host.spec.bin))
                    .is_file(),
                "host {name}: prebuilt executable is missing"
            );
            (
                format!(
                    "host-prebuilt-{}",
                    artifacts::integrity::digest(&serde_json::to_vec(&directory)?)
                ),
                GroupKind::Prebuilt,
                Work::Prebuilt(directory),
            )
        };
        let group = builds
            .entry(id.clone())
            .or_insert_with(|| Group::new(id, kind, work));
        group.add_member(Member::Host(name.clone()), name);
        group.add_bins([host.spec.bin.clone()]);
        if let Some(config) = &host.provider.zenoh_config {
            configs.push(config_group(
                config,
                &[],
                format!("host-config-{name}"),
                Member::Host(name.clone()),
                name,
            )?);
        }
    }
    for (index, component) in inputs.components.iter().enumerate() {
        ensure!(
            component.component.config.is_some() || component.component.config_assets.is_empty(),
            "component config assets require a selected config"
        );
        if let Some(config) = &component.component.config {
            configs.push(config_group(
                config,
                &component.component.config_assets,
                format!("component-config-{}", component.namespace),
                Member::Component(index),
                &component.namespace,
            )?);
        }
    }
    Ok((builds, configs))
}

fn config_group(
    config: &Path,
    assets: &[PathBuf],
    id: String,
    member: Member,
    node: &str,
) -> Result<Group> {
    let (files, entry) = super::config::config_files(config, assets)?;
    let mut group = Group::new(
        id,
        GroupKind::Config,
        Work::Config {
            files,
            entry,
            zenoh: false,
        },
    );
    group.add_member(member, node);
    Ok(group)
}
