use super::{
    BTreeMap, BTreeSet, BuildRequest, Context, Environment, Group, GroupKind, Inputs, Member, Path,
    Result, Slot, Work, artifacts, ensure,
};
use crate::CancelToken;
use std::path::PathBuf;

pub(super) fn plan_groups(
    inputs: &Inputs<'_>,
    base: &Path,
    environment: &Environment,
    cancel: &CancelToken,
) -> Result<Vec<Group>> {
    let mut builds: BTreeMap<String, Group> = BTreeMap::new();
    let mut frozen = Vec::new();
    for (index, node) in inputs.nodes.iter().enumerate() {
        node.run.validate(&node.namespace)?;
        let mut bins = BTreeSet::new();
        for bin in std::iter::once(&node.run.bin).chain(&node.run.companions) {
            artifacts::validate_executable_name(bin)?;
            ensure!(bins.insert(bin.clone()), "duplicate executable name {bin}");
        }
        let checkout = inputs.checkouts.get(&node.namespace);
        let found = match &node.build {
            Some(_) => None,
            None => super::cargo::build(
                inputs,
                &super::cargo::Member {
                    provider: &node.run.provider,
                    bin_dir: &node.provider.bin_dir,
                    from: &node.module_dir,
                    checkout: checkout.map(PathBuf::as_path),
                    bins: &bins,
                },
                environment,
                cancel,
            )
            .with_context(|| format!("{}: finding its binaries", node.namespace))?,
        };
        let (spec, packages) = found.map_or_else(
            || (node.build.clone(), BTreeMap::new()),
            |(spec, packages)| (Some(spec), packages),
        );
        let (id, kind, work) = if let Some(spec) = &spec {
            let mut build = BuildRequest::new(spec, &node.module_dir, base, environment)?;
            build.confine(checkout.map(PathBuf::as_path));
            for bin in &bins {
                ensure!(
                    build.declares_output(bin),
                    "{}: command outputs does not declare {bin}",
                    node.namespace
                );
            }
            (
                format!("build-{}", build.key),
                build.kind(),
                Work::Build(Box::new(build)),
            )
        } else {
            let directory = node.provider.bin_dir.canonicalize().with_context(|| {
                format!("prebuilt directory {}", node.provider.bin_dir.display())
            })?;
            for bin in &bins {
                ensure!(
                    directory.join(artifacts::executable_name(bin)).is_file(),
                    "prepared binary not found: {}",
                    directory.join(artifacts::executable_name(bin)).display()
                );
            }
            (
                format!(
                    "prebuilt-{}",
                    artifacts::integrity::digest(&serde_json::to_vec(&directory)?)
                ),
                GroupKind::Prebuilt,
                Work::Prebuilt(directory),
            )
        };
        let group = builds
            .entry(id.clone())
            .or_insert_with(|| Group::new(id, kind, work));
        group.add_member(Member::Module(index), &node.namespace);
        group.add_bins(bins);
        group.add_packages(packages);
        frozen.extend(plan_configs(node, index)?);
    }
    let (host_builds, host_configs) = super::hosted::groups(inputs, base, environment, cancel)?;
    builds.extend(host_builds);
    frozen.extend(host_configs);
    for resource in inputs.resources {
        ensure!(
            resource.source.is_file(),
            "artifact {} source not found: {}",
            resource.address,
            resource.source.display()
        );
        frozen.push(Group::new(
            format!("resource-{}", resource.address),
            GroupKind::Resource,
            Work::Resource(resource.clone()),
        ));
    }
    Ok(builds.into_values().chain(frozen).collect())
}

fn plan_configs(node: &crate::modules::ExecutableModule, index: usize) -> Result<Vec<Group>> {
    let mut frozen = Vec::new();
    ensure!(
        node.run.config.is_some() || node.run.config_assets.is_empty(),
        "{}: config_assets requires run.config",
        node.namespace
    );
    for (config, assets, slot, label) in [
        (
            node.run.config.as_ref(),
            node.run.config_assets.as_slice(),
            Slot::App,
            "app",
        ),
        (
            node.provider.zenoh_config.as_ref(),
            [].as_slice(),
            Slot::Zenoh,
            "zenoh",
        ),
        (
            node.engine_config.as_ref(),
            [].as_slice(),
            Slot::Engine,
            "engine",
        ),
    ] {
        if let Some(config) = config {
            let (files, entry) =
                super::config::config_files(config, assets).with_context(|| {
                    format!(
                        "{}: module {}; selected config {}; declared assets {:?}",
                        node.namespace,
                        node.module_dir.display(),
                        config.display(),
                        assets
                    )
                })?;
            let mut group = Group::new(
                format!("config-{}-{label}", node.namespace),
                GroupKind::Config,
                Work::Config { files, entry, slot },
            );
            group.add_member(Member::Module(index), &node.namespace);
            frozen.push(group);
        }
    }
    Ok(frozen)
}
