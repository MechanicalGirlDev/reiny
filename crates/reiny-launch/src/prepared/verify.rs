use super::containment::contained_file;
use super::{Context, PreparedDeployment, Result, artifacts, ensure, fingerprint};
use crate::artifacts::lexical_absolute;

impl PreparedDeployment {
    /// Validate metadata, runtime contracts, paths, fingerprints and frozen bytes.
    ///
    /// Original build outputs/config sources are not consulted. Application
    /// working directories must still exist. Integrity hashes are not signatures.
    pub fn verify(&self) -> Result<()> {
        self.verify_with(&crate::CancelToken::default())
    }

    pub(crate) fn verify_with(&self, cancel: &crate::CancelToken) -> Result<()> {
        cancel.check()?;
        if self.components.is_empty() && self.component_hosts.is_empty() {
            super::validate_legacy(
                &self.deployment,
                &self.domain,
                &self.nodes,
                self.engine.as_deref(),
            )?;
        } else {
            self.verify_hosted(cancel)?;
        }
        ensure!(
            self.root.is_absolute() && self.root.is_dir(),
            "invalid prepared root"
        );
        reiny_core::bindings::validate_namespace(&self.deployment)
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        reiny_core::bindings::validate_namespace(&self.domain)
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        let mut directories = std::collections::BTreeSet::new();
        for node in &self.nodes {
            cancel.check()?;
            node.bindings
                .validate()
                .map_err(|error| anyhow::anyhow!("{}: {error}", node.namespace))?;
            ensure!(
                node.provider.kind == crate::ProviderKind::Process,
                "executable requires process provider"
            );
            ensure!(
                node.provider.bin_dir.is_absolute(),
                "provider bin directory is not absolute"
            );
            let requested: std::collections::BTreeSet<_> = std::iter::once(&node.run.bin)
                .chain(&node.run.companions)
                .collect();
            let bound: std::collections::BTreeSet<_> = node.bindings.executables.iter().collect();
            ensure!(
                requested == bound,
                "prepared executable declarations do not match bindings"
            );
            for bin in requested {
                artifacts::validate_executable_name(bin)?;
                contained_file(
                    &node.bundle_dir,
                    &node.bundle_dir.join(artifacts::executable_name(bin)),
                )?;
            }
            ensure!(
                node.executable
                    == node
                        .bundle_dir
                        .join(artifacts::executable_name(&node.run.bin)),
                "prepared executable does not match run.bin"
            );
            directories.insert(node.bundle_dir.clone());
            match (&node.run.config, &node.config_bundle_dir, &node.config_dir) {
                (Some(config), Some(bundle), Some(origin)) => {
                    contained_file(bundle, config)?;
                    for asset in &node.run.config_assets {
                        ensure!(
                            !asset.is_absolute() && !asset.has_root(),
                            "config asset is not relative"
                        );
                        contained_file(bundle, &lexical_absolute(&origin.join(asset))?)?;
                    }
                    directories.insert(bundle.clone());
                }
                (None, None, None) => ensure!(
                    node.run.config_assets.is_empty(),
                    "config assets require a config"
                ),
                _ => anyhow::bail!("prepared config bundle metadata is inconsistent"),
            }
            engine_files(node, &mut directories)?;
            ensure!(
                fingerprint(node, &self.domain, self.engine.as_deref())? == node.fingerprint,
                "prepared module {} fingerprint mismatch",
                node.namespace
            );
        }
        for (address, resource) in &self.resources {
            reiny_core::bindings::validate_namespace(address)
                .map_err(|error| anyhow::anyhow!("{error}"))?;
            ensure!(
                address.starts_with(&format!("{}/", self.deployment)),
                "resource outside deployment"
            );
            let bundle = resource
                .parent()
                .context("resource has no bundle directory")?;
            contained_file(bundle, resource)?;
            directories.insert(bundle.to_owned());
        }
        for directory in directories {
            artifacts::verify_directory(&directory, cancel)?;
        }
        Ok(())
    }
}

/// The frozen settings files of the engine of `node`, and their bundles.
fn engine_files(
    node: &super::PreparedModule,
    directories: &mut std::collections::BTreeSet<std::path::PathBuf>,
) -> Result<()> {
    for config in [&node.provider.zenoh_config, &node.engine_config]
        .into_iter()
        .flatten()
    {
        let bundle = config
            .parent()
            .context("engine config has no bundle directory")?;
        contained_file(bundle, config)?;
        directories.insert(bundle.to_owned());
    }
    Ok(())
}
