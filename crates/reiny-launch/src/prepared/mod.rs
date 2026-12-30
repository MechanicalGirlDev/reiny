//! Frozen deployment artifacts and their verification.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use reiny_core::bindings::ModuleBindings;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::artifacts;
use crate::artifacts::integrity::digest;
use crate::modules::{ProviderSpec, RunSpec};

/// One immutable, prepared executable module.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedModule {
    /// Canonical executable namespace.
    pub namespace: String,
    /// Application working directory.
    pub module_dir: PathBuf,
    /// Exact compiler artifact or installed executable.
    pub executable: PathBuf,
    /// Immutable executable directory, including explicitly declared helpers.
    pub bundle_dir: PathBuf,
    /// Immutable selected configuration origin directory.
    pub config_dir: Option<PathBuf>,
    /// Immutable common-ancestor tree containing config and all declared assets.
    pub config_bundle_dir: Option<PathBuf>,
    /// Resolved startup and lifecycle settings.
    pub run: RunSpec,
    /// Resolved process provider.
    pub provider: ProviderSpec,
    /// Exact input/output contract.
    pub bindings: ModuleBindings,
    /// Content and startup fingerprint used for delta application.
    pub fingerprint: String,
    /// The frozen settings file of the engine, from version 5 on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_config: Option<PathBuf>,
}

/// A deployment whose artifacts and configurations have been checked.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedDeployment {
    /// Root module directory.
    pub root: PathBuf,
    /// Stable deployment identity.
    pub deployment: String,
    /// Shared communication domain.
    pub domain: String,
    /// All prepared executable modules.
    pub nodes: Vec<PreparedModule>,
    /// Immutable hosted instances; never executed by the legacy process owner.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub components: Vec<PreparedComponent>,
    /// Immutable process hosts keyed by their placement identity.
    #[serde(
        default,
        deserialize_with = "hosted::deserialize_hosts",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub component_hosts: BTreeMap<String, PreparedComponentHost>,
    /// Managed file artifacts keyed by stable address.
    pub resources: std::collections::BTreeMap<String, PathBuf>,
    /// The engine id of a version 5 deployment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
}

/// The version of a prepared file of a version 5 deployment, which names its engine.
const ENGINE_FILE_VERSION: u32 = 3;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    reiny_version: String,
    prepare_protocol: u32,
    payload_sha256: String,
    deployment: PreparedDeployment,
}

impl PreparedDeployment {
    /// Verify and atomically publish a new public prepared file.
    /// An existing destination is never replaced.
    pub fn write_file(&self, path: &Path) -> Result<()> {
        use std::io::Write;
        ensure!(
            !path.exists(),
            "prepared output already exists: {}",
            path.display()
        );
        self.verify()?;
        let envelope = Envelope {
            version: if self.engine.is_some() {
                ENGINE_FILE_VERSION
            } else if self.components.is_empty() {
                1
            } else {
                crate::PREPARED_FILE_VERSION
            },
            reiny_version: crate::VERSION.to_owned(),
            prepare_protocol: crate::PREPARE_PROTOCOL_VERSION,
            payload_sha256: digest(&serde_json::to_vec(self)?),
            deployment: self.clone(),
        };
        let parent = path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut staging = tempfile::Builder::new()
            .prefix(".prepared-")
            .tempfile_in(parent)?;
        serde_json::to_writer(&mut staging, &envelope)?;
        staging.write_all(b"\n")?;
        staging.as_file().sync_all()?;
        staging
            .persist_noclobber(path)
            .with_context(|| format!("publish new prepared output {}", path.display()))?;
        Ok(())
    }

    /// Load a supported envelope and verify its payload and all frozen bytes.
    /// This does not resolve a plan, invoke a builder, or repair artifacts.
    pub fn load_file(path: &Path) -> Result<Self> {
        Self::load(
            &std::fs::read(path)?,
            &format!("prepared file {}", path.display()),
        )
    }

    /// Like [`Self::load_file`], for the bytes of a file that has been read already, such
    /// as one from a pipe.
    ///
    /// # Errors
    ///
    /// The same as [`Self::load_file`].
    pub fn from_slice(bytes: &[u8]) -> Result<Self> {
        Self::load(bytes, "prepared file")
    }

    fn load(bytes: &[u8], source: &str) -> Result<Self> {
        let envelope: Envelope =
            serde_json::from_slice(bytes).with_context(|| format!("parse {source}"))?;
        ensure!(
            matches!(
                envelope.version,
                1 | crate::PREPARED_FILE_VERSION | ENGINE_FILE_VERSION
            ),
            "unsupported prepared file version {}",
            envelope.version
        );
        ensure!(
            envelope.version != 1
                || (envelope.deployment.components.is_empty()
                    && envelope.deployment.component_hosts.is_empty()),
            "version 1 prepared files cannot contain hosted components"
        );
        ensure!(
            envelope.version != 2 || !envelope.deployment.components.is_empty(),
            "version 2 prepared files require hosted components"
        );
        ensure!(
            (envelope.version == ENGINE_FILE_VERSION) == envelope.deployment.engine.is_some(),
            "only a version {ENGINE_FILE_VERSION} prepared file names an engine, and it must"
        );
        if envelope.version == 1 {
            // New optional fields must not widen the original strict v1 shape.
            let raw: serde_json::Value = serde_json::from_slice(bytes)?;
            ensure!(
                raw["deployment"].get("components").is_none()
                    && raw["deployment"].get("component_hosts").is_none(),
                "version 1 prepared files cannot declare hosted fields"
            );
        }
        ensure!(
            envelope.prepare_protocol == crate::PREPARE_PROTOCOL_VERSION,
            "unsupported prepare protocol {}",
            envelope.prepare_protocol
        );
        ensure!(
            envelope.reiny_version == crate::VERSION,
            "prepared file requires reiny {}, running {}",
            envelope.reiny_version,
            crate::VERSION
        );
        ensure!(
            digest(&serde_json::to_vec(&envelope.deployment)?) == envelope.payload_sha256,
            "prepared deployment payload SHA-256 mismatch"
        );
        envelope.deployment.verify()?;
        Ok(envelope.deployment)
    }
}

mod containment;
mod hosted;
mod hosted_verify;
mod legacy_verify;
mod verify;

pub use hosted::{PreparedComponent, PreparedComponentHost};
pub(crate) use hosted::{component_fingerprint, host_fingerprint};
pub(crate) use legacy_verify::validate_legacy;

pub(crate) fn fingerprint(
    node: &PreparedModule,
    domain: &str,
    engine: Option<&str>,
) -> Result<String> {
    let mut hash = Sha256::new();
    // Added only where it is set, so that versions 3 and 4 hash as before.
    if let Some(engine) = engine {
        hash.update(engine);
    }
    hash.update(std::fs::read(&node.executable)?);
    hash.update(node.executable.to_string_lossy().as_bytes());
    hash.update(serde_json::to_vec(&(
        &node.module_dir,
        &node.run,
        &node.provider,
        &node.bindings,
        domain,
    ))?);
    if let Some(config) = &node.run.config {
        hash.update(std::fs::read(config)?);
    }
    if let Some(config) = &node.provider.zenoh_config {
        hash.update(std::fs::read(config)?);
    }
    // Added only where it is set, so that versions 3 and 4 hash as before.
    if let Some(config) = &node.engine_config {
        hash.update(serde_json::to_vec(config)?);
        hash.update(std::fs::read(config)?);
    }
    Ok(format!("{:x}", hash.finalize()))
}
