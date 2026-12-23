use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::io::AsyncReadExt;

use super::protocol::{ComponentAssignment, FactoryRegistration, FailureCode, Prepare};
use super::{ProcessError, ProcessLimits};
use crate::component::{ComponentInstanceSpec, HostOptions};
use crate::engine::{Engine, EngineSource};

pub(super) async fn prepare(
    request: Prepare,
    required: &[FactoryRegistration],
    limits: ProcessLimits,
    host: &str,
    source: Option<&dyn EngineSource>,
) -> Result<(HostOptions, Vec<ComponentInstanceSpec>), ProcessError> {
    if request.assignments.is_empty() || request.assignments.len() > limits.instances {
        return Err(ProcessError::new(FailureCode::Assignment));
    }
    let factories: BTreeSet<_> = request
        .assignments
        .iter()
        .map(|assignment| &assignment.implementation)
        .collect();
    if factories != required.iter().collect() {
        return Err(ProcessError::new(FailureCode::Factory));
    }
    super::placement::validate(&request, limits.instances, host)?;
    let mut instances = Vec::with_capacity(request.assignments.len());
    for assignment in request.assignments {
        instances.push(instance(assignment).await?);
    }
    let (domain, engine) = engine(request.transport, host, source).await?;
    Ok((
        HostOptions {
            domain,
            engine,
            startup_timeout: limits.startup,
            stop_timeout: limits.shutdown,
        },
        instances,
    ))
}

async fn instance(assignment: ComponentAssignment) -> Result<ComponentInstanceSpec, ProcessError> {
    let mut config = None;
    let mut config_origin = None;
    if let Some(origin) = assignment.config_origin {
        let directory = PathBuf::from(origin.directory);
        if !directory.is_absolute() {
            return Err(ProcessError::new(FailureCode::Assignment));
        }
        let directory = tokio::fs::canonicalize(directory)
            .await
            .map_err(|_| ProcessError::new(FailureCode::Assignment))?;
        if !tokio::fs::metadata(&directory)
            .await
            .map_err(|_| ProcessError::new(FailureCode::Assignment))?
            .is_dir()
        {
            return Err(ProcessError::new(FailureCode::Assignment));
        }
        if let Some(file) = origin.config_file {
            let path = Path::new(&file);
            if !path.is_absolute() {
                return Err(ProcessError::new(FailureCode::Assignment));
            }
            let path = tokio::fs::canonicalize(path)
                .await
                .map_err(|_| ProcessError::new(FailureCode::Assignment))?;
            if !path.starts_with(&directory) {
                return Err(ProcessError::new(FailureCode::Assignment));
            }
            if !tokio::fs::metadata(&path)
                .await
                .map_err(|_| ProcessError::new(FailureCode::Assignment))?
                .is_file()
            {
                return Err(ProcessError::new(FailureCode::Assignment));
            }
            let file = tokio::fs::File::open(&path)
                .await
                .map_err(|_| ProcessError::new(FailureCode::Assignment))?;
            let mut bytes = Vec::new();
            let limit = u64::from(super::protocol::MAX_FRAME_BYTES);
            file.take(limit + 1)
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| ProcessError::new(FailureCode::Assignment))?;
            if u64::try_from(bytes.len()).map_or(true, |length| length > limit) {
                return Err(ProcessError::new(FailureCode::Assignment));
            }
            let text = std::str::from_utf8(&bytes)
                .map_err(|_| ProcessError::new(FailureCode::Assignment))?;
            config = Some(
                match path.extension().and_then(|extension| extension.to_str()) {
                    Some("toml") => text
                        .parse::<toml::Table>()
                        .map_err(|_| ProcessError::new(FailureCode::Assignment))?,
                    Some("json") => super::codec::decode(text.as_bytes())?,
                    _ => serde_yaml::from_str(text)
                        .map_err(|_| ProcessError::new(FailureCode::Assignment))?,
                },
            );
        }
        config_origin = Some(directory);
    }
    Ok(ComponentInstanceSpec {
        factory_id: assignment.implementation.factory,
        bindings: assignment.bindings,
        config,
        config_origin,
    })
}

async fn engine(
    transport: super::protocol::TransportSettings,
    host: &str,
    source: Option<&dyn EngineSource>,
) -> Result<(String, Arc<dyn Engine>), ProcessError> {
    use super::protocol::TransportSettings;
    let domain = transport.domain().to_owned();
    let local = matches!(transport, TransportSettings::Local { .. });
    let source = if local {
        None
    } else {
        Some(source.ok_or_else(|| ProcessError::new(FailureCode::ContextOpen))?)
    };
    reiny_engine::validate_segment("domain", &domain)
        .map_err(|_| ProcessError::new(FailureCode::Assignment))?;
    let engine = match source {
        Some(source) => source
            .open_hosted(&transport, host)
            .await
            .map_err(ProcessError::new)?,
        None => Arc::new(crate::engine::Local::new()),
    };
    Ok((domain, engine))
}
