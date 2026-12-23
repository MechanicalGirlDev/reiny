//! The engine of a component host, built from the transport its process owner assigned.

use std::sync::Arc;

use reiny_core::host_protocol::{FailureCode, TransportSettings};
use reiny_engine::Engine;

use crate::{Routed, Zenoh};

pub(crate) async fn open(
    transport: &TransportSettings,
    host: &str,
) -> Result<Arc<dyn Engine>, FailureCode> {
    let (connect, listen, multicast_scouting, placement) = match transport {
        TransportSettings::Local { .. } => return Err(FailureCode::ContextOpen),
        TransportSettings::Network {
            connect,
            listen,
            multicast_scouting,
            ..
        } => (connect, listen, multicast_scouting, None),
        TransportSettings::RoutedNetwork {
            connect,
            listen,
            multicast_scouting,
            placement,
            ..
        } => (connect, listen, multicast_scouting, Some(placement)),
    };
    let mut config = zenoh::Config::default();
    for (key, value) in [
        ("connect/endpoints", serde_json::to_string(connect)),
        ("listen/endpoints", serde_json::to_string(listen)),
        (
            "scouting/multicast/enabled",
            serde_json::to_string(multicast_scouting),
        ),
    ] {
        config
            .insert_json5(key, &value.map_err(|_| FailureCode::ContextOpen)?)
            .map_err(|_| FailureCode::ContextOpen)?;
    }
    let engine = Zenoh::open(config)
        .await
        .map_err(|_| FailureCode::ContextOpen)?;
    Ok(match placement {
        Some(placement) => Arc::new(
            Routed::new(host, placement.clone(), engine).map_err(|_| FailureCode::Assignment)?,
        ),
        None => Arc::new(engine),
    })
}
