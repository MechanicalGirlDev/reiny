//! The SDK conformance suite over two real zenoh sessions over loopback.

#![allow(clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use reiny::engine::conformance::{cloudy, exercise};
use reiny_engine_zenoh::{Zenoh, zenoh};

mod locator;
mod peers;

/// A peer session with multicast off that uses `endpoint` under `key`.
async fn session(key: &str, endpoint: &str) -> zenoh::Session {
    let mut config = zenoh::Config::default();
    for (k, v) in [
        (key, format!("[\"{endpoint}\"]")),
        ("scouting/multicast/enabled", "false".to_string()),
    ] {
        config
            .insert_json5(k, &v)
            .unwrap_or_else(|e| panic!("zenoh config {k}: {e}"));
    }
    zenoh::open(config)
        .await
        .unwrap_or_else(|e| panic!("opening zenoh session: {e}"))
}

/// A session listening on a port the kernel picks.
async fn listen() -> zenoh::Session {
    session("listen/endpoints", locator::LISTEN).await
}

/// A session connected to `hub`.
async fn connect(hub: &zenoh::Session) -> zenoh::Session {
    session("connect/endpoints", &locator::locator(hub)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn zenoh() {
    let first = listen().await;
    let a = cloudy(Arc::new(Zenoh::from_session(first.clone())), "a").await;
    let b = cloudy(Arc::new(Zenoh::from_session(connect(&first).await)), "b").await;
    peers::wait_peers(&first, 1).await;
    exercise(a, b).await;
}
