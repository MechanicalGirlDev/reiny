//! The SDK conformance suite over two real zenoh sessions (loopback 37453).

#![allow(clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use reiny::engine::conformance::{cloudy, exercise};
use reiny_engine_zenoh::{Zenoh, zenoh};

mod peers;

const ENDPOINT: &str = "tcp/127.0.0.1:37453";

async fn session(listen: bool) -> zenoh::Session {
    let mut config = zenoh::Config::default();
    let key = if listen {
        "listen/endpoints"
    } else {
        "connect/endpoints"
    };
    for (k, v) in [
        ("scouting/multicast/enabled", "false".to_string()),
        (key, format!("[\"{ENDPOINT}\"]")),
    ] {
        config
            .insert_json5(k, &v)
            .unwrap_or_else(|e| panic!("zenoh config {k}: {e}"));
    }
    zenoh::open(config)
        .await
        .unwrap_or_else(|e| panic!("opening zenoh session: {e}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn zenoh() {
    let first = session(true).await;
    let a = cloudy(Arc::new(Zenoh::from_session(first.clone())), "a").await;
    let b = cloudy(Arc::new(Zenoh::from_session(session(false).await)), "b").await;
    peers::wait_peers(&first, 1).await;
    exercise(a, b).await;
}
