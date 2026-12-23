//! The deterministic namespace suite on one real session, which observes its own declarations, so
//! no discovery delay or fixed port is needed.

#![allow(clippy::expect_used)]

use reiny_engine_zenoh::{Zenoh, zenoh};

#[tokio::test(flavor = "multi_thread")]
async fn zenoh_namespaces() {
    let mut config = zenoh::Config::default();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .expect("config");
    let engine = Zenoh::open(config).await.expect("session");
    reiny_engine::namespace_conformance::exercise(std::sync::Arc::new(engine)).await;
}
