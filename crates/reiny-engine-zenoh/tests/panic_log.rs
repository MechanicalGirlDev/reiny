//! The end of a session must not depend on the log: a log that cannot be written is one of the
//! things that panics in a callback.

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

use std::sync::Arc;

use reiny_engine::Engine;
use reiny_engine::panic_conformance::{Panicking, exercise};
use reiny_engine_zenoh::{Zenoh, zenoh};

async fn open(entry: &str, endpoints: &str) -> zenoh::Session {
    let mut config = zenoh::Config::default();
    for (key, value) in [
        ("scouting/multicast/enabled", "false"),
        ("listen/endpoints", r#"["tcp/127.0.0.1:0"]"#),
        (entry, endpoints),
    ] {
        config.insert_json5(key, value).expect("config");
    }
    zenoh::open(config).await.expect("session")
}

/// Two sessions connected over loopback, on a port of the system's choosing.
async fn pair() -> (Zenoh, Zenoh) {
    let first = open("scouting/gossip/enabled", "false").await;
    let locators = first.info().locators().await;
    let endpoints: Vec<String> = locators.iter().map(|l| format!("\"{l}\"")).collect();
    let second = open("connect/endpoints", &format!("[{}]", endpoints.join(","))).await;
    (Zenoh::from_session(first), Zenoh::from_session(second))
}

/// Every event from now on panics, as printing to a stderr whose reader has gone does.
fn break_logging() {
    tracing_subscriber::fmt()
        .with_writer(|| -> std::io::Sink { panic!("the log cannot be written") })
        .try_init()
        .expect("the only subscriber in this test binary");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_with_a_broken_log_still_ends_the_session() {
    let (engine, peer) = pair().await;
    // After the sessions are open: zenoh logs while opening one.
    break_logging();
    let engine: Arc<dyn Engine> = Arc::new(engine);
    exercise(Panicking::Sample, (engine, "a"), (Arc::new(peer), "b")).await;
}
