//! The end of a session must not depend on the log: a log that cannot be written is one of the
//! things that panics in a callback.

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

mod locator;

use std::sync::Arc;

use reiny_core::Qos;
use reiny_engine::panic_conformance::{Panicking, exercise};
use reiny_engine::{Engine, Key};
use reiny_engine_zenoh::{Zenoh, zenoh};

async fn open(connect: &[String]) -> zenoh::Session {
    let mut config = zenoh::Config::default();
    let connect = serde_json::to_string(connect).expect("locators");
    for (key, value) in [
        ("scouting/multicast/enabled", "false"),
        ("listen/endpoints", &format!("[\"{}\"]", locator::LISTEN)),
        ("connect/endpoints", &connect),
    ] {
        config.insert_json5(key, value).expect("config");
    }
    zenoh::open(config).await.expect("session")
}

/// Two sessions connected over loopback, on a port of the system's choosing.
async fn pair() -> (Zenoh, Zenoh) {
    let first = open(&[]).await;
    let second = open(&[locator::locator(&first)]).await;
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
    let (own, _other) = pair().await;
    let key = Key::output("panic", "a", "loop", "Probe");
    let _subscriber = own
        .subscribe(&key, Box::new(|_| panic!("panicking callback")))
        .expect("subscriber");
    let publisher = own.publisher(&key, &Qos::DEFAULT).expect("publisher");
    // After the sessions are open: zenoh logs while opening one.
    break_logging();
    // Delivery on the publishing thread: it must get an error, not the panic of the log.
    assert!(publisher.put(vec![0], None).is_err());
    let engine: Arc<dyn Engine> = Arc::new(engine);
    exercise(Panicking::Sample, (engine, "a"), (Arc::new(peer), "b")).await;
}
