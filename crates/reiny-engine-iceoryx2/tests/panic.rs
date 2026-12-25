//! A callback that panics must not leave an engine that looks healthy
//! (`reiny_engine`, "The contract").

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

use std::sync::Arc;
use std::time::Duration;

use iceoryx2::prelude::*;
use reiny_core::{CongestionControl, Qos};
use reiny_engine::panic_conformance::{Panicking, exercise};
use reiny_engine::{Engine, Key, QueryParams};
use reiny_engine_iceoryx2::Iceoryx2;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(10);
const DOMAIN: &str = "panic";

async fn run(kind: Panicking) {
    let mut config = Config::default();
    let prefix = format!("reiny_panic_{}_{kind:?}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    let open =
        || -> Arc<dyn Engine> { Arc::new(Iceoryx2::with_config(config.clone()).expect("engine")) };
    exercise(kind, (open(), "a"), (open(), "b")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_subscriber_ends_the_engine() {
    run(Panicking::Sample).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_watcher_ends_the_engine() {
    run(Panicking::Presence).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_responder_ends_the_engine() {
    run(Panicking::Query).await;
}

/// Nothing is accepted any more, and the other callbacks are dropped: the streams an application
/// reads from end.
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_engine_refuses_everything() {
    let mut config = Config::default();
    let prefix = format!("reiny_panic_refuse_{}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    let open =
        || -> Arc<dyn Engine> { Arc::new(Iceoryx2::with_config(config.clone()).expect("engine")) };
    let (engine, peer) = (open(), open());
    // Dropping: an engine whose delivery is dead must not hold the test up.
    let dropping = Qos {
        congestion_control: CongestionControl::Drop,
        ..Qos::DEFAULT
    };
    let (held, ended) = std::sync::mpsc::channel::<()>();
    let quiet = Key::output(DOMAIN, "a", "quiet", "Probe");
    let _quiet = engine
        .subscribe(
            &quiet,
            Box::new(move |_| {
                let _ = &held;
            }),
        )
        .expect("subscriber");
    let key = Key::output(DOMAIN, "b", "in", "Probe");
    let _bad = engine
        .subscribe(&key, Box::new(|_| panic!("panicking callback")))
        .expect("subscriber");
    let publisher = engine
        .publisher(&Key::output(DOMAIN, "a", "out", "Probe"), &dropping)
        .expect("publisher");
    let trigger = peer.publisher(&key, &dropping).expect("peer publisher");
    timeout(WAIT, async {
        while publisher.put(vec![0], None).is_ok() {
            // Fails once the peer has noticed that nobody is left.
            let _ = trigger.put(vec![0], None);
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("publishing still succeeds");

    assert_eq!(
        ended.recv_timeout(WAIT),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
        "the engine keeps its callbacks"
    );
    let own = Key::output(DOMAIN, "a", "late", "Probe");
    assert!(engine.publisher(&own, &Qos::DEFAULT).is_err(), "publisher");
    assert!(
        engine.subscribe(&own, Box::new(|_| {})).is_err(),
        "subscribe"
    );
    assert!(engine.respond(&own, Box::new(|_| {})).is_err(), "respond");
    let token = Key::launch(DOMAIN, Some("a"));
    assert!(engine.declare_alive(&token).is_err(), "declare_alive");
    assert!(
        engine.watch_alive(&token, Box::new(|_| {})).is_err(),
        "watch_alive"
    );
    let params = QueryParams {
        payload: Some(vec![0]),
        attachment: None,
        timeout: Duration::from_millis(100),
    };
    assert!(engine.query(&own, params).is_err(), "query");
}
