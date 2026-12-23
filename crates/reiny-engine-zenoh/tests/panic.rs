//! A callback that panics must not leave a session that looks healthy
//! (`reiny_engine`, "The contract"), over loopback.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)] // tests may fail by panicking

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use reiny_core::Qos;
use reiny_engine::panic_conformance::{Panicking, exercise};
use reiny_engine::{Engine, Key, Presence};
use reiny_engine_zenoh::{Routed, Zenoh, zenoh};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(10);
const DOMAIN: &str = "panic";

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

fn shared(engine: impl Engine) -> Arc<dyn Engine> {
    Arc::new(engine)
}

fn routed(host: &str, session: Zenoh) -> Routed {
    let placement = BTreeMap::from([("a".into(), "one".into()), ("b".into(), "two".into())]);
    Routed::new(host, placement, session).expect("routed")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_subscriber_ends_the_session() {
    let (engine, peer) = pair().await;
    exercise(Panicking::Sample, (shared(engine), "a"), (shared(peer), "b")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_watcher_ends_the_session() {
    let (engine, peer) = pair().await;
    exercise(Panicking::Presence, (shared(engine), "a"), (shared(peer), "b")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_responder_ends_the_session() {
    let (engine, peer) = pair().await;
    exercise(Panicking::Query, (shared(engine), "a"), (shared(peer), "b")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_routed_host_ends_with_its_session() {
    for kind in [Panicking::Sample, Panicking::Presence, Panicking::Query] {
        let (engine, peer) = pair().await;
        let engine = shared(routed("one", engine));
        let peer = shared(routed("two", peer));
        exercise(kind, (engine, "a"), (peer, "b")).await;
    }
}

/// The watching side is told, which is how a peer or a process owner reacts.
#[tokio::test(flavor = "multi_thread")]
async fn a_watching_peer_is_told_that_the_tokens_left() {
    let (engine, peer) = pair().await;
    let token_key = Key::launch(DOMAIN, Some("a"));
    let (events_tx, mut events) = mpsc::unbounded_channel();
    let _watch = peer
        .watch_alive(&token_key, Box::new(move |e| drop(events_tx.send(e))))
        .unwrap();
    let _token = engine.declare_alive(&token_key).unwrap();
    let joined = timeout(WAIT, events.recv()).await.unwrap().unwrap();
    assert!(matches!(joined, Presence::Joined(_)), "{joined:?}");

    let key = Key::output(DOMAIN, "b", "in", "Probe");
    let _subscriber = engine
        .subscribe(&key, Box::new(|_| panic!("probe")))
        .unwrap();
    let publisher = peer.publisher(&key, &Qos::DEFAULT).unwrap();
    let left = async {
        loop {
            publisher.put(vec![0], None).unwrap();
            if let Ok(event) = timeout(Duration::from_millis(50), events.recv()).await {
                break event;
            }
        }
    };
    let left = timeout(WAIT, left).await.expect("no Left");
    assert!(matches!(left, Some(Presence::Left(_))), "{left:?}");
}

/// The history of a new watcher is replayed on the thread that declares it.
#[tokio::test(flavor = "multi_thread")]
async fn a_panic_while_declaring_is_an_error() {
    let (engine, peer) = pair().await;
    let token_key = Key::launch(DOMAIN, Some("b"));
    let _token = peer.declare_alive(&token_key).unwrap();
    while engine
        .alive(&token_key, Duration::from_millis(500))
        .await
        .unwrap()
        .is_empty()
    {
        sleep(Duration::from_millis(20)).await;
    }
    // Once to be told of the peer's token, so that the second watcher replays it at once.
    let (seen_tx, mut seen) = mpsc::unbounded_channel();
    let _first = engine
        .watch_alive(&token_key, Box::new(move |e| drop(seen_tx.send(e))))
        .unwrap();
    timeout(WAIT, seen.recv()).await.unwrap().unwrap();

    let declared = engine.watch_alive(&token_key, Box::new(|_| panic!("probe")));
    let publisher = engine.publisher(&Key::output(DOMAIN, "a", "out", "Probe"), &Qos::DEFAULT);
    assert!(
        declared.is_err() && publisher.is_err(),
        "declared={} publisher={}",
        declared.is_ok(),
        publisher.is_ok()
    );
}

/// A session hears its own publications on the publishing thread.
#[tokio::test(flavor = "multi_thread")]
async fn a_panic_on_the_publishing_thread_fails_the_put() {
    let (engine, _peer) = pair().await;
    let key = Key::output(DOMAIN, "a", "loop", "Probe");
    let _subscriber = engine
        .subscribe(&key, Box::new(|_| panic!("probe")))
        .unwrap();
    let publisher = engine.publisher(&key, &Qos::DEFAULT).unwrap();
    assert!(publisher.put(vec![0], None).is_err());
}
