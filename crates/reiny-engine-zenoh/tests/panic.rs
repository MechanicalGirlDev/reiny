//! A callback that panics must not leave a session that looks healthy
//! (`reiny_engine`, "The contract"), over loopback.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)] // tests may fail by panicking

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use reiny_core::Qos;
use reiny_engine::panic_conformance::{Panicking, exercise};
use reiny_engine::{Engine, Key, Presence, QueryParams};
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

/// Wait until `engine` sees (`true`) or no longer sees (`false`) the token `key`.
async fn until_seen(engine: &impl Engine, key: &Key, wanted: bool) {
    let found = async {
        loop {
            let keys = engine
                .alive(key, Duration::from_millis(500))
                .await
                .expect("alive");
            if keys.is_empty() != wanted {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    assert!(
        timeout(WAIT, found).await.is_ok(),
        "token {key} seen: expected {wanted}"
    );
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

/// The delivery inside the host is a bus of its own, which the other hosts know nothing about.
#[tokio::test(flavor = "multi_thread")]
async fn a_panic_inside_a_routed_host_is_seen_by_the_others() {
    for kind in [Panicking::Sample, Panicking::Presence, Panicking::Query] {
        let (engine, peer) = pair().await;
        let engine = routed("one", engine);
        let peer = routed("two", peer);
        let token = Key::launch(DOMAIN, Some("a"));
        let _token = engine.declare_alive(&token).expect("token");
        until_seen(&peer, &token, true).await;

        let key = Key::output(DOMAIN, "a", "loop", "Probe");
        let _callback = match kind {
            Panicking::Sample => {
                let guard = engine
                    .subscribe(&key, Box::new(|_| panic!("panicking callback")))
                    .expect("subscriber");
                let publisher = engine.publisher(&key, &Qos::DEFAULT).expect("publisher");
                // `Err` if the callback is through before the other half is.
                let _ = publisher.put(vec![0], None);
                guard
            }
            Panicking::Presence => engine
                .watch_alive(&token, Box::new(|_| panic!("panicking callback")))
                .expect("watcher"),
            Panicking::Query => {
                let guard = engine
                    .respond(&key, Box::new(|_| panic!("panicking callback")))
                    .expect("responder");
                let params = QueryParams {
                    payload: Some(vec![0]),
                    attachment: None,
                    timeout: Duration::from_secs(1),
                };
                let mut replies = engine.query(&key, params).expect("query");
                let _ = timeout(WAIT, replies.next()).await.expect("replies end");
                guard
            }
        };

        until_seen(&peer, &token, false).await;
    }
}

/// Callbacks that could end the session must not keep it open.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_engine_closes_its_session_with_callbacks_declared() {
    let (engine, peer) = pair().await;
    let token = Key::launch(DOMAIN, Some("a"));
    let key = Key::output(DOMAIN, "a", "loop", "Probe");
    let _guards = (
        engine.declare_alive(&token).expect("token"),
        engine
            .subscribe(&key, Box::new(|_| {}))
            .expect("subscriber"),
        engine.watch_alive(&token, Box::new(|_| {})).expect("watcher"),
        engine.respond(&key, Box::new(|_| {})).expect("responder"),
    );
    until_seen(&peer, &token, true).await;
    drop(engine);
    until_seen(&peer, &token, false).await;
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

/// The first watcher of a key is told of the tokens there are on the thread that declares it.
/// (Later ones are told by a zenoh thread, like any other event.)
#[tokio::test(flavor = "multi_thread")]
async fn a_panic_while_declaring_is_an_error() {
    let (engine, peer) = pair().await;
    let token_key = Key::launch(DOMAIN, Some("b"));
    let _token = peer.declare_alive(&token_key).unwrap();
    until_seen(&engine, &token_key, true).await;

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
