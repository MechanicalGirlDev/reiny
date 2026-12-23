//! What every engine must do when one of its callbacks panics, see
//! [the contract](crate#the-contract).

use std::sync::Arc;
use std::time::Duration;

use reiny_core::{CongestionControl, Qos};
use tokio::time::{Instant, sleep, timeout};

use crate::{Engine, Guard, Key, QueryParams, RawPublisher};

const WAIT: Duration = Duration::from_secs(10);
const STEP: Duration = Duration::from_millis(20);
const DOMAIN: &str = "panic-conf";

/// The callback that panics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Panicking {
    /// The one of [`Engine::subscribe`].
    Sample,
    /// The one of [`Engine::watch_alive`].
    Presence,
    /// The one of [`Engine::respond`].
    Query,
}

/// An engine and a namespace it may declare in.
pub type Side<'a> = (Arc<dyn Engine>, &'a str);

/// Make `kind` of callback of `engine` panic and check what `peer` sees of it.
///
/// `peer` is another engine on the same bus, or a clone of `engine` where the bus ends with the
/// engine. The engine is of no further use afterwards.
pub async fn exercise(kind: Panicking, (engine, source): Side<'_>, (peer, peer_source): Side<'_>) {
    let token_key = Key::launch(DOMAIN, Some(source));
    let _token = engine.declare_alive(&token_key).expect("token");
    let publisher = engine
        .publisher(
            &Key::output(DOMAIN, source, "out", "Probe"),
            &dropping(engine.as_ref()),
        )
        .expect("publisher");
    until_alive(peer.as_ref(), &token_key, true).await;
    publisher.put(vec![1], None).expect("put before the panic");

    let (_callback, _trigger) =
        trigger(kind, &engine, source, &peer, peer_source, &*publisher).await;

    until_alive(peer.as_ref(), &token_key, false).await;
    assert!(
        publisher.put(vec![2], None).is_err(),
        "publishing recovered"
    );
    // Whether declaring still returns `Ok` is the engine's business; being seen is not.
    let _late = engine.declare_alive(&token_key);
    sleep(Duration::from_millis(500)).await;
    until_alive(peer.as_ref(), &token_key, false).await;
}

/// Declare the panicking callback and call it until publishing fails. Returns what must be held.
async fn trigger(
    kind: Panicking,
    engine: &Arc<dyn Engine>,
    source: &str,
    peer: &Arc<dyn Engine>,
    peer_source: &str,
    publisher: &dyn RawPublisher,
) -> (Guard, Vec<Guard>) {
    let deadline = Instant::now() + WAIT;
    let dead = || publisher.put(vec![0], None).is_err();
    let check = || assert!(Instant::now() < deadline, "publishing still succeeds");
    match kind {
        Panicking::Sample => {
            let key = Key::output(DOMAIN, peer_source, "in", "Probe");
            let callback = engine
                .subscribe(
                    &key,
                    Box::new(|_| panic!("conformance: panicking callback")),
                )
                .expect("subscriber");
            let trigger = peer
                .publisher(&key, &dropping(peer.as_ref()))
                .expect("peer publisher");
            while !dead() {
                check();
                // Fails where the peer is the engine itself and has noticed already.
                let _ = trigger.put(vec![0], None);
                sleep(STEP).await;
            }
            (callback, Vec::new())
        }
        Panicking::Presence => {
            let key = Key::launch(DOMAIN, Some(peer_source));
            let callback = engine
                .watch_alive(
                    &key,
                    Box::new(|_| panic!("conformance: panicking callback")),
                )
                .expect("watcher");
            let token = peer.declare_alive(&key).expect("peer token");
            while !dead() {
                check();
                sleep(STEP).await;
            }
            (callback, vec![token])
        }
        Panicking::Query => {
            let key = Key::output(DOMAIN, source, "serve", "Probe");
            let callback = engine
                .respond(
                    &key,
                    Box::new(|_| panic!("conformance: panicking callback")),
                )
                .expect("responder");
            while !dead() {
                check();
                let params = QueryParams {
                    payload: Some(vec![0]),
                    attachment: None,
                    timeout: Duration::from_millis(100),
                };
                if let Ok(mut replies) = peer.query(&key, params) {
                    let _ = timeout(WAIT, replies.next()).await.expect("replies end");
                }
                sleep(STEP).await;
            }
            (callback, Vec::new())
        }
    }
}

/// Publishers that drop instead of waiting, where the engine can say so: an engine whose delivery
/// is dead must not hold the check up.
fn dropping(engine: &dyn Engine) -> Qos {
    let mut qos = Qos::DEFAULT;
    if engine.caps().congestion_control {
        qos.congestion_control = CongestionControl::Drop;
    }
    qos
}

/// Wait until `peer` sees (`true`) or no longer sees (`false`) the token `key`. An engine that
/// cannot answer any more sees nothing.
async fn until_alive(peer: &dyn Engine, key: &Key, wanted: bool) {
    let found = async {
        loop {
            let keys = peer
                .alive(key, Duration::from_millis(500))
                .await
                .unwrap_or_default();
            if keys.is_empty() != wanted {
                break;
            }
            sleep(STEP).await;
        }
    };
    assert!(
        timeout(WAIT, found).await.is_ok(),
        "token {key} seen: expected {wanted}"
    );
}
