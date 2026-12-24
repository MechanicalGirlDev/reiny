//! A network that is lost for a while is not a closed transport: the engine keeps its callbacks,
//! the `@stop` responder among them, and a module goes on once the network is back.

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

#[allow(dead_code)] // only the listening session's locator is needed here
mod locator;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use reiny_engine::{Engine, Key, QueryParams};
use reiny_engine_zenoh::{Zenoh, zenoh};
use tokio::time::{Instant, sleep, timeout};

/// Far longer than the lease, so that both sides give the link up.
const LEASE_MS: &str = "1000";
const WAIT: Duration = Duration::from_secs(30);

/// Forward connections to `target`, holding every byte back while `cut` is set, as a pulled
/// cable does: nothing is closed, nothing arrives.
fn proxy(target: String, cut: Arc<AtomicBool>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let address = listener.local_addr().expect("address");
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let Ok(server) = TcpStream::connect(&target) else {
                continue;
            };
            let back = (
                server.try_clone().expect("clone"),
                client.try_clone().expect("clone"),
            );
            for (mut from, mut to) in [(client, server), back] {
                let cut = Arc::clone(&cut);
                std::thread::spawn(move || {
                    let mut buffer = [0; 8192];
                    while let Ok(read) = from.read(&mut buffer) {
                        while cut.load(Ordering::SeqCst) {
                            std::thread::sleep(Duration::from_millis(10));
                        }
                        if read == 0 || to.write_all(&buffer[..read]).is_err() {
                            break;
                        }
                    }
                    let _ = to.shutdown(std::net::Shutdown::Both);
                });
            }
        }
    });
    format!("tcp/{address}")
}

async fn open(listen: &str, connect: &[String]) -> zenoh::Session {
    let mut config = zenoh::Config::default();
    let connect = serde_json::to_string(connect).expect("locators");
    for (key, value) in [
        ("scouting/multicast/enabled", "false"),
        ("scouting/gossip/enabled", "false"),
        ("transport/link/tx/lease", LEASE_MS),
        ("listen/endpoints", listen),
        ("connect/endpoints", &connect),
    ] {
        config.insert_json5(key, value).expect("config");
    }
    zenoh::open(config).await.expect("session")
}

struct Held(Arc<AtomicBool>);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

async fn sees(peer: &Zenoh, key: &Key, wanted: bool) {
    let deadline = Instant::now() + WAIT;
    loop {
        let found = peer
            .alive(key, Duration::from_millis(300))
            .await
            .unwrap_or_default();
        if found.is_empty() != wanted {
            return;
        }
        assert!(Instant::now() < deadline, "seen: expected {wanted}");
        sleep(Duration::from_millis(50)).await;
    }
}

async fn answered(peer: &Zenoh, key: &Key) -> bool {
    let params = QueryParams {
        payload: Some(vec![1]),
        attachment: None,
        timeout: Duration::from_secs(1),
    };
    let Ok(mut replies) = peer.query(key, params) else {
        return false;
    };
    timeout(WAIT, replies.next())
        .await
        .expect("replies end")
        .is_some()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_longer_than_the_lease_keeps_the_callbacks() {
    let owner = open("[\"tcp/127.0.0.1:0\"]", &[]).await;
    let target = locator::locator(&owner)
        .trim_start_matches("tcp/")
        .to_owned();
    let cut = Arc::new(AtomicBool::new(false));
    let module = Zenoh::from_session(open("[]", &[proxy(target, Arc::clone(&cut))]).await);
    let owner = Zenoh::from_session(owner);

    let stop = Key::module("cut", Some("module"), "@stop");
    let ready = Key::module("cut", Some("module"), "@ready");
    let dropped = Arc::new(AtomicBool::new(false));
    let held = Held(Arc::clone(&dropped));
    let replied = stop.clone();
    let _responder = module
        .respond(
            &stop,
            Box::new(move |query| {
                let _held = &held;
                let _ = query.reply(&replied, b"ack".to_vec(), None);
            }),
        )
        .expect("responder");
    let _token = module.declare_alive(&ready).expect("token");
    sees(&owner, &ready, true).await;
    assert!(answered(&owner, &stop).await, "before the cut");

    cut.store(true, Ordering::SeqCst);
    // The peer no longer sees the module: the cut outlasted the lease.
    sees(&owner, &ready, false).await;
    sleep(Duration::from_secs(3)).await;
    assert!(!dropped.load(Ordering::SeqCst), "dropped during the cut");

    cut.store(false, Ordering::SeqCst);
    sees(&owner, &ready, true).await;
    let deadline = Instant::now() + WAIT;
    while !answered(&owner, &stop).await {
        assert!(Instant::now() < deadline, "no answer after the cut");
        sleep(Duration::from_millis(100)).await;
    }
    assert!(!dropped.load(Ordering::SeqCst), "dropped after the cut");
}

/// A program may open and close sessions of its own. Only the one it handed to reiny takes the
/// responders with it.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_session_reiny_was_given_takes_the_responder_with_it() {
    let given = open("[]", &[]).await;
    let engine = Zenoh::from_session(given.clone());
    let dropped = Arc::new(AtomicBool::new(false));
    let held = Held(Arc::clone(&dropped));
    let _responder = engine
        .respond(
            &Key::module("own", Some("module"), "@stop"),
            Box::new(move |_| {
                let _held = &held;
            }),
        )
        .expect("responder");

    for _ in 0..2 {
        let own = open("[]", &[]).await;
        own.close().await.expect("close");
    }
    sleep(Duration::from_millis(500)).await;
    assert!(
        !dropped.load(Ordering::SeqCst),
        "dropped by another session"
    );

    given.close().await.expect("close");
    let gone = async {
        while !dropped.load(Ordering::SeqCst) {
            sleep(Duration::from_millis(20)).await;
        }
    };
    assert!(
        timeout(WAIT, gone).await.is_ok(),
        "kept by a closed session"
    );
}
