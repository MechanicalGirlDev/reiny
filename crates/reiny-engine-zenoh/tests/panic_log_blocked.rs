//! A panicking callback must not wait for the log either: a write to a pipe that nobody reads
//! never returns. The session ends and the peers are told, and whoever delivered on its own
//! thread gets that thread back.

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

mod locator;

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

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

/// Holds the writer of the line about the panic for longer than the test waits for anything.
struct Blocked;

impl Write for Blocked {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains("a callback panicked") {
            std::thread::sleep(Duration::from_secs(30));
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Two sessions connected over loopback, on a port of the system's choosing.
async fn pair() -> (Zenoh, Zenoh) {
    let first = open(&[]).await;
    let second = open(&[locator::locator(&first)]).await;
    (Zenoh::from_session(first), Zenoh::from_session(second))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_with_a_blocked_log_holds_nobody_up() {
    let (engine, peer) = pair().await;
    let (own, _other) = pair().await;
    let key = Key::output("panic", "a", "loop", "Probe");
    let _subscriber = own
        .subscribe(&key, Box::new(|_| panic!("panicking callback")))
        .expect("subscriber");
    let publisher = own.publisher(&key, &Qos::DEFAULT).expect("publisher");
    // After the sessions are open: zenoh logs while opening one.
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(|| Blocked)
        .try_init()
        .expect("the only subscriber in this test binary");
    // Delivery on the publishing thread.
    let (back, put) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = back.send(publisher.put(vec![0], None).is_err());
    });
    assert_eq!(
        put.recv_timeout(Duration::from_secs(5)),
        Ok(true),
        "the publishing thread does not come back"
    );
    // Delivery on a thread of zenoh.
    exercise(
        Panicking::Sample,
        (Arc::new(engine), "a"),
        (Arc::new(peer), "b"),
    )
    .await;
}
