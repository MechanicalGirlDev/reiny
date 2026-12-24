//! The end of the link must not wait for the log either: a write to a pipe that nobody reads
//! never returns, and watchers must still hear that the peer is gone.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::io::Write;
use std::time::Duration;

use common::{Blob, PORTS, WAIT, blob, connect, lost_within};
use prost::Message;
use reiny_core::MessageType;
use reiny_engine::{Engine, Key, RawPublisher};
use reiny_engine_link::LinkEngine;
use reiny_link::HostLink;

/// Longer than the link's 3 s silence timeout.
const NOTICE: Duration = Duration::from_secs(6);

fn link() -> HostLink {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    link.subscribes::<Blob>("command").unwrap();
    link.rpc_client::<Blob>("ask").unwrap();
    link
}

fn launch() -> Key {
    Key::module("lab", Some("mcu"), "@launch")
}

fn command(engine: &LinkEngine) -> Box<dyn RawPublisher> {
    engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap()
}

/// Nothing about the engine looks alive any more.
async fn assert_dead(engine: &LinkEngine) {
    let fp = Blob::SCHEMA_FINGERPRINT.to_le_bytes().to_vec();
    let sent = command(engine).put(blob(1, 0).encode_to_vec(), Some(fp));
    assert!(sent.is_err(), "put returned Ok on a dead engine");
    assert!(!engine.host().is_connected());
    assert_eq!(engine.peer(), None);
    // The delivery thread retracts presence after it has closed the link.
    let launch = launch();
    let retracted = async {
        while !engine.alive(&launch, WAIT).await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    assert!(
        tokio::time::timeout(WAIT, retracted).await.is_ok(),
        "presence stays"
    );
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

fn block_logging() {
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(|| Blocked)
        .try_init()
        .expect("the only subscriber in this test binary");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panic_with_a_blocked_log_still_closes_the_link() {
    let (mcu, engine) = Box::pin(connect(link())).await;
    let _bad = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(|_| panic!("subscriber panic")),
        )
        .unwrap();
    block_logging();
    mcu.send("position", &blob(1, 0)).unwrap();
    assert!(lost_within(&mcu, NOTICE).await, "the MCU still sees a host");
    assert_dead(&engine).await;
}
