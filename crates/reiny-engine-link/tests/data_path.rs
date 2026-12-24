//! The data path through a `LinkEngine` (duplex stream, no hardware): a bridge route survives a
//! failed send, and a callback never holds up the rest of the engine.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use common::{Blob, PORTS, WAIT, blob, bridged, connect, next_command};
use prost::Message;
use reiny::engine::conformance::{Standalone, cloudy_in};
use reiny_core::MessageType;
use reiny_engine::{Engine, Key};
use reiny_engine_link::LinkEngine;
use reiny_link::HostLink;
use tokio::time::timeout;

#[tokio::test(flavor = "multi_thread")]
async fn bridge_survives_an_oversized_message() {
    let (mcu, publisher, _bridge, _contexts) = Box::pin(bridged()).await;
    publisher.send(blob(1, 8)).await.unwrap();
    assert!(next_command(&mcu, 1).await, "route works");
    publisher.send(blob(2, 8192)).await.unwrap(); // larger than the link frame
    tokio::time::sleep(Duration::from_millis(300)).await;
    publisher.send(blob(3, 8)).await.unwrap();
    assert!(next_command(&mcu, 3).await, "the route is dead");
}

#[tokio::test(flavor = "multi_thread")]
async fn bridge_survives_a_burst() {
    let (mcu, publisher, _bridge, _contexts) = Box::pin(bridged()).await;
    let reader = mcu.clone();
    let drain = tokio::spawn(async move { while reader.recv().await.is_some() {} });
    for seq in 0..200 {
        publisher.send(blob(seq, 1024)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    drain.abort();
    let _ = drain.await;
    publisher.send(blob(1000, 8)).await.unwrap();
    assert!(next_command(&mcu, 1000).await, "the route is dead");
}

/// A `fifo` input that nobody reads drops its oldest; the other inputs keep receiving.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unread_input_stalls_no_other_input() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let module = cloudy_in(engine.clone(), "app", "lab").await;
    let unread = module.subscriber::<Blob>().build().unwrap();
    let mut read = module.subscriber::<Blob>().build().unwrap();
    for seq in 0..600 {
        while mcu.send("position", &blob(seq, 8)).is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let got = timeout(WAIT, read.recv())
            .await
            .expect("the unread input stalled the engine");
        assert_eq!(got.map(|sample| sample.seq), Some(seq));
    }
    let stats = unread.stats();
    assert_eq!((stats.received, stats.dropped), (600, 600 - 256));
}

/// A callback that does not return may stall reception, but a command to the MCU must still
/// leave: `put` takes the lock that the receive task holds while it is blocked in a callback.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_link_subscriber_does_not_block_publishing() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    link.subscribes::<Blob>("command").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    // reiny's own callbacks never wait, but the engine does not require that of a callback.
    let (release, gate) = std_mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    let (entered_tx, entered) = std_mpsc::channel();
    let _sub = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(move |_| {
                let _ = entered_tx.send(());
                let _ = gate.lock().unwrap().recv();
            }),
        )
        .unwrap();
    let publisher = engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap();
    assert!(mcu.send("position", &blob(1, 8)).unwrap());
    entered.recv_timeout(WAIT).expect("callback blocked");
    let (done_tx, done) = std_mpsc::channel();
    let sender = std::thread::spawn(move || {
        publisher
            .put(
                blob(9, 8).encode_to_vec(),
                Some(Blob::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()),
            )
            .unwrap();
        let _ = done_tx.send(());
    });
    let finished = done.recv_timeout(Duration::from_secs(3));
    drop(release);
    sender.join().unwrap();
    assert!(finished.is_ok(), "put blocked for 3 s");
}

/// Control for the bridge tests: the link itself recovers from both errors; only the bridge stops.
#[tokio::test(flavor = "multi_thread")]
async fn link_put_errors_are_transient() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.subscribes::<Blob>("command").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let publisher = engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap();
    let put = |seq, len| {
        publisher.put(
            blob(seq, len).encode_to_vec(),
            Some(Blob::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()),
        )
    };
    let oversized = put(1, 8192).expect_err("oversized").to_string();
    let burst = (0..200)
        .find_map(|seq| put(seq, 1024).err())
        .expect("a burst fills the buffer")
        .to_string();
    eprintln!("oversized: {oversized}; burst: {burst}");
    let reader = mcu.clone();
    let drain = tokio::spawn(async move { while reader.recv().await.is_some() {} });
    tokio::time::sleep(Duration::from_secs(1)).await;
    drain.abort();
    let _ = drain.await;
    put(1000, 8).unwrap();
    assert!(next_command(&mcu, 1000).await);
}

fn command_publisher(engine: &LinkEngine) -> Box<dyn reiny_engine::RawPublisher> {
    engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap()
}

fn put_command(publisher: &dyn reiny_engine::RawPublisher, seq: u32) {
    publisher
        .put(
            blob(seq, 8).encode_to_vec(),
            Some(Blob::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()),
        )
        .unwrap();
}

/// Publish from another thread while the callback waits for it, as a callback that publishes
/// (a relay, say) does in effect. A callback that held the engine's lock would time out here
/// instead of deadlocking the test process.
fn put_from_callback(
    publisher: &Arc<dyn reiny_engine::RawPublisher>,
    done: &std_mpsc::Sender<bool>,
) {
    let (tx, rx) = std_mpsc::channel();
    let publisher = publisher.clone();
    std::thread::spawn(move || {
        put_command(publisher.as_ref(), 7);
        let _ = tx.send(());
    });
    let _ = done.send(rx.recv_timeout(Duration::from_secs(3)).is_ok());
}

/// A callback that publishes must not wait on the engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscriber_callback_can_publish() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    link.subscribes::<Blob>("command").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let publisher: Arc<dyn reiny_engine::RawPublisher> = command_publisher(&engine).into();
    let (done_tx, done) = std_mpsc::channel();
    let _sub = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(move |_| put_from_callback(&publisher, &done_tx)),
        )
        .unwrap();
    assert!(mcu.send("position", &blob(1, 8)).unwrap());
    assert!(
        done.recv_timeout(WAIT).unwrap(),
        "put waited for the callback"
    );
    assert!(next_command(&mcu, 7).await);
}

/// The same for a responder callback.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_responder_callback_can_publish() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.subscribes::<Blob>("command").unwrap();
    link.rpc_client::<Blob>("ask").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let publisher: Arc<dyn reiny_engine::RawPublisher> = command_publisher(&engine).into();
    let (done_tx, done) = std_mpsc::channel();
    let _server = engine
        .respond(
            &Key::output("lab", "bridge", "ask", Blob::TYPE_NAME),
            Box::new(move |_| put_from_callback(&publisher, &done_tx)),
        )
        .unwrap();
    let caller = mcu.clone();
    let call = tokio::spawn(async move { caller.call::<Blob>("ask", &blob(1, 8), WAIT).await });
    assert!(
        done.recv_timeout(WAIT).unwrap(),
        "put waited for the callback"
    );
    assert!(next_command(&mcu, 7).await);
    call.abort();
}

/// Each subscriber sees the peer's data in the order it arrived.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_subscriber_keeps_the_order_of_arrival() {
    const COUNT: u32 = 200;
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let mut guards = Vec::new();
    let mut logs = Vec::new();
    for _ in 0..2 {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        guards.push(
            engine
                .subscribe(
                    &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
                    Box::new(move |sample| {
                        let _ = tx.send(Blob::decode(sample.payload.as_slice()).unwrap().seq);
                    }),
                )
                .unwrap(),
        );
        logs.push(rx);
    }
    for seq in 0..COUNT {
        while mcu.send("position", &blob(seq, 8)).is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    for mut log in logs {
        for seq in 0..COUNT {
            assert_eq!(timeout(WAIT, log.recv()).await.unwrap(), Some(seq));
        }
    }
}
