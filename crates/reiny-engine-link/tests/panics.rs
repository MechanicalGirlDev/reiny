//! A callback that panics ends the delivery thread, so the link ends with it: the MCU must not
//! go on seeing a healthy host that no longer listens.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use common::{Blob, PORTS, WAIT, blob, connect, connect_udp, lost_within};
use prost::Message;
use reiny_core::MessageType;
use reiny_engine::{Engine, Key, Presence, RawPublisher};
use reiny_engine_link::LinkEngine;
use reiny_link::transport::Stream;
use reiny_link::{Host, HostLink};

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

/// Over UDP nothing tells the MCU but silence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panicking_subscriber_closes_the_link() {
    let (mcu, engine, ..) = Box::pin(connect_udp(link())).await;
    let (left_tx, left) = std_mpsc::channel();
    let _fragile = engine
        .watch_alive(
            &launch(),
            Box::new(|event| assert!(matches!(event, Presence::Joined(_)), "watcher panic")),
        )
        .unwrap();
    let _sound = engine
        .watch_alive(
            &launch(),
            Box::new(move |event| {
                if matches!(event, Presence::Left(_)) {
                    let _ = left_tx.send(());
                }
            }),
        )
        .unwrap();
    let _bad = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(|_| panic!("subscriber panic")),
        )
        .unwrap();
    mcu.send("position", &blob(1, 0)).unwrap();
    assert!(lost_within(&mcu, NOTICE).await, "the MCU still sees a host");
    // Presence is retracted, even past a watcher that panics at it.
    left.recv_timeout(WAIT).expect("no Left");
    assert_dead(&engine).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panicking_responder_closes_the_link() {
    let (mcu, engine) = Box::pin(connect(link())).await;
    let _bad = engine
        .respond(
            &Key::output("lab", "bridge", "ask", Blob::TYPE_NAME),
            Box::new(|_| panic!("responder panic")),
        )
        .unwrap();
    let caller = Arc::clone(&mcu);
    let call = tokio::spawn(async move {
        let _ = caller.call::<Blob>("ask", &blob(1, 0), WAIT).await;
    });
    assert!(lost_within(&mcu, NOTICE).await, "the MCU still sees a host");
    assert_dead(&engine).await;
    call.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panicking_watcher_closes_the_link() {
    let (mcu_end, host_end) = tokio::io::duplex(4096);
    let engine = LinkEngine::spawn(Host::bridge("bridge", Stream(host_end)).unwrap(), "lab");
    // Registered before there is a peer, so it first runs on the delivery thread.
    let _bad = engine
        .watch_alive(&launch(), Box::new(|_| panic!("watcher panic")))
        .unwrap();
    let mcu = Host::spawn(link(), Stream(mcu_end));
    assert!(lost_within(&mcu, NOTICE).await, "the MCU still sees a host");
    assert_dead(&engine).await;
}

/// The watchers after one that panics hear every `Left` too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_watcher_that_panics_at_left_does_not_silence_the_others() {
    let (mcu, engine) = Box::pin(connect(link())).await;
    let _fragile = engine
        .watch_alive(
            &launch(),
            Box::new(|event| assert!(matches!(event, Presence::Joined(_)), "watcher panic")),
        )
        .unwrap();
    let (left_tx, left) = std_mpsc::channel();
    // Retracted after `@launch`, where the first watcher panics.
    let position = Key::output("lab", "mcu", "position", Blob::TYPE_NAME);
    let _sound = engine
        .watch_alive(
            &position,
            Box::new(move |event| {
                if matches!(event, Presence::Left(_)) {
                    let _ = left_tx.send(());
                }
            }),
        )
        .unwrap();
    drop(mcu);
    left.recv_timeout(NOTICE)
        .expect("no Left for the publisher");
}

/// What `@stop` is answered with must go when the link closes: the SDK takes the drop for the
/// loss of the transport. A responder declared on a closed link is not held either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_link_holds_no_responder() {
    let (mcu, engine) = Box::pin(connect(link())).await;
    let (dropped, gone) = std_mpsc::channel::<()>();
    let key = Key::output("lab", "bridge", "held", Blob::TYPE_NAME);
    let _held = engine
        .respond(
            &key,
            Box::new(move |_| {
                let _held = &dropped;
            }),
        )
        .unwrap();
    let _bad = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(|_| panic!("subscriber panic")),
        )
        .unwrap();
    mcu.send("position", &blob(1, 0)).unwrap();
    assert!(lost_within(&mcu, NOTICE).await, "the MCU still sees a host");
    assert_eq!(
        gone.recv_timeout(WAIT),
        Err(std_mpsc::RecvTimeoutError::Disconnected),
        "the responder's callback is kept"
    );
    let (dropped, gone) = std_mpsc::channel::<()>();
    let _late = engine.respond(
        &key,
        Box::new(move |_| {
            let _held = &dropped;
        }),
    );
    assert_eq!(
        gone.recv_timeout(WAIT),
        Err(std_mpsc::RecvTimeoutError::Disconnected),
        "a callback declared on a closed link is kept"
    );
}
