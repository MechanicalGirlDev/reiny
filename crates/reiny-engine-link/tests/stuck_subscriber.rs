//! A subscriber that does not return holds up what the engine delivers, never what it sends.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::time::{Duration, Instant};

use common::{Blob, PORTS, WAIT, blob, connect};
use prost::Message;
use reiny_core::MessageType;
use reiny_engine::{Engine, Guard, Key, QueryParams, RawPublisher};
use reiny_engine_link::LinkEngine;
use reiny_link::{Host, HostEvent, HostLink};
use tokio::time::timeout;

fn link() -> HostLink {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    link.publishes_latched::<Blob>("state").unwrap();
    link.publishes::<Blob>("estop").unwrap();
    link.publishes::<Blob>("status").unwrap();
    link.subscribes::<Blob>("command").unwrap();
    link.rpc_server::<Blob>("serve").unwrap();
    link.rpc_client::<Blob>("ask").unwrap();
    link
}

fn key(port: &str) -> Key {
    Key::output("lab", "mcu", port, Blob::TYPE_NAME)
}

fn command(engine: &LinkEngine) -> Arc<dyn RawPublisher> {
    engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap()
        .into()
}

fn fp() -> Vec<u8> {
    Blob::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()
}

fn put(publisher: &dyn RawPublisher, seq: u32) -> reiny_engine::Result<()> {
    publisher.put(blob(seq, 8).encode_to_vec(), Some(fp()))
}

/// A subscriber of `position` whose callback does not return until the sender is dropped, and then
/// reports every sample it was given.
struct Stuck {
    release: Option<std_mpsc::Sender<()>>,
    entered: std_mpsc::Receiver<()>,
    seen: std_mpsc::Receiver<u32>,
    _guard: Guard,
}

fn stuck(engine: &LinkEngine) -> Stuck {
    let (release, gate) = std_mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    let (entered_tx, entered) = std_mpsc::channel();
    let (seen_tx, seen) = std_mpsc::channel();
    let guard = engine
        .subscribe(
            &key("position"),
            Box::new(move |sample| {
                let _ = entered_tx.send(());
                let _ = gate.lock().unwrap().recv();
                let _ = seen_tx.send(Blob::decode(sample.payload.as_slice()).unwrap().seq);
            }),
        )
        .unwrap();
    Stuck {
        release: Some(release),
        entered,
        seen,
        _guard: guard,
    }
}

async fn send_positions(mcu: &Host, count: u32) {
    timeout(WAIT, async {
        for seq in 0..count {
            while mcu.send("position", &blob(seq, 8)).is_err() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    })
    .await
    .expect("the host stopped reading");
    // Everything sent above has reached the host or is waiting in front of it.
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// Read the MCU's events for `window`: whether command `seq` arrived and whether the link dropped
/// (by silence, or by the host closing the stream).
async fn watch(mcu: &Host, seq: u32, window: Duration) -> (bool, bool) {
    let (mut arrived, mut lost) = (false, false);
    let end = tokio::time::Instant::now() + window;
    while let Ok(event) = tokio::time::timeout_at(end, mcu.recv()).await {
        let Some(event) = event else {
            return (arrived, true);
        };
        lost |= event == HostEvent::Disconnected;
        arrived |= event.decode::<Blob>().is_some_and(|b| b.seq == seq);
    }
    (arrived, lost)
}

/// Commands leave, early and late (past the link's 3 s silence timeout), and the MCU stays
/// connected.
async fn commands_leave(backlog: u32) {
    let (mcu, engine) = Box::pin(connect(link())).await;
    let stuck = stuck(&engine);
    send_positions(&mcu, backlog).await;
    stuck.entered.recv_timeout(WAIT).expect("callback blocked");
    let publisher = command(&engine);
    put(publisher.as_ref(), 4242).unwrap();
    let (arrived, lost) = watch(&mcu, 4242, Duration::from_secs(1)).await;
    assert!(
        arrived,
        "backlog {backlog}: put returned Ok, nothing arrived"
    );
    assert!(!lost, "backlog {backlog}: the MCU lost the link");
    let (_, lost) = watch(&mcu, 0, Duration::from_millis(3500)).await;
    assert!(!lost, "backlog {backlog}: the MCU lost the link");
    put(publisher.as_ref(), 4243).unwrap();
    let (arrived, lost) = watch(&mcu, 4243, Duration::from_secs(1)).await;
    assert!(arrived && !lost, "backlog {backlog}: late command");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_leave_with_100_samples_waiting() {
    commands_leave(100).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_leave_with_300_samples_waiting() {
    commands_leave(300).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_leave_with_1000_samples_waiting() {
    commands_leave(1000).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_leave_with_5000_samples_waiting() {
    commands_leave(5000).await;
}

/// The callback must not sit on the only thread that runs the driver.
#[test]
fn commands_leave_on_a_single_threaded_runtime() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (engine_tx, engine_rx) = std_mpsc::channel();
    let (done_tx, done) = std_mpsc::channel();
    let app = std::thread::spawn(move || {
        runtime.block_on(async {
            let (mcu, engine) = Box::pin(connect(link())).await;
            let stuck = stuck(&engine);
            mcu.send("position", &blob(1, 8)).unwrap();
            engine_tx.send((command(&engine), stuck)).unwrap();
            let arrived = watch(&mcu, 4242, Duration::from_secs(3)).await.0;
            done_tx.send(arrived).unwrap();
        });
    });
    let (publisher, stuck) = engine_rx.recv_timeout(WAIT).unwrap();
    // A command from a thread of the application, while the callback is stuck.
    let entered = stuck.entered.recv_timeout(WAIT);
    let sent = put(publisher.as_ref(), 4242);
    let arrived = done.recv_timeout(WAIT);
    drop(stuck);
    app.join().unwrap();
    entered.expect("callback blocked");
    sent.unwrap();
    assert_eq!(arrived, Ok(true), "put returned Ok, nothing arrived");
}

/// A reply does not wait behind data that a subscriber has not taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reply_reaches_its_caller_past_waiting_data() {
    let (mcu, engine) = Box::pin(connect(link())).await;
    let stuck = stuck(&engine);
    send_positions(&mcu, 1000).await;
    let mut replies = engine
        .query(
            &key("serve"),
            QueryParams {
                payload: Some(blob(5, 8).encode_to_vec()),
                attachment: Some(fp()),
                timeout: WAIT,
            },
        )
        .unwrap();
    let Some(HostEvent::Request { seq, hash, .. }) = timeout(WAIT, mcu.recv()).await.unwrap()
    else {
        panic!("no request")
    };
    mcu.reply_raw(
        seq,
        hash,
        Blob::SCHEMA_FINGERPRINT,
        &blob(6, 8).encode_to_vec(),
    )
    .unwrap();
    let reply = timeout(Duration::from_secs(2), replies.next()).await;
    drop(stuck);
    let sample = reply.expect("reply held back").unwrap().unwrap();
    assert_eq!(Blob::decode(sample.payload.as_slice()).unwrap().seq, 6);
}

/// What waits is bounded: the oldest samples of the flooding type go first, another type keeps its
/// sample, and what is delivered stays in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_data_is_bounded_and_stays_in_order() {
    let (mcu, engine) = Box::pin(connect(link())).await;
    let mut stuck = stuck(&engine);
    let (state_tx, state) = std_mpsc::channel();
    let _state = engine
        .subscribe(
            &key("state"),
            Box::new(move |sample| {
                let _ = state_tx.send(Blob::decode(sample.payload.as_slice()).unwrap().seq);
            }),
        )
        .unwrap();
    send_positions(&mcu, 1).await;
    stuck.entered.recv_timeout(WAIT).expect("callback blocked");
    send_positions(&mcu, 1000).await; // fills every queue short of the limit
    assert!(mcu.send("state", &blob(77, 8)).unwrap());
    send_positions(&mcu, 5000).await;
    drop(stuck.release.take());
    let mut seen = Vec::new();
    while let Ok(seq) = stuck.seen.recv_timeout(Duration::from_secs(1)) {
        seen.push(seq);
    }
    assert_eq!(seen.last(), Some(&4999), "the newest sample is kept");
    // 1 in the callback, 256 in the event channel, 1024 behind it.
    assert!(seen.len() <= 1 + 256 + 1024, "unbounded: {}", seen.len());
    // Order, per run of `send_positions`.
    let tail = &seen[seen.len() - 1000..];
    assert!(tail.windows(2).all(|w| w[0] < w[1]), "out of order");
    assert_eq!(state.recv_timeout(WAIT), Ok(77), "another type was evicted");
}

/// A flood on one endpoint does not take the only value of another, whatever the order, and a
/// latched one can still be asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_newest_value_of_every_endpoint_survives_a_flood() {
    for order in [["state", "estop"], ["estop", "state"]] {
        let (mcu, engine) = Box::pin(connect(link())).await;
        let mut stuck = stuck(&engine);
        let (tx, others) = std_mpsc::channel();
        let _guards: Vec<Guard> = ["state", "estop", "status"]
            .into_iter()
            .map(|port| {
                let tx = tx.clone();
                engine
                    .subscribe(
                        &key(port),
                        Box::new(move |sample| {
                            let seq = Blob::decode(sample.payload.as_slice()).unwrap().seq;
                            let _ = tx.send((port, seq));
                        }),
                    )
                    .unwrap()
            })
            .collect();
        send_positions(&mcu, 400).await; // fills the channel
        stuck.entered.recv_timeout(WAIT).expect("callback blocked");
        for port in order {
            assert!(mcu.send(port, &blob(42, 8)).unwrap());
        }
        send_positions(&mcu, 4600).await;
        assert!(mcu.send("status", &blob(7, 8)).unwrap());
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(stuck.release.take());
        let mut got: Vec<(&str, u32)> =
            std::iter::from_fn(|| others.recv_timeout(Duration::from_secs(1)).ok()).collect();
        got.sort_unstable();
        assert_eq!(
            got,
            [("estop", 42), ("state", 42), ("status", 7)],
            "{order:?}"
        );
        let mut latched = engine
            .query(
                &key("state"),
                QueryParams {
                    payload: None,
                    attachment: None,
                    timeout: WAIT,
                },
            )
            .unwrap();
        let sample = latched.next().await.expect("latched value lost").unwrap();
        assert_eq!(Blob::decode(sample.payload.as_slice()).unwrap().seq, 42);
    }
}

/// With the MCU gone and the engine not yet told (the news waits behind the data), nothing is
/// reported as sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_peer_behind_a_stuck_subscriber_is_an_error_not_a_silent_ok() {
    let (mcu, engine) = Box::pin(connect(link())).await;
    let stuck = stuck(&engine);
    send_positions(&mcu, 300).await;
    let publisher = command(&engine);
    put(publisher.as_ref(), 1).unwrap();
    let ask = || {
        engine.query(
            &key("serve"),
            QueryParams {
                payload: Some(vec![]),
                attachment: Some(fp()),
                timeout: WAIT,
            },
        )
    };
    drop(mcu); // EOF
    tokio::time::sleep(Duration::from_millis(500)).await;
    let sent = put(publisher.as_ref(), 2);
    let reply = match ask() {
        Ok(mut replies) => Ok(timeout(Duration::from_secs(1), replies.next()).await),
        Err(error) => Err(error),
    };
    let mut stuck = stuck;
    drop(stuck.release.take());
    // What had arrived before the end is still delivered.
    let seen: Vec<u32> =
        std::iter::from_fn(|| stuck.seen.recv_timeout(Duration::from_secs(1)).ok()).collect();
    assert_eq!(seen, (0..300).collect::<Vec<_>>());
    assert!(sent.is_err(), "put after the peer was gone returned Ok");
    // The server is gone: no replies, at once.
    assert!(matches!(reply, Ok(Ok(None))), "query: {reply:?}");
}

/// Dropping an engine that is waiting for events closes the link.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_an_idle_engine_closes_the_link() {
    let (mcu, engine) = Box::pin(connect(link())).await;
    drop(engine);
    let (_, lost) = watch(&mcu, 0, Duration::from_secs(2)).await;
    assert!(lost, "the MCU still sees a live host");
}

/// Dropping the engine neither waits for the callback nor leaves the link pretending to be alive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_engine_can_be_dropped_while_a_subscriber_is_stuck() {
    let (mcu, engine) = Box::pin(connect(link())).await;
    let stuck = stuck(&engine);
    send_positions(&mcu, 2000).await;
    stuck.entered.recv_timeout(WAIT).expect("callback blocked");
    let started = Instant::now();
    drop(engine);
    assert!(started.elapsed() < Duration::from_secs(1), "drop blocked");
    let (_, lost) = watch(&mcu, 0, Duration::from_secs(5)).await;
    drop(stuck);
    assert!(lost, "the MCU still sees a live host");
}
