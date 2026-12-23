//! What the log says about messages that could not be sent. A test binary of its own: it installs
//! the process-wide subscriber.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::future::{Future, poll_fn};
use std::io::Write;
use std::sync::{Mutex, Once, PoisonError};
use std::task::Poll;
use std::time::Duration;

use common::{Blob, PORTS, WAIT, blob, bridged, connect, next_command};
use prost::Message;
use reiny_core::MessageType;
use reiny_engine::{Engine, Key, RawQuery};
use reiny_link::{CallError, Error, HostLink};

static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());

struct Capture;

impl Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn capture() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(|| Capture)
            .init();
    });
}

fn lines(needle: &str) -> Vec<String> {
    let log = LOG.lock().unwrap_or_else(PoisonError::into_inner);
    String::from_utf8_lossy(&log)
        .lines()
        .filter(|line| line.contains(needle))
        .map(String::from)
        .collect()
}

/// Failures that stop before the next warning is due are still counted: when the route works
/// again, and when it ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_bridge_route_reports_every_failure() {
    capture();
    let (mcu, publisher, bridge, _contexts) = Box::pin(bridged()).await;
    let fail = async |count: u32| {
        for seq in 0..count {
            publisher.send(blob(seq, 8192)).await.unwrap();
        }
    };
    fail(3).await;
    publisher.send(blob(100, 8)).await.unwrap();
    assert!(next_command(&mcu, 100).await);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let recovered = lines("bridge publication recovered");
    assert_eq!(recovered.len(), 1, "{recovered:?}");
    assert!(recovered[0].contains("failures=3"), "{recovered:?}");

    // A second burst within the interval: no line per burst, the total when the route ends.
    fail(2).await;
    publisher.send(blob(101, 8)).await.unwrap();
    assert!(next_command(&mcu, 101).await);
    assert_eq!(lines("bridge publication recovered").len(), 1);
    drop(bridge);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let ended = lines("bridge route ended with failures");
    assert_eq!(ended.len(), 1, "{ended:?}");
    assert!(ended[0].contains("failures=5"), "{ended:?}");
}

/// What a stuck subscriber costs is not silent: dropped data is logged, and a request that cannot
/// even wait is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn losses_behind_a_stuck_subscriber_are_reported() {
    capture();
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    link.rpc_client::<Blob>("ask").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let (release, gate) = std::sync::mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    let (entered_tx, entered) = std::sync::mpsc::channel();
    let _sub = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(move |_| {
                let _ = entered_tx.send(());
                let _ = gate.lock().unwrap().recv();
            }),
        )
        .unwrap();
    assert!(mcu.send("position", &blob(0, 8)).unwrap());
    entered.recv_timeout(WAIT).expect("callback blocked");
    for seq in 1..3000 {
        while mcu.send("position", &blob(seq, 8)).is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    // As many requests as the MCU can have open, all of which the host keeps.
    let ask = reiny_link::wire::endpoint_hash("bridge", "ask");
    let mut waiting = Vec::new();
    while waiting.len() < 64 {
        let mut call = Box::pin(mcu.call_raw(ask, blob(1, 8).encode_to_vec(), WAIT));
        // The first poll queues the request.
        match poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await {
            Poll::Pending => waiting.push(call),
            Poll::Ready(Err(CallError::Link(Error::Full))) => tokio::task::yield_now().await,
            Poll::Ready(answer) => panic!("{answer:?}"),
        }
    }
    // The MCU gets a slot back; the host still holds that request, so the next one is one more.
    waiting.pop();
    let answer = loop {
        match mcu.call::<Blob>("ask", &blob(2, 8), WAIT).await {
            Err(CallError::Link(Error::Full)) => tokio::task::yield_now().await,
            answer => break answer,
        }
    };
    drop(release);
    assert!(matches!(answer, Err(CallError::Remote(_))), "{answer:?}");
    // The first line comes with the first loss; the total, when the link ends.
    let early = lines("events are not being taken").len();
    assert!(early >= 1, "nothing logged while the link is up");
    drop(engine);
    let total = format!("dropped_data={}", 3000 - 1 - 256 - 1024);
    let logged = async {
        while !lines("events are not being taken")
            .iter()
            .any(|line| line.contains(&total) && line.contains("refused_requests=1"))
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    assert!(
        tokio::time::timeout(WAIT, logged).await.is_ok(),
        "{:?}",
        lines("events are not being taken")
    );
}

/// A request dropped unanswered while nothing more fits the send buffer: the caller cannot be
/// told, so the log is.
#[tokio::test(flavor = "current_thread")]
async fn an_unsendable_no_reply_is_logged() {
    capture();
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.subscribes::<Blob>("command").unwrap();
    link.rpc_client::<Blob>("ask").unwrap();
    let (mcu, engine) = Box::pin(connect(link)).await;
    let (tx, mut queries) = tokio::sync::mpsc::unbounded_channel::<Box<dyn RawQuery>>();
    let _server = engine
        .respond(
            &Key::output("lab", "bridge", "ask", Blob::TYPE_NAME),
            Box::new(move |query| {
                let _ = tx.send(query);
            }),
        )
        .unwrap();
    let publisher = engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap();
    // Data leaves a sixteenth of the buffer to the replies: enough requests to fill that too.
    let calls: Vec<_> = (0..60)
        .map(|_| {
            let mcu = mcu.clone();
            tokio::spawn(async move { mcu.call::<Blob>("ask", &blob(1, 8), WAIT).await })
        })
        .collect();
    let mut waiting = Vec::new();
    while waiting.len() < calls.len() {
        let query = tokio::time::timeout(WAIT, queries.recv()).await;
        waiting.push(query.unwrap().unwrap());
    }
    // On a current-thread runtime the driver cannot flush between these synchronous calls.
    let fp = Blob::SCHEMA_FINGERPRINT.to_le_bytes().to_vec();
    for len in [1024, 0] {
        let payload = if len == 0 {
            Vec::new()
        } else {
            blob(2, len).encode_to_vec()
        };
        while publisher.put(payload.clone(), Some(fp.clone())).is_ok() {}
    }
    drop(waiting);
    let unsent = lines("no reply could not be sent").len();
    assert!((1..60).contains(&unsent), "{unsent} of 60 not sent");
    tokio::time::sleep(Duration::from_millis(100)).await;
    calls.iter().for_each(tokio::task::JoinHandle::abort);
}
