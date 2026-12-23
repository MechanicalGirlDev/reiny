//! A stuck server over real zenoh: callers get `busy`, and subscriptions, `@ready` and `@stop`
//! of the same module keep working.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::time::timeout;

use reiny::engine::conformance::{Standalone, cloudy_in};
use reiny::engine::{Engine, Key, Presence, QueryParams, READY_CHUNK, STOP_CHUNK};
use reiny::{CallError, MessageType, Service};
use reiny_engine_zenoh::{Zenoh, zenoh};
use zenoh::Wait;

mod peers;

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(uint32, tag = "1")]
    v: u32,
}
impl MessageType for Ask {
    const TYPE_NAME: &'static str = "ReinyBusyAsk";
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
    const SCHEMA_FINGERPRINT: u64 = 0xB5;
}
impl Service for Ask {
    type Response = Ask;
}
#[derive(Clone, PartialEq, prost::Message)]
struct Tick {
    #[prost(uint32, tag = "1")]
    n: u32,
}
impl MessageType for Tick {
    const TYPE_NAME: &'static str = "ReinyBusyTick";
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
    const SCHEMA_FINGERPRINT: u64 = 0x7C;
}

const WAIT: Duration = Duration::from_secs(5);

fn open(key: &str, endpoint: &str) -> zenoh::Session {
    let mut config = zenoh::Config::default();
    for (k, v) in [
        (key, format!("[\"{endpoint}\"]")),
        ("scouting/multicast/enabled", "false".to_string()),
    ] {
        config.insert_json5(k, &v).expect("zenoh config");
    }
    zenoh::open(config).wait().expect("zenoh session")
}

/// A listener on a port of the system's choosing, and where it listens.
fn hub() -> (zenoh::Session, String) {
    let session = open("listen/endpoints", "tcp/127.0.0.1:0");
    let locators = session.info().locators().wait();
    let endpoint = locators.first().expect("listener").to_string();
    (session, endpoint)
}

fn is_busy<T>(result: &Result<T, CallError>) -> bool {
    matches!(result, Err(CallError::Busy))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stuck_server_stalls_nothing_else() {
    let (hub, endpoint) = hub();
    let server_engine = Arc::new(Zenoh::from_session(hub.clone()));
    let client_engine = Arc::new(Zenoh::from_session(open("connect/endpoints", &endpoint)));
    let mut server = cloudy_in(server_engine, "srv", "busyz").await;
    server.conformance_stop_handler().expect("stop handler");
    let client = cloudy_in(client_engine.clone(), "cli", "busyz").await;
    peers::wait_peers(&hub, 1).await;

    let _stuck = server.serve::<Ask>().expect("serve"); // never read
    let mut ticks = server.subscriber::<Tick>().build().expect("subscriber");
    let publisher = client.publisher::<Tick>().build().expect("publisher");
    tokio::time::sleep(Duration::from_millis(700)).await;

    let caller = Arc::new(
        client
            .caller::<Ask>()
            .to("srv")
            // Long enough for a loaded machine: a busy reply must not turn into a timeout.
            .timeout(Duration::from_secs(3))
            .build()
            .expect("caller"),
    );
    let calls: Vec<_> = (0..300)
        .map(|v| {
            let caller = Arc::clone(&caller);
            tokio::spawn(async move { caller.call(Ask { v }).await })
        })
        .collect();
    let (mut busy, mut timed_out, mut other) = (0, 0, Vec::new());
    for call in calls {
        match call.await.expect("join") {
            result if is_busy(&result) => busy += 1,
            Err(CallError::Timeout) => timed_out += 1,
            result => other.push(format!("{result:?}")),
        }
    }

    publisher.send(Tick { n: 1 }).await.expect("send");
    let tick = timeout(WAIT, ticks.recv())
        .await
        .expect("subscription stalled");
    assert_eq!(tick.expect("open").n, 1);
    assert_eq!((busy, timed_out), (44, 256), "{other:?}");

    // A caller retrying in a tight loop gets an answer every time and starves nothing.
    let started = Instant::now();
    let retries = {
        let caller = Arc::clone(&caller);
        tokio::spawn(async move {
            let mut n = 0_u32;
            while started.elapsed() < Duration::from_secs(1) {
                let result = caller.call(Ask { v: 0 }).await;
                assert!(is_busy(&result), "{result:?}");
                n += 1;
            }
            n
        })
    };
    for n in 2..12 {
        publisher.send(Tick { n }).await.expect("send");
        let tick = timeout(WAIT, ticks.recv()).await.expect("starved");
        assert_eq!(tick.expect("open").n, n);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    println!("busy retries in 1 s: {}", retries.await.expect("retries"));

    // `@ready` of the stuck module reaches its peers.
    let (tx, rx) = flume::unbounded();
    let _watch = client_engine
        .watch_alive(
            &Key::module("busyz", Some("srv"), READY_CHUNK),
            Box::new(move |event| {
                let _ = tx.send(matches!(event, Presence::Joined(_)));
            }),
        )
        .expect("watch");
    server.ready().expect("ready");
    let joined = timeout(WAIT, rx.recv_async())
        .await
        .expect("@ready stalled");
    assert!(joined.expect("event"));

    // `@stop` arrives and is acknowledged.
    let mut replies = client_engine
        .query(
            &Key::module("busyz", Some("srv"), STOP_CHUNK),
            QueryParams {
                payload: Some(Vec::new()),
                attachment: None,
                timeout: WAIT,
            },
        )
        .expect("query");
    let reply = timeout(WAIT, replies.next()).await.expect("@stop stalled");
    assert!(reply.is_some(), "@stop was not acknowledged");
    timeout(WAIT, server.shutdown()).await.expect("no shutdown");
}
