#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

//! The services (0.4.0) e2e: one server and two clients over real zenoh, covering the round trip,
//! addressing, `reply_err` → `Remote`, dropped unanswered → `NoReply`, held → `Timeout`, a fingerprint
//! mismatch, `servers()` / `watch_servers()`, and **a latched publish coexisting with a serve**.
//!
//! The port is the next one after e2e's 37447 and `bag_e2e`'s 37448.

use std::time::Duration;

use tokio::time::timeout;

use reiny::engine::conformance::{Standalone, cloudy_in};
use reiny::{CallError, MessageType, ModuleContext, PresenceEvent, Service};
use reiny_engine_zenoh::{Zenoh, zenoh};

mod locator;
mod peers;

#[derive(Clone, PartialEq, prost::Message)]
struct Add {
    #[prost(int64, tag = "1")]
    a: i64,
    #[prost(int64, tag = "2")]
    b: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Sum {
    #[prost(int64, tag = "1")]
    sum: i64,
}

impl MessageType for Add {
    const TYPE_NAME: &'static str = "ReinyRpcAdd";
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
    const SCHEMA_FINGERPRINT: u64 = 0xAAAA_AAAA_AAAA_AAAA;
}

impl MessageType for Sum {
    const TYPE_NAME: &'static str = "ReinyRpcSum";
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
    const SCHEMA_FINGERPRINT: u64 = 0x5555_5555_5555_5555;
}

/// A hand-written `impl Service` — also a regression test for a third-party type joining in one line.
impl Service for Add {
    type Response = Sum;
}

/// The same topic with a **different fingerprint** request. It recreates another project's same-named type.
#[derive(Clone, PartialEq, prost::Message)]
struct AddV2 {
    #[prost(int64, tag = "1")]
    a: i64,
    #[prost(int64, tag = "2")]
    b: i64,
}

impl MessageType for AddV2 {
    const TYPE_NAME: &'static str = "ReinyRpcAdd";
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
    const SCHEMA_FINGERPRINT: u64 = 0xBBBB_BBBB_BBBB_BBBB;
}

impl Service for AddV2 {
    type Response = Sum;
}

/// A launch that latched-publishes and serves **the same type**.
#[derive(Clone, PartialEq, prost::Message)]
struct Cfg {
    #[prost(uint32, tag = "1")]
    rev: u32,
}

impl MessageType for Cfg {
    const TYPE_NAME: &'static str = "ReinyRpcCfg";
    const SCHEMA_FINGERPRINT: u64 = 0x1234;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
}

impl Service for Cfg {
    type Response = Cfg;
}

/// A peer session with multicast off that uses `endpoint` under `key`.
async fn session(key: &str, endpoint: &str) -> zenoh::Session {
    let mut config = zenoh::Config::default();
    for (k, v) in [
        (key, format!("[\"{endpoint}\"]")),
        ("scouting/multicast/enabled", "false".to_string()),
    ] {
        config
            .insert_json5(k, &v)
            .unwrap_or_else(|e| panic!("zenoh config {k}: {e}"));
    }
    zenoh::open(config)
        .await
        .unwrap_or_else(|e| panic!("opening zenoh session: {e}"))
}

/// A session listening on a port the kernel picks.
async fn listen() -> zenoh::Session {
    session("listen/endpoints", locator::LISTEN).await
}

/// A session connected to `hub`.
async fn connect(hub: &zenoh::Session) -> zenoh::Session {
    session("connect/endpoints", &locator::locator(hub)).await
}

async fn cloudy(session: zenoh::Session, id: &str) -> ModuleContext {
    let engine = std::sync::Arc::new(Zenoh::from_session(session));
    cloudy_in(engine, id, "lab").await
}

const SETTLE: Duration = Duration::from_millis(600);
const PATIENCE: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // one pass end to end (so as not to add another port), hence long
async fn services_round_trip_presence_and_latched_coexistence() {
    let hub = listen().await;
    let server = cloudy(hub.clone(), "srv").await;
    let client = cloudy(connect(&hub).await, "cli").await;
    let other = cloudy(connect(&hub).await, "cli2").await;
    peers::wait_peers(&hub, 2).await;

    // --- the server: b's value picks the behavior (normal / reply_err / dropped / held) ---
    let mut srv = server.serve::<Add>().expect("serve");
    let server_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Some(req) = srv.recv().await {
            let Add { a, b } = req.value;
            match b {
                b if b < 0 => req.reply_err("negative b").await.expect("reply_err"),
                0 => drop(req),
                7 => held.push(req),
                _ => req.reply(Sum { sum: a + b }).await.expect("reply"),
            }
        }
        // srv (= the liveliness token) is dropped here.
    });
    tokio::time::sleep(SETTLE).await;

    // --- presence: a server shows up in servers() and never in publishers() ---
    assert_eq!(
        client.servers::<Add>().await.expect("servers"),
        [reiny::bindings::EndpointAddress {
            namespace: "srv".into(),
            port: "test".into()
        }]
    );
    assert!(
        client
            .publishers::<Add>()
            .await
            .expect("publishers")
            .is_empty(),
        "an @service token must not appear in the publisher list"
    );

    // --- the round trip (any server / an addressed one) ---
    let sum = timeout(PATIENCE, client.call::<Add>(Add { a: 2, b: 3 }))
        .await
        .expect("call should return")
        .expect("call");
    assert_eq!(sum.sum, 5);
    let caller = client
        .caller::<Add>()
        .to("srv")
        .timeout(Duration::from_secs(2))
        .build()
        .expect("standalone caller");
    assert_eq!(
        caller.call(Add { a: 10, b: 1 }).await.expect("call").sum,
        11
    );

    // --- a destination that is not there / reply_err / dropped unanswered / held ---
    let nobody = client
        .caller::<Add>()
        .to("ghost")
        .timeout(Duration::from_secs(2))
        .build()
        .expect("standalone caller");
    assert!(matches!(
        nobody.call(Add { a: 1, b: 1 }).await,
        Err(CallError::NoReply)
    ));
    assert!(matches!(
        caller.call(Add { a: 1, b: -1 }).await,
        Err(CallError::Remote(m)) if m == "negative b"
    ));
    assert!(matches!(
        caller.call(Add { a: 1, b: 0 }).await,
        Err(CallError::NoReply)
    ));
    let impatient = client
        .caller::<Add>()
        .to("srv")
        .timeout(Duration::from_millis(500))
        .build()
        .expect("standalone caller");
    let held = impatient.call(Add { a: 1, b: 7 }).await;
    assert!(matches!(held, Err(CallError::Timeout)), "{held:?}");

    // --- a request with a mismatched fingerprint is answered with an error, not silently dropped ---
    let mismatched = other
        .caller::<AddV2>()
        .to("srv")
        .timeout(Duration::from_secs(2))
        .build()
        .expect("standalone caller");
    assert!(matches!(
        mismatched.call(AddV2 { a: 1, b: 1 }).await,
        Err(CallError::Remote(m)) if m.contains("fingerprint")
    ));

    // --- watch_servers: Joined → (the server ends) → Left ---
    let mut watch = client.watch_servers::<Add>().expect("watch_servers");
    assert_eq!(
        timeout(PATIENCE, watch.recv()).await.expect("join event"),
        Some(PresenceEvent::Joined(reiny::bindings::EndpointAddress {
            namespace: "srv".into(),
            port: "test".into()
        }))
    );
    server.shutdown_now();
    server_task.await.expect("server task");
    assert_eq!(
        timeout(PATIENCE, watch.recv()).await.expect("leave event"),
        Some(PresenceEvent::Left(reiny::bindings::EndpointAddress {
            namespace: "srv".into(),
            port: "test".into()
        }))
    );
    assert_eq!(
        client.servers::<Add>().await.expect("servers"),
        Vec::<reiny::bindings::EndpointAddress>::new()
    );

    // --- a launch that latched-publishes and serves the same type ---
    let cfg_pub = other
        .publisher::<Cfg>()
        .latched()
        .build()
        .expect("latched publisher");
    cfg_pub.send(Cfg { rev: 1 }).await.expect("send");
    let mut cfg_srv = other.serve::<Cfg>().expect("serve cfg");
    let cfg_task = tokio::spawn(async move {
        while let Some(req) = cfg_srv.recv().await {
            let rev = req.value.rev + 100;
            req.reply(Cfg { rev }).await.expect("reply");
        }
    });
    tokio::time::sleep(SETTLE).await;
    // A latched subscriber (a payload-less get) receives only the most recent value; the service stays quiet.
    let mut late = client
        .subscriber::<Cfg>()
        .latched()
        .build()
        .expect("latched subscriber");
    let got = timeout(PATIENCE, late.recv())
        .await
        .expect("latched value")
        .expect("stream");
    assert_eq!(got.rev, 1);
    assert!(
        timeout(Duration::from_millis(500), late.recv())
            .await
            .is_err(),
        "a service queryable must not answer a latched get"
    );
    // A call (with a payload) is answered only by the service; the latched value never mixes in.
    let resp = client
        .caller::<Cfg>()
        .to("cli2")
        .timeout(Duration::from_secs(2))
        .build()
        .expect("standalone caller")
        .call(Cfg { rev: 5 })
        .await
        .expect("call cfg");
    assert_eq!(resp.rev, 105, "the latched value (1) leaked into the reply");

    other.shutdown_now();
    cfg_task.await.expect("cfg task");
    drop(cfg_pub);
}
