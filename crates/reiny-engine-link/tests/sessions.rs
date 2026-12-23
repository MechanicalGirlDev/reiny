//! A restarted MCU is a new session: nothing encoded or asked for the old one reaches it.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use common::{Blob, PORTS, WAIT, blob, connect_udp};
use prost::Message;
use reiny_core::MessageType;
use reiny_engine::{Engine, Key, QueryParams, RawQuery};
use reiny_link::transport::Udp;
use reiny_link::{Host, HostEvent, HostLink, PortDirection, PortType, StaticPort};
use tokio::time::timeout;

/// The new firmware's type: the same name, another fingerprint.
#[derive(Clone, PartialEq, prost::Message)]
struct Blob2 {
    #[prost(uint32, tag = "1")]
    seq: u32,
}
impl reiny_core::Service for Blob2 {
    type Response = Blob2;
}
impl MessageType for Blob2 {
    const TYPE_NAME: &'static str = Blob::TYPE_NAME;
    const SCHEMA_FINGERPRINT: u64 = 0x66;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}

const NEW_PORTS: &[StaticPort] = &[
    StaticPort {
        name: "command",
        direction: PortDirection::Input,
        ty: Blob2::TYPE_NAME,
        schema: Blob2::SCHEMA_FINGERPRINT,
        sources: &[reiny_link::StaticEndpointAddress {
            namespace: "bridge",
            port: "command",
        }],
        response: None,
    },
    StaticPort {
        name: "serve",
        direction: PortDirection::RpcServer,
        ty: Blob2::TYPE_NAME,
        schema: Blob2::SCHEMA_FINGERPRINT,
        sources: &[],
        response: Some(PortType {
            ty: Blob2::TYPE_NAME,
            schema: Blob2::SCHEMA_FINGERPRINT,
        }),
    },
];

fn link() -> HostLink {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Blob>("position").unwrap();
    link.subscribes::<Blob>("command").unwrap();
    link.rpc_server::<Blob>("serve").unwrap();
    link.rpc_client::<Blob>("ask").unwrap();
    link
}

fn fp(schema: u64) -> Vec<u8> {
    schema.to_le_bytes().to_vec()
}

/// Reboot the MCU on the same wire, well within the link's silence timeout.
async fn restart(mcu: Arc<Host>, link: HostLink, mcu_addr: Addr, host_addr: Addr) -> Arc<Host> {
    mcu.abort();
    drop(mcu);
    let udp = timeout(WAIT, async {
        loop {
            if let Ok(udp) = Udp::bind(mcu_addr).await {
                return udp;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the old socket stays open");
    Arc::new(Host::spawn(link, udp.with_peer(host_addr)))
}

type Addr = std::net::SocketAddr;

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    timeout(WAIT, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect(what);
}

/// What arrives at the MCU within `window` as data or requests.
async fn received(mcu: &Host, window: Duration) -> Vec<u64> {
    let mut schemas = Vec::new();
    let end = tokio::time::Instant::now() + window;
    while let Ok(Some(event)) = tokio::time::timeout_at(end, mcu.recv()).await {
        if let HostEvent::Data { schema, .. } | HostEvent::Request { schema, .. } = event {
            schemas.push(schema);
        }
    }
    schemas
}

/// The application still encodes the old contract while the engine, behind a slow callback, has
/// not seen the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_schema_after_a_restart_gets_nothing_of_the_old_format() {
    let (mcu, engine, mcu_addr, host_addr) = Box::pin(connect_udp(link())).await;
    let (release, gate) = std_mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    let (entered_tx, entered) = std_mpsc::channel();
    let _stuck = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(move |_| {
                let _ = entered_tx.send(());
                let _ = gate.lock().unwrap().recv();
            }),
        )
        .unwrap();
    let command = engine
        .publisher(
            &Key::output("lab", "bridge", "command", Blob::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap();
    mcu.send("position", &blob(1, 8)).unwrap();
    entered.recv_timeout(WAIT).expect("callback blocked");

    let mut new = HostLink::host("mcu", NEW_PORTS).unwrap();
    new.subscribes::<Blob2>("command").unwrap();
    new.rpc_server::<Blob2>("serve").unwrap();
    let mcu = Box::pin(restart(mcu, new, mcu_addr, host_addr)).await;
    until("the new firmware connects", || {
        mcu.is_connected()
            && engine.peer().is_some_and(|(_, types)| {
                types.iter().any(|t| t.schema == Blob2::SCHEMA_FINGERPRINT)
            })
    })
    .await;

    let old = blob(1234, 0).encode_to_vec();
    let sent = command.put(old.clone(), Some(fp(Blob::SCHEMA_FINGERPRINT)));
    let query = engine.query(
        &Key::output("lab", "mcu", "serve", Blob::TYPE_NAME),
        QueryParams {
            payload: Some(old),
            attachment: Some(fp(Blob::SCHEMA_FINGERPRINT)),
            timeout: WAIT,
        },
    );
    let got = received(&mcu, Duration::from_millis(500)).await;
    assert!(
        got.is_empty(),
        "the new firmware received something: {got:?}"
    );
    assert!(sent.is_err(), "put of the old format returned Ok");
    assert!(query.is_err(), "query of the old format was accepted");

    // The new format goes out although the engine has not caught up.
    command
        .put(
            Blob2 { seq: 5 }.encode_to_vec(),
            Some(fp(Blob2::SCHEMA_FINGERPRINT)),
        )
        .unwrap();
    let got = received(&mcu, Duration::from_millis(500)).await;
    assert_eq!(got, [Blob2::SCHEMA_FINGERPRINT]);
    drop(release);
}

fn ask_key() -> Key {
    Key::output("lab", "bridge", "ask", Blob::TYPE_NAME)
}

fn answer(query: Box<dyn RawQuery>, seq: u32) -> reiny_engine::Result<()> {
    let key = query.key().clone();
    query.reply(
        &key,
        blob(seq, 0).encode_to_vec(),
        Some(fp(Blob::SCHEMA_FINGERPRINT)),
    )
}

fn ask(mcu: &Arc<Host>, seq: u32) -> tokio::task::JoinHandle<Result<u32, String>> {
    let mcu = Arc::clone(mcu);
    tokio::spawn(async move {
        mcu.call::<Blob>("ask", &blob(seq, 0), WAIT)
            .await
            .map(|b| b.seq)
            .map_err(|e| e.to_string())
    })
}

/// A request that still waits for its turn when the MCU restarts is not executed, and its reply
/// does not answer the new session's request with the same number.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_waiting_across_a_restart_is_not_executed() {
    let (mcu, engine, mcu_addr, host_addr) = Box::pin(connect_udp(link())).await;
    let (release, gate) = std_mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    let (entered_tx, entered) = std_mpsc::channel();
    let _stuck = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Blob::TYPE_NAME),
            Box::new(move |_| {
                let _ = entered_tx.send(());
                let _ = gate.lock().unwrap().recv();
            }),
        )
        .unwrap();
    let (executed_tx, executed) = std_mpsc::channel();
    let _server = engine
        .respond(
            &ask_key(),
            Box::new(move |query| {
                let seq = Blob::decode(query.payload().unwrap()).unwrap().seq;
                let _ = executed_tx.send(seq);
                let _ = answer(query, seq);
            }),
        )
        .unwrap();
    mcu.send("position", &blob(1, 8)).unwrap();
    entered.recv_timeout(WAIT).expect("callback blocked");
    let old = ask(&mcu, 111);
    tokio::time::sleep(Duration::from_millis(300)).await; // reaches the host
    old.abort();
    let _ = old.await;

    let mcu = Box::pin(restart(mcu, link(), mcu_addr, host_addr)).await;
    until("the MCU reconnects", || mcu.is_connected()).await;
    let new = ask(&mcu, 222);
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(release);
    assert_eq!(new.await.unwrap(), Ok(222));
    assert_eq!(executed.try_iter().collect::<Vec<_>>(), [222]);
}

/// A request that is already being served when the MCU restarts has its reply thrown away,
/// whether it answers or is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reply_of_an_earlier_session_is_not_sent() {
    let (mut mcu, engine, mcu_addr, host_addr) = Box::pin(connect_udp(link())).await;
    let (tx, mut queries) = tokio::sync::mpsc::unbounded_channel();
    let _server = engine
        .respond(
            &ask_key(),
            Box::new(move |query| {
                let _ = tx.send(query);
            }),
        )
        .unwrap();
    for (round, dropped) in [false, true].into_iter().enumerate() {
        let old = ask(&mcu, 111);
        let stale = timeout(WAIT, queries.recv()).await.unwrap().unwrap();
        old.abort();
        let _ = old.await;
        mcu = Box::pin(restart(mcu, link(), mcu_addr, host_addr)).await;
        until("the MCU reconnects", || mcu.is_connected()).await;
        // Both sessions start at the same correlation number.
        let new = ask(&mcu, 222);
        let fresh = timeout(WAIT, queries.recv()).await.unwrap().unwrap();
        if dropped {
            drop(stale);
        } else {
            assert!(answer(stale, 111).is_err(), "a stale reply reported Ok");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        answer(fresh, 222).unwrap();
        assert_eq!(new.await.unwrap(), Ok(222), "round {round}");
        // The next round starts from a fresh correlation number again.
        mcu = Box::pin(restart(mcu, link(), mcu_addr, host_addr)).await;
        until("the MCU reconnects", || mcu.is_connected()).await;
    }
}
