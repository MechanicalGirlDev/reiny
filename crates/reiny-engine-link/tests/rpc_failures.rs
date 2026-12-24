//! What a caller learns when a call cannot go across a link.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::Duration;

use reiny_core::{MessageType, Service};
use reiny_engine::{Engine, Key, QueryParams};
use reiny_engine_link::LinkEngine;
use reiny_link::transport::Stream;
use reiny_link::{CallError, Host, HostEvent, HostLink, PortDirection, PortType, StaticPort};
use tokio::time::timeout;

#[derive(Clone, PartialEq, prost::Message)]
struct Echo {
    #[prost(string, tag = "1")]
    text: String,
}
impl MessageType for Echo {
    const TYPE_NAME: &'static str = "BugEcho";
    const SCHEMA_FINGERPRINT: u64 = 0x99;
    const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
}
impl Service for Echo {
    type Response = Echo;
}

const PORTS: &[StaticPort] = &[
    StaticPort {
        name: "command",
        direction: PortDirection::Input,
        ty: Echo::TYPE_NAME,
        schema: Echo::SCHEMA_FINGERPRINT,
        sources: &[reiny_link::StaticEndpointAddress {
            namespace: "host",
            port: "command",
        }],
        response: None,
    },
    StaticPort {
        name: "serve",
        direction: PortDirection::RpcServer,
        ty: Echo::TYPE_NAME,
        schema: Echo::SCHEMA_FINGERPRINT,
        sources: &[],
        response: Some(PortType {
            ty: Echo::TYPE_NAME,
            schema: Echo::SCHEMA_FINGERPRINT,
        }),
    },
    StaticPort {
        name: "echo",
        direction: PortDirection::RpcClient,
        ty: Echo::TYPE_NAME,
        schema: Echo::SCHEMA_FINGERPRINT,
        sources: &[reiny_link::StaticEndpointAddress {
            namespace: "host",
            port: "echo",
        }],
        response: Some(PortType {
            ty: Echo::TYPE_NAME,
            schema: Echo::SCHEMA_FINGERPRINT,
        }),
    },
];

const WAIT: Duration = Duration::from_secs(5);

async fn connect() -> (Arc<Host>, LinkEngine) {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.rpc_server::<Echo>("serve").unwrap();
    link.rpc_client::<Echo>("echo").unwrap();
    link.subscribes::<Echo>("command").unwrap();
    let (mcu_end, host_end) = tokio::io::duplex(65536);
    let mcu = Arc::new(Host::spawn(link, Stream(mcu_end)));
    let engine = LinkEngine::spawn(Host::bridge("host", Stream(host_end)).unwrap(), "lab");
    assert!(matches!(
        timeout(WAIT, mcu.recv()).await.unwrap(),
        Some(HostEvent::Connected { .. })
    ));
    // `peer()` is set before the engine has handled the Hello; presence follows the engine.
    let launch = Key::module("lab", Some("mcu"), "@launch");
    timeout(WAIT, async {
        while engine.alive(&launch, WAIT).await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    (mcu, engine)
}

fn fp() -> Vec<u8> {
    Echo::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()
}

fn params(payload: Vec<u8>) -> QueryParams {
    QueryParams {
        payload: Some(payload),
        attachment: Some(fp()),
        timeout: WAIT,
    }
}

/// A response that does not fit the frame must reach the caller as an error, not as silence.
#[tokio::test(flavor = "multi_thread")]
async fn oversized_reply_is_reported_to_the_caller() {
    let (mcu, engine) = connect().await;
    let _server = engine
        .respond(
            &Key::output("lab", "host", "echo", Echo::TYPE_NAME),
            Box::new(|query| {
                let key = query.key().clone();
                // "x" gets an answer that fits, "big" one that does not.
                let small = query.payload().is_some_and(|p| p.len() < 4);
                let answer = if small { vec![] } else { vec![0; 8000] };
                let sent = query.reply(&key, answer, Some(fp()));
                assert_eq!(sent.is_ok(), small);
            }),
        )
        .unwrap();
    let two = Duration::from_secs(2);
    mcu.call::<Echo>("echo", &Echo { text: "x".into() }, two)
        .await
        .expect("control: a reply that fits");
    let result = mcu
        .call::<Echo>("echo", &Echo { text: "big".into() }, two)
        .await;
    assert!(
        matches!(result, Err(CallError::Remote(_))),
        "caller got {result:?}"
    );
}

/// "No replies" means no server or a dropped request. A request never sent is neither.
#[tokio::test(flavor = "multi_thread")]
async fn oversized_request_is_not_reported_as_no_reply() {
    let (_mcu, engine) = connect().await;
    let key = Key::output("lab", "mcu", "serve", Echo::TYPE_NAME);
    match engine.query(&key, params(vec![0; 8000])) {
        Err(_) => {}
        Ok(mut replies) => {
            let reply = timeout(WAIT, replies.next()).await.unwrap();
            assert!(reply.is_some(), "unsent request looks like NoReply");
        }
    }
}

/// The 65th outstanding call to a live server is not "no server".
#[tokio::test(flavor = "multi_thread")]
async fn call_beyond_the_pending_table_is_not_reported_as_no_reply() {
    let (mcu, engine) = connect().await;
    let key = Key::output("lab", "mcu", "serve", Echo::TYPE_NAME);
    let mut held = Vec::new();
    for _ in 0..64 {
        held.push(engine.query(&key, params(vec![])).unwrap());
    }
    for _ in 0..64 {
        assert!(matches!(
            timeout(WAIT, mcu.recv()).await.unwrap(),
            Some(HostEvent::Request { .. })
        ));
    }
    match engine.query(&key, params(vec![])) {
        Err(_) => {}
        Ok(mut replies) => {
            if let Ok(reply) = timeout(Duration::from_millis(500), replies.next()).await {
                assert!(
                    reply.is_some(),
                    "65th call: immediate NoReply from a live server"
                );
            }
        }
    }
}

/// An error answer that cannot be queued leaves the request unanswered, so the short "no reply"
/// still goes out when the query is dropped.
#[tokio::test(flavor = "current_thread")]
async fn an_error_answer_that_does_not_fit_still_ends_the_call() {
    let (mcu, engine) = connect().await;
    let (tx, mut queries) = tokio::sync::mpsc::unbounded_channel();
    let _server = engine
        .respond(
            &Key::output("lab", "host", "echo", Echo::TYPE_NAME),
            Box::new(move |query| {
                let _ = tx.send(query);
            }),
        )
        .unwrap();
    let publisher = engine
        .publisher(
            &Key::output("lab", "host", "command", Echo::TYPE_NAME),
            &reiny_core::Qos::DEFAULT,
        )
        .unwrap();
    let call = tokio::spawn(async move {
        mcu.call::<Echo>("echo", &Echo { text: "x".into() }, WAIT)
            .await
    });
    let query = timeout(WAIT, queries.recv()).await.unwrap().unwrap();
    // On a current-thread runtime the driver cannot flush between these synchronous calls. Less
    // than one 1 KiB frame is left afterwards.
    while publisher.put(vec![0; 1024], Some(fp())).is_ok() {}
    assert!(query.reply_err(vec![b'e'; 4000]).is_err(), "fits after all");
    let result = timeout(WAIT, call).await.unwrap().unwrap();
    assert!(
        matches!(&result, Err(CallError::Remote(message)) if message == "no reply"),
        "caller got {result:?}"
    );
}

/// A refusal of the other side stays a refusal across a link; it is not silence.
#[tokio::test(flavor = "multi_thread")]
async fn a_busy_answer_of_the_mcu_reaches_the_caller() {
    let (mcu, engine) = connect().await;
    let key = Key::output("lab", "mcu", "serve", Echo::TYPE_NAME);
    let mut replies = engine.query(&key, params(vec![])).unwrap();
    let Some(HostEvent::Request { hash, seq, .. }) = timeout(WAIT, mcu.recv()).await.unwrap()
    else {
        panic!("no request");
    };
    mcu.reply_err_raw(seq, hash, reiny_link::BUSY).unwrap();
    let reply = timeout(WAIT, replies.next()).await.unwrap();
    assert!(
        matches!(&reply, Some(Err(m)) if m == reiny_link::BUSY.as_bytes()),
        "the refusal was lost"
    );
}
