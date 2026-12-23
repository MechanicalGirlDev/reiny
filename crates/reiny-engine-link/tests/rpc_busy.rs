//! A stuck server over a link: the MCU's calls get `busy` once the queue is full.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use reiny::engine::conformance::{Standalone, cloudy_in};
use reiny::engine::{Engine, Key};
use reiny::{MessageType, Service};
use reiny_engine_link::LinkEngine;
use reiny_link::transport::Stream;
use reiny_link::{CallError, Host, HostEvent, HostLink, PortDirection, PortType, StaticPort};
use tokio::time::timeout;

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(uint32, tag = "1")]
    v: u32,
}
impl MessageType for Ask {
    const TYPE_NAME: &'static str = "LinkBusyAsk";
    const SCHEMA_FINGERPRINT: u64 = 0xB5;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
}
impl Service for Ask {
    type Response = Ask;
}

const PORTS: &[StaticPort] = &[
    StaticPort {
        name: "position",
        direction: PortDirection::Output,
        ty: Ask::TYPE_NAME,
        schema: Ask::SCHEMA_FINGERPRINT,
        sources: &[],
        response: None,
    },
    StaticPort {
        name: "ask",
        direction: PortDirection::RpcClient,
        ty: Ask::TYPE_NAME,
        schema: Ask::SCHEMA_FINGERPRINT,
        sources: &[reiny_link::StaticEndpointAddress {
            namespace: "host",
            port: "test",
        }],
        response: Some(PortType {
            ty: Ask::TYPE_NAME,
            schema: Ask::SCHEMA_FINGERPRINT,
        }),
    },
];

const WAIT: Duration = Duration::from_secs(5);

async fn connect() -> (Host, Arc<LinkEngine>) {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
    link.publishes::<Ask>("position").unwrap();
    link.rpc_client::<Ask>("ask").unwrap();
    let (mcu_end, host_end) = tokio::io::duplex(65536);
    let mcu = Host::spawn(link, Stream(mcu_end));
    let engine = Arc::new(LinkEngine::spawn(
        Host::bridge("host", Stream(host_end)).unwrap(),
        "lab",
    ));
    assert!(matches!(
        timeout(WAIT, mcu.recv()).await.unwrap(),
        Some(HostEvent::Connected { .. })
    ));
    timeout(WAIT, async {
        while engine.peer().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    (mcu, engine)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_queue_answers_busy_to_the_mcu() {
    let (mcu, engine) = connect().await;
    let server = cloudy_in(engine.clone(), "host", "lab").await;
    let _stuck = server.serve::<Ask>().expect("serve"); // never read
    tokio::time::sleep(Duration::from_millis(200)).await;

    for v in 0..256 {
        let result = mcu
            .call::<Ask>("ask", &Ask { v }, Duration::from_millis(2))
            .await;
        assert!(matches!(result, Err(CallError::Timeout)), "{v}: {result:?}");
    }
    for v in 256..276 {
        let result = mcu.call::<Ask>("ask", &Ask { v }, WAIT).await;
        assert!(
            matches!(&result, Err(CallError::Remote(m)) if m == reiny_link::BUSY),
            "{v}: {result:?}"
        );
    }
}

/// The other refusal on the way: the host's own queue of requests, behind a subscriber that does
/// not return. A caller detects it exactly as a full server queue.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_host_queue_answers_the_same_busy() {
    let (mcu, engine) = connect().await;
    let (release, gate) = std::sync::mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    let _sub = engine
        .subscribe(
            &Key::output("lab", "mcu", "position", Ask::TYPE_NAME),
            Box::new(move |_| {
                let _ = gate.lock().unwrap().recv();
            }),
        )
        .unwrap();
    assert!(mcu.send("position", &Ask { v: 0 }).unwrap());
    tokio::time::sleep(Duration::from_millis(200)).await; // the callback holds the thread

    let mut refusal = None;
    for v in 0..400 {
        let result = mcu
            .call::<Ask>("ask", &Ask { v }, Duration::from_millis(5))
            .await;
        if !matches!(result, Err(CallError::Timeout)) {
            refusal = Some(result);
            break;
        }
    }
    drop(release);
    assert!(
        matches!(&refusal, Some(Err(CallError::Remote(m))) if m == reiny_link::BUSY),
        "{refusal:?}"
    );
}
