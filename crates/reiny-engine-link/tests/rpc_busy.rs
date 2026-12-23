//! A stuck server over a link: the MCU's calls get `busy` once the queue is full.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use reiny::engine::conformance::{Standalone, cloudy_in};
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

const PORTS: &[StaticPort] = &[StaticPort {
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
}];

const WAIT: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread")]
async fn a_full_queue_answers_busy_to_the_mcu() {
    let mut link = HostLink::host("mcu", PORTS).unwrap();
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
            matches!(&result, Err(CallError::Remote(m)) if m == "busy"),
            "{v}: {result:?}"
        );
    }
}
