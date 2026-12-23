//! What a stuck server does to iceoryx2 callers and to the rest of the module.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use iceoryx2::prelude::*;
use reiny::engine::conformance::{Standalone, cloudy};
use reiny::engine::{Engine, Key, QueryParams, STOP_CHUNK};
use reiny::{CallError, MessageType, Service};
use reiny_engine_iceoryx2::Iceoryx2;
use tokio::time::timeout;

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(uint32, tag = "1")]
    v: u32,
}
impl MessageType for Ask {
    const TYPE_NAME: &'static str = "IoxBusyAsk";
    const SCHEMA_FINGERPRINT: u64 = 0xB5;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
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
    const TYPE_NAME: &'static str = "IoxBusyTick";
    const SCHEMA_FINGERPRINT: u64 = 0x7C;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
}

const WAIT: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread")]
async fn a_stuck_server_stalls_nothing_else() {
    let mut config = Config::default();
    let prefix = format!("reiny_busy_{}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    let a = Arc::new(Iceoryx2::with_config(config.clone()).expect("engine a"));
    let b = Arc::new(Iceoryx2::with_config(config).expect("engine b"));
    let mut server = cloudy(a, "srv").await;
    server.conformance_stop_handler().expect("stop handler");
    let client = cloudy(b.clone(), "cli").await;
    let _stuck = server.serve::<Ask>().expect("serve"); // never read
    let mut ticks = server.subscriber::<Tick>().build().expect("subscriber");
    let publisher = client.publisher::<Tick>().build().expect("publisher");
    tokio::time::sleep(Duration::from_millis(700)).await;

    let caller = client
        .caller::<Ask>()
        .to("srv")
        .timeout(Duration::from_millis(30))
        .build()
        .expect("caller");
    let mut outcomes = std::collections::BTreeMap::<String, u32>::new();
    for v in 0..300 {
        let result = timeout(WAIT, caller.call(Ask { v })).await.expect("hang");
        let text = match result {
            Ok(_) => "ok".to_string(),
            Err(CallError::Timeout) => "timeout".to_string(),
            Err(e) => e.to_string(),
        };
        *outcomes.entry(text).or_default() += 1;
    }
    println!("iceoryx2 outcomes: {outcomes:?}");

    publisher.send(Tick { n: 1 }).await.expect("send");
    let tick = timeout(WAIT, ticks.recv())
        .await
        .expect("subscription stalled");
    assert_eq!(tick.expect("open").n, 1);

    let scope = server.domain().to_string();
    let mut replies = b
        .query(
            &Key::module(&scope, Some("srv"), STOP_CHUNK),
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
