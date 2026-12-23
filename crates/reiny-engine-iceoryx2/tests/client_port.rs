//! The request-response client of a type is created once.

#![allow(clippy::expect_used)] // tests may fail by panicking

use std::sync::Arc;
use std::time::Duration;

use iceoryx2::prelude::*;
use reiny::engine::conformance::{Standalone, cloudy};
use reiny::{MessageType, Service};
use reiny_engine_iceoryx2::Iceoryx2;

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(int32, tag = "1")]
    v: i32,
}
impl MessageType for Ask {
    const TYPE_NAME: &'static str = "PortAsk";
    const SCHEMA_FINGERPRINT: u64 = 0x1;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
}
impl Service for Ask {
    type Response = Ask;
}

/// The first calls of a launch, all at once, from more threads than a service has client ports.
/// Calls may fail for other reasons (a type admits few requests at a time); not for want of a port.
#[tokio::test(flavor = "multi_thread", worker_threads = 32)]
async fn concurrent_first_calls_do_not_exhaust_client_ports() {
    let mut config = Config::default();
    let prefix = format!("reiny_port_{}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    let a = Arc::new(Iceoryx2::with_config(config.clone()).expect("engine a"));
    let b = Arc::new(Iceoryx2::with_config(config).expect("engine b"));
    let server = cloudy(a, "srv").await;
    let client = cloudy(b, "cli").await;
    let mut requests = server.serve::<Ask>().expect("serve");
    let task = tokio::spawn(async move {
        while let Some(request) = requests.recv().await {
            let value = request.value.clone();
            request.reply(value).await.expect("reply");
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let caller = Arc::new(client.caller::<Ask>().to("srv").build().expect("caller"));
    let start = Arc::new(tokio::sync::Barrier::new(64));
    let calls: Vec<_> = (0..64)
        .map(|v| {
            let caller = Arc::clone(&caller);
            let start = Arc::clone(&start);
            tokio::spawn(async move {
                start.wait().await;
                caller.call(Ask { v }).await
            })
        })
        .collect();
    let mut exhausted = Vec::new();
    for call in calls {
        if let Err(error) = call.await.expect("join") {
            let error = error.to_string();
            if error.contains("ExceedsMaxSupportedClients") {
                exhausted.push(error);
            }
        }
    }
    task.abort();
    assert_eq!(exhausted, Vec::<String>::new());
}
