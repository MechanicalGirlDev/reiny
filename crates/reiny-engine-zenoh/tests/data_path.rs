//! Data-path promises over zenoh that need no network.

#![allow(clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::Duration;

use reiny::engine::conformance::{Standalone, cloudy};
use reiny_engine_zenoh::{Zenoh, zenoh};
use tokio::time::timeout;

#[derive(Clone, PartialEq, prost::Message)]
struct Seq {
    #[prost(uint32, tag = "1")]
    value: u32,
}

impl reiny::MessageType for Seq {
    const TYPE_NAME: &'static str = "data.Seq";
    const SCHEMA_FINGERPRINT: u64 = 0x5151;
    const DESCRIPTOR: Option<reiny::Descriptor> = None;
}

impl reiny::Service for Seq {
    type Response = Seq;
}

async fn solo() -> reiny::ModuleContext {
    let mut config = zenoh::Config::default();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .expect("config");
    config
        .insert_json5("listen/endpoints", "[]")
        .expect("no listener");
    let session = zenoh::open(config).await.expect("zenoh session");
    cloudy(Arc::new(Zenoh::from_session(session)), "solo").await
}

/// A latched publisher holds its send order while a send is blocked on a full subscriber of the
/// same session. Answering a late subscriber must not wait for that send.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocked_latched_send_does_not_block_the_retained_reply() {
    let ctx = solo().await;
    let publisher = ctx.publisher::<Seq>().latched().build().expect("publisher");
    let unread = ctx.subscribe::<Seq>().expect("unread");
    let sender = tokio::spawn(async move {
        for value in 0..300 {
            publisher.send(Seq { value }).await.expect("send");
        }
    });
    timeout(Duration::from_secs(5), async {
        while unread.stats().blocked == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the send blocks");
    let mut late = ctx.subscriber::<Seq>().latched().build().expect("late");
    let retained = timeout(Duration::from_secs(3), late.recv()).await;
    drop(late);
    drop(unread); // releases the sender before asserting
    timeout(Duration::from_secs(5), sender)
        .await
        .expect("sender finishes")
        .expect("sender");
    // 256 sends fit the unread buffer; the 257th is the one in flight.
    assert_eq!(
        retained.expect("retained in time").expect("open").value,
        256
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_huge_call_timeout_is_not_a_panic() {
    let ctx = solo().await;
    let mut server = ctx.serve::<Seq>().expect("serve");
    let task = tokio::spawn(async move {
        while let Some(request) = server.recv().await {
            let value = request.value.clone();
            request.reply(value).await.expect("reply");
        }
    });
    let caller = ctx.caller::<Seq>().to("solo").build().expect("caller");
    let call = tokio::spawn(async move {
        caller
            .call_with_timeout(Seq { value: 1 }, Duration::MAX - Duration::from_secs(5))
            .await
            .map_err(|e| e.to_string())
    });
    let joined = timeout(Duration::from_secs(5), call)
        .await
        .expect("in time");
    assert!(joined.is_ok(), "call panicked: {joined:?}");
    task.abort();
}
