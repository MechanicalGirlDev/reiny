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
    solo_on(session().await).await
}

async fn solo_on(session: zenoh::Session) -> reiny::ModuleContext {
    cloudy(Arc::new(Zenoh::from_session(session)), "solo").await
}

/// A session that talks to nobody but itself.
async fn session() -> zenoh::Session {
    let mut config = zenoh::Config::default();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .expect("config");
    config
        .insert_json5("listen/endpoints", "[]")
        .expect("no listener");
    zenoh::open(config).await.expect("zenoh session")
}

/// A latched publisher holds its send order while a send is blocked, here by a subscriber of the
/// same session whose callback does not return. Answering a late subscriber must not wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocked_latched_send_does_not_block_the_retained_reply() {
    let session = session().await;
    let ctx = solo_on(session.clone()).await;
    let publisher = ctx.publisher::<Seq>().latched().build().expect("publisher");
    let (release, gate) = flume::bounded::<()>(0);
    let (stuck, is_stuck) = flume::bounded(1);
    let _stuck = session
        .declare_subscriber("reiny/v3/*/*/@out/**")
        .callback(move |_| {
            let _ = stuck.try_send(());
            let _ = gate.recv(); // returns once `release` is dropped
        })
        .await
        .expect("a subscriber that does not return");
    let sender = tokio::spawn(async move {
        publisher.send(Seq { value: 7 }).await.expect("send");
    });
    timeout(Duration::from_secs(5), is_stuck.recv_async())
        .await
        .expect("the send blocks")
        .expect("open");
    let mut late = ctx.subscriber::<Seq>().latched().build().expect("late");
    let retained = timeout(Duration::from_secs(3), late.recv()).await;
    let still_blocked = !sender.is_finished();
    drop(release); // releases the sender before asserting
    timeout(Duration::from_secs(5), sender)
        .await
        .expect("sender finishes")
        .expect("sender");
    assert!(still_blocked, "the send was to stay blocked meanwhile");
    assert_eq!(retained.expect("retained in time").expect("open").value, 7);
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
            .call_with_timeout(Seq { value: 1 }, Duration::from_secs(u64::MAX - 5))
            .await
            .map_err(|e| e.to_string())
    });
    let joined = timeout(Duration::from_secs(5), call)
        .await
        .expect("in time");
    assert!(joined.is_ok(), "call panicked: {joined:?}");
    task.abort();
}
