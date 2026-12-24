//! A `fifo` input that is not read must not keep anything else from the module: `@stop` still
//! arrives, so the cleanup runs. Zenoh delivers on a couple of receive threads that all sessions
//! of a process share, so a callback that waits on one of them can hold up every link.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use tokio::time::timeout;

use reiny::engine::conformance::{Standalone, cloudy_in};
use reiny::engine::{Engine, Key, QueryParams, STOP_CHUNK};
use reiny::{MessageType, ModuleContext};
use reiny_engine_zenoh::{Zenoh, zenoh};
use zenoh::Wait;

mod peers;

macro_rules! message {
    ($name:ident, $fingerprint:literal) => {
        #[derive(Clone, PartialEq, prost::Message)]
        struct $name {
            #[prost(uint32, tag = "1")]
            seq: u32,
        }
        impl MessageType for $name {
            const TYPE_NAME: &'static str = stringify!($name);
            const DESCRIPTOR: Option<reiny::Descriptor> = None;
            const SCHEMA_FINGERPRINT: u64 = $fingerprint;
        }
    };
}
message!(UnreadLeft, 0x1E);
message!(UnreadRight, 0x2E);

const DOMAIN: &str = "unread";
const WAIT: Duration = Duration::from_secs(5);
/// What a `fifo` input holds.
const FIFO: u64 = 256;

fn open(settings: &[(&str, String)]) -> zenoh::Session {
    let mut config = zenoh::Config::default();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .expect("zenoh config");
    for (key, value) in settings {
        config.insert_json5(key, value).expect("zenoh config");
    }
    zenoh::open(config).wait().expect("zenoh session")
}

/// A listener on a port of the system's choosing, and where it listens.
fn hub(mode: &str) -> (zenoh::Session, String) {
    let session = open(&[
        ("mode", format!("\"{mode}\"")),
        ("listen/endpoints", "[\"tcp/127.0.0.1:0\"]".into()),
    ]);
    let locators = session.info().locators().wait();
    let endpoint = locators.first().expect("listener").to_string();
    (session, endpoint)
}

fn connected(mode: &str, endpoint: &str) -> zenoh::Session {
    open(&[
        ("mode", format!("\"{mode}\"")),
        ("listen/endpoints", "[]".into()),
        ("connect/endpoints", format!("[\"{endpoint}\"]")),
    ])
}

async fn context(session: &zenoh::Session, id: &str) -> ModuleContext {
    cloudy_in(Arc::new(Zenoh::from_session(session.clone())), id, DOMAIN).await
}

/// What the owner does for `reiny stop`, and then what the module's main function waits for.
async fn stop_arrives(owner: &zenoh::Session, module: &ModuleContext) {
    let owner = Zenoh::from_session(owner.clone());
    let _replies = owner
        .query(
            &Key::module(DOMAIN, Some("mod"), STOP_CHUNK),
            QueryParams {
                payload: Some(Vec::new()),
                attachment: None,
                timeout: WAIT,
            },
        )
        .expect("query");
    timeout(WAIT, module.shutdown())
        .await
        .expect("@stop did not reach the module, so its cleanup would not run");
}

/// Two publishers on links of their own, as two modules of a deployment have.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_arrives_while_two_inputs_on_direct_links_are_not_read() {
    let (session, endpoint) = hub("peer");
    let left = connected("peer", &endpoint);
    let right = connected("peer", &endpoint);
    let owner = connected("peer", &endpoint);

    let mut module = context(&session, "mod").await;
    module.conformance_stop_handler().expect("stop handler");
    let left = context(&left, "left").await;
    let right = context(&right, "right").await;
    peers::wait_peers(&session, 2).await;

    let from_left = left.publisher::<UnreadLeft>().build().expect("publisher");
    let from_right = right.publisher::<UnreadRight>().build().expect("publisher");
    let unread_left = module.subscriber::<UnreadLeft>().build().expect("input");
    let unread_right = module.subscriber::<UnreadRight>().build().expect("input");
    tokio::time::sleep(Duration::from_millis(700)).await;

    timeout(WAIT, async {
        let mut seq = 0;
        while unread_left.stats().received <= FIFO || unread_right.stats().received <= FIFO {
            seq += 1;
            from_left.send(UnreadLeft { seq }).await.expect("send");
            from_right.send(UnreadRight { seq }).await.expect("send");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("both inputs overflow");

    stop_arrives(&owner, &module).await;
}

/// Behind a router everything a module receives shares one link.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_arrives_while_one_input_behind_a_router_is_not_read() {
    let (router, endpoint) = hub("router");
    let session = connected("client", &endpoint);
    let left = connected("client", &endpoint);
    let owner = connected("client", &endpoint);

    let mut module = context(&session, "mod").await;
    module.conformance_stop_handler().expect("stop handler");
    let left = context(&left, "left").await;
    peers::wait_peers(&router, 1).await;

    let from_left = left.publisher::<UnreadLeft>().build().expect("publisher");
    let unread_left = module.subscriber::<UnreadLeft>().build().expect("input");
    tokio::time::sleep(Duration::from_millis(700)).await;

    timeout(WAIT, async {
        let mut seq = 0;
        while unread_left.stats().received <= FIFO {
            seq += 1;
            from_left.send(UnreadLeft { seq }).await.expect("send");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the input overflows");

    stop_arrives(&owner, &module).await;
}
