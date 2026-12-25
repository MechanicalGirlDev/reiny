//! A server whose requests are not read answers `busy` and never holds the engine's delivery thread.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use tokio::time::timeout;

use crate::engine::conformance::{Standalone, cloudy_in};
use crate::engine::{Engine, Key, Local, QueryParams, STOP_CHUNK};
use crate::{CallError, MessageType, ModuleContext, RpcServer, Service};

#[derive(Clone, PartialEq, prost::Message)]
struct Ask {
    #[prost(uint32, tag = "1")]
    v: u32,
}
impl MessageType for Ask {
    const TYPE_NAME: &'static str = "BusyAsk";
    const DESCRIPTOR: Option<crate::Descriptor> = None;
    const SCHEMA_FINGERPRINT: u64 = 0xB5;
}
impl Service for Ask {
    type Response = Ask;
}

const WAIT: Duration = Duration::from_secs(5);
/// The documented number of requests a server holds unread.
const HELD: u32 = 256;

async fn launches() -> (Arc<Local>, ModuleContext, ModuleContext) {
    let bus = Arc::new(Local::new());
    let server = cloudy_in(bus.clone(), "srv", "busy").await;
    let client = cloudy_in(bus.clone(), "cli", "busy").await;
    (bus, server, client)
}

async fn call(client: &ModuleContext, v: u32, wait: Duration) -> Result<Ask, CallError> {
    let caller = client
        .caller::<Ask>()
        .to("srv")
        .timeout(wait)
        .build()
        .expect("caller");
    timeout(WAIT, caller.call(Ask { v }))
        .await
        .expect("the call never returned")
}

/// Leave `HELD` requests unread in the queue; their callers have given up.
async fn fill(client: &ModuleContext) {
    let caller = client
        .caller::<Ask>()
        .to("srv")
        .timeout(Duration::from_millis(1))
        .build()
        .expect("caller");
    for v in 0..HELD {
        let result = timeout(WAIT, caller.call(Ask { v }))
            .await
            .expect("the call never returned");
        assert!(matches!(result, Err(CallError::Timeout)), "{v}: {result:?}");
    }
}

fn is_busy<T: std::fmt::Debug>(result: &Result<T, CallError>) -> bool {
    matches!(result, Err(CallError::Busy))
}

async fn answer_one(srv: &mut RpcServer<Ask>) -> u32 {
    let request = timeout(WAIT, srv.recv())
        .await
        .expect("request")
        .expect("open");
    let v = request.value.v;
    request.reply(Ask { v }).await.expect("reply");
    v
}

/// Requests whose callers timed out stay queued and are still handed to the handler.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_queue_answers_busy_and_keeps_what_it_holds() {
    let (_bus, server, client) = launches().await;
    let mut srv = server.serve::<Ask>().expect("serve");
    fill(&client).await;
    for v in 0..20 {
        let result = call(&client, 1000 + v, WAIT).await;
        assert!(is_busy(&result), "{result:?}");
    }
    for v in 0..HELD {
        assert_eq!(answer_one(&mut srv).await, v);
    }
    let (result, v) = tokio::join!(call(&client, 7, WAIT), answer_one(&mut srv));
    assert_eq!((result.expect("after draining").v, v), (7, 7));
}

/// The wire has one error text, so a handler's `busy` cannot be told from a refusal; anything
/// else it says stays its own error.
#[tokio::test(flavor = "multi_thread")]
async fn a_handler_that_answers_busy_reads_as_busy() {
    let (_bus, server, client) = launches().await;
    let mut srv = server.serve::<Ask>().expect("serve");
    let handler = tokio::spawn(async move {
        for text in ["busy", "busy moving"] {
            let request = srv.recv().await.expect("request");
            request.reply_err(text).await.expect("reply_err");
        }
    });
    let result = call(&client, 1, WAIT).await;
    assert!(is_busy(&result), "{result:?}");
    let result = call(&client, 2, WAIT).await;
    assert!(
        matches!(&result, Err(CallError::Remote(m)) if m == "busy moving"),
        "{result:?}"
    );
    handler.await.expect("handler");
}

/// A retained-value `get` shares the key with the server; it is not a call and gets no `busy`.
#[tokio::test(flavor = "multi_thread")]
async fn a_payloadless_query_on_a_full_queue_gets_no_busy() {
    let (bus, server, client) = launches().await;
    let _srv = server.serve::<Ask>().expect("serve");
    fill(&client).await;
    let key = Key::output("busy", "srv", "test", Ask::TYPE_NAME);
    let mut replies = bus
        .query(
            &key,
            QueryParams {
                payload: None,
                attachment: None,
                timeout: WAIT,
            },
        )
        .expect("query");
    let reply = timeout(WAIT, replies.next()).await.expect("finalized");
    assert!(reply.is_none(), "a latched get was answered");
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_arrives_while_the_server_is_stuck() {
    let (bus, mut server, client) = launches().await;
    server.conformance_stop_handler().expect("stop handler");
    let _srv = server.serve::<Ask>().expect("serve");
    fill(&client).await;
    // One more than it holds: this is the request that used to block the delivery thread.
    let _ = call(&client, 1, Duration::from_millis(200)).await;
    let key = Key::module("busy", Some("srv"), STOP_CHUNK);
    let mut replies = bus
        .query(
            &key,
            QueryParams {
                payload: Some(Vec::new()),
                attachment: None,
                timeout: WAIT,
            },
        )
        .expect("query");
    let reply = timeout(WAIT, replies.next()).await.expect("stalled");
    assert!(reply.is_some(), "@stop was not acknowledged");
    timeout(WAIT, server.shutdown()).await.expect("no shutdown");
}

/// Standard output of the child below: the threads that write the warning about a full queue.
#[derive(Clone, Default)]
struct Writers(Arc<std::sync::Mutex<Vec<String>>>);

impl std::io::Write for Writers {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains("request queue full") {
            let thread = std::thread::current().name().unwrap_or("?").to_owned();
            self.0.lock().expect("writers").push(thread);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The refusal happens on the engine's delivery thread; its warning must be written elsewhere.
/// The engine's threads know only the process's own log, so the test runs in a process of its own.
#[test]
fn the_busy_warning_is_not_written_on_the_delivery_thread() {
    const CHILD: &str = "REINY_BUSY_WARNING_CHILD";
    const NAME: &str = "sdk_busy::the_busy_warning_is_not_written_on_the_delivery_thread";
    if std::env::var_os(CHILD).is_none() {
        let child = std::process::Command::new(std::env::current_exe().expect("this test"))
            .args([NAME, "--exact", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .expect("the child");
        let said = String::from_utf8_lossy(&child.stdout);
        assert!(
            child.status.success() && said.contains("1 passed"),
            "{child:?}"
        );
        return;
    }
    let writers = Writers::default();
    let sink = writers.clone();
    let log = tracing_subscriber::fmt()
        .with_writer(move || sink.clone())
        .finish();
    tracing::subscriber::set_global_default(log).expect("no log yet");
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    runtime.block_on(async {
        let (_bus, server, client) = launches().await;
        let _srv = server.serve::<Ask>().expect("serve");
        fill(&client).await;
        let result = call(&client, 1000, WAIT).await;
        assert!(is_busy(&result), "{result:?}");
    });
    crate::deferred_log::flush(WAIT);
    assert_eq!(*writers.0.lock().expect("writers"), ["reiny-log"]);
}
