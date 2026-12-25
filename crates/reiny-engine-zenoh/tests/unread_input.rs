//! A `fifo` input that is not read must not keep anything else from the module: `@stop` still
//! arrives, so the cleanup runs. Zenoh delivers on a couple of receive threads that all sessions
//! of a process share, so a callback that waits on one of them can hold up every link. So can
//! one that logs: writing a line may block, or panic.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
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
message!(BlockedLog, 0x3E);
message!(PanickingLog, 0x4E);

/// Standard output as the log of these tests sees it: a pipe that nobody reads for lines about
/// [`BlockedLog`], a full disk for those about [`PanickingLog`], and fine for all others.
struct Sink;

static UNBLOCKED: AtomicBool = AtomicBool::new(false);
/// The thread that wrote, or tried to write, each line that could not be written.
static WROTE: Mutex<Vec<(&str, String)>> = Mutex::new(Vec::new());

impl Sink {
    fn note(kind: &'static str) {
        let thread = std::thread::current().name().unwrap_or("?").to_owned();
        let mut wrote = WROTE.lock().unwrap_or_else(PoisonError::into_inner);
        wrote.push((kind, thread));
    }

    fn writer_of(kind: &str) -> Option<String> {
        let wrote = WROTE.lock().unwrap_or_else(PoisonError::into_inner);
        let line = wrote.iter().find(|(of, _)| *of == kind);
        line.map(|(_, thread)| thread.clone())
    }
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let line = String::from_utf8_lossy(bytes);
        if line.contains("BlockedLog") {
            Self::note("blocked");
            while !UNBLOCKED.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(10));
            }
        } else if line.contains("PanickingLog") {
            Self::note("panicked");
            panic!("no space left on device");
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Lets the blocked write go when the test ends, however it ends.
struct Unblock;

impl Drop for Unblock {
    fn drop(&mut self) {
        UNBLOCKED.store(true, Ordering::Release);
    }
}

/// One log for the whole test binary: the engine's threads know only the global one.
fn install_log() {
    let _ = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(|| Sink)
        .try_init();
}

/// The two tests share the log, and whatever writes it.
static LOG: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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
    unread_behind_a_router::<UnreadLeft>(None).await;
}

/// Standard output is a pipe that nobody reads: the overflow warning cannot be written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_arrives_while_the_overflow_warning_blocks() {
    let _log = LOG.lock().await;
    install_log();
    unread_behind_a_router::<BlockedLog>(Some("blocked")).await;
}

/// The disk is full: writing the overflow warning panics.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_arrives_while_the_overflow_warning_panics() {
    let _log = LOG.lock().await;
    install_log();
    unread_behind_a_router::<PanickingLog>(Some("panicked")).await;
}

/// Overflow an input of `T` that is not read, then stop the module. With `log`, the warning about
/// it must have been tried, and not on a thread that receives.
async fn unread_behind_a_router<T>(log: Option<&str>)
where
    T: MessageType + prost::Message + Default + Clone + Send + Sync + 'static,
{
    let (router, endpoint) = hub("router");
    let session = connected("client", &endpoint);
    let left = connected("client", &endpoint);
    let owner = connected("client", &endpoint);

    let mut module = context(&session, "mod").await;
    module.conformance_stop_handler().expect("stop handler");
    let left = context(&left, "left").await;
    peers::wait_peers(&router, 1).await;

    let from_left = left.publisher::<T>().build().expect("publisher");
    let unread_left = module.subscriber::<T>().build().expect("input");
    let _unblock = Unblock;
    tokio::time::sleep(Duration::from_millis(700)).await;

    timeout(WAIT, async {
        while unread_left.stats().received <= FIFO {
            from_left.send(T::default()).await.expect("send");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the input overflows");

    stop_arrives(&owner, &module).await;

    if let Some(kind) = log {
        let writer = timeout(WAIT, async {
            loop {
                if let Some(thread) = Sink::writer_of(kind) {
                    return thread;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the warning is written");
        assert_eq!(writer, "reiny-log");
    }
}
