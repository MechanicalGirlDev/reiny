//! `@stop` is answered before the shutdown is triggered, and the stop does not depend on the answer.

use std::sync::atomic::AtomicBool;
use std::sync::{Mutex, OnceLock, mpsc};
use std::time::Instant;

use super::*;
use crate::engine::{
    Callback, Caps, Guard, QueryCallback, RawPublisher, RawQuery, RawReplies, Sample,
};
use crate::shutdown::Shutdown;

/// What the engine's reply does with the acknowledgement.
#[derive(Clone, Copy, PartialEq)]
enum Ack {
    Sends,
    Fails,
    Panics,
    Blocks,
}

#[derive(Default)]
struct Observed {
    shutdown: OnceLock<Shutdown>,
    triggered_first: AtomicBool,
}

/// [`Local`] with a chosen behaviour for the replies of its responders.
struct Faulty {
    bus: Arc<Local>,
    ack: Ack,
    observed: Arc<Observed>,
    /// Holds a blocked reply until the test drops the sender.
    release: Arc<Mutex<mpsc::Receiver<()>>>,
}

struct FaultyQuery {
    query: Box<dyn RawQuery>,
    ack: Ack,
    observed: Arc<Observed>,
    release: Arc<Mutex<mpsc::Receiver<()>>>,
}

#[expect(clippy::panic, reason = "one of the faults under test")]
impl RawQuery for FaultyQuery {
    fn key(&self) -> &Key {
        self.query.key()
    }

    fn payload(&self) -> Option<&[u8]> {
        self.query.payload()
    }

    fn attachment(&self) -> Option<&[u8]> {
        self.query.attachment()
    }

    fn reply(
        self: Box<Self>,
        key: &Key,
        payload: Vec<u8>,
        attachment: Option<Vec<u8>>,
    ) -> crate::Result<()> {
        match self.ack {
            Ack::Sends => {
                // Long enough for a trigger that does not wait for this reply to get there.
                std::thread::sleep(Duration::from_millis(20));
                let triggered = self
                    .observed
                    .shutdown
                    .get()
                    .is_some_and(Shutdown::is_triggered);
                self.observed
                    .triggered_first
                    .store(triggered, Ordering::SeqCst);
            }
            Ack::Fails => anyhow::bail!("injected reply failure"),
            Ack::Panics => panic!("injected reply panic"),
            Ack::Blocks => {
                let _released = self.release.lock().expect("release").recv();
            }
        }
        self.query.reply(key, payload, attachment)
    }

    fn reply_err(self: Box<Self>, message: Vec<u8>) -> crate::Result<()> {
        self.query.reply_err(message)
    }
}

impl Engine for Faulty {
    fn caps(&self) -> Caps {
        self.bus.caps()
    }

    fn publisher(&self, key: &Key, qos: &Qos) -> crate::Result<Box<dyn RawPublisher>> {
        self.bus.publisher(key, qos)
    }

    fn subscribe(&self, key: &Key, on_sample: Callback<Sample>) -> crate::Result<Guard> {
        self.bus.subscribe(key, on_sample)
    }

    fn declare_alive(&self, key: &Key) -> crate::Result<Guard> {
        self.bus.declare_alive(key)
    }

    fn alive(
        &self,
        key: &Key,
        timeout: Duration,
    ) -> crate::engine::BoxFuture<'_, crate::Result<Vec<Key>>> {
        self.bus.alive(key, timeout)
    }

    fn watch_alive(&self, key: &Key, on_event: Callback<Presence>) -> crate::Result<Guard> {
        self.bus.watch_alive(key, on_event)
    }

    fn respond(&self, key: &Key, on_query: QueryCallback) -> crate::Result<Guard> {
        let (ack, observed, release) = (
            self.ack,
            Arc::clone(&self.observed),
            Arc::clone(&self.release),
        );
        self.bus.respond(
            key,
            Box::new(move |query| {
                on_query(Box::new(FaultyQuery {
                    query,
                    ack,
                    observed: Arc::clone(&observed),
                    release: Arc::clone(&release),
                }));
            }),
        )
    }

    fn query(&self, key: &Key, params: QueryParams) -> crate::Result<Box<dyn RawReplies>> {
        self.bus.query(key, params)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Send `@stop` to a module whose engine treats the reply as `ack`; returns whether it was
/// acknowledged, what the engine observed and how long the shutdown took to be triggered.
async fn stop(ack: Ack) -> (bool, Arc<Observed>, Duration) {
    let observed = Arc::new(Observed::default());
    let (held, release) = mpsc::channel();
    let engine = Arc::new(Faulty {
        bus: Arc::new(Local::new()),
        ack,
        observed: Arc::clone(&observed),
        release: Arc::new(Mutex::new(release)),
    });
    let context = ModuleContext::open(options(engine.clone(), bindings(RECEIVER)))
        .await
        .expect("managed context");
    assert!(observed.shutdown.set(context.shutdown_handle()).is_ok());

    let started = Instant::now();
    let mut replies = engine
        .query(
            &Key::module(DOMAIN, Some(RECEIVER), "@stop"),
            QueryParams {
                payload: Some(Vec::new()),
                attachment: None,
                timeout: PATIENCE,
            },
        )
        .expect("stop query");
    timeout(PATIENCE, context.shutdown())
        .await
        .expect("shutdown is triggered whatever becomes of the reply");
    let elapsed = started.elapsed();
    drop(held);
    let acknowledged = timeout(PATIENCE, replies.next())
        .await
        .expect("the query ends")
        .is_some_and(|reply| reply.is_ok_and(|sample| sample.payload == b"ack"));
    (acknowledged, observed, elapsed)
}

/// Far below any stop grace, with room for a loaded machine.
const NOT_NOTICEABLE: Duration = Duration::from_secs(1);

#[tokio::test(flavor = "multi_thread")]
async fn the_answer_is_sent_before_the_shutdown_is_triggered() {
    let (acknowledged, observed, _) = stop(Ack::Sends).await;
    assert!(acknowledged);
    assert!(!observed.triggered_first.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_reply_does_not_delay_the_stop() {
    let (acknowledged, _, elapsed) = stop(Ack::Fails).await;
    assert!(!acknowledged);
    assert!(elapsed < NOT_NOTICEABLE, "{elapsed:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_reply_does_not_delay_the_stop() {
    let (acknowledged, _, elapsed) = stop(Ack::Panics).await;
    assert!(!acknowledged);
    assert!(elapsed < NOT_NOTICEABLE, "{elapsed:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blocking_reply_does_not_hold_the_stop() {
    let (acknowledged, _, elapsed) = stop(Ack::Blocks).await;
    // The reply was only released after the shutdown had been triggered.
    assert!(acknowledged);
    assert!(elapsed < NOT_NOTICEABLE, "{elapsed:?}");
}
