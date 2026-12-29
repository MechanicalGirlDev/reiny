//! The receive buffer itself: its warnings and the end of its stream.

use std::any::Any;
use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use super::{Core, Counters, FIFO_CAPACITY, RawSubscriber, Subscriber, decodes_owned};
use crate::engine::{
    BoxFuture, Callback, Caps, Delivery, Engine, Guard, Key, Local, Presence, QueryCallback,
    QueryParams, RawPublisher, RawReplies, Sample,
};
use crate::shutdown::Shutdown;
use crate::{MessageType, Qos, Result};

#[derive(Clone, PartialEq, prost::Message)]
struct Seq {
    #[prost(uint32, tag = "1")]
    value: u32,
}

impl MessageType for Seq {
    const TYPE_NAME: &'static str = "Seq";
    const DESCRIPTOR: Option<crate::Descriptor> = None;
    const SCHEMA_FINGERPRINT: u64 = 7;
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Log {
    fn lines(&self) -> Vec<String> {
        let bytes = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let text = String::from_utf8(bytes).expect("utf-8");
        text.lines().map(str::to_owned).collect()
    }
}

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut log = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        log.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What `body` logs from this thread.
fn logged(body: impl FnOnce()) -> Vec<String> {
    let log = Log::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        body();
        crate::deferred_log::flush(Duration::from_secs(5));
    });
    log.lines()
}

/// The first loss is told at once, without a number that would read as all there is to it. Counts
/// follow at most every 5 s, and what is left when the subscription goes: every loss is counted in
/// exactly one of them.
#[test]
fn an_overflow_warning_names_the_port_and_counts_and_is_rate_limited() {
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let lines = logged(|| {
        let counters = Counters::new("speed", "Seq");
        counters.note_overflow(at(0));
        counters.note_overflow(at(1));
        counters.note_overflow(at(4_999));
        counters.note_overflow(at(5_000));
        counters.note_overflow(at(5_001));
        counters.note_overflow(at(9_999));
        assert_eq!(counters.snapshot().dropped, 6);
        assert_eq!(counters.snapshot().blocked, 0);
    });
    let port = |line: &String| line.contains("port=speed") && line.contains("ty=Seq");
    assert!(lines.iter().all(port), "{lines:?}");
    let (first, counted) = lines.split_first().expect("a first warning");
    assert_first_loss(first);
    let told: Vec<_> = counted
        .iter()
        .map(|line| {
            let field = |name: &str| {
                let rest = line.split(name).nth(1).expect("field");
                rest.split(' ').next().expect("value").to_owned()
            };
            (field(" dropped="), field(" total="))
        })
        .collect();
    let want = [("4", "4"), ("2", "6")];
    assert_eq!(
        told,
        want.map(|(a, b)| (a.to_owned(), b.to_owned())),
        "{lines:?}"
    );
}

/// The line that says that samples are being dropped from now on.
fn assert_first_loss(line: &str) {
    assert!(line.contains("from now on"), "{line}");
    assert!(
        !line.contains("dropped=") && !line.contains("total="),
        "{line}"
    );
}

#[test]
fn a_subscription_without_overflow_says_nothing() {
    let lines = logged(|| {
        let counters = Counters::new("speed", "Seq");
        counters.note_received();
    });
    assert!(lines.is_empty(), "{lines:?}");
}

/// A `latest(n)` ring drops as it is meant to, and keeps saying so only once.
#[test]
fn a_latest_ring_warns_once() {
    let lines = logged(|| {
        let counters = Counters::new("speed", "Seq");
        counters.note_evicted();
        counters.note_evicted();
        assert_eq!(counters.snapshot().dropped, 2);
    });
    assert_eq!(lines.len(), 1, "{lines:?}");
}

fn core(engine: &Arc<dyn Engine>, keys: Vec<Key>) -> Core {
    Core::declare(
        engine,
        Shutdown::new(),
        ("in", "Seq"),
        keys,
        false,
        None,
        None,
        None,
    )
    .expect("core")
}

/// With nothing that could feed it, a `fifo` stream is over at once.
#[tokio::test]
async fn a_fifo_that_nothing_feeds_ends() {
    let engine: Arc<dyn Engine> = Arc::new(Local::new());
    let mut unwired = core(&engine, Vec::new());
    let next = tokio::time::timeout(Duration::from_secs(1), unwired.recv(decodes_owned::<Seq>));
    assert!(next.await.expect("ends").is_none());
}

/// What is queued when the engine lets the callback go is still handed out, then the stream ends.
#[tokio::test]
async fn a_fifo_hands_out_what_it_holds_before_it_ends() {
    let ring = Arc::new(super::Ring::new(FIFO_CAPACITY));
    let end = super::EndOfStream(Arc::clone(&ring));
    let key = Key::output("d", "a", "out", "Seq");
    for value in 0..2 {
        let sample = crate::engine::Sample {
            key: key.clone(),
            payload: vec![value],
            attachment: None,
            timestamp: None,
        };
        ring.push(sample.into());
    }
    drop(end);
    for value in 0..2 {
        let (sample, _) = ring.pop(None, None).await.expect("queued");
        assert_eq!(sample.payload.bytes(), [value]);
    }
    assert!(ring.pop(None, None).await.is_none());
}

/// The engine pushes its last sample and lets the callback go just after the reader has found the
/// queue empty: the reader has to look again, not end.
#[tokio::test]
async fn a_sample_pushed_as_the_stream_ends_is_not_lost() {
    let ring = Arc::new(super::Ring::new(FIFO_CAPACITY));
    let end = super::EndOfStream(Arc::clone(&ring));
    let pushing = Arc::clone(&ring);
    let last = move || {
        let sample = Sample {
            key: Key::output("d", "a", "out", "Seq"),
            payload: vec![7],
            attachment: None,
            timestamp: None,
        };
        pushing.push(sample.into());
        drop(end);
    };
    *ring.found_empty.lock().expect("hook") = Some(Box::new(last));
    let (sample, _) = ring.pop(None, None).await.expect("the last sample");
    assert_eq!(sample.payload.bytes(), [7]);
    assert!(ring.pop(None, None).await.is_none());
}

/// A reader that already waits learns of the end.
#[tokio::test]
async fn a_waiting_reader_is_woken_by_the_end_of_the_stream() {
    let ring = Arc::new(super::Ring::new(FIFO_CAPACITY));
    let end = super::EndOfStream(Arc::clone(&ring));
    let waiting = Arc::clone(&ring);
    let reader = tokio::spawn(async move { waiting.pop(None, None).await.is_none() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(end);
    let ended = tokio::time::timeout(Duration::from_secs(1), reader);
    assert!(ended.await.expect("woken").expect("reader"));
}

/// Hands the engine callback to the test, to be called on the test's own thread.
struct Inline {
    bus: Local,
    callback: Mutex<Option<Callback<Delivery>>>,
}

impl Inline {
    fn deliver(&self, key: &Key, value: u32) {
        let sample = Sample {
            key: key.clone(),
            payload: prost::Message::encode_to_vec(&Seq { value }),
            attachment: None,
            timestamp: None,
        };
        let callback = self.callback.lock().unwrap_or_else(PoisonError::into_inner);
        (callback.as_ref().expect("subscribed"))(sample.into());
    }
}

impl Engine for Inline {
    fn id(&self) -> &str {
        self.bus.id()
    }

    fn caps(&self) -> Caps {
        self.bus.caps()
    }
    fn publisher(&self, key: &Key, qos: &Qos) -> Result<Box<dyn RawPublisher>> {
        self.bus.publisher(key, qos)
    }
    fn subscribe(&self, key: &Key, on_sample: Callback<Sample>) -> Result<Guard> {
        self.bus.subscribe(key, on_sample)
    }
    fn subscribe_delivery(&self, _: &Key, on_sample: Callback<Delivery>) -> Result<Guard> {
        *self.callback.lock().unwrap_or_else(PoisonError::into_inner) = Some(on_sample);
        Ok(Box::new(()))
    }
    fn declare_alive(&self, key: &Key) -> Result<Guard> {
        self.bus.declare_alive(key)
    }
    fn alive(&self, key: &Key, timeout: Duration) -> BoxFuture<'_, Result<Vec<Key>>> {
        self.bus.alive(key, timeout)
    }
    fn watch_alive(&self, key: &Key, on_event: Callback<Presence>) -> Result<Guard> {
        self.bus.watch_alive(key, on_event)
    }
    fn respond(&self, key: &Key, on_query: QueryCallback) -> Result<Guard> {
        self.bus.respond(key, on_query)
    }
    fn query(&self, key: &Key, params: QueryParams) -> Result<Box<dyn RawReplies>> {
        self.bus.query(key, params)
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// What a module's log shows for an input `declare` opened and nobody reads: its port, and every
/// lost sample.
fn overflow_is_reported<S>(declare: impl FnOnce(&Arc<dyn Engine>, &Key, Key) -> S) {
    let inline = Arc::new(Inline {
        bus: Local::new(),
        callback: Mutex::default(),
    });
    let engine: Arc<dyn Engine> = inline.clone();
    let mine = Key::input("d", "b", "speed", "Seq");
    let source = Key::output("d", "a", "out", "Seq");
    let lines = logged(|| {
        let subscription = declare(&engine, &mine, source.clone());
        for value in 0..300 {
            inline.deliver(&source, value);
        }
        drop(subscription);
        // The engine lets the callback go, and with it the counters.
        inline.callback.lock().expect("callback").take();
    });
    assert_eq!(lines.len(), 2, "{lines:?}");
    let port = |line: &String| line.contains("port=speed ") && line.contains("ty=Seq ");
    assert!(lines.iter().all(port), "{lines:?}");
    assert_first_loss(&lines[0]);
    assert!(lines[1].contains(" dropped=44 total=44 "), "{lines:?}");
}

#[tokio::test]
async fn an_unread_typed_input_reports_its_port_and_its_losses() {
    overflow_is_reported(|engine, mine, source| {
        Subscriber::<Seq>::declare(engine, Shutdown::new(), mine, vec![source], false, None)
            .expect("input")
    });
}

#[tokio::test]
async fn an_unread_raw_input_reports_its_port_and_its_losses() {
    overflow_is_reported(|engine, mine, source| {
        let input = Some((mine, Seq::SCHEMA_FINGERPRINT));
        RawSubscriber::declare(
            engine,
            Shutdown::new(),
            "Seq",
            vec![source],
            false,
            None,
            input,
            None,
        )
        .expect("input")
    });
}

/// A `latest(1)` input fed by the test itself.
fn latest_one(inline: &Arc<Inline>) -> (RawSubscriber, Key) {
    let engine: Arc<dyn Engine> = inline.clone();
    let mine = Key::input("d", "b", "speed", "Seq");
    let source = Key::output("d", "a", "out", "Seq");
    let input = Some((&mine, Seq::SCHEMA_FINGERPRINT));
    let keys = vec![source.clone()];
    let subscriber = RawSubscriber::declare(
        &engine,
        Shutdown::new(),
        "Seq",
        keys,
        false,
        Some(1),
        input,
        None,
    )
    .expect("input");
    (subscriber, source)
}

fn inline() -> Arc<Inline> {
    Arc::new(Inline {
        bus: Local::new(),
        callback: Mutex::default(),
    })
}

/// Several writers drop samples between the two reads of a snapshot. Whoever computes
/// `received - dropped` without a sign must not get a huge number.
#[tokio::test]
async fn a_snapshot_never_has_more_dropped_than_received() {
    let inline = inline();
    let (subscriber, source) = latest_one(&inline);
    inline.deliver(&source, 0);
    let (writers, key) = (Arc::clone(&inline), source.clone());
    let meanwhile = move || {
        std::thread::scope(|scope| {
            for value in 1..4 {
                let (writers, key) = (&writers, &key);
                scope.spawn(move || writers.deliver(key, value));
            }
        });
    };
    *super::lock(&subscriber.core.counters.between_reads) = Some(Box::new(meanwhile));
    let stats = subscriber.stats();
    assert!(stats.dropped <= stats.received, "{stats:?}");
    let settled = subscriber.stats();
    assert_eq!((settled.received, settled.dropped), (4, 3));
}

/// The writing side of the same promise: a sample is counted before anyone can drop it.
#[tokio::test]
async fn a_sample_is_counted_before_it_can_be_dropped() {
    let inline = inline();
    let (subscriber, source) = latest_one(&inline);
    let (read, seen) = (subscriber.stats_reader(), Arc::new(Mutex::new(None)));
    let sink = Arc::clone(&seen);
    let look = move || *super::lock(&sink) = Some(read().received);
    *super::lock(&subscriber.core.ring.pushed) = Some(Box::new(look));
    inline.deliver(&source, 0);
    assert_eq!(*super::lock(&seen), Some(1));
}
