//! Data-path promises: latched replay against queued live samples, the order of a latched
//! publisher's retained value, the schema warning of a named input and `Local`'s deadlines.

use std::any::Any;
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::{Arc, Mutex, mpsc as std_mpsc};
use std::time::Duration;

use prost::Message;
use tokio::time::timeout;

use crate::bindings::{
    EndpointAddress, EndpointContract, InputBinding, MODULE_BINDINGS_VERSION, ModuleBindings,
    Replay,
};
use crate::engine::{
    BoxFuture, Callback, Caps, Delivery, Engine, Guard, Key, Local, Presence, QueryCallback,
    QueryParams, RawPublisher, RawQuery, RawReplies, Sample,
};
use crate::sdk_conformance::cloudy;
use crate::{MessageType, ModuleContext, Qos, Result, RuntimeOptions, Service};

#[derive(Clone, PartialEq, prost::Message)]
struct Seq {
    #[prost(uint32, tag = "1")]
    value: u32,
}

impl MessageType for Seq {
    const TYPE_NAME: &'static str = "data.Seq";
    const SCHEMA_FINGERPRINT: u64 = 0x5151;
    const DESCRIPTOR: Option<crate::Descriptor> = None;
}

impl Service for Seq {
    type Response = Seq;
}

const PATIENCE: Duration = Duration::from_secs(5);
const DOMAIN: &str = "data-path";

fn stamp() -> Vec<u8> {
    Seq::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()
}

async fn open_with_input(bus: Arc<Local>, replay: Replay, sources: &[&str]) -> ModuleContext {
    let bindings = ModuleBindings {
        version: MODULE_BINDINGS_VERSION,
        namespace: "rx".into(),
        endpoint_namespace: "rx".into(),
        inputs: BTreeMap::from([(
            "state".into(),
            InputBinding {
                contract: EndpointContract {
                    type_name: Seq::TYPE_NAME.into(),
                    replay,
                    ..Default::default()
                },
                sources: sources
                    .iter()
                    .map(|namespace| EndpointAddress {
                        namespace: (*namespace).into(),
                        port: "state".into(),
                    })
                    .collect(),
            },
        )]),
        outputs: BTreeMap::new(),
        children: BTreeMap::new(),
        executables: Vec::new(),
    };
    let mut opts = RuntimeOptions::new("rx", bus);
    opts.domain = DOMAIN.into();
    opts.module_report_path = None;
    opts.module_bindings = Some(bindings);
    ModuleContext::open(opts).await.expect("bound context")
}

fn source_key(namespace: &str) -> Key {
    Key::output(DOMAIN, namespace, "state", Seq::TYPE_NAME)
}

/// A retained publisher driven by hand: its reply to the latched query is held until the test
/// sends it, so that "live samples queued, then the reply" is an exact order.
struct Source {
    key: Key,
    publisher: Box<dyn RawPublisher>,
    held: Arc<Mutex<Vec<Box<dyn RawQuery>>>>,
    _responder: Guard,
    _token: Guard,
}

impl Source {
    fn new(bus: &Local, namespace: &str) -> Self {
        Self::at(bus, source_key(namespace))
    }

    fn at(bus: &Local, key: Key) -> Self {
        let held: Arc<Mutex<Vec<Box<dyn RawQuery>>>> = Arc::default();
        let sink = held.clone();
        let responder = bus
            .respond(
                &key,
                Box::new(move |query| sink.lock().expect("held").push(query)),
            )
            .expect("responder");
        Self {
            publisher: bus.publisher(&key, &Qos::DEFAULT).expect("raw"),
            _token: bus.declare_alive(&key).expect("presence"),
            _responder: responder,
            held,
            key,
        }
    }

    fn put(&self, value: u32) {
        self.publisher
            .put(Seq { value }.encode_to_vec(), Some(stamp()))
            .expect("live");
    }

    fn reply(&self, value: u32) {
        let query = self.held.lock().expect("held").pop().expect("query");
        query
            .reply(&self.key, Seq { value }.encode_to_vec(), Some(stamp()))
            .expect("reply");
    }
}

/// Poll once so that the query is fired, then leave the subscriber alone while `script` runs.
async fn replay(sources: &[&str], script: impl FnOnce(&[Source])) -> Vec<u32> {
    let bus = Arc::new(Local::new());
    let ctx = open_with_input(bus.clone(), Replay::Last, sources).await;
    let publishers: Vec<_> = sources.iter().map(|s| Source::new(&bus, s)).collect();
    let mut input = ctx.input::<Seq>("state").expect("input");
    assert!(
        timeout(Duration::from_millis(50), input.recv())
            .await
            .is_err()
    );
    script(&publishers);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut got = Vec::new();
    while let Ok(Some(message)) = timeout(Duration::from_millis(200), input.recv()).await {
        got.push(message.value);
    }
    got
}

#[tokio::test]
async fn latched_reply_older_than_a_queued_live_sample_is_dropped() {
    let got = replay(&["tx"], |s| {
        s[0].put(2);
        s[0].put(3);
        s[0].reply(1);
    })
    .await;
    assert_eq!(got, [2, 3]);
}

#[tokio::test]
async fn latched_reply_equal_to_a_queued_live_sample_is_not_repeated() {
    let got = replay(&["tx"], |s| {
        s[0].put(2);
        s[0].put(3);
        s[0].reply(3);
    })
    .await;
    assert_eq!(got, [2, 3]);
}

/// A queued sample of one source says nothing about the retained value of another.
#[tokio::test]
async fn latched_reply_of_a_quiet_source_survives_another_sources_queue() {
    let got = replay(&["quiet", "busy"], |s| {
        // The queries were fired in the order of the presence events.
        s[1].put(20);
        s[1].reply(20);
        s[0].reply(10);
    })
    .await;
    let mut sorted = got.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, [10, 20], "received {got:?}");
}

/// A live sample evicted from a `latest` ring is not waiting any more.
#[tokio::test]
async fn latched_reply_survives_when_its_live_sample_was_evicted() {
    let bus = Arc::new(Local::new());
    let receiver = cloudy(bus.clone(), "receiver").await;
    let key = |source| Key::output(receiver.domain(), source, "state", Seq::TYPE_NAME);
    let sources = ["a", "b"].map(|name| Source::at(&bus, key(name)));
    let mut input = receiver
        .subscriber::<Seq>()
        .latched()
        .latest(1)
        .build()
        .expect("subscriber");
    assert!(
        timeout(Duration::from_millis(50), input.recv())
            .await
            .is_err()
    );
    sources[0].put(2);
    sources[1].put(20); // evicts the sample of "a"
    sources[0].reply(1);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut got = Vec::new();
    while let Ok(Some(message)) = timeout(Duration::from_millis(200), input.recv()).await {
        got.push(message.value);
    }
    got.sort_unstable();
    assert_eq!(got, [1, 20]);
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// `Subscriber::recv` rustdoc: a sample "of another schema" is warned about and skipped.
#[tokio::test]
async fn named_input_warns_about_a_wrong_schema_sample() {
    // With only one dispatcher registered, `tracing` decides a new callsite's interest from the
    // thread that reaches it first; a parallel test without a subscriber would switch ours off.
    static SECOND: std::sync::LazyLock<tracing::Dispatch> = std::sync::LazyLock::new(|| {
        tracing::Dispatch::new(
            tracing_subscriber::fmt()
                .with_writer(std::io::sink)
                .finish(),
        )
    });
    std::sync::LazyLock::force(&SECOND);
    let log = Log::default();
    let writer = log.clone();
    let _trace = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish(),
    );
    let bus = Arc::new(Local::new());
    let ctx = open_with_input(bus.clone(), Replay::Live, &["tx"]).await;
    let mut input = ctx.input::<Seq>("state").expect("input");
    let publisher = bus
        .publisher(&source_key("tx"), &Qos::DEFAULT)
        .expect("raw");
    for attachment in [vec![0; 8], vec![0; 8], stamp()] {
        publisher
            .put(Seq { value: 2 }.encode_to_vec(), Some(attachment))
            .expect("put");
    }
    let got = timeout(PATIENCE, input.recv()).await.expect("in time");
    assert_eq!(got.expect("open").value, 2);
    let text = String::from_utf8(log.0.lock().expect("log").clone()).expect("utf-8");
    assert_eq!(
        text.matches("schema fingerprint mismatch").count(),
        1,
        "one warning per source: {text:?}"
    );
}

/// `Local`, except that publishing a payload for value 1 waits until the test lets it through.
struct Gate {
    bus: Arc<Local>,
    entered: std_mpsc::Sender<()>,
    release: Arc<Mutex<std_mpsc::Receiver<()>>>,
}

struct GatedPublisher {
    inner: Box<dyn RawPublisher>,
    entered: std_mpsc::Sender<()>,
    release: Arc<Mutex<std_mpsc::Receiver<()>>>,
}

impl RawPublisher for GatedPublisher {
    fn put(&self, payload: Vec<u8>, attachment: Option<Vec<u8>>) -> Result<()> {
        if Seq::decode(payload.as_slice()).is_ok_and(|m| m.value == 1) {
            let _ = self.entered.send(());
            let _ = self.release.lock().expect("gate").recv_timeout(PATIENCE);
        }
        self.inner.put(payload, attachment)
    }
}

impl Engine for Gate {
    fn caps(&self) -> Caps {
        self.bus.caps()
    }
    fn publisher(&self, key: &Key, qos: &Qos) -> Result<Box<dyn RawPublisher>> {
        Ok(Box::new(GatedPublisher {
            inner: self.bus.publisher(key, qos)?,
            entered: self.entered.clone(),
            release: self.release.clone(),
        }))
    }
    fn subscribe(&self, key: &Key, on_sample: Callback<Sample>) -> Result<Guard> {
        self.bus.subscribe(key, on_sample)
    }
    fn subscribe_delivery(&self, key: &Key, on_sample: Callback<Delivery>) -> Result<Guard> {
        self.bus.subscribe_delivery(key, on_sample)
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

/// Two tasks share one latched publisher and the second sends while the first is still inside
/// the engine. The retained value must be the one live subscribers saw last.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn latched_value_is_the_last_one_published() {
    let bus = Arc::new(Local::new());
    let (entered_tx, entered) = std_mpsc::channel();
    let (release, gate) = std_mpsc::channel();
    let engine = Arc::new(Gate {
        bus: bus.clone(),
        entered: entered_tx,
        release: Arc::new(Mutex::new(gate)),
    });
    let sender = cloudy(engine, "sender").await;
    let receiver = cloudy(bus, "receiver").await;
    let publisher = Arc::new(
        sender
            .publisher::<Seq>()
            .latched()
            .build()
            .expect("publisher"),
    );
    let mut live = receiver.subscribe::<Seq>().expect("live");
    let send = |value| {
        let publisher = publisher.clone();
        tokio::spawn(async move { publisher.send(Seq { value }).await.expect("send") })
    };
    let first = send(1);
    entered.recv_timeout(PATIENCE).expect("first send inside");
    let second = send(2);
    // Long enough for the second send to overtake the first one, if nothing orders them.
    std::thread::sleep(Duration::from_millis(200));
    release.send(()).expect("release");
    first.await.expect("first");
    second.await.expect("second");
    let mut seen = Vec::new();
    for _ in 0..2 {
        let message = timeout(PATIENCE, live.recv()).await.expect("live");
        seen.push(message.expect("open").value);
    }
    let mut late = receiver
        .subscriber::<Seq>()
        .latched()
        .build()
        .expect("late");
    let retained = timeout(PATIENCE, late.recv()).await.expect("retained");
    assert_eq!(
        retained.expect("open").value,
        seen[1],
        "live order {seen:?}"
    );
}

/// `Engine::alive`: "Past `timeout`, return what it has."
#[tokio::test(flavor = "multi_thread")]
async fn local_alive_honours_its_timeout_while_a_subscriber_is_full() {
    let bus = Arc::new(Local::new());
    let sender = cloudy(bus.clone(), "sender").await;
    let receiver = cloudy(bus.clone(), "receiver").await;
    let publisher = sender.publisher::<Seq>().build().expect("publisher");
    let unread = receiver.subscribe::<Seq>().expect("unread");
    for value in 0..300 {
        publisher.send(Seq { value }).await.expect("send");
    }
    let answer = timeout(
        Duration::from_secs(3),
        bus.alive(&Key::all(sender.domain()), Duration::from_millis(100)),
    )
    .await;
    drop(unread); // releases the bus thread before asserting
    assert!(answer.is_ok(), "alive(100 ms) had not returned after 3 s");
}

#[tokio::test]
async fn a_huge_query_timeout_is_not_a_panic() {
    let bus = Local::new();
    let mut replies = bus
        .query(
            &source_key("tx"),
            QueryParams {
                payload: Some(Vec::new()),
                attachment: None,
                timeout: Duration::MAX,
            },
        )
        .expect("query");
    let reply = timeout(PATIENCE, replies.next_delivery()).await;
    assert!(reply.expect("no responder closes at once").is_none());
}

/// Sources on one named input behind a `latest` ring (or the Fifo), answered by hand.
struct Latched {
    bus: Arc<Local>,
    ctx: ModuleContext,
    input: crate::Subscriber<Seq>,
}

impl Latched {
    async fn new(latest: Option<usize>) -> Self {
        let bus = Arc::new(Local::new());
        let ctx = cloudy(bus.clone(), "receiver").await;
        let mut builder = ctx.subscriber::<Seq>().latched();
        if let Some(n) = latest {
            builder = builder.latest(n);
        }
        let input = builder.build().expect("subscriber");
        Self { bus, ctx, input }
    }

    fn source(&self, name: &str) -> Source {
        let key = Key::output(self.ctx.domain(), name, "state", Seq::TYPE_NAME);
        Source::at(&self.bus, key)
    }

    /// Let the subscriber see what happened so far without taking a sample that is queued.
    async fn idle(&mut self) {
        assert!(self.next().await.is_none(), "nothing expected yet");
    }

    async fn next(&mut self) -> Option<u32> {
        timeout(Duration::from_millis(100), self.input.recv())
            .await
            .ok()
            .map(|message| message.expect("open").value)
    }

    /// `recv`, polled once and cancelled.
    async fn poll_once(&mut self) -> Option<u32> {
        timeout(Duration::ZERO, self.input.recv())
            .await
            .ok()
            .map(|message| message.expect("open").value)
    }

    async fn rest(&mut self) -> Vec<u32> {
        let mut got = Vec::new();
        while let Some(value) = self.next().await {
            got.push(value);
        }
        got
    }
}

/// Time for the bus thread to deliver what was just sent.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(30)).await;
}

/// "a" sends its state once, while a sample of "b" is ahead of it in the buffer; the retained
/// replies of both arrive; then "b" pushes "a"'s sample out of the ring.
async fn evicted_by_another_source(latest: usize) -> (Latched, Source, Source) {
    let mut sub = Latched::new(Some(latest)).await;
    let (a, b) = (sub.source("a"), sub.source("b"));
    sub.idle().await;
    a.put(10);
    a.reply(10);
    b.reply(20);
    settle().await;
    // With room for one, the reply of "b" comes first and "a" is still in the ring.
    assert_eq!(sub.next().await, Some(20));
    (sub, a, b)
}

#[tokio::test]
async fn a_value_whose_live_sample_is_evicted_still_arrives() {
    for latest in [1, 2] {
        let (mut sub, _a, b) = evicted_by_another_source(latest).await;
        for value in 0..u32::try_from(latest).expect("small") {
            b.put(21 + value);
        }
        settle().await;
        let got = sub.rest().await;
        assert!(got.contains(&10), "latest({latest}): {got:?}");
        assert_eq!(got.iter().filter(|v| **v == 10).count(), 1, "{got:?}");
    }
}

#[tokio::test]
async fn cancelled_receives_do_not_lose_a_held_value() {
    let (mut sub, _a, b) = evicted_by_another_source(1).await;
    b.put(21);
    settle().await;
    let mut got = Vec::new();
    for _ in 0..50 {
        got.extend(sub.poll_once().await);
        tokio::task::yield_now().await;
    }
    got.sort_unstable();
    assert_eq!(got, [10, 21]);
}

#[tokio::test]
async fn a_rejected_sample_does_not_hide_the_retained_value() {
    let bus = Arc::new(Local::new());
    let ctx = open_with_input(bus.clone(), Replay::Last, &["tx"]).await;
    let source = Source::new(&bus, "tx");
    let mut input = ctx.input::<Seq>("state").expect("input");
    assert!(
        timeout(Duration::from_millis(50), input.recv())
            .await
            .is_err()
    );
    // An old publisher of another schema, still queued when the reply arrives.
    source
        .publisher
        .put(Seq { value: 1 }.encode_to_vec(), Some(vec![0; 8]))
        .expect("wrong schema");
    source.reply(2);
    settle().await;
    let got = timeout(PATIENCE, input.recv()).await.expect("retained");
    assert_eq!(got.expect("open").value, 2);
}

/// Several replies wait for one source: the last one is kept, and only it.
#[tokio::test]
async fn one_value_is_held_per_source() {
    let mut sub = Latched::new(Some(1)).await;
    let (a, b) = (sub.source("a"), sub.source("b"));
    let held = a.held.clone();
    let _second = sub
        .bus
        .respond(
            &a.key,
            Box::new(move |query| held.lock().expect("held").push(query)),
        )
        .expect("second responder");
    sub.idle().await;
    a.put(10);
    a.reply(11);
    a.reply(12);
    b.reply(20);
    settle().await;
    assert_eq!(sub.next().await, Some(20));
    b.put(21);
    settle().await;
    let mut got = sub.rest().await;
    got.sort_unstable();
    assert_eq!(got, [12, 21]);
}

#[tokio::test]
async fn several_publishers_each_keep_their_held_value() {
    let mut sub = Latched::new(Some(2)).await;
    let [a, b, c] = ["a", "b", "c"].map(|name| sub.source(name));
    sub.idle().await;
    a.put(10);
    b.put(20);
    a.reply(10);
    b.reply(20);
    c.reply(30);
    settle().await;
    assert_eq!(sub.next().await, Some(30));
    c.put(31);
    c.put(32);
    settle().await;
    let mut got = sub.rest().await;
    got.sort_unstable();
    assert_eq!(got, [10, 20, 31, 32]);
}

/// The old publisher's value is still unread when the restarted one answers with its own.
/// A sample of another source ahead of it keeps it unread until the reply is there.
async fn restart(latest: Option<usize>, script: impl FnOnce(&Source)) -> Vec<u32> {
    let mut sub = Latched::new(latest).await;
    let other = sub.source("other");
    let old = sub.source("a");
    sub.idle().await;
    if latest.is_none() {
        other.put(100);
    }
    old.put(1);
    drop(old);
    let new = sub.source("a");
    settle().await;
    let mut got = Vec::new();
    // Sees the leave and the join, and takes the sample ahead (with `latest(1)`: the old one).
    got.extend(sub.poll_once().await);
    settle().await;
    // Queries are answered in the order they were made: the one to "other" comes first.
    other.reply(100);
    script(&new);
    settle().await;
    got.extend(sub.rest().await);
    got.retain(|value| *value != 100);
    got
}

#[tokio::test]
async fn a_restarted_publishers_value_arrives_after_the_old_one() {
    for latest in [None, Some(1), Some(8)] {
        let got = restart(latest, |new| new.reply(2)).await;
        assert_eq!(got, [1, 2], "latest={latest:?}");
    }
}

#[tokio::test]
async fn live_values_after_a_restart_are_not_followed_by_an_older_one() {
    let got = restart(None, |new| {
        new.reply(2);
        new.put(3);
    })
    .await;
    assert_eq!(got, [1, 3]);
}

/// A reply to a query made before the publisher left must not follow what was read since.
#[tokio::test]
async fn a_reply_from_before_the_restart_is_dropped() {
    let mut sub = Latched::new(None).await;
    let old = sub.source("a");
    sub.idle().await;
    let stale_query = old.held.lock().expect("held").pop().expect("query");
    let key = old.key.clone();
    old.put(5);
    drop(old);
    let new = sub.source("a");
    settle().await;
    assert_eq!(sub.next().await, Some(5));
    // The stream it belongs to may be gone already, so the reply may be refused.
    let _ = stale_query.reply(&key, Seq { value: 4 }.encode_to_vec(), Some(stamp()));
    settle().await;
    new.reply(6);
    assert_eq!(sub.rest().await, [6]);
}

const MODES: [Option<usize>; 3] = [Some(1), Some(2), None];

/// The value 10 of "a" is in the buffer, unread, and its retained value 10 is read and held.
/// Further sources ("decoys") let a test read replies without touching the buffer: queries are
/// answered in the order they were made, and a reply is handed out before what is queued.
struct Behind {
    sub: Latched,
    a: Option<Source>,
    b: Source,
    decoy: Source,
    read_decoys: Vec<Source>,
    latest: Option<usize>,
}

impl Behind {
    async fn new(latest: Option<usize>) -> Self {
        let mut sub = Latched::new(latest).await;
        let (a, b) = (sub.source("a"), sub.source("b"));
        let decoy = sub.source("decoy0");
        sub.idle().await;
        a.put(10);
        a.reply(10);
        b.reply(20);
        settle().await;
        assert_eq!(sub.next().await, Some(20));
        Self {
            sub,
            a: Some(a),
            b,
            decoy,
            read_decoys: Vec::new(),
            latest,
        }
    }

    fn leave(&mut self) {
        self.a = None;
    }

    fn join(&mut self) {
        self.a = Some(self.sub.source("a"));
    }

    fn a(&self) -> &Source {
        self.a.as_ref().expect("\"a\" is there")
    }

    /// Let the subscriber see every join, leave and reply so far. The next decoy joins first, so
    /// that its query comes after those of the sources that joined before this call.
    async fn see(&mut self) {
        let index = self.read_decoys.len() + 1;
        let next = self.sub.source(&format!("decoy{index}"));
        let decoy = std::mem::replace(&mut self.decoy, next);
        settle().await;
        let value = 30 + u32::try_from(index).expect("small");
        decoy.reply(value);
        // Kept, so that it does not leave.
        self.read_decoys.push(decoy);
        settle().await;
        assert_eq!(self.sub.next().await, Some(value));
        // The queries made meanwhile have reached their responders.
        settle().await;
    }

    /// Push the samples of "a" out of a ring (nothing goes from the Fifo) and read the rest.
    /// Only the values of "a" are returned.
    async fn evict_and_read(&mut self) -> Vec<u32> {
        for value in 0..self.latest.unwrap_or(1) {
            self.b.put(100 + u32::try_from(value).expect("small"));
        }
        settle().await;
        self.read().await
    }

    async fn read(&mut self) -> Vec<u32> {
        let mut got = self.sub.rest().await;
        got.retain(|value| *value < 20);
        got
    }
}

#[tokio::test]
async fn a_value_sent_once_arrives_although_its_publisher_left() {
    for latest in MODES {
        let mut t = Behind::new(latest).await;
        t.leave();
        t.see().await;
        let got = t.evict_and_read().await;
        eprintln!("SEQ sent-once-and-left latest={latest:?} {got:?}");
        assert_eq!(got, [10], "latest={latest:?}");
    }
}

#[tokio::test]
async fn a_reply_not_read_yet_survives_its_publisher_leaving() {
    for latest in MODES {
        let mut sub = Latched::new(latest).await;
        let a = sub.source("a");
        sub.idle().await;
        a.reply(10);
        drop(a);
        settle().await;
        let got = sub.rest().await;
        eprintln!("SEQ reply-unread-and-left latest={latest:?} {got:?}");
        assert_eq!(got, [10], "latest={latest:?}");
    }
}

#[tokio::test]
async fn a_new_reply_replaces_the_held_value_of_the_old_publisher() {
    for latest in MODES {
        let mut t = Behind::new(latest).await;
        t.leave();
        t.join();
        t.see().await;
        t.a().reply(11);
        t.see().await;
        let got = t.evict_and_read().await;
        eprintln!("SEQ rejoin-reply-then-eviction latest={latest:?} {got:?}");
        // The Fifo keeps the old live value, which comes first.
        let expected: &[u32] = if latest.is_some() { &[11] } else { &[10, 11] };
        assert_eq!(got, expected, "latest={latest:?}");
    }
}

#[tokio::test]
async fn an_old_held_value_comes_before_a_reply_that_is_late() {
    for latest in MODES {
        let mut t = Behind::new(latest).await;
        t.leave();
        t.join();
        t.see().await;
        let mut got = t.evict_and_read().await;
        t.a().reply(11);
        settle().await;
        got.extend(t.read().await);
        eprintln!("SEQ rejoin-eviction-then-reply latest={latest:?} {got:?}");
        assert_eq!(got, [10, 11], "latest={latest:?}");
    }
}

#[tokio::test]
async fn an_old_held_value_never_follows_a_live_value_of_the_new_publisher() {
    for latest in MODES {
        for evict in [false, true] {
            let mut t = Behind::new(latest).await;
            t.leave();
            t.join();
            t.a().put(12);
            settle().await;
            let got = if evict && latest == Some(2) {
                // Only the old sample goes, the new one stays.
                t.b.put(100);
                settle().await;
                t.read().await
            } else {
                t.read().await
            };
            eprintln!("SEQ rejoin-live12 latest={latest:?} evict={evict} {got:?}");
            let expected: &[u32] = if latest == Some(1) || (evict && latest == Some(2)) {
                &[12]
            } else {
                &[10, 12]
            };
            assert_eq!(got, expected, "latest={latest:?} evict={evict}");
        }
    }
}

#[tokio::test]
async fn after_two_restarts_only_the_last_publishers_value_follows() {
    for latest in MODES {
        let mut t = Behind::new(latest).await;
        for value in [11, 12] {
            t.leave();
            t.join();
            t.see().await;
            t.a().reply(value);
            t.see().await;
        }
        let got = t.evict_and_read().await;
        eprintln!("SEQ two-rejoins latest={latest:?} {got:?}");
        let expected: &[u32] = if latest.is_some() { &[12] } else { &[10, 12] };
        assert_eq!(got, expected, "latest={latest:?}");
    }
}

/// The second publisher's value was asked for after the first one's sample arrived, so that
/// sample does not supersede it, not even once the second publisher has left too.
#[tokio::test]
async fn a_held_value_outlives_its_own_publisher() {
    for latest in MODES {
        let mut t = Behind::new(latest).await;
        t.leave();
        t.join();
        t.see().await;
        t.a().reply(11);
        t.see().await;
        t.leave();
        t.see().await;
        let got = t.read().await;
        eprintln!("SEQ second-publisher-left latest={latest:?} {got:?}");
        assert_eq!(got, [10, 11], "latest={latest:?}");
    }
}

/// The reply of a publisher that has left is still unread, and so is its live value.
#[tokio::test]
async fn an_unread_reply_of_a_departed_publisher_does_not_repeat_its_live_value() {
    for latest in MODES {
        let mut sub = Latched::new(latest).await;
        let a = sub.source("a");
        sub.idle().await;
        a.put(10);
        a.reply(10);
        drop(a);
        settle().await;
        let got = sub.rest().await;
        eprintln!("SEQ live10-reply10-unread-and-left latest={latest:?} {got:?}");
        assert_eq!(got, [10], "latest={latest:?}");
    }
}

#[tokio::test]
async fn an_unread_reply_does_not_follow_a_newer_value_of_a_departed_publisher() {
    for latest in MODES {
        let mut sub = Latched::new(latest).await;
        let a = sub.source("a");
        sub.idle().await;
        a.put(5);
        assert_eq!(sub.next().await, Some(5));
        a.reply(4);
        drop(a);
        settle().await;
        let got = sub.rest().await;
        eprintln!("SEQ read5-reply4-unread-and-left latest={latest:?} [5, then] {got:?}");
        assert_eq!(got, [] as [u32; 0], "latest={latest:?}");
    }
}

/// A reply of another schema, which nothing is handed out for, must not take the place of a
/// held value.
#[tokio::test]
async fn a_rejected_reply_does_not_replace_the_held_value() {
    let mut sub = Latched::new(Some(1)).await;
    let (a, b) = (sub.source("a"), sub.source("b"));
    let held = a.held.clone();
    let _second = sub
        .bus
        .respond(
            &a.key,
            Box::new(move |query| held.lock().expect("held").push(query)),
        )
        .expect("second responder");
    sub.idle().await;
    a.put(10);
    a.reply(11);
    let other_schema = a.held.lock().expect("held").pop().expect("query");
    other_schema
        .reply(&a.key, Seq { value: 12 }.encode_to_vec(), Some(vec![0; 8]))
        .expect("reply");
    b.reply(20);
    settle().await;
    assert_eq!(sub.next().await, Some(20));
    b.put(21);
    settle().await;
    let mut got = sub.rest().await;
    got.sort_unstable();
    eprintln!("SEQ good-then-rejected-reply [20, then] {got:?}");
    assert_eq!(got, [11, 21]);
}

/// (f) A reply that arrives after a live value of its source was handed out is dropped. No ring,
/// no timing: without the rule the reply is delivered every time.
#[tokio::test]
async fn a_late_reply_after_a_live_delivery_is_dropped() {
    for latest in MODES {
        let mut sub = Latched::new(latest).await;
        let a = sub.source("a");
        sub.idle().await;
        a.put(2);
        assert_eq!(sub.next().await, Some(2));
        a.reply(1);
        assert_eq!(sub.rest().await, [] as [u32; 0], "latest={latest:?}");
    }
}

/// What "a" alone delivers.
fn of_a(values: Vec<u32>) -> Vec<u32> {
    values.into_iter().filter(|value| *value < 20).collect()
}

/// "a" sends `live`, its retained value is `retained`, and "b" is silent for now.
async fn queued_behind(latest: usize, live: &[u32], retained: u32) -> (Latched, Source, Source) {
    let mut sub = Latched::new(Some(latest)).await;
    let (a, b) = (sub.source("a"), sub.source("b"));
    sub.idle().await;
    for value in live {
        a.put(*value);
    }
    a.reply(retained);
    settle().await;
    (sub, a, b)
}

/// (b) The retained value repeats a sample that waits behind the one handed out. If that sample
/// is then evicted, the retained value stands in for it.
#[tokio::test]
async fn a_held_value_survives_while_a_sample_behind_repeats_it() {
    let (mut sub, _a, b) = queued_behind(2, &[1, 2], 2).await;
    assert_eq!(sub.next().await, Some(1));
    b.put(100);
    b.put(101);
    settle().await;
    assert_eq!(of_a(sub.rest().await), [2]);
}

#[tokio::test]
async fn a_held_value_goes_when_the_sample_that_repeats_it_is_handed_out() {
    let (mut sub, _a, _b) = queued_behind(3, &[1, 2, 3], 2).await;
    assert_eq!(sub.rest().await, [1, 2, 3]);
}

/// The repeating sample is evicted and a newer one is read: the retained value is old by then.
#[tokio::test]
async fn a_newer_sample_behind_still_discards_the_held_value() {
    let (mut sub, _a, b) = queued_behind(3, &[1, 2, 3], 2).await;
    assert_eq!(sub.next().await, Some(1));
    b.put(100);
    b.put(101); // the ring holds 3 values: 2 goes, 3 stays
    settle().await;
    assert_eq!(of_a(sub.rest().await), [3]);
}

/// A state that goes back and forth: the retained 1 stands in for the newest sample, which is 1.
#[tokio::test]
async fn a_held_value_equal_to_the_newest_sample_ends_on_it() {
    let (mut sub, _a, b) = queued_behind(3, &[1, 2, 1], 1).await;
    assert_eq!(sub.next().await, Some(1));
    assert_eq!(sub.next().await, Some(2));
    for value in 100..103 {
        b.put(value);
    }
    settle().await;
    assert_eq!(of_a(sub.rest().await), [1]);
}

/// The same with shared values on the in-process bus, which are compared without encoding.
#[tokio::test]
async fn a_shared_value_that_waits_behind_is_recognised() {
    let bus = Arc::new(Local::new());
    let sender = cloudy(bus.clone(), "a").await;
    let other = cloudy(bus.clone(), "b").await;
    let receiver = cloudy(bus, "receiver").await;
    let publisher = sender
        .publisher::<Seq>()
        .latched()
        .build()
        .expect("publisher");
    let filler = other.publisher::<Seq>().build().expect("filler");
    let mut input = receiver
        .subscriber::<Seq>()
        .latched()
        .latest(3)
        .build()
        .expect("subscriber");
    // A sample of "b" is read first: the reply of "a" then arrives while its samples wait.
    filler.send(Seq { value: 100 }).await.expect("send");
    for value in [1, 2] {
        publisher
            .send_shared(Arc::new(Seq { value }))
            .await
            .expect("send");
    }
    settle().await;
    let mut got = Vec::new();
    for _ in 0..2 {
        got.extend(timeout(PATIENCE, input.recv()).await.expect("first"));
        settle().await;
    }
    for value in [101, 102, 103] {
        filler.send(Seq { value }).await.expect("send");
    }
    settle().await;
    while let Ok(Some(message)) = timeout(Duration::from_millis(100), input.recv()).await {
        got.push(message);
    }
    let got = of_a(got.into_iter().map(|message| message.value).collect());
    assert_eq!(got, [1, 2]);
}

/// (c) The publisher left with its reply unread. The reply repeats a value that still waits, so
/// it is not older than what was read, and it stands in when that value is evicted.
#[tokio::test]
async fn a_departed_publishers_reply_stands_in_for_the_value_it_repeats() {
    let mut sub = Latched::new(Some(2)).await;
    let (a, b) = (sub.source("a"), sub.source("b"));
    sub.idle().await;
    a.put(1);
    assert_eq!(sub.next().await, Some(1));
    b.put(100);
    a.put(2);
    a.reply(2);
    drop(a);
    settle().await;
    assert_eq!(sub.next().await, Some(100));
    b.put(101);
    b.put(102);
    settle().await;
    assert_eq!(of_a(sub.rest().await), [2]);
}

#[tokio::test]
async fn a_departed_publishers_reply_is_not_repeated_after_the_value() {
    for latest in MODES {
        let mut sub = Latched::new(latest).await;
        let a = sub.source("a");
        sub.idle().await;
        a.put(1);
        assert_eq!(sub.next().await, Some(1));
        a.put(2);
        a.reply(2);
        drop(a);
        settle().await;
        assert_eq!(sub.rest().await, [2], "latest={latest:?}");
    }
}

/// A frame that carries the right fingerprint and is not a `Seq`.
fn garbage() -> Vec<u8> {
    vec![0xff, 0xff, 0xff]
}

/// (d) Two publishers answer for one key and the second reply cannot be decoded.
#[tokio::test]
async fn an_undecodable_reply_does_not_replace_the_held_value() {
    let mut sub = Latched::new(Some(1)).await;
    let (a, b) = (sub.source("a"), sub.source("b"));
    let held = a.held.clone();
    let _second = sub
        .bus
        .respond(
            &a.key,
            Box::new(move |query| held.lock().expect("held").push(query)),
        )
        .expect("second responder");
    sub.idle().await;
    a.put(10);
    // Answered last first: the good reply of one publisher, then the bad one of the other.
    a.reply(11);
    let broken = a.held.lock().expect("held").pop().expect("query");
    broken
        .reply(&a.key, garbage(), Some(stamp()))
        .expect("reply");
    b.reply(20);
    settle().await;
    assert_eq!(sub.next().await, Some(20));
    b.put(21);
    settle().await;
    let mut got = sub.rest().await;
    got.sort_unstable();
    assert_eq!(got, [11, 21]);
}

/// (e) A live sample that cannot be decoded is not a value: it must not take the retained one
/// with it, whether the reply is read before it or after it.
#[tokio::test]
async fn an_undecodable_live_sample_keeps_the_retained_value() {
    for latest in MODES {
        for reply_first in [true, false] {
            let mut sub = Latched::new(latest).await;
            let a = sub.source("a");
            sub.idle().await;
            a.publisher.put(garbage(), Some(stamp())).expect("put");
            if reply_first {
                a.reply(1);
                settle().await;
            } else {
                settle().await;
                sub.idle().await;
                a.reply(1);
            }
            assert_eq!(
                sub.rest().await,
                [1],
                "latest={latest:?} reply_first={reply_first}"
            );
        }
    }
}

/// (c) A reply that repeats nothing that waits may be older than what was read: it must not stand
/// in for anything.
#[tokio::test]
async fn a_departed_publishers_other_reply_does_not_stand_in() {
    let mut sub = Latched::new(Some(2)).await;
    let (a, b) = (sub.source("a"), sub.source("b"));
    sub.idle().await;
    a.put(5);
    assert_eq!(sub.next().await, Some(5));
    b.put(100);
    a.put(6);
    a.reply(4);
    drop(a);
    settle().await;
    assert_eq!(sub.next().await, Some(100));
    b.put(101);
    b.put(102);
    settle().await;
    assert_eq!(of_a(sub.rest().await), [] as [u32; 0]);
}
