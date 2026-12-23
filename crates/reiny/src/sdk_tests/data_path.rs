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
