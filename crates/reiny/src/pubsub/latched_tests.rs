//! Latched delivery from inside: the buffer's bookkeeping under concurrency, and a random walk
//! over publishers, replies and reads against the promises that hold in every order.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use prost::Message;

use super::*;
use crate::ModuleContext;
use crate::engine::{Guard, Local};
use crate::sdk_conformance::cloudy;

#[derive(Clone, PartialEq, prost::Message)]
struct Seq {
    #[prost(uint32, tag = "1")]
    value: u32,
}

impl MessageType for Seq {
    const TYPE_NAME: &'static str = "model.Seq";
    const SCHEMA_FINGERPRINT: u64 = 0x5151;
    const DESCRIPTOR: Option<crate::Descriptor> = None;
}

const PATIENCE: Duration = Duration::from_secs(20);

fn stamp() -> Vec<u8> {
    Seq::SCHEMA_FINGERPRINT.to_le_bytes().to_vec()
}

fn wrong_stamp() -> Vec<u8> {
    0x9999_u64.to_le_bytes().to_vec()
}

fn garbage() -> Vec<u8> {
    vec![0xff, 0xff, 0xff]
}

/// xorshift: the same walk for a seed, on every machine.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        let mut rng = Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 {
            rng.below(2);
        }
        rng
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

struct Pending {
    query: Box<dyn RawQuery>,
    /// The retained value when the query was made, and whose it was.
    snapshot: Option<u32>,
    instance: u32,
}

#[derive(Default)]
struct Retained {
    value: Option<u32>,
    instance: u32,
    queries: Vec<Pending>,
}

/// One publisher's namespace, driven by hand. Its values only ever grow.
struct Source {
    key: Key,
    publisher: Box<dyn RawPublisher>,
    token: Option<Guard>,
    retained: Arc<Mutex<Retained>>,
    last: u32,
    _responder: Guard,
}

#[derive(Clone, Copy)]
enum Answer {
    Current,
    AsAsked,
    OtherSchema,
    Undecodable,
    Never,
}

impl Source {
    fn new(bus: &Local, domain: &str, name: &str) -> Self {
        let key = Key::output(domain, name, "state", Seq::TYPE_NAME);
        let retained: Arc<Mutex<Retained>> = Arc::default();
        let sink = retained.clone();
        let responder = bus
            .respond(
                &key,
                Box::new(move |query| {
                    let mut state = lock(&sink);
                    let (snapshot, instance) = (state.value, state.instance);
                    state.queries.push(Pending {
                        query,
                        snapshot,
                        instance,
                    });
                }),
            )
            .expect("responder");
        Self {
            publisher: bus.publisher(&key, &Qos::DEFAULT).expect("publisher"),
            key,
            token: None,
            retained,
            last: 0,
            _responder: responder,
        }
    }

    fn put(&self, payload: Vec<u8>, attachment: Vec<u8>) {
        self.publisher.put(payload, Some(attachment)).expect("put");
    }

    fn fresh(&mut self) -> u32 {
        self.last += 1;
        lock(&self.retained).value = Some(self.last);
        self.last
    }

    fn send(&mut self) {
        let value = self.fresh();
        self.put(Seq { value }.encode_to_vec(), stamp());
    }

    /// Publish the retained value again, as a periodic state does.
    fn resend(&self) {
        let value = lock(&self.retained).value;
        if let Some(value) = value {
            self.put(Seq { value }.encode_to_vec(), stamp());
        }
    }

    fn join(&mut self, bus: &Local, retain: bool) {
        if self.token.is_none() {
            if retain {
                self.fresh();
            }
            self.token = Some(bus.declare_alive(&self.key).expect("presence"));
        }
    }

    fn leave(&mut self) {
        if self.token.take().is_some() {
            let mut state = lock(&self.retained);
            state.value = None;
            state.instance += 1;
        }
    }

    /// Answer one of the waiting queries. `false` if none waits.
    fn answer(&self, pick: u64, how: Answer) -> bool {
        let mut state = lock(&self.retained);
        if state.queries.is_empty() {
            return false;
        }
        let i = usize::try_from(pick).expect("small") % state.queries.len();
        let pending = state.queries.remove(i);
        let current = pending.instance == state.instance && self.token.is_some();
        let value = match how {
            Answer::Current if current => state.value,
            _ => pending.snapshot,
        };
        drop(state);
        let Some(value) = value else { return true };
        let (payload, attachment) = match how {
            Answer::Never => return true,
            Answer::OtherSchema => (Seq { value }.encode_to_vec(), wrong_stamp()),
            Answer::Undecodable => (garbage(), stamp()),
            Answer::Current | Answer::AsAsked => (Seq { value }.encode_to_vec(), stamp()),
        };
        // A subscriber that gave the query up refuses the reply.
        let _ = pending.query.reply(&self.key, payload, Some(attachment));
        true
    }
}

fn publisher_step(rng: &mut Rng, bus: &Local, sources: &mut [Source; 2]) {
    let source = &mut sources[usize::try_from(rng.below(2)).expect("small")];
    let present = source.token.is_some();
    match rng.below(22) {
        0..=5 if present => source.send(),
        6 if present => source.resend(),
        7..=10 => {
            source.answer(rng.below(3), Answer::Current);
        }
        11 => {
            source.answer(rng.below(3), Answer::AsAsked);
        }
        12 => {
            source.answer(rng.below(3), Answer::OtherSchema);
        }
        13 => {
            source.answer(rng.below(3), Answer::Undecodable);
        }
        14 => {
            source.answer(rng.below(3), Answer::Never);
        }
        15 => source.leave(),
        16 | 17 => source.join(bus, rng.below(2) == 0),
        18 if present => source.put(Seq { value: 0 }.encode_to_vec(), wrong_stamp()),
        19 if present => source.put(garbage(), stamp()),
        _ => {}
    }
}

#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Wait until the bus thread has done everything asked of it so far.
async fn barrier(bus: &Local) {
    bus.alive(&Key::launch("model", None), PATIENCE)
        .await
        .expect("bus");
}

type Receive<'a> = Pin<Box<dyn Future<Output = Option<Envelope<Seq>>> + 'a>>;

fn receive(sub: &mut Subscriber<Seq>) -> Receive<'_> {
    // Without the cooperative budget, `Pending` always means that there is nothing to do.
    Box::pin(tokio::task::unconstrained(sub.recv_envelope()))
}

fn poll(future: &mut Receive<'_>, woken: &Arc<Woken>) -> Option<Envelope<Seq>> {
    let waker = Waker::from(woken.clone());
    match future.as_mut().poll(&mut Context::from_waker(&waker)) {
        Poll::Ready(envelope) => Some(envelope.expect("open")),
        Poll::Pending => None,
    }
}

fn read_once(sub: &mut Subscriber<Seq>) -> Option<Envelope<Seq>> {
    poll(&mut receive(sub), &Arc::default())
}

struct Walk {
    bus: Arc<Local>,
    sub: Subscriber<Seq>,
    sources: [Source; 2],
    /// What was received from "a" and from "b".
    got: [Vec<u32>; 2],
    _context: ModuleContext,
}

impl Walk {
    async fn start(rng: &mut Rng, latest: Option<usize>) -> Self {
        let bus = Arc::new(Local::new());
        let context = cloudy(bus.clone(), "receiver").await;
        let mut sources = ["a", "b"].map(|name| Source::new(&bus, context.domain(), name));
        for source in &mut sources {
            if rng.below(4) != 0 {
                source.join(&bus, rng.below(3) != 0);
            }
        }
        let mut builder = context.subscriber::<Seq>().latched();
        if let Some(n) = latest {
            builder = builder.latest(n);
        }
        let sub = builder.build().expect("subscriber");
        barrier(&bus).await;
        Self {
            bus,
            sub,
            sources,
            got: [Vec::new(), Vec::new()],
            _context: context,
        }
    }

    fn record(&mut self, envelope: &Envelope<Seq>) {
        self.got[usize::from(envelope.source == "b")].push(envelope.value.value);
    }

    fn read(&mut self) -> bool {
        let Some(envelope) = read_once(&mut self.sub) else {
            return false;
        };
        self.record(&envelope);
        true
    }

    /// A receive left pending while the publishers go on must be woken for whatever it can give.
    async fn wait_while_publishing(&mut self, rng: &mut Rng, seed: u64) {
        let woken: Arc<Woken> = Arc::default();
        let mut future = receive(&mut self.sub);
        let mut done = poll(&mut future, &woken);
        for _ in 0..=rng.below(4) {
            publisher_step(rng, &self.bus, &mut self.sources);
            barrier(&self.bus).await;
            while done.is_none() && woken.0.swap(false, Ordering::SeqCst) {
                done = poll(&mut future, &woken);
                barrier(&self.bus).await;
            }
        }
        drop(future);
        match done {
            Some(envelope) => self.record(&envelope),
            None => assert!(!self.read(), "seed {seed}: a pending receive was not woken"),
        }
    }

    async fn settle(&mut self) {
        loop {
            barrier(&self.bus).await;
            for source in &self.sources {
                while source.answer(0, Answer::Current) {}
            }
            barrier(&self.bus).await;
            let mut any = false;
            while self.read() {
                any = true;
                barrier(&self.bus).await;
            }
            barrier(&self.bus).await;
            if !any
                && self
                    .sources
                    .iter()
                    .all(|s| lock(&s.retained).queries.is_empty())
            {
                return;
            }
        }
    }
}

async fn walk(seed: u64, latest: Option<usize>) {
    let mut rng = Rng::new(seed);
    let mut walk = Walk::start(&mut rng, latest).await;
    // Usually the subscriber sees the publishers before anything else happens.
    if rng.below(5) != 0 {
        walk.read();
        barrier(&walk.bus).await;
    }
    for _ in 0..4 + rng.below(20) {
        match rng.below(10) {
            0..=2 => {
                walk.read();
            }
            3 => walk.wait_while_publishing(&mut rng, seed).await,
            _ => publisher_step(&mut rng, &walk.bus, &mut walk.sources),
        }
        barrier(&walk.bus).await;
    }
    walk.settle().await;
    assert!(
        walk.sub.core.held.is_empty(),
        "seed {seed} latest {latest:?}: a value is held for ever"
    );
    for got in &walk.got {
        assert!(
            got.windows(2).all(|pair| pair[0] <= pair[1]),
            "seed {seed} latest {latest:?}: an older value followed a newer one in {got:?}"
        );
    }
}

/// The walk checks what holds in every order: a pending receive is woken, no older value of a source
/// follows a newer one, and nothing is held for ever.
///
/// It does **not** check that the newest value arrives. Two known cases lose it. They are accepted
/// limits of `replay: last` (docs/modules.md), not defects: covering them was tried and taken out by
/// decision (pull request 71), for the public API and the reply delay it cost. Change this only
/// with a new decision.
///
/// - C: with `latest(2)`, live 1 and 2 wait and the retained 2 arrives. Reading 1 discards the
///   retained 2; if the waiting 2 is then evicted, the subscriber ends on 1.
/// - D: a value is read, a newer one waits, and the publisher leaves with its reply unread. The
///   reply is dropped, so if the waiting value is evicted it is lost.
#[tokio::test]
async fn random_walks_keep_the_latched_promises() {
    for latest in [None, Some(1), Some(2), Some(3)] {
        for seed in 1..=300 {
            walk(seed, latest).await;
        }
    }
}

/// The sample and its arrival record leave the ring together: an eviction in between would take
/// the record of another sample.
#[tokio::test(flavor = "multi_thread")]
async fn a_sample_stays_in_the_ring_until_its_record_can_be_taken() {
    let bus = Arc::new(Local::new());
    let context = cloudy(bus.clone(), "receiver").await;
    let source = Source::new(&bus, context.domain(), "a");
    let mut sub = context
        .subscriber::<Seq>()
        .latched()
        .latest(3)
        .build()
        .expect("subscriber");
    source.put(Seq { value: 1 }.encode_to_vec(), stamp());
    barrier(&bus).await;
    let queued = sub.core.queued.clone().expect("latched");
    let Chan::Ring(ring) = &sub.core.chan else {
        unreachable!("latest is a ring")
    };
    let ring = Arc::clone(ring);
    let runtime = tokio::runtime::Handle::current();
    // Holding the records stands for the engine's callback being in the middle of a push.
    let records = lock(&queued);
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let _entered = runtime.enter();
            read_once(&mut sub).map(|envelope| envelope.value.value)
        });
        std::thread::sleep(Duration::from_millis(200));
        let waiting = lock(&ring.queue).len();
        drop(records);
        assert_eq!(reader.join().expect("reader"), Some(1));
        assert_eq!(waiting, 1, "popped before its record could be taken");
    });
}
