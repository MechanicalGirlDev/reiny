//! Typed and encoded stream transport, shared across engines.
//!
//! Concrete routes include the namespace, declared output name and payload FQN.
//! Inputs retain every exact configured source endpoint. Getting on and off the bus
//! goes through an [`Engine`](crate::engine::Engine) — what lives here is encode / decode, the
//! fingerprint check, latched's "presence first, then get", latest-wins and the receive buffers (Fifo /
//! Ring), and the same implementation runs on every engine.
//!
//! The `Raw*` types are the same machinery addressed **by name** — for a tool that learns the types
//! from the bus (a viewer, a recorder) rather than naming them in code. They stop short of decoding.

use std::collections::{HashMap, HashSet, VecDeque};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use prost::Message;
use tokio::sync::Notify;

use crate::bus_metadata::{RawPresence, attachment_fingerprint, declare_schema, fingerprint};
use crate::deferred_log;
use crate::engine::{
    self, Callback, Delivery, DeliveryResult, Engine, Guard, Key, Payload, QueryParams,
    RawPublisher, RawQuery, RawReplies, SUB_CHUNK,
};
use crate::shutdown::Shutdown;
use crate::{Durability, History, MessageType, Qos, Result};

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
#[path = "buffer_tests.rs"]
mod buffer_tests;
#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
#[path = "latched_tests.rs"]
mod latched_tests;
mod shared;

/// The depth of the default receive buffer (Fifo). The same as zenoh's `API_DATA_RECEPTION_CHANNEL_SIZE`.
const FIFO_CAPACITY: usize = 256;
/// An overflowing fifo warns at most once per this long.
const OVERFLOW_WARNING_EVERY: Duration = Duration::from_secs(5);
/// How long a latched query waits before giving up. The same as zenoh's `get` default.
const LATCHED_TIMEOUT: Duration = Duration::from_secs(10);

/// A received message together with the provenance reiny knows about.
///
/// `source` / `timestamp` were information [`Subscriber::recv`] threw away in 0.2, so getting them out
/// costs nothing extra at run time.
pub struct Envelope<T> {
    /// The decoded message itself.
    pub value: T,
    /// The sending launch's id (the key's `<id>` segment).
    pub source: String,
    /// The sending output's declared port name.
    pub source_port: String,
    /// The send time (unix ns). Present only when the engine has one (zenoh, with timestamping on).
    pub timestamp: Option<u64>,
}

/// A sample of a type named at run time ([`RawSubscriber::recv`]): the bytes, undecoded, with the
/// provenance an [`Envelope`] carries plus the sender's fingerprint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawEnvelope {
    /// The encoded message, exactly as it was published.
    pub payload: Vec<u8>,
    /// The sending launch's id (the key's `<id>` segment).
    pub source: String,
    /// The sending output's declared port name.
    pub source_port: String,
    /// The sender's [`MessageType::SCHEMA_FINGERPRINT`]. `None` when it sent none, or the engine carries no attachments.
    pub schema: Option<u64>,
    /// The send time (unix ns). Present only when the engine has one (zenoh, with timestamping on).
    pub timestamp: Option<u64>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// ---------------------------------------------------------------------------
// publisher
// ---------------------------------------------------------------------------

impl<T: Message + MessageType> Publisher<T> {
    pub(crate) fn declare(engine: &dyn Engine, key: &Key, qos: &Qos) -> Result<Self> {
        if let History::KeepLast(n) = qos.history
            && n != 1
        {
            anyhow::bail!(
                "publisher of {}: history KeepLast({n}) is not supported — a publisher keeps at \
                 most 1 (latched); use the subscriber's `.latest({n})` for a ring",
                T::TYPE_NAME
            );
        }
        let latched = qos.durability == Durability::TransientLocal;
        let caps = engine.caps();
        if !caps.liveliness {
            anyhow::bail!(
                "publisher of {}: this engine has no liveliness, which presence needs",
                T::TYPE_NAME
            );
        }
        if latched && !caps.query {
            anyhow::bail!(
                "publisher of {}: this engine has no query support, which latched needs",
                T::TYPE_NAME
            );
        }
        let core = PublisherCore::declare(engine, key, qos, T::SCHEMA_FINGERPRINT)?;
        // `@schema` is for diagnostics, so on an engine without query it is silently skipped rather than
        // being an error (every `reiny-build` generated type carries a DESCRIPTOR).
        let schema = match T::DESCRIPTOR {
            Some(descriptor) if caps.query => Some(declare_schema(engine, key, descriptor)?),
            _ => None,
        };

        tracing::debug!(key = %key, latched, "publisher declared");
        Ok(Publisher {
            core,
            _schema: schema,
            _marker: PhantomData,
            _lease: None,
        })
    }

    pub(crate) fn retain_port_lease(self, lease: Guard) -> Self {
        Self {
            _lease: Some(lease),
            ..self
        }
    }

    pub(crate) fn gated(self, gate: Shutdown) -> Self {
        Self {
            core: self.core.gated(gate),
            ..self
        }
    }
}

/// The other half of a latched publisher — one queryable on its own publish key, answering with the
/// last value it sent and nothing more.
fn declare_latch(
    engine: &dyn Engine,
    key: &Key,
    last: Arc<Mutex<Option<Payload>>>,
    schema: Option<u64>,
) -> Result<Guard> {
    let reply_key = key.clone();
    engine.respond(
        key,
        Box::new(move |query: Box<dyn RawQuery>| {
            // A query carrying a payload is a service call (`service.rs`). Ignore it, so that a launch
            // that latched-publishes and serves the same type does not answer a call with its last value.
            if query.payload().is_some() {
                return;
            }
            let Some(payload) = lock(&last).clone() else {
                return;
            };
            // Carry the same fingerprint the live path does. Without it, only latched replies would slip past the check.
            if let Err(e) = query.reply_payload(&reply_key, payload, fingerprint(schema)) {
                let key = reply_key.clone();
                deferred_log::write(move || {
                    tracing::warn!(key = %key, error = %e, "latched reply failed");
                });
            }
        }),
    )
}

/// A typed publisher obtained from [`crate::ModuleContext::output`].
///
/// Dropping it drops the liveliness token too, so subscribers watching through
/// [`crate::ModuleContext::watch_publishers`] get a [`crate::PresenceEvent::Left`].
pub struct Publisher<T> {
    core: PublisherCore,
    /// The queryable announcing the descriptor at `@schema`, only when `T::DESCRIPTOR` is set (merely held).
    _schema: Option<Guard>,
    _marker: PhantomData<T>,
    _lease: Option<Guard>,
}

/// The byte sender, retained sample and presence shared by typed and declared publishers.
pub(crate) struct PublisherCore {
    raw: Box<dyn RawPublisher>,
    /// The presence token that lives and dies with the publisher (merely held).
    _token: Guard,
    /// The queryable answering with the most recent value, declared only when latched (merely held).
    queryable: Option<Guard>,
    last: Arc<Mutex<Option<Payload>>>,
    /// Held by a latched publisher across "retain, then publish", so that concurrent sends cannot
    /// retain another value than the one published last. The latched reply must never take it:
    /// a publication can block on a subscriber that is itself waiting for that reply.
    order: Mutex<()>,
    schema: u64,
    /// The owning module's, which may not allow sending yet.
    gate: Shutdown,
}

impl PublisherCore {
    pub(crate) fn declare(engine: &dyn Engine, key: &Key, qos: &Qos, schema: u64) -> Result<Self> {
        anyhow::ensure!(
            qos.congestion_control == crate::CongestionControl::BackendDefault
                || engine.caps().congestion_control,
            "publisher of {key}: this engine does not support explicit congestion control"
        );
        let raw = engine.publisher(key, qos)?;
        let last = Arc::new(Mutex::new(None));
        let queryable = if qos.durability == Durability::TransientLocal {
            Some(declare_latch(engine, key, Arc::clone(&last), Some(schema))?)
        } else {
            None
        };
        // Presence cues subscribers to query the last value, so the latch must already be declared.
        let token = engine.declare_alive(key)?;
        Ok(Self {
            raw,
            _token: token,
            queryable,
            last,
            order: Mutex::new(()),
            schema,
            gate: Shutdown::default(),
        })
    }

    pub(crate) fn gated(self, gate: Shutdown) -> Self {
        Self { gate, ..self }
    }

    pub(crate) fn send(&self, payload: Vec<u8>) -> Result<()> {
        self.send_payload(payload.into())
    }

    fn send_payload(&self, payload: Payload) -> Result<()> {
        // Before the latch keeps the value: a refused one is not replayed either.
        self.gate.sending("send")?;
        let _order = self.queryable.is_some().then(|| {
            let order = lock(&self.order);
            *lock(&self.last) = Some(payload.clone());
            order
        });
        self.raw
            .put_payload(payload, fingerprint(Some(self.schema)))
    }
}

impl<T: Message + MessageType> Publisher<T> {
    /// Encode the message and publish it. With a `T::SCHEMA_FINGERPRINT`, the fingerprint rides in the attachment.
    ///
    /// Under `Block`, polling the future blocks while the send path is congested.
    /// This is congestion control, not guaranteed delivery.
    /// `Ok` is never a delivery receipt, also for a latched publisher: send a command that must
    /// arrive (stop, start, mode change) as an RPC and check its reply.
    /// The future is lazy, even though no engine today has an await point in here.
    pub async fn send(&self, message: T) -> Result<()> {
        std::future::ready(self.core.send(message.encode_to_vec())).await
    }
}

// ---------------------------------------------------------------------------
// subscriber
// ---------------------------------------------------------------------------

impl<T: Message + Default + MessageType> Subscriber<T> {
    pub(crate) fn declare(
        engine: &Arc<dyn Engine>,
        shutdown: Shutdown,
        mine: &Key,
        sources: Vec<Key>,
        latched: bool,
        latest: Option<usize>,
    ) -> Result<Self> {
        let schema = Some(T::SCHEMA_FINGERPRINT);
        let core = Core::declare(
            engine,
            shutdown,
            (mine.port().unwrap_or_default(), T::TYPE_NAME),
            sources,
            latched,
            latest,
            schema,
            None,
        )?;
        let caps = engine.caps();

        // Input presence identifies our declared input name rather than any output it consumes.
        // Unlike a publisher's token this one is skipped rather than refused on an engine
        // without liveliness — it changes nothing about how the subscription behaves.
        let sub_token = if caps.liveliness {
            Some(engine.declare_alive(&mine.with_chunk(SUB_CHUNK))?)
        } else {
            None
        };
        // A subscriber describes its type on the bus too, so `reiny topic pub` can encode for a
        // launch that only listens — during bring-up the publisher of that type is typically the
        // thing that is not running yet.
        let schema = match T::DESCRIPTOR {
            Some(descriptor) if caps.query => {
                Some(declare_schema(engine.as_ref(), mine, descriptor)?)
            }
            _ => None,
        };
        Ok(Subscriber {
            core,
            _sub_token: sub_token,
            _schema: schema,
            warned: HashSet::new(),
            _marker: PhantomData,
            lease: None,
        })
    }

    pub(crate) fn retain_port_lease(mut self, lease: Guard) -> Self {
        self.lease = Some(lease);
        self
    }
}

/// What a subscriber's receive buffer has done since it was declared.
///
/// No buffer ever holds up the engine's receive thread: a full one throws its oldest sample away,
/// whatever the publisher's `QoS`. These counters, with the `warn!` beside them, are how to notice.
///
/// In one result `dropped` is never larger than `received`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SubscriberStats {
    /// Every live sample that reached the subscriber's receive buffer, those dropped later
    /// included. A retained value of `replay: last` is in neither count.
    pub received: u64,
    /// The received samples that a full buffer threw away before they could be read.
    pub dropped: u64,
    /// Always 0: no buffer makes the engine's thread wait. Kept so that existing code compiles.
    pub blocked: u64,
}

/// The counters behind [`SubscriberStats`], shared with the engine's callback.
struct Counters {
    received: AtomicU64,
    dropped: AtomicU64,
    /// Whether the ring's one-shot warning has already gone out.
    warned: AtomicBool,
    /// What a fifo has not reported yet.
    overflow: Mutex<Overflow>,
    /// Runs once, between the two reads of a snapshot: a test drops samples exactly there.
    #[cfg(test)]
    between_reads: Hook,
    /// The subscription, as the warnings name it.
    port: String,
    ty: String,
}

/// Where a test can act in the middle of what another thread could interleave with.
#[cfg(test)]
type Hook = Mutex<Option<Box<dyn FnOnce() + Send>>>;

#[cfg(test)]
fn run_once(hook: &Hook) {
    let taken = lock(hook).take();
    if let Some(run) = taken {
        run();
    }
}

/// The rate limit of a fifo's warning, without a timer.
#[derive(Default)]
struct Overflow {
    warned_at: Option<Instant>,
    unreported: u64,
}

/// What a fifo's warning has to say.
enum Due {
    /// Samples are being dropped from now on. How many is not known yet.
    Started,
    /// This many were dropped since the last count.
    Dropped(u64),
}

impl Overflow {
    /// Count one dropped sample, and say what warning is due.
    fn add(&mut self, now: Instant) -> Option<Due> {
        self.unreported += 1;
        let Some(warned_at) = self.warned_at else {
            self.warned_at = Some(now);
            return Some(Due::Started);
        };
        if now.saturating_duration_since(warned_at) < OVERFLOW_WARNING_EVERY {
            return None;
        }
        self.warned_at = Some(now);
        Some(Due::Dropped(std::mem::take(&mut self.unreported)))
    }
}

impl Counters {
    fn new(port: &str, ty: &str) -> Self {
        Self {
            received: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            warned: AtomicBool::new(false),
            overflow: Mutex::default(),
            #[cfg(test)]
            between_reads: Hook::default(),
            port: port.to_owned(),
            ty: ty.to_owned(),
        }
    }

    fn note_received(&self) {
        self.received.fetch_add(1, Ordering::Relaxed);
    }

    /// `dropped` is never larger than `received`: it is read first, and every drop is counted
    /// (`Release`) after the dropped sample was, so reading it (`Acquire`) makes those
    /// samples visible to the second read. A sample is counted before it enters the buffer.
    fn snapshot(&self) -> SubscriberStats {
        let dropped = self.dropped.load(Ordering::Acquire);
        #[cfg(test)]
        run_once(&self.between_reads);
        SubscriberStats {
            received: self.received.load(Ordering::Relaxed),
            dropped,
            blocked: 0,
        }
    }

    /// A `latest(n)` ring threw a sample away, as it is meant to: say so **once**.
    fn note_evicted(&self) {
        self.dropped.fetch_add(1, Ordering::Release);
        if !self.warned.swap(true, Ordering::Relaxed) {
            let ty = self.ty.clone();
            deferred_log::write(move || {
                tracing::warn!(
                    ty = %ty,
                    "receive ring is full; dropping the oldest sample. Read faster or raise \
                     `.latest(n)`"
                );
            });
        }
    }

    /// A fifo threw its oldest sample away: one the module was meant to see.
    fn note_overflow(&self, now: Instant) {
        self.dropped.fetch_add(1, Ordering::Release);
        let due = lock(&self.overflow).add(now);
        match due {
            Some(Due::Started) => {
                let (port, ty) = (self.port.clone(), self.ty.clone());
                deferred_log::write(move || {
                    tracing::warn!(
                        port = %port,
                        ty = %ty,
                        capacity = FIFO_CAPACITY,
                        "input buffer is full; from now on its oldest samples are dropped, and a \
                         later warning counts them. Read it faster, or use `.latest(n)` if only \
                         the newest matter"
                    );
                });
            }
            Some(Due::Dropped(dropped)) => self.warn_overflow(dropped),
            None => {}
        }
    }

    fn warn_overflow(&self, dropped: u64) {
        let (port, ty) = (self.port.clone(), self.ty.clone());
        let total = self.dropped.load(Ordering::Relaxed);
        deferred_log::write(move || {
            tracing::warn!(
                port = %port,
                ty = %ty,
                dropped,
                total,
                capacity = FIFO_CAPACITY,
                "input buffer is full; its oldest samples were dropped. Read it faster, or use \
                 `.latest(n)` if only the newest matter"
            );
        });
    }
}

impl Drop for Counters {
    /// What was dropped since the last warning would otherwise never be reported.
    fn drop(&mut self) {
        let overflow = self.overflow.get_mut();
        let rest = std::mem::take(&mut overflow.unwrap_or_else(PoisonError::into_inner).unreported);
        if rest > 0 {
            self.warn_overflow(rest);
        }
    }
}

/// `sample` has left the receive buffer: take its record, if it has one.
fn record_taken(
    queued: Option<&mut Buffered>,
    expected: Option<u64>,
    sample: &Delivery,
) -> Option<Taken> {
    queued
        .filter(|_| accepts(expected, sample))
        .and_then(|queued| queued.take(&sample.key))
}

/// The receive buffer: a ring of the most recent n samples, which drops the oldest when full.
/// The default `fifo` holds [`FIFO_CAPACITY`] of them, `latest(n)` n.
struct Ring {
    queue: Mutex<VecDeque<Delivery>>,
    capacity: usize,
    notify: Notify,
    /// No sample can arrive any more (see [`EndOfStream`]).
    ended: AtomicBool,
    /// Runs once, right after a reader has found the queue empty: a test puts the last sample and
    /// the end of the stream exactly there.
    #[cfg(test)]
    found_empty: Hook,
    /// Runs once, right after a sample has become visible to whoever can drop it.
    #[cfg(test)]
    pushed: Hook,
}

/// Held by a fifo's engine callback: once the engine lets that go, the stream ends when the queue
/// is empty.
struct EndOfStream(Arc<Ring>);

impl Drop for EndOfStream {
    fn drop(&mut self) {
        self.0.ended.store(true, Ordering::Release);
        self.0.notify.notify_one();
    }
}

impl Ring {
    fn new(capacity: usize) -> Self {
        Self {
            queue: Mutex::new(VecDeque::with_capacity(capacity)),
            capacity,
            notify: Notify::new(),
            ended: AtomicBool::new(false),
            #[cfg(test)]
            found_empty: Mutex::default(),
            #[cfg(test)]
            pushed: Mutex::default(),
        }
    }

    /// Push one sample, returning the oldest if it had to be thrown away to make room.
    fn push(&self, sample: Delivery) -> Option<Delivery> {
        let mut queue = lock(&self.queue);
        let evicted = if queue.len() == self.capacity {
            queue.pop_front()
        } else {
            None
        };
        queue.push_back(sample);
        drop(queue);
        #[cfg(test)]
        run_once(&self.pushed);
        self.notify.notify_one();
        evicted
    }

    /// Take the oldest sample together with its record: an eviction in between would take the
    /// record of another sample. The records are locked first, as the engine's callback does.
    /// `None` once the stream has ended. Cancel-safe: no value already taken out is held across an
    /// await point.
    async fn pop(
        &self,
        queued: Option<&Queued>,
        expected: Option<u64>,
    ) -> Option<(Delivery, Option<Taken>)> {
        loop {
            // Register the waiter before looking at the queue — a push arriving in between is not missed.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // The flag is read before the queue is looked at, never after. The last sample is
            // pushed before the stream ends, so "ended, and then empty" means that nothing is left.
            // The other way round, that push and the end can both fall between the look and the
            // read, and the sample is lost.
            let ended = self.ended.load(Ordering::Acquire);
            {
                let mut queued = queued.map(|queued| lock(queued));
                let sample = lock(&self.queue).pop_front();
                if let Some(sample) = sample {
                    let taken = record_taken(queued.as_deref_mut(), expected, &sample);
                    return Some((sample, taken));
                }
                #[cfg(test)]
                if let Some(found_empty) = lock(&self.found_empty).take() {
                    found_empty();
                }
            }
            if ended {
                return None;
            }
            notified.await;
        }
    }
}

/// A typed subscriber obtained from [`crate::ModuleContext::input`].
///
/// `recv` returns `None` on shutdown (Ctrl+C / SIGTERM / [`crate::ModuleContext::shutdown_now`]), so a
/// `while let Some(m) = sub.recv().await` loop falls out of its own accord.
///
/// # buffering
///
/// By default a subscriber holds up to 256 samples in order (`latest(n)`: the newest n). When the
/// default buffer is full, its oldest sample is thrown away, with a warning that names the port;
/// a later warning counts what was lost, and [`Subscriber::stats`] has the count at any time. This
/// is so for `command` publishers as well: their `QoS` holds a publisher back on the way to the receiving process, not until the
/// application has read. A command that is sent once can therefore be lost: send it as an RPC and
/// check the reply.
///
/// # latched
///
/// A latched input receives, per publisher, the live values in order and the publisher's retained
/// value unless a live one supersedes it. A late subscriber gets that last value while the
/// publisher is still running.
///
/// This is for state, not for commands: when the receive buffer overflows, with
/// several sources, a restart of the publisher, or just after joining, the subscriber can in rare
/// cases miss a newer value or end on an older one. A command that is sent once (stop, start, mode
/// change) belongs in an RPC whose reply is checked; `Ok` from a send is never a delivery receipt.
///
/// Values are not numbered on the wire, so in particular:
///
/// - A retained value can repeat a live one, or be followed by an older one that was still on its
///   way when the retained value arrived.
/// - After a publisher restarts, its retained value comes after what the old one left unread, as
///   long as the subscriber was told that the old one left. It is **not** told if the new one
///   appears before the old one is gone, and a sample of the old one that arrives after the
///   departure was seen counts as new. In both cases the last value received can be the old
///   publisher's, until the new one sends again.
///
/// A publisher that leaves after sending does not take its value back. A sample or reply that
/// cannot be decoded is not a value: it supersedes nothing, and the retained value can still come.
///
/// # cancel-safety
///
/// [`Subscriber::recv`] / [`Subscriber::recv_envelope`] are **cancel-safe**: dropping one half-finished
/// in a `tokio::select!` or a `tokio::time::timeout` loses no sample that had arrived — the next `recv`
/// returns it. "Treat silence past a deadline as a disconnect" is written this way (reiny has no
///
/// ```ignore
/// match tokio::time::timeout(Duration::from_secs(1), sub.recv()).await {
///     Ok(Some(m)) => on_message(m),
///     Ok(None) => break,       // shutdown
///     Err(_) => on_stale(),    // there but quiet (gone is what watch_publishers reports)
/// }
/// ```
pub struct Subscriber<T> {
    core: Core,
    /// Our own `…/<T>/@sub` presence token, so `ModuleContext::subscribers::<T>()` can see us (merely held).
    _sub_token: Option<Guard>,
    /// The `@schema` queryable describing `T`, when it has a `DESCRIPTOR` (merely held).
    _schema: Option<Guard>,
    /// The sources already warned about a schema fingerprint mismatch (one warning per source).
    warned: HashSet<String>,
    _marker: PhantomData<T>,
    lease: Option<Guard>,
}

impl<T> Subscriber<T> {
    /// What this subscriber's receive buffer has done so far. See [`SubscriberStats`] for why the
    /// numbers matter: a non-zero `dropped` means that the module did not see every sample.
    #[must_use]
    pub fn stats(&self) -> SubscriberStats {
        self.core.counters.snapshot()
    }
}

impl<T: Message + Default + MessageType> Subscriber<T> {
    /// Receive the next message. `None` once the channel is closed or shutdown was requested.
    ///
    /// A sample that fails to decode (a corrupt payload, or one of another schema) is warned about,
    /// skipped, and reception continues. `None` is returned only as the "nothing more is coming" signal.
    pub async fn recv(&mut self) -> Option<T> {
        self.recv_envelope().await.map(|e| e.value)
    }

    /// The same as [`Subscriber::recv`], but it also gives the source id and the timestamp.
    pub async fn recv_envelope(&mut self) -> Option<Envelope<T>> {
        loop {
            // Still cancel-safe: `Core::recv` is, and nothing after it awaits.
            let sample = self.core.recv(decodes_owned::<T>).await?;
            let source = sample.key.source.clone().unwrap_or_default();
            if let Some(envelope) = unwrap_sample::<T>(&sample, source, &mut self.warned) {
                return Some(envelope);
            }
        }
    }
}

/// An encoded-message subscriber obtained from [`crate::ModuleContext::raw_input`].
///
/// The declared input fixes the sources, type and receive policy. Missing or mismatching
/// fingerprints are dropped before the caller sees bytes. The handle participates in module
/// readiness and subscriber presence. Receiving is cancel-safe and returns `None` on shutdown.
pub struct RawSubscriber {
    core: Core,
    expected_schema: Option<u64>,
    _lease: Option<Guard>,
    _presence: Option<Guard>,
}

impl RawSubscriber {
    /// The named input supplies its presence key and mandatory fingerprint; test probes omit both.
    /// With `each`, the samples go there as they arrive and none is kept for [`recv`](Self::recv).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn declare(
        engine: &Arc<dyn Engine>,
        shutdown: Shutdown,
        ty: &str,
        sources: Vec<Key>,
        latched: bool,
        latest: Option<usize>,
        input: Option<(&Key, u64)>,
        each: Option<Each>,
    ) -> Result<Self> {
        let expected = input.map(|(_, schema)| schema);
        let port = input.and_then(|(key, _)| key.port()).unwrap_or_default();
        let each = each.map(|each| -> Callback<Delivery> {
            Box::new(move |sample| each(envelope(expected, sample)))
        });
        let core = Core::declare(
            engine,
            shutdown,
            (port, ty),
            sources,
            latched,
            latest,
            expected,
            each,
        )?;
        let (presence, expected_schema) = match input {
            Some((key, schema)) => (
                Some(engine.declare_alive(&key.with_chunk(SUB_CHUNK))?),
                Some(schema),
            ),
            None => (None, None),
        };
        Ok(Self {
            core,
            expected_schema,
            _presence: presence,
            _lease: None,
        })
    }

    pub(crate) fn retain_port_lease(self, lease: Guard) -> Self {
        Self {
            _lease: Some(lease),
            ..self
        }
    }

    /// Receive the next sample. `None` once the channel is closed or shutdown was requested.
    ///
    /// A subscriber that hands its samples on gives none here. It returns at shutdown, and has
    /// to be polled for the retained values of a latched input, which are handed on from here.
    pub async fn recv(&mut self) -> Option<RawEnvelope> {
        loop {
            let sample = self.core.recv(|_| true).await?;
            if let Some(envelope) = envelope(self.expected_schema, sample) {
                return Some(envelope);
            }
        }
    }

    /// [`stats`](Self::stats) for who cannot reach the subscriber while it waits in
    /// [`recv`](Self::recv).
    #[doc(hidden)]
    pub fn stats_reader(&self) -> impl Fn() -> SubscriberStats + Send + Sync + 'static {
        let counters = Arc::clone(&self.core.counters);
        move || counters.snapshot()
    }

    /// What the receive buffer has done so far ([`Subscriber::stats`]).
    #[must_use]
    pub fn stats(&self) -> SubscriberStats {
        self.core.counters.snapshot()
    }
}

/// The accepted live samples of one route that wait in the receive buffer.
#[derive(Default)]
struct Waiting {
    /// Their arrival numbers, oldest first.
    arrivals: VecDeque<u64>,
    /// Those numbered below this were waiting when the publisher was last seen to leave.
    departed: u64,
}

/// What waits in the receive buffer of a latched subscriber.
#[derive(Default)]
struct Buffered {
    /// The number of the next sample. Never reused, so that it can be compared across routes
    /// emptying and filling again.
    next: u64,
    routes: HashMap<Key, Waiting>,
}

type Queued = Arc<Mutex<Buffered>>;

/// A sample taken out of the buffer.
#[derive(Clone, Copy)]
struct Taken {
    arrival: u64,
    /// The departure mark of its route at the time.
    departed: u64,
}

impl Buffered {
    fn add(&mut self, key: &Key) {
        let waiting = self.routes.entry(key.clone()).or_default();
        waiting.arrivals.push_back(self.next);
        self.next += 1;
    }

    /// Take the oldest waiting sample of a route.
    fn take(&mut self, key: &Key) -> Option<Taken> {
        let waiting = self.routes.get_mut(key)?;
        let taken = Taken {
            arrival: waiting.arrivals.pop_front()?,
            departed: waiting.departed,
        };
        if waiting.arrivals.is_empty() {
            self.routes.remove(key);
        }
        Some(taken)
    }

    /// Everything of this route that waits now is from before its publisher left.
    fn mark_departed(&mut self, key: &Key) {
        if let Some(waiting) = self.routes.get_mut(key) {
            waiting.departed = self.next;
        }
    }

    fn departed(&self, key: &Key) -> u64 {
        self.routes.get(key).map_or(0, |waiting| waiting.departed)
    }
}

/// One latched query in flight.
struct LatchedQuery {
    key: Key,
    /// The departure mark when it was made: samples that arrived before it are older than the
    /// reply.
    departed: u64,
    /// The publisher has left since. Its reply is dropped once anything of the route is handed out.
    outdated: bool,
    replies: Box<dyn RawReplies>,
}

/// A reply waiting for the live samples of its route.
struct Held {
    /// The query's departure mark. Handing out a sample that arrived later discards the reply.
    departed: u64,
    sample: Delivery,
}

/// Whether the layer above will hand this sample out. One it rejects must neither hide nor
/// replace a retained value.
fn accepts(expected: Option<u64>, sample: &Delivery) -> bool {
    expected
        .is_none_or(|schema| attachment_fingerprint(sample.attachment.as_deref()) == Some(schema))
}

/// Whether the receive that is waiting can decode a sample. One it cannot is not a value, so it must
/// not take the place of a retained one.
type Decodes = fn(&Delivery) -> bool;

/// [`Decodes`] for a receive that decodes its own `T` from the bytes.
fn decodes_owned<T: Message + Default>(sample: &Delivery) -> bool {
    T::decode(sample.payload.bytes()).is_ok()
}

/// What a [`RawSubscriber`] that hands its samples on is given to call: once per sample, with
/// `None` for one of another schema than the input's.
pub(crate) type Each = Box<dyn Fn(Option<RawEnvelope>) + Send + Sync>;

/// `None` for a sample of another schema than `expected`.
fn envelope(expected: Option<u64>, sample: Delivery) -> Option<RawEnvelope> {
    let schema = attachment_fingerprint(sample.attachment.as_deref());
    if expected.is_some() && schema != expected {
        return None;
    }
    Some(RawEnvelope {
        schema,
        source_port: sample.key.port()?.to_owned(),
        source: sample.key.source.unwrap_or_default(),
        payload: sample.payload.into_bytes(),
        timestamp: sample.timestamp,
    })
}

/// The function that samples go to in place of the receive buffer.
struct Handed {
    each: Callback<Delivery>,
    /// Latched: the routes a live value was handed on for. Their retained value is older.
    live: Mutex<HashSet<Key>>,
}

impl Handed {
    /// The engine's callback: every live sample of the subscribed routes goes on as it arrives.
    fn callback(
        self: &Arc<Self>,
        counters: &Arc<Counters>,
        keys: &[Key],
        latched: bool,
        expected: Option<u64>,
    ) -> Arc<dyn Fn(Delivery) + Send + Sync> {
        let (handed, counters) = (Arc::clone(self), Arc::clone(counters));
        let keys = keys.to_vec();
        Arc::new(move |s: Delivery| {
            counters.note_received();
            if s.key.chunk.is_some() || !keys.iter().any(|key| key.matches(&s.key)) {
                return;
            }
            if latched && accepts(expected, &s) {
                lock(&handed.live).insert(s.key.clone());
            }
            (handed.each)(s);
        })
    }

    /// The publisher of `key` has left. Whether a live value of it was handed on.
    fn left(&self, key: &Key) -> bool {
        lock(&self.live).remove(key)
    }

    /// Hand a retained value on, unless a live one of its route was.
    fn retained(&self, sample: Delivery) {
        // Held while it is handed on, so that no live value gets in front of it.
        let live = lock(&self.live);
        if !live.contains(&sample.key) {
            (self.each)(sample);
        }
    }
}

/// What a typed and a raw subscriber share: the subscription, its receive buffer, and latched's
/// "presence first, then get" with latest-wins. It hands out samples; decoding is the layer above.
struct Core {
    ring: Arc<Ring>,
    /// Where samples go instead of `ring`.
    handed: Option<Arc<Handed>>,
    /// The subscription handle (merely held; dropping it undeclares).
    _guard: Vec<Guard>,
    /// The receive buffer's counters, shared with the engine's callback.
    counters: Arc<Counters>,
    /// What is needed to fire the latched query again (the engine and the subscription key).
    engine: Arc<dyn Engine>,
    /// The latched queries in flight (fired on seeing presence).
    latched: VecDeque<LatchedQuery>,
    /// Whether that reply stream is drained. True when none was ever fired.
    latched_done: bool,
    /// When latched, the stream watching publishers join and leave.
    presence: Option<RawPresence>,
    /// Whether the presence stream has ended. True from the start when not latched.
    presence_done: bool,
    /// The publisher ids already asked for their most recent value (forgotten on leave, re-asked on return).
    queried: HashSet<Key>,
    /// The sources a live sample has already been delivered from. A latched reply arriving later is dropped.
    seen: HashSet<Key>,
    /// The live samples not yet taken out of `ring`, only when latched.
    queued: Option<Queued>,
    /// The latest reply of each route that has live samples waiting. Discarded when one of them
    /// is handed out, handed out itself when they are all gone without that.
    held: HashMap<Key, Held>,
    /// The fingerprint the layer above requires, if it checks one.
    expected: Option<u64>,
    /// Exact admitted routes, also checked on retained query replies.
    keys: Vec<Key>,
    shutdown: Shutdown,
}

impl Core {
    /// Subscribe to resolved output keys behind a Fifo or a `latest` ring. `name` is the port and
    /// the type, for messages.
    #[allow(clippy::too_many_arguments)]
    fn declare(
        engine: &Arc<dyn Engine>,
        shutdown: Shutdown,
        name: (&str, &str),
        keys: Vec<Key>,
        latched: bool,
        latest: Option<usize>,
        expected: Option<u64>,
        each: Option<Callback<Delivery>>,
    ) -> Result<Self> {
        let (port, ty) = name;
        let caps = engine.caps();
        if keys.iter().any(|key| key.source.is_none()) && !caps.wildcard_source {
            anyhow::bail!(
                "subscriber of {ty}: this engine is point-to-point; name the source with `.from(id)`"
            );
        }
        if latched && !(caps.query && caps.liveliness) {
            anyhow::bail!(
                "subscriber of {ty}: this engine has no query / liveliness, which latched needs"
            );
        }
        // reiny owns the receive buffer. The engine's callback only pushes onto it (and counts) and
        // never waits: a full buffer gives up its oldest sample. Waiting would hold the engine's
        // receive thread, on which `@stop` and every other subscription arrive.
        let counters = Arc::new(Counters::new(port, ty));
        let queued = latched.then(Queued::default);
        let arriving = queued.clone();
        let ring = Arc::new(Ring::new(latest.unwrap_or(FIFO_CAPACITY)));
        let fifo = latest.is_none();
        // Only a fifo's stream ends with its callback.
        let end = fifo.then(|| EndOfStream(Arc::clone(&ring)));
        let sink = Arc::clone(&ring);
        let counting = Arc::clone(&counters);
        let on_sample: Arc<dyn Fn(Delivery) + Send + Sync> = Arc::new(move |s: Delivery| {
            let _until_dropped = &end;
            counting.note_received();
            // Locked across the push, so that `recv` never sees the new sample with the evicted one
            // still counted: nothing would wake it to look again.
            let mut queued = arriving.as_ref().map(|queued| lock(queued));
            if let Some(queued) = queued.as_mut()
                && accepts(expected, &s)
            {
                queued.add(&s.key);
            }
            let Some(evicted) = sink.push(s) else { return };
            if let Some(queued) = queued.as_mut()
                && accepts(expected, &evicted)
            {
                queued.take(&evicted.key);
            }
            drop(queued);
            if fifo {
                counting.note_overflow(Instant::now());
            } else {
                counting.note_evicted();
            }
        });
        let handed = each.map(|each| {
            Arc::new(Handed {
                each,
                live: Mutex::default(),
            })
        });
        let on_sample = match &handed {
            None => on_sample,
            Some(handed) => handed.callback(&counters, &keys, latched, expected),
        };
        let mut guards = Vec::new();
        for key in &keys {
            let callback = Arc::clone(&on_sample);
            guards.push(engine.subscribe_delivery(key, Box::new(move |sample| callback(sample)))?);
        }

        // A query only sees current routes. Wait for presence so a link established later still
        // triggers a query, even when the remote publisher never sends another live value.
        // Watching starts **after** subscribing, so live samples arriving while we wait are not lost.
        let presence = if latched {
            Some(RawPresence::many(engine.as_ref(), shutdown.clone(), &keys)?)
        } else {
            None
        };

        tracing::debug!(?keys, latched, latest = ?latest, "subscriber declared");
        Ok(Self {
            ring,
            handed,
            _guard: guards,
            counters,
            engine: Arc::clone(engine),
            latched: VecDeque::new(),
            latched_done: true,
            presence,
            presence_done: !latched,
            queried: HashSet::new(),
            seen: HashSet::new(),
            queued,
            held: HashMap::new(),
            expected,
            keys,
            shutdown,
        })
    }

    /// The next sample — live, or a latched reply.
    ///
    /// A reply is dropped if a live sample of its route was handed out already, and held while one
    /// waits here: it is discarded when that sample is handed out, and handed out itself if every
    /// one is evicted. A newer reply takes its place. A publisher that leaves takes nothing with
    /// it, but what it left in the buffer no longer discards a reply to a later query, so that a
    /// restarted publisher's value comes after the old one, and its own late reply is dropped as
    /// soon as anything of the route is handed out.
    /// A live sample that has not reached this buffer yet cannot be taken into account.
    ///
    /// Cancel-safe: a sample is taken off a channel or out of `held` only by the branch that
    /// returns or stores it, with no await in between.
    async fn recv(&mut self, decodes: Decodes) -> Option<Delivery> {
        let Self {
            ring,
            handed,
            engine,
            latched,
            latched_done,
            presence,
            presence_done,
            queried,
            seen,
            queued,
            held,
            expected,
            shutdown,
            keys,
            ..
        } = self;
        loop {
            let ready = releasable(queued.as_ref(), held);
            tokio::select! {
                biased;
                () = shutdown.wait() => return None,
                // The cue that a publisher appeared. Ask that id for its most recent value, once.
                event = recv_presence(presence.as_mut()), if !*presence_done => {
                    match event {
                        Some(engine::Presence::Joined(k)) => {
                            if k.chunk.is_none() && queried.insert(k.clone()) {
                                let params = QueryParams { payload: None, attachment: None, timeout: LATCHED_TIMEOUT };
                                match engine.query(&k, params) {
                                    Ok(replies) => {
                                        let departed = queued.as_ref().map_or(0, |q| lock(q).departed(&k));
                                        latched.push_back(LatchedQuery { key: k, departed, outdated: false, replies });
                                        *latched_done = false;
                                    }
                                    Err(e) => tracing::warn!(key = %k, error = %e, "latched get failed"),
                                }
                            }
                        }
                        Some(engine::Presence::Left(k)) => {
                            queried.remove(&k);
                            let gone = handed.as_ref().is_some_and(|handed| handed.left(&k));
                            depart(latched, &k, seen.remove(&k) | gone);
                            *latched_done = latched.is_empty();
                            if let Some(queued) = queued {
                                lock(queued).mark_departed(&k);
                            }
                        }
                        None => *presence_done = true,
                    }
                }
                key = std::future::ready(ready.clone()), if ready.is_some() => {
                    if let Some(reply) = key.and_then(|key| held.remove(&key)) {
                        return Some(reply.sample);
                    }
                }
                // Drain the latched replies first (the stream is short-lived, so nothing starves).
                reply = recv_reply(latched.front_mut().map(|q| &mut q.replies)), if !*latched_done => {
                    let Some(reply) = reply else {
                        latched.pop_front();
                        *latched_done = latched.is_empty();
                        continue;
                    };
                    let Ok(sample) = reply else { continue };
                    // latest-wins: drop a late reply from a source whose live samples we delivered.
                    if !keys.iter().any(|key| key.matches(&sample.key))
                        || sample.key.chunk.is_some()
                        || seen.contains(&sample.key) {
                        continue;
                    }
                    let usable = accepts(*expected, &sample) && decodes(&sample);
                    let departed = latched.front().map_or(0, |query| query.departed);
                    if let Some(sample) = admit(sample, departed, usable, queued.as_ref(), held) {
                        let Some(handed) = handed else { return Some(sample) };
                        if usable {
                            handed.retained(sample);
                        }
                    }
                }
                received = ring.pop(queued.as_ref(), *expected), if handed.is_none() => {
                    let (sample, taken) = received?; // channel closed
                    if sample.key.chunk.is_some()
                        || !keys.iter().any(|key| key.matches(&sample.key)) {
                        continue;
                    }
                    // Only a value supersedes. Whether this is one matters while latched, until the
                    // route is settled: seen, with no reply held or outdated.
                    let unsettled = queued.is_some()
                        && (!seen.contains(&sample.key)
                            || held.contains_key(&sample.key)
                            || latched.iter().any(|q| q.outdated && q.key == sample.key));
                    if unsettled && accepts(*expected, &sample) && decodes(&sample) {
                        supersede(&sample.key, taken, latched, held);
                        *latched_done = latched.is_empty();
                        // Only remembered while watching for latched (so a late "most recent" can be dropped).
                        let current = taken.is_none_or(|taken| taken.arrival >= taken.departed);
                        if current && !*presence_done {
                            seen.insert(sample.key.clone());
                        }
                    }
                    return Some(sample);
                }
            }
        }
    }
}

/// The publisher of `key` has left: its unfinished queries are outdated, and are dropped at once
/// if a live value of it was handed out already.
fn depart(latched: &mut VecDeque<LatchedQuery>, key: &Key, delivered: bool) {
    if delivered {
        latched.retain(|query| query.key != *key);
        return;
    }
    for query in latched.iter_mut().filter(|query| query.key == *key) {
        query.outdated = true;
    }
}

/// A route whose waiting samples are all gone, with its reply still held.
fn releasable(queued: Option<&Queued>, held: &HashMap<Key, Held>) -> Option<Key> {
    if held.is_empty() {
        return None;
    }
    let queued = lock(queued?);
    held.keys()
        .find(|key| !queued.routes.contains_key(key))
        .cloned()
}

/// A latched reply: handed out now, or held while a live sample of its route waits.
fn admit(
    sample: Delivery,
    departed: u64,
    usable: bool,
    queued: Option<&Queued>,
    held: &mut HashMap<Key, Held>,
) -> Option<Delivery> {
    // One the layer above will reject takes no held value's place.
    if !usable {
        return Some(sample);
    }
    if queued.is_some_and(|queued| lock(queued).routes.contains_key(&sample.key)) {
        held.insert(sample.key.clone(), Held { departed, sample });
        return None;
    }
    held.remove(&sample.key);
    Some(sample)
}

/// A live sample of `key` is being handed out: drop the retained values it is newer than.
fn supersede(
    key: &Key,
    taken: Option<Taken>,
    latched: &mut VecDeque<LatchedQuery>,
    held: &mut HashMap<Key, Held>,
) {
    latched.retain(|query| !(query.outdated && query.key == *key));
    if held
        .get(key)
        .is_some_and(|reply| taken.is_none_or(|taken| taken.arrival >= reply.departed))
    {
        held.remove(key);
    }
}

/// Check the fingerprint and decode. `None` for a sample that should be dropped.
fn unwrap_sample<T: Message + Default + MessageType>(
    sample: &Delivery,
    source: String,
    warned: &mut HashSet<String>,
) -> Option<Envelope<T>> {
    if !schema_matches::<T>(sample, &source, warned) {
        return None;
    }
    let value = decode::<T>(sample)?;
    Some(Envelope {
        value,
        source,
        source_port: sample.key.port()?.to_owned(),
        timestamp: sample.timestamp,
    })
}

/// Turn `Option<&mut replies>` into a future. It sits in a select! branch with a precondition, so `None`
/// is treated as "never arrives" = `pending` (which avoids an unwrap).
async fn recv_reply(replies: Option<&mut Box<dyn RawReplies>>) -> Option<DeliveryResult> {
    match replies {
        Some(r) => r.next_delivery().await,
        None => std::future::pending().await,
    }
}

/// The presence counterpart of [`recv_reply`]. On a non-latched subscription `None` = `pending`.
async fn recv_presence(presence: Option<&mut RawPresence>) -> Option<engine::Presence> {
    match presence {
        Some(p) => p.recv().await,
        None => std::future::pending().await,
    }
}

/// Match the sender's fingerprint from the attachment against our own `T::SCHEMA_FINGERPRINT`.
///
/// Missing, malformed, and mismatched fingerprints are rejected. Each source is
/// warned about once.
fn schema_matches<T: MessageType>(
    sample: &Delivery,
    source: &str,
    warned: &mut HashSet<String>,
) -> bool {
    let mine = T::SCHEMA_FINGERPRINT;
    let theirs = attachment_fingerprint(sample.attachment.as_deref());
    if theirs == Some(mine) {
        return true;
    }
    if warned.insert(sample.key.to_string()) {
        tracing::warn!(
            ty = T::TYPE_NAME,
            source,
            expected = format!("{mine:016x}"),
            received = ?theirs,
            "schema fingerprint mismatch; dropping samples from this source"
        );
    }
    false
}

fn decode<T: Message + Default + MessageType>(sample: &Delivery) -> Option<T> {
    match T::decode(sample.payload.bytes()) {
        Ok(msg) => Some(msg),
        Err(e) => {
            tracing::warn!(ty = T::TYPE_NAME, error = %e, "skipping undecodable sample");
            None
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)] // tests may fail by panicking
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    /// A type with a fingerprint, and a same-topic twin with a different one — the shape
    /// `reiny-build` produces when two projects happen to name a type alike.
    #[derive(Clone, PartialEq, prost::Message)]
    struct State {
        #[prost(int32, tag = "1")]
        x: i32,
    }
    impl MessageType for State {
        const TYPE_NAME: &'static str = "PubState";
        const DESCRIPTOR: Option<crate::Descriptor> = None;
        const SCHEMA_FINGERPRINT: u64 = 0xaaaa_bbbb_cccc_dddd;
    }

    fn sample(payload: Vec<u8>, attachment: Option<Vec<u8>>) -> Delivery {
        Delivery {
            key: Key::output("lab", "src", "test", State::TYPE_NAME),
            payload: payload.into(),
            attachment,
            timestamp: None,
        }
    }

    /// A retained value comes to a handing subscriber while `recv` is polled, and never after a
    /// live value that is newer.
    #[tokio::test]
    async fn a_retained_value_is_not_handed_on_after_a_newer_live_one() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let bus = Arc::new(crate::engine::Local::new());
            let receiver = crate::engine::conformance::cloudy(bus.clone(), "receiver").await;
            let key = Key::output(receiver.domain(), "sender", "state", State::TYPE_NAME);
            let (queries, mut pending) = mpsc::channel(2);
            let _responder = bus
                .respond(
                    &key,
                    Box::new(move |query| {
                        queries.try_send(query).expect("room for retained query");
                    }),
                )
                .expect("responder");
            let publisher = bus.publisher(&key, &Qos::DEFAULT).expect("publisher");
            let token = bus.declare_alive(&key).expect("publisher presence");
            let (hand, mut handed) = mpsc::unbounded_channel();
            let mut subscriber = Core::declare(
                &receiver.engine,
                receiver.shutdown_handle(),
                ("state", State::TYPE_NAME),
                vec![key.clone()],
                true,
                None,
                None,
                Some(Box::new(move |sample: Delivery| {
                    let _ = hand.send(sample.payload.bytes().to_vec());
                })),
            )
            .expect("latched subscriber");

            let retained = tokio::select! {
                biased;
                sample = subscriber.recv(|_| true) => panic!("unexpected sample: {sample:?}"),
                query = pending.recv() => query.expect("initial retained query"),
            };
            publisher.put(vec![2], None).expect("live sample");
            assert_eq!(handed.recv().await, Some(vec![2]));
            retained.reply(&key, vec![1], None).expect("delayed reply");
            let polled = subscriber.recv(|_| true);
            assert!(
                tokio::time::timeout(Duration::from_millis(200), polled)
                    .await
                    .is_err(),
                "a handing subscriber gives nothing out itself"
            );
            assert!(handed.try_recv().is_err(), "older than what was handed on");

            drop(token);
            let rejoined = bus.declare_alive(&key).expect("publisher rejoins");
            let retained = tokio::select! {
                biased;
                sample = subscriber.recv(|_| true) => panic!("unexpected sample: {sample:?}"),
                query = pending.recv() => query.expect("retained query after rejoin"),
            };
            retained.reply(&key, vec![3], None).expect("reply");
            tokio::select! {
                biased;
                sample = subscriber.recv(|_| true) => panic!("unexpected sample: {sample:?}"),
                got = handed.recv() => assert_eq!(got, Some(vec![3]), "the retained value"),
            }
            publisher.put(vec![4], None).expect("live sample");
            assert_eq!(handed.recv().await, Some(vec![4]));

            // A query still open when the publisher leaves is older than what was handed on.
            drop(rejoined);
            let third = bus.declare_alive(&key).expect("publisher returns");
            let retained = tokio::select! {
                biased;
                sample = subscriber.recv(|_| true) => panic!("unexpected sample: {sample:?}"),
                query = pending.recv() => query.expect("retained query on return"),
            };
            publisher.put(vec![5], None).expect("live sample");
            assert_eq!(handed.recv().await, Some(vec![5]));
            drop(third);
            let polled = subscriber.recv(|_| true);
            assert!(
                tokio::time::timeout(Duration::from_millis(200), polled)
                    .await
                    .is_err()
            );
            retained.reply(&key, vec![0], None).expect("late reply");
            let polled = subscriber.recv(|_| true);
            assert!(
                tokio::time::timeout(Duration::from_millis(200), polled)
                    .await
                    .is_err()
            );
            assert!(handed.try_recv().is_err(), "the reply of who has left");
        })
        .await
        .expect("handed values");
    }

    #[tokio::test]
    async fn latched_drops_overtaken_reply_and_replays_after_publisher_rejoins() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let bus = Arc::new(crate::engine::Local::new());
            let receiver = crate::engine::conformance::cloudy(bus.clone(), "receiver").await;
            let key = Key::output(receiver.domain(), "sender", "state", State::TYPE_NAME);
            let (queries, mut pending) = mpsc::channel(2);
            let _responder = bus
                .respond(
                    &key,
                    Box::new(move |query| {
                        queries.try_send(query).expect("room for retained query");
                    }),
                )
                .expect("responder");
            let publisher = bus.publisher(&key, &Qos::DEFAULT).expect("publisher");
            let token = bus.declare_alive(&key).expect("publisher presence");
            let mut subscriber = Core::declare(
                &receiver.engine,
                receiver.shutdown_handle(),
                ("in", State::TYPE_NAME),
                vec![key.clone()],
                true,
                None,
                None,
                None,
            )
            .expect("latched subscriber");

            // Hold the retained response until a live sample has actually been delivered.
            let retained = tokio::select! {
                biased;
                sample = subscriber.recv(|_| true) => panic!("unexpected sample: {sample:?}"),
                query = pending.recv() => query.expect("initial retained query"),
            };
            publisher.put(vec![2], None).expect("live sample");
            assert_eq!(
                subscriber
                    .recv(|_| true)
                    .await
                    .expect("live delivery")
                    .payload
                    .bytes(),
                [2]
            );
            retained.reply(&key, vec![1], None).expect("delayed reply");
            publisher.put(vec![3], None).expect("live sentinel");
            assert_eq!(
                subscriber
                    .recv(|_| true)
                    .await
                    .expect("next live delivery")
                    .payload
                    .bytes(),
                [3],
                "the delayed retained value must not follow a newer live value"
            );

            // Local orders the leave before the join. The same output must be queried again,
            // and its retained value must not be suppressed by the previous publisher's live data.
            drop(token);
            let _rejoined = bus.declare_alive(&key).expect("publisher rejoins");
            let retained = tokio::select! {
                biased;
                sample = subscriber.recv(|_| true) => panic!("unexpected sample: {sample:?}"),
                query = pending.recv() => query.expect("retained query after rejoin"),
            };
            retained.reply(&key, vec![4], None).expect("rejoined reply");
            assert_eq!(
                subscriber
                    .recv(|_| true)
                    .await
                    .expect("rejoined delivery")
                    .payload
                    .bytes(),
                [4]
            );
        })
        .await
        .expect("latched lifecycle completes within patience");
    }

    #[tokio::test]
    async fn send_is_deferred_until_its_future_is_polled() {
        let bus = Arc::new(crate::engine::Local::new());
        let sender = crate::engine::conformance::cloudy(bus.clone(), "sender").await;
        let receiver = crate::engine::conformance::cloudy(bus, "receiver").await;
        let publisher = sender
            .publisher::<State>()
            .latched()
            .build()
            .expect("publisher");
        let mut subscriber = receiver.subscribe::<State>().expect("subscriber");

        let unpolled = publisher.send(State { x: 1 });
        assert!(lock(&publisher.core.last).is_none());
        // The ordered local bus delivers this sentinel after any earlier publication.
        publisher.send(State { x: 2 }).await.expect("sentinel");
        let message = tokio::time::timeout(Duration::from_secs(5), subscriber.recv())
            .await
            .expect("sample within patience")
            .expect("subscription open");
        assert_eq!(message.x, 2);
        assert_eq!(
            lock(&publisher.core.last)
                .as_ref()
                .map(|payload| payload.bytes().to_vec()),
            Some(State { x: 2 }.encode_to_vec())
        );
        drop(unpolled);
    }

    /// The fingerprint travels as 8 bytes little-endian, and anything else in the attachment is
    /// somebody else's — parsing it must not guess.
    #[test]
    fn fingerprint_is_eight_bytes_little_endian() {
        assert_eq!(fingerprint(None), None);
        let bytes = fingerprint(Some(State::SCHEMA_FINGERPRINT)).expect("State has a fingerprint");
        assert_eq!(bytes.len(), 8);
        assert_eq!(
            attachment_fingerprint(Some(&bytes)),
            Some(State::SCHEMA_FINGERPRINT)
        );

        assert_eq!(attachment_fingerprint(None), None);
        assert_eq!(attachment_fingerprint(Some(&[])), None);
        assert_eq!(attachment_fingerprint(Some(&[1, 2, 3])), None, "too short");
        assert_eq!(attachment_fingerprint(Some(&[0u8; 9])), None, "too long");
    }

    /// Matching fingerprints pass; missing, malformed, and mismatched metadata drop.
    #[test]
    fn schema_matches_and_missing_malformed_or_mismatched_metadata_drop() {
        let payload = State { x: 7 }.encode_to_vec();
        let good = sample(
            payload.clone(),
            fingerprint(Some(State::SCHEMA_FINGERPRINT)),
        );
        let mut warned = HashSet::new();
        assert_eq!(
            unwrap_sample::<State>(&good, "src".into(), &mut warned).map(|e| e.value),
            Some(State { x: 7 })
        );
        assert!(warned.is_empty());
        for attachment in [None, Some(vec![1, 2, 3]), fingerprint(Some(0xdead_beef))] {
            let bad = sample(payload.clone(), attachment);
            assert!(unwrap_sample::<State>(&bad, "src".into(), &mut warned).is_none());
            assert_eq!(warned.len(), 1, "warn once per source");
        }
    }

    /// A mismatch warns once per source, not once per sample — the log is the thing this protects.
    #[test]
    fn a_mismatching_source_is_warned_about_once() {
        let mut warned = HashSet::new();
        let bad = sample(State { x: 1 }.encode_to_vec(), fingerprint(Some(0x1234)));
        for _ in 0..3 {
            assert!(unwrap_sample::<State>(&bad, "src".into(), &mut warned).is_none());
        }
        assert_eq!(warned.len(), 1);
        let mut other = bad.clone();
        other.key.source = Some("other".into());
        assert!(unwrap_sample::<State>(&other, "other".into(), &mut warned).is_none());
        assert_eq!(warned.len(), 2, "each source is warned about separately");
    }

    /// An undecodable payload is skipped rather than killing the subscription — the bytes come off a
    /// bus anyone can write to.
    #[test]
    fn an_undecodable_payload_is_skipped() {
        let mut warned = HashSet::new();
        // A valid fingerprint with garbage behind it: the fingerprint check cannot catch this.
        let broken = sample(
            vec![0xff, 0xff, 0xff],
            fingerprint(Some(State::SCHEMA_FINGERPRINT)),
        );
        assert!(unwrap_sample::<State>(&broken, "src".into(), &mut warned).is_none());
        assert!(
            warned.is_empty(),
            "that is a decode failure, not a mismatch"
        );
    }

    /// `latest(n)` keeps the newest n and drops the oldest, as the default Fifo does at 256. A GUI
    /// reading a high-rate state at frame rate wants a small n, not a queue of old values.
    #[tokio::test]
    async fn ring_keeps_the_newest_and_drops_the_oldest() {
        let ring = Ring::new(2);
        for x in 1..=4i32 {
            ring.push(sample(State { x }.encode_to_vec(), None));
        }
        let mut got = Vec::new();
        for _ in 0..2 {
            let s = ring.pop(None, None).await.expect("sample").0;
            got.push(State::decode(s.payload.bytes()).unwrap().x);
        }
        assert_eq!(got, [3, 4], "the two newest, in order");
    }

    /// `pop` registers its waiter before looking at the queue, so a push racing with an empty read is
    /// never missed.
    #[tokio::test]
    async fn ring_pop_waits_for_a_later_push() {
        let ring = std::sync::Arc::new(Ring::new(4));
        let pusher = {
            let ring = std::sync::Arc::clone(&ring);
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                ring.push(sample(State { x: 9 }.encode_to_vec(), None));
            })
        };
        let s = ring.pop(None, None).await.expect("sample").0;
        assert_eq!(State::decode(s.payload.bytes()).unwrap().x, 9);
        pusher.await.unwrap();
    }
}
