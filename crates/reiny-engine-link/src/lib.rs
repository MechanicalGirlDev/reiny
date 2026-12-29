//! [`LinkEngine`] — a [`Host`] as reiny's [`Engine`].
//!
//! Across the link there is exactly one peer (an MCU). The types that peer declared in its Hello are
//! the entire world this engine shows, and the `Link` is run in bridge mode
//! ([`Host::bridge`](reiny_link::Host::bridge)) — declaring no types of its own and mirroring the
//! peer's declarations instead:
//!
//! | reiny | link |
//! | --- | --- |
//! | subscribe | Data uses the peer namespace and output port; the attachment is its Hello fingerprint |
//! | publish | Only a peer input whose exact source matches the sending output receives data |
//! | presence | derived from the peer's Hello: `@launch`, a token per PUB type, `@sub` per SUB type, `@service` per SERVE type. Disconnected retracts all of them. Our own tokens are local only (the peer never hears about them) |
//! | query (with payload) | `call_raw(hash(namespace, server port))` returns Reply / Error |
//! | query (no payload = latched) | the engine remembers the peer's most recent Data for LATCHED types and answers with it |
//! | respond | A Request goes only to its declared destination server. Dropping it sends `Error("no reply")` |
//!
//! Subscriber and responder callbacks run one at a time on a thread of the engine's own. One that
//! does not return holds up what is delivered after it, not the driver: that keeps what arrives,
//! within [`Host::recv`](reiny_link::Host::recv)'s limits, and replies to `query` do not wait in
//! that line. Presence watchers are different: they run under the engine's lock, so one that does
//! not return can block `query`, declarations and, once the peer is gone or no longer subscribes,
//! `put`; one that calls them can deadlock.
//!
//! See [`LinkEngine`] for what a sender can rely on.
//!
//! `Caps.attachment = false`: fingerprints travel in Hello, not arbitrary per-frame attachments.
//! Outgoing data and requests must supply a matching fingerprint before reaching the link.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use reiny_core::{CongestionControl, Qos};
use reiny_engine::{
    BoxFuture, Callback, Caps, EndpointSlot, Engine, Guard, Key, Presence, QueryCallback,
    QueryParams, RawPublisher, RawQuery, RawReplies, ReplyResult, Result, SERVICE_CHUNK, SUB_CHUNK,
    Sample, now_unix_ns,
};
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use reiny_link::wire::{self, flags};
use reiny_link::{CallError, Error, Host, HostEvent, PeerType};

/// The [`Engine`] on top of a [`Host`]. Wrap it in an `Arc` and pass it to
/// `RuntimeOptions::new`.
///
/// # What a sender can rely on
///
/// - `Ok` from `put` is no delivery receipt. The frame is queued for the peer that is connected
///   now, or there is none that subscribes (nobody connected included) and nothing is sent.
/// - A peer that falls silent counts as connected for about 3 s more (the link's timeout); what is
///   put meanwhile is lost.
/// - A command that must arrive is a `query` to a service of the peer: the reply is the receipt.
/// - A consumer more than about 1280 messages behind loses the oldest data of the endpoint with the
///   most waiting. The newest value of every endpoint is kept.
/// - `put` and `query` are checked against what the peer declares now, even while the callbacks
///   are behind.
/// - Requests of a peer that has restarted since are dropped if they have not been delivered to a
///   responder yet. One that has been delivered can still be executed (a server of the SDK keeps it
///   queued until `recv`); its reply is thrown away.
/// - Sending faster than the line carries fills the send buffer, and `put` and `query` fail. What
///   was accepted waits there first: up to about 1.4 s at 115200 baud and 16 s at 9600, plus what
///   the serial driver of the system buffers. Replies and pings go ahead of it.
/// - A stop command has no priority: it waits there like any other. Keep what you put below what
///   the line carries. A `put` that fails has sent nothing: do not ignore it, a `query` made right
///   after can still get through and find the peer acting on the old value. A `query` that times
///   out may still be executed, later. Have an emergency stop that does not depend on the link.
/// - A further Hello of the peer can come without a restart. What was accepted before it and has
///   not gone out may then be lost, and a warning is logged.
/// - A subscriber, responder or watcher that panics on the delivery thread ends the engine: the
///   link is closed so that the peer notices, and `put` fails. Start a new engine to go on.
pub struct LinkEngine {
    host: Arc<Host>,
    domain: String,
    state: Arc<Mutex<State>>,
    /// Set when a callback panicked and the link was closed.
    dead: Arc<AtomicBool>,
    /// Dropped with the engine, which ends [`run`].
    _stop: oneshot::Sender<()>,
}

type Shared<T> = Arc<dyn Fn(T) + Send + Sync>;
type Responder = Shared<Box<dyn RawQuery>>;

#[derive(Default)]
struct State {
    peer: Option<PeerInfo>,
    /// Shared so that a callback runs after the lock is released: it may block or
    /// publish, and neither may hold up `put`.
    subscribers: Vec<(u64, Key, Shared<Sample>)>,
    responders: Vec<(u64, Key, Responder)>,
    watchers: Vec<(u64, Key, Callback<Presence>)>,
    /// The tokens we declared. The peer never hears about them, but `alive` / `watch_alive` do.
    tokens: Vec<(u64, Key)>,
    /// The peer's most recent Data per LATCHED type (hash → sample). Answers payload-less queries.
    last: HashMap<u32, Sample>,
}

struct PeerInfo {
    id: String,
    types: Vec<PeerType>,
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

fn next_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The presence keys implied by the peer's Hello.
fn peer_keys(domain: &str, peer: &PeerInfo) -> Vec<Key> {
    let mut keys = vec![Key::module(domain, Some(&peer.id), "@launch")];
    for t in &peer.types {
        let topic = Key::output(domain, &peer.id, &t.port, &t.name);
        if t.flags & flags::PUB != 0 {
            keys.push(topic.clone());
        }
        // What the peer subscribes to is presence too: it is how the zenoh side's
        // `subscribers::<T>()` / `reiny topic list` can see what an MCU is listening for.
        if t.flags & flags::SUB != 0 {
            keys.push(Key::input(domain, &peer.id, &t.port, &t.name).with_chunk(SUB_CHUNK));
        }
        if t.flags & flags::SERVE != 0 {
            keys.push(topic.with_chunk(SERVICE_CHUNK));
        }
    }
    keys
}

fn fingerprint(schema: u64) -> Vec<u8> {
    schema.to_le_bytes().to_vec()
}

fn schema_of(attachment: Option<&[u8]>) -> Option<u64> {
    attachment
        .and_then(|a| a.try_into().ok())
        .map(u64::from_le_bytes)
}

const MISMATCH: &str = "link engine: missing or mismatching schema fingerprint";

impl State {
    fn emit(&self, event: &Presence) {
        self.emit_every([event.clone()]);
    }

    /// Tell every watcher every event, also after one of them has panicked; then panic again.
    fn emit_every(&self, events: impl IntoIterator<Item = Presence>) {
        let mut panicked = None;
        for event in events {
            let key = match &event {
                Presence::Joined(k) | Presence::Left(k) => k,
            };
            for (_, pattern, cb) in &self.watchers {
                if pattern.matches(key)
                    && let Err(panic) = catch_unwind(AssertUnwindSafe(|| cb(event.clone())))
                {
                    panicked.get_or_insert(panic);
                }
            }
        }
        if let Some(panic) = panicked {
            resume_unwind(panic);
        }
    }

    /// Every key currently up (our own tokens plus the peer's Hello).
    fn alive_keys(&self, domain: &str) -> Vec<Key> {
        let mut keys: Vec<Key> = self.tokens.iter().map(|(_, k)| k.clone()).collect();
        if let Some(peer) = &self.peer {
            keys.extend(peer_keys(domain, peer));
        }
        keys
    }
}

impl LinkEngine {
    /// Start running `host`. `domain` is the same one the `ModuleContext` above uses (a link has no domain
    /// of its own). Call it inside a tokio runtime.
    #[must_use]
    pub fn spawn(host: Host, domain: &str) -> Self {
        let host = Arc::new(host);
        let state = Arc::new(Mutex::new(State::default()));
        let (stop, stopped) = oneshot::channel();
        // A thread of its own: a callback may block, and on a runtime worker it
        // would take the driver, and with it every send, down with it.
        let runtime = Handle::current();
        let events = Arc::downgrade(&host);
        let (their_domain, their_state) = (domain.to_string(), Arc::clone(&state));
        let dead: Arc<AtomicBool> = Arc::default();
        let their_dead = Arc::clone(&dead);
        std::thread::spawn(move || {
            let delivery = AssertUnwindSafe(|| {
                run(&runtime, &events, stopped, &their_domain, &their_state);
            });
            if catch_unwind(delivery).is_err() {
                close(&events, &their_dead, &their_domain, &their_state);
            }
        });
        Self {
            host,
            domain: domain.to_string(),
            state,
            dead,
            _stop: stop,
        }
    }

    /// The [`Host`] inside.
    #[must_use]
    pub fn host(&self) -> &Host {
        &self.host
    }

    /// The connected peer's namespace and negotiated ports, if its Hello has arrived.
    #[must_use]
    pub fn peer(&self) -> Option<(String, Vec<PeerType>)> {
        self.host.peer()
    }

    fn guard(&self, slot: Slot, id: u64) -> Guard {
        Box::new(LinkGuard {
            state: Arc::clone(&self.state),
            slot,
            id,
        })
    }
}

fn type_of(key: &Key) -> Result<&str> {
    key.ty.as_deref().ok_or_else(|| {
        anyhow::anyhow!("link engine: key '{key}' names no type (all-types keys are not supported)")
    })
}

fn endpoint_of(key: &Key) -> Result<u32> {
    type_of(key)?;
    anyhow::ensure!(
        matches!(key.endpoint, Some(EndpointSlot::Output(_))),
        "link engine: an exact output endpoint is required"
    );
    let namespace = key
        .source
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("link engine: an exact namespace is required"))?;
    let port = key
        .port()
        .ok_or_else(|| anyhow::anyhow!("link engine: an output port is required"))?;
    Ok(wire::endpoint_hash(namespace, port))
}

/// Hand the host's events to the callbacks until the engine is dropped or the driver stops.
///
/// A subscriber callback is called without holding the host, so one that never returns does not
/// keep the link alive once the engine and its publishers are gone. A responder callback that never
/// returns does: its query holds the host for the reply.
fn run(
    runtime: &Handle,
    events: &Weak<Host>,
    mut stopped: oneshot::Receiver<()>,
    domain: &str,
    state: &Mutex<State>,
) {
    let _context = runtime.enter(); // callbacks may spawn
    while let Some(host) = events.upgrade() {
        let event = runtime.block_on(async {
            tokio::select! {
                biased;
                _ = &mut stopped => None,
                event = host.recv_in_session() => Some(event),
            }
        });
        let Some(event) = event else {
            return; // the engine was dropped
        };
        let Some((session, event)) = event else {
            break;
        };
        match event {
            HostEvent::Connected { id, types } => {
                if Key::module(domain, Some(&id), "@launch")
                    .validate()
                    .is_err()
                    || types.iter().any(|t| {
                        Key::output(domain, &id, &t.port, &t.name)
                            .validate()
                            .is_err()
                            || wire::endpoint_hash(&id, &t.port) != t.hash
                    })
                {
                    tracing::warn!(%id, "link: peer Hello has an invalid namespace or type identity");
                    drop_peer(domain, state);
                    continue;
                }
                let mut st = lock(state);
                let old = st
                    .peer
                    .take()
                    .map(|p| peer_keys(domain, &p))
                    .unwrap_or_default();
                let info = PeerInfo { id, types };
                let new = peer_keys(domain, &info);
                st.peer = Some(info);
                st.last.clear();
                let left = old.iter().filter(|k| !new.contains(k)).cloned();
                let joined = new.iter().filter(|k| !old.contains(k)).cloned();
                st.emit_every(left.map(Presence::Left).chain(joined.map(Presence::Joined)));
            }
            HostEvent::Disconnected => drop_peer(domain, state),
            HostEvent::Data { hash, payload, .. } => {
                drop(host);
                deliver_data(domain, state, hash, payload);
            }
            HostEvent::Request {
                hash, seq, payload, ..
            } => deliver_request(&host, session, domain, state, hash, seq, payload),
        }
    }
    // The driver stopped: the transport hit EOF or an error, so the peer is gone even though no
    // `Disconnected` (which is the link's own silence timer) was ever reported. Retract its presence
    // here too, or watchers would keep believing in a peer nothing can reach.
    drop_peer(domain, state);
}

/// A callback panicked and took the delivery thread with it. The link goes down too: a peer that
/// still saw a healthy host would never act on the loss of communication.
fn close(events: &Weak<Host>, dead: &AtomicBool, domain: &str, state: &Mutex<State>) {
    dead.store(true, Ordering::Release);
    // First: whoever answers `@stop` here learns of the end before anything else happens.
    let responders = std::mem::take(&mut lock(state).responders);
    let _ = catch_unwind(AssertUnwindSafe(|| drop(responders)));
    if let Some(host) = events.upgrade() {
        host.abort();
    }
    retract(domain, state);
    // Last, and caught: a log that cannot be written is one of the things that panics in a
    // callback, and one that blocks must find nothing left to do on this thread.
    let _ = catch_unwind(|| tracing::error!("link: a callback panicked; closing the link"));
}

/// Tell the watchers that the peer is gone.
fn retract(domain: &str, state: &Mutex<State>) {
    let mut st = lock(state);
    let Some(peer) = st.peer.take() else {
        return;
    };
    st.last.clear();
    for key in peer_keys(domain, &peer) {
        for (_, pattern, cb) in &st.watchers {
            if pattern.matches(&key) {
                // One that panics again must not keep the others from hearing it.
                let _ = catch_unwind(AssertUnwindSafe(|| cb(Presence::Left(key.clone()))));
            }
        }
    }
}

/// Hand the peer's data to the matching subscribers. Only [`run`] calls this, so each subscriber
/// sees the arrival order although the lock is released before the callbacks.
fn deliver_data(domain: &str, state: &Mutex<State>, hash: u32, payload: Vec<u8>) {
    let mut st = lock(state);
    let Some(peer) = &st.peer else {
        return;
    };
    let Some(t) = peer
        .types
        .iter()
        .find(|t| t.hash == hash && t.flags & flags::PUB != 0)
    else {
        return;
    };
    let sample = Sample {
        key: Key::output(domain, &peer.id, &t.port, &t.name),
        payload,
        attachment: Some(fingerprint(t.schema)),
        timestamp: now_unix_ns(),
    };
    if t.flags & flags::LATCHED != 0 {
        st.last.insert(hash, sample.clone());
    }
    let matching: Vec<_> = st
        .subscribers
        .iter()
        .filter(|(_, pattern, _)| pattern.matches(&sample.key))
        .map(|(.., cb)| Arc::clone(cb))
        .collect();
    drop(st);
    for cb in matching {
        cb(sample.clone());
    }
}

fn deliver_request(
    host: &Arc<Host>,
    session: u64,
    domain: &str,
    state: &Mutex<State>,
    hash: u32,
    seq: u8,
    payload: Vec<u8>,
) {
    let st = lock(state);
    let Some(peer) = &st.peer else {
        return;
    };
    let Some(t) = peer.types.iter().find(|t| {
        t.flags & flags::CALLS != 0
            && t.sources
                .iter()
                .any(|(namespace, port)| wire::endpoint_hash(namespace, port) == hash)
    }) else {
        let _ = host.reply_err_raw_in_session(session, seq, hash, "undeclared source");
        return;
    };
    let Some((namespace, port)) = t.sources.first() else {
        return;
    };
    let pattern = Key::output(domain, namespace, port, &t.name);
    let Some((_, _, cb)) = st.responders.iter().find(|(_, k, _)| *k == pattern) else {
        let _ = host.reply_err_raw_in_session(session, seq, hash, "no such service");
        return;
    };
    let cb = Arc::clone(cb);
    let query = Box::new(LinkQuery {
        host: Arc::clone(host),
        session,
        seq,
        hash,
        key: pattern,
        payload: Some(payload),
        attachment: fingerprint(t.schema),
        response: t.response.clone(),
        answered: false,
    });
    drop(st);
    cb(query);
}

/// Forget the peer and retract every presence key its Hello implied.
fn drop_peer(domain: &str, state: &Mutex<State>) {
    let mut st = lock(state);
    if let Some(peer) = st.peer.take() {
        st.last.clear();
        st.emit_every(peer_keys(domain, &peer).into_iter().map(Presence::Left));
    }
}

impl Engine for LinkEngine {
    fn id(&self) -> &'static str {
        "link"
    }

    fn caps(&self) -> Caps {
        Caps {
            wildcard_source: true,
            liveliness: true,
            query: true,
            attachment: true,
            congestion_control: false,
        }
    }

    fn publisher(&self, key: &Key, qos: &Qos) -> Result<Box<dyn RawPublisher>> {
        key.validate()?;
        anyhow::ensure!(
            qos.congestion_control == CongestionControl::BackendDefault,
            "link engine: explicit congestion control is unsupported; a full send buffer returns an error"
        );
        anyhow::ensure!(
            key.domain == self.domain && key.chunk.is_none() && !key.is_verbatim_type(),
            "link engine: key '{key}' is not a data topic in domain '{}'",
            self.domain
        );
        Ok(Box::new(LinkPublisher {
            dead: Arc::clone(&self.dead),
            host: Arc::clone(&self.host),
            state: Arc::clone(&self.state),
            key: key.clone(),
            hash: endpoint_of(key)?,
        }))
    }

    fn subscribe(&self, key: &Key, on_sample: Callback<Sample>) -> Result<Guard> {
        key.validate()?;
        let id = next_id();
        lock(&self.state)
            .subscribers
            .push((id, key.clone(), Arc::from(on_sample)));
        Ok(self.guard(Slot::Subscriber, id))
    }

    fn declare_alive(&self, key: &Key) -> Result<Guard> {
        key.validate()?;
        let id = next_id();
        let mut st = lock(&self.state);
        st.tokens.push((id, key.clone()));
        st.emit(&Presence::Joined(key.clone()));
        Ok(self.guard(Slot::Token, id))
    }

    fn alive(&self, key: &Key, _timeout: Duration) -> BoxFuture<'_, Result<Vec<Key>>> {
        if let Err(error) = key.validate() {
            return Box::pin(std::future::ready(Err(error)));
        }
        let keys: Vec<Key> = lock(&self.state)
            .alive_keys(&self.domain)
            .into_iter()
            .filter(|k| key.matches(k))
            .collect();
        Box::pin(std::future::ready(Ok(keys)))
    }

    fn watch_alive(&self, key: &Key, on_event: Callback<Presence>) -> Result<Guard> {
        key.validate()?;
        let id = next_id();
        let mut st = lock(&self.state);
        // Replay what is already declared as Joined first (zenoh's `history(true)`).
        for alive in st.alive_keys(&self.domain) {
            if key.matches(&alive) {
                on_event(Presence::Joined(alive));
            }
        }
        st.watchers.push((id, key.clone(), on_event));
        Ok(self.guard(Slot::Watcher, id))
    }

    fn respond(&self, key: &Key, on_query: QueryCallback) -> Result<Guard> {
        key.validate()?;
        let id = next_id();
        // A closed link holds no responder: its callback goes at once.
        let callback = Arc::from(on_query);
        let mut st = lock(&self.state);
        if !self.dead.load(Ordering::Acquire) {
            st.responders.push((id, key.clone(), callback));
        }
        drop(st);
        Ok(self.guard(Slot::Responder, id))
    }

    fn query(&self, key: &Key, params: QueryParams) -> Result<Box<dyn RawReplies>> {
        key.validate()?;
        let ty = type_of(key)?.to_string();
        let hash = endpoint_of(key)?;
        let Some(payload) = params.payload else {
            // A latched query: the engine is holding the peer's most recent value.
            let hit = lock(&self.state)
                .last
                .get(&hash)
                .filter(|s| key.matches(&s.key))
                .cloned();
            return Ok(Box::new(Ready(hit.map(Ok))));
        };
        let peer_id = lock(&self.state).peer.as_ref().map(|p| p.id.clone());
        let Some(peer_id) = peer_id else {
            return Ok(Box::new(Ready(None)));
        };
        let port = key
            .port()
            .ok_or_else(|| anyhow::anyhow!("missing output port"))?
            .to_string();
        let peer_key = Key::output(&self.domain, &peer_id, &port, &ty);
        if !key.matches(&peer_key) {
            return Ok(Box::new(Ready(None))); // wrong namespace, domain or chunk: no replies
        }
        let host = Arc::clone(&self.host);
        let domain = self.domain.clone();
        let (tx, rx) = oneshot::channel();
        // Queue the request before returning, so that one that cannot be sent is an error here.
        let schema = schema_of(params.attachment.as_deref());
        let pending = match host.start_call_raw_as(hash, &ty, schema, &payload) {
            Ok(pending) => pending,
            Err(CallError::NoPeerService) => return Ok(Box::new(Ready(None))),
            Err(CallError::Link(Error::SchemaMismatch)) => anyhow::bail!(MISMATCH),
            Err(e) => anyhow::bail!("link: request not sent: {e}"),
        };
        tokio::spawn(async move {
            let result = match pending.wait(params.timeout).await {
                Ok((schema, bytes)) => Some(Ok(Sample {
                    key: Key::output(&domain, &peer_id, &port, &ty),
                    payload: bytes,
                    attachment: Some(schema.to_le_bytes().to_vec()),
                    timestamp: now_unix_ns(),
                })),
                Err(CallError::Remote(message)) => Some(Err(message.into_bytes())),
                Err(CallError::Busy) => Some(Err(reiny_link::BUSY.as_bytes().to_vec())),
                // No replies. Listed, so that a new kind of failure has to be placed here.
                Err(
                    CallError::Timeout
                    | CallError::Closed
                    | CallError::NoPeerService
                    | CallError::Decode(_)
                    | CallError::Link(_),
                ) => None,
            };
            let _ = tx.send(result);
        });
        Ok(Box::new(Once { rx: Some(rx) }))
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[derive(Clone, Copy)]
enum Slot {
    Subscriber,
    Responder,
    Watcher,
    Token,
}

struct LinkGuard {
    state: Arc<Mutex<State>>,
    slot: Slot,
    id: u64,
}

impl Drop for LinkGuard {
    fn drop(&mut self) {
        let mut st = lock(&self.state);
        match self.slot {
            Slot::Subscriber => st.subscribers.retain(|(i, ..)| *i != self.id),
            Slot::Responder => st.responders.retain(|(i, ..)| *i != self.id),
            Slot::Watcher => st.watchers.retain(|(i, ..)| *i != self.id),
            Slot::Token => {
                if let Some(pos) = st.tokens.iter().position(|(i, _)| *i == self.id) {
                    let (_, key) = st.tokens.remove(pos);
                    st.emit(&Presence::Left(key));
                }
            }
        }
    }
}

struct LinkPublisher {
    key: Key,
    host: Arc<Host>,
    state: Arc<Mutex<State>>,
    dead: Arc<AtomicBool>,
    hash: u32,
}

impl LinkPublisher {
    /// Whether the peer the callbacks know of subscribes to this output.
    fn has_subscriber(&self) -> bool {
        lock(&self.state).peer.as_ref().is_some_and(|p| {
            p.types.iter().any(|t| {
                t.flags & flags::SUB != 0
                    && t.name == self.key.ty.as_deref().unwrap_or("")
                    && t.sources.iter().any(|(namespace, port)| {
                        self.key.source.as_deref() == Some(namespace.as_str())
                            && self.key.port() == Some(port.as_str())
                    })
            })
        })
    }
}

impl RawPublisher for LinkPublisher {
    fn put(&self, payload: Vec<u8>, attachment: Option<Vec<u8>>) -> Result<()> {
        anyhow::ensure!(
            !self.dead.load(Ordering::Acquire),
            "link: a callback panicked and the link was closed, not sent"
        );
        // Against the peer the driver knows now, not the one the callbacks have got to.
        let ty = self.key.ty.as_deref().unwrap_or("");
        let schema = schema_of(attachment.as_deref());
        let sent = self
            .host
            .send_raw_as(self.hash, ty, schema, &payload)
            .map_err(|e| match e {
                Error::SchemaMismatch => anyhow::anyhow!(MISMATCH),
                e => anyhow::anyhow!("link: {e}"),
            })?;
        // A subscriber the callbacks still believe in: it is gone, and the news is on its way.
        anyhow::ensure!(
            sent || !self.has_subscriber(),
            "link: the peer is gone or no longer subscribes, not sent"
        );
        Ok(())
    }
}

const ENDED: &str = "link: the peer has started a new session since this request; reply discarded";

struct LinkQuery {
    host: Arc<Host>,
    /// The peer's session the request came in.
    session: u64,
    seq: u8,
    hash: u32,
    key: Key,
    payload: Option<Vec<u8>>,
    attachment: Vec<u8>,
    response: Option<(String, u64)>,
    answered: bool,
}

impl RawQuery for LinkQuery {
    fn key(&self) -> &Key {
        &self.key
    }

    fn payload(&self) -> Option<&[u8]> {
        self.payload.as_deref()
    }

    fn attachment(&self) -> Option<&[u8]> {
        Some(&self.attachment)
    }

    fn reply(
        mut self: Box<Self>,
        key: &Key,
        payload: Vec<u8>,
        attachment: Option<Vec<u8>>,
    ) -> Result<()> {
        let schema = attachment
            .as_deref()
            .and_then(|a| a.try_into().ok())
            .map(u64::from_le_bytes)
            .ok_or_else(|| anyhow::anyhow!("link reply requires a schema fingerprint"))?;
        anyhow::ensure!(
            *key == self.key,
            "link reply must preserve its destination server endpoint"
        );
        anyhow::ensure!(
            self.response
                .as_ref()
                .is_some_and(|(_, expected)| *expected == schema),
            "link response fingerprint mismatch"
        );
        let sent = self
            .host
            .reply_raw_in_session(self.session, self.seq, self.hash, schema, &payload)
            .map_err(|e| anyhow::anyhow!("link: {e}"))?;
        self.answered = true;
        anyhow::ensure!(sent, ENDED);
        Ok(())
    }

    fn reply_err(mut self: Box<Self>, message: Vec<u8>) -> Result<()> {
        let message = String::from_utf8_lossy(&message);
        let sent = self
            .host
            .reply_err_raw_in_session(self.session, self.seq, self.hash, &message)
            .map_err(|e| anyhow::anyhow!("link: {e}"))?;
        self.answered = true;
        anyhow::ensure!(sent, ENDED);
        Ok(())
    }
}

impl Drop for LinkQuery {
    fn drop(&mut self) {
        // A link has no finalize: a request dropped without an answer, or whose answer could not
        // be sent, is turned into an error so the peer is not left waiting (the counterpart of
        // zenoh's "no replies = NoReply").
        if !self.answered
            && let Err(error) =
                self.host
                    .reply_err_raw_in_session(self.session, self.seq, self.hash, "no reply")
        {
            tracing::warn!(%error, key = %self.key, "link: no reply could not be sent; the caller times out");
        }
    }
}

/// A reply stream that ends after the one (or zero) result it already holds.
struct Ready(Option<ReplyResult>);

impl RawReplies for Ready {
    fn next(&mut self) -> BoxFuture<'_, Option<ReplyResult>> {
        Box::pin(std::future::ready(self.0.take()))
    }
}

/// A reply stream that yields `call_raw`'s single result and ends. Cancel-safe (the receiver is
/// polled through `&mut`).
struct Once {
    rx: Option<oneshot::Receiver<Option<ReplyResult>>>,
}

impl RawReplies for Once {
    fn next(&mut self) -> BoxFuture<'_, Option<ReplyResult>> {
        Box::pin(async move {
            let rx = self.rx.as_mut()?;
            let result = rx.await.ok().flatten();
            self.rx = None;
            result
        })
    }
}
