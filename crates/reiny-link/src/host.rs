//! [`Host`] — the driver that runs a [`Link`] over a [`Transport`] on tokio.
//!
//! `Link` is sans-I/O, so on the host side this is what supplies the I/O and the clock: receive →
//! `feed` → `next`, a send request → `drain_frame` → `transport.exchange`, and a `tick` every
//! 100 ms. Reading does not wait for writing: the line may carry less than the application sends.
//! Callers `send` / `call` by type and take what arrives out of `recv`.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use prost::Message;
use reiny_core::{MessageType, Service, StaticPort};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::link::{Error, Event, Link};
use crate::transport::{Moved, Transport};
use crate::wire::{self, flags};

mod backlog;
use backlog::Backlog;

/// Events between the driver and [`Host::recv`]: what a consumer that is only a little behind
/// absorbs before anything waits in the [`Backlog`] (or can be dropped there).
const CHANNEL: usize = 256;

/// The `Link` used on a host: heap buffers, up to 64 types, 4 KiB frames.
pub type HostLink = Link<Vec<u8>, 64, 4096>;

impl HostLink {
    /// Build one at the host's default sizes (16 KiB for each of the two buffers).
    pub fn host(id: &str, ports: &'static [StaticPort]) -> Result<Self, Error> {
        Self::new(id, ports, vec![0; 16 * 1024], vec![0; 16 * 1024])
    }
}

/// A type the peer declared in its Hello, with its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerType {
    /// See [`wire::endpoint_hash`].
    pub hash: u32,
    /// `MessageType::TYPE_NAME`.
    pub name: String,
    /// Declared port name, independent of its payload type.
    pub port: String,
    /// Response FQN and fingerprint for an RPC port.
    pub response: Option<(String, u64)>,
    /// Exact declared source endpoint pairs.
    pub sources: Vec<(String, String)>,
    /// The OR of [`wire::flags`].
    pub flags: u8,
    /// The peer's `MessageType::SCHEMA_FINGERPRINT`.
    pub schema: u64,
}

/// What [`Host::recv`] reports. Reply / Error are consumed internally by [`Host::call`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostEvent {
    /// The peer's Hello. Re-send latched types here.
    ///
    /// The first one, or the peer restarting. A further one can also come without a restart, when
    /// the peer says Hello twice: what was accepted for sending before it and has not gone out
    /// may then be lost, and a warning is logged.
    Connected {
        /// The peer's id.
        id: String,
        /// The types the peer declared.
        types: Vec<PeerType>,
    },
    /// Nothing has been received for too long.
    Disconnected,
    /// Data of a subscribed type. Turn it into a type with [`HostEvent::decode`].
    Data {
        /// The sending output endpoint hash.
        hash: u32,
        /// The payload type name.
        name: String,
        /// The addressed endpoint namespace.
        namespace: String,
        /// The addressed output/server port.
        port: String,
        /// The negotiated message fingerprint.
        schema: u64,
        /// The running counter.
        seq: u8,
        /// The prost bytes.
        payload: Vec<u8>,
    },
    /// A Request for a served type. Pass `seq` to [`Host::reply`] / [`Host::reply_err`].
    Request {
        /// The destination server endpoint hash.
        hash: u32,
        /// The payload type name.
        name: String,
        /// The addressed endpoint namespace.
        namespace: String,
        /// The addressed output/server port.
        port: String,
        /// The negotiated request fingerprint.
        schema: u64,
        /// The correlation id.
        seq: u8,
        /// The prost bytes.
        payload: Vec<u8>,
    },
}

impl HostEvent {
    /// Decode against the negotiated FQN and fingerprint of this named endpoint.
    #[must_use]
    pub fn decode<T: MessageType + Message + Default>(&self) -> Option<T> {
        match self {
            Self::Data {
                name,
                schema,
                payload,
                ..
            }
            | Self::Request {
                name,
                schema,
                payload,
                ..
            } if name == T::TYPE_NAME && *schema == T::SCHEMA_FINGERPRINT => {
                T::decode(payload.as_slice()).ok()
            }
            _ => None,
        }
    }
}

/// A [`Host::call`] failure.
#[derive(Debug)]
pub enum CallError {
    /// The peer does not serve that request type (which includes not being connected).
    NoPeerService,
    /// No response arrived before the deadline.
    Timeout,
    /// The receiving side did not keep up and refused the request: the request queue of a server
    /// is full. An answer of exactly [`BUSY`](crate::BUSY) reads as this. Sending it again is not
    /// safe in general: with several servers, another may have executed it.
    Busy,
    /// The peer answered with `reply_err`.
    Remote(String),
    /// The response does not decode as `Response`.
    Decode(prost::DecodeError),
    /// A link-layer failure (a full send buffer, say).
    Link(Error),
    /// The driver stopped (the transport hit EOF or an error).
    Closed,
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoPeerService => f.write_str("peer does not serve this request type"),
            Self::Timeout => f.write_str("timed out waiting for a reply"),
            Self::Busy => f.write_str("the request queue of the server is full"),
            Self::Remote(m) => write!(f, "peer replied with error: {m}"),
            Self::Decode(e) => write!(f, "undecodable reply: {e}"),
            Self::Link(e) => write!(f, "link: {e}"),
            Self::Closed => f.write_str("link driver has stopped"),
        }
    }
}

impl std::error::Error for CallError {}

struct PendingCall {
    token: Arc<()>,
    reply: oneshot::Sender<Result<Vec<u8>, String>>,
}
type Pending = Arc<Mutex<HashMap<(u32, u8), PendingCall>>>;
struct CallReservation {
    link: Arc<Mutex<HostLink>>,
    pending: Pending,
    hash: u32,
    seq: u8,
    token: Arc<()>,
}
impl Drop for CallReservation {
    fn drop(&mut self) {
        // Same lock order as request registration and receive conversion.
        let mut link = lock(&self.link);
        let mut pending = lock(&self.pending);
        if pending
            .get(&(self.hash, self.seq))
            .is_some_and(|call| Arc::ptr_eq(&call.token, &self.token))
        {
            pending.remove(&(self.hash, self.seq));
            link.cancel_request(self.hash, self.seq);
        }
    }
}

/// A request that is queued and not answered yet. Dropping it gives the correlation id back.
///
/// Internal to `reiny-engine-link`: may change in any release.
#[doc(hidden)]
#[must_use = "dropping it gives up on the reply"]
pub struct PendingReply {
    rx: oneshot::Receiver<Result<Vec<u8>, String>>,
    _reservation: CallReservation,
}

impl PendingReply {
    /// Wait for the response. Returns the response fingerprint and prost bytes, unchecked.
    pub async fn wait(self, timeout: Duration) -> Result<(u64, Vec<u8>), CallError> {
        let Self { rx, _reservation } = self;
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(bytes))) => {
                let schema = bytes
                    .get(..8)
                    .and_then(|b| b.try_into().ok())
                    .map(u64::from_le_bytes)
                    .ok_or(CallError::Link(Error::SchemaMismatch))?;
                Ok((schema, bytes[8..].to_vec()))
            }
            Ok(Ok(Err(message))) if message == crate::BUSY => Err(CallError::Busy),
            Ok(Ok(Err(message))) => Err(CallError::Remote(message)),
            Ok(Err(_)) => Err(CallError::Closed),
            Err(_) => Err(CallError::Timeout),
        }
    }
}

type Peer = Arc<Mutex<Option<(String, Vec<PeerType>)>>>;

/// The host side of one link. Dropping it stops the driver too.
///
/// Every method takes `&self`, so it can be shared through an `Arc` (the one `recv` consumer is
/// serialized by a tokio mutex).
pub struct Host {
    link: Arc<Mutex<HostLink>>,
    wake: Arc<Notify>,
    events: tokio::sync::Mutex<mpsc::Receiver<(u64, HostEvent)>>,
    /// Counts the peer's sessions. The driver changes it while it holds the link.
    session: Arc<AtomicU64>,
    pending: Pending,
    peer: Peer,
    task: JoinHandle<io::Result<()>>,
}

impl Host {
    /// Run the transport adapter used by `reiny-engine-link`.
    ///
    /// This host has no application ports; typed application operations are refused.
    pub fn bridge<T: Transport + 'static>(id: &str, transport: T) -> Result<Self, Error> {
        Ok(Self::spawn(
            HostLink::host(id, &[])?.into_bridge(),
            transport,
        ))
    }

    /// Start running `link` over `transport`.
    pub fn spawn<T: Transport + 'static>(mut link: HostLink, transport: T) -> Self {
        link.keep_calls_for_caller();
        link.prioritize();
        let link = Arc::new(Mutex::new(link));
        let wake = Arc::new(Notify::new());
        let (tx, events) = mpsc::channel(CHANNEL);
        let session: Arc<AtomicU64> = Arc::default();
        let pending: Pending = Arc::default();
        let peer: Peer = Arc::default();
        let task = tokio::spawn(drive(
            Arc::clone(&link),
            transport,
            Arc::clone(&wake),
            tx,
            Arc::clone(&pending),
            Arc::clone(&peer),
            Arc::clone(&session),
        ));
        Self {
            link,
            wake,
            events: tokio::sync::Mutex::new(events),
            session,
            pending,
            peer,
            task,
        }
    }

    /// The next event, or `None` once the driver has stopped. Cancel-safe (no event pulled from the
    /// channel is ever held across an await point).
    ///
    /// The driver does not wait for this to be called: it keeps sending, pinging and reading, so
    /// sends and [`Host::call`] work however far behind the consumer is. Nor do sends hold reading
    /// up (with a transport of your own, see [`Transport::exchange`]): what is sent faster than the
    /// line carries waits in the send buffer, and is refused with [`Error::Full`] once that is
    /// full. Replies and pings go ahead of the data waiting there.
    ///
    /// Up to 256 + 1024 data events wait; beyond that the oldest one of the endpoint with the most
    /// waiting is dropped and a warning logged, so the newest value of every endpoint arrives.
    /// Requests beyond 64 more are answered with the error [`BUSY`](crate::BUSY).
    ///
    /// A [`HostEvent::Connected`] or [`HostEvent::Disconnected`] ends the peer's session: requests
    /// of an ended one that still wait are not handed out.
    pub async fn recv(&self) -> Option<HostEvent> {
        self.recv_in_session().await.map(|(_, event)| event)
    }

    /// [`Host::recv`] with the number of the peer's session at the time the event moved into the
    /// channel. Only for a [`HostEvent::Request`] is that the session it arrived in, which is what
    /// [`Host::reply_raw_in_session`] wants.
    ///
    /// Internal to `reiny-engine-link`: may change in any release.
    #[doc(hidden)]
    pub async fn recv_in_session(&self) -> Option<(u64, HostEvent)> {
        let mut events = self.events.lock().await;
        loop {
            let (session, event) = events.recv().await?;
            if !matches!(event, HostEvent::Request { .. })
                || session == self.session.load(Ordering::Acquire)
            {
                return Some((session, event));
            }
            tracing::warn!("link: a request of the peer's ended session is discarded");
        }
    }

    /// Send the type `T`. `Ok(false)` if the peer does not subscribe to it.
    ///
    /// `Ok(true)` means queued behind what was accepted before: a stop command has no priority.
    /// [`Error::Full`] means not sent. Do not ignore it: a call made right after can still get
    /// through, and the peer would then act on the old value. Keep what you send below what the
    /// line carries, and have an emergency stop that does not depend on the link.
    pub fn send<T: MessageType + Message>(&self, name: &str, msg: &T) -> Result<bool, Error> {
        let sent = lock(&self.link).send(name, msg)?;
        self.wake.notify_one();
        Ok(sent)
    }

    /// The pre-encoded form of [`Host::send`] (type hash + prost bytes).
    ///
    /// For engine implementations, which carry already encoded payloads.
    /// `hash` alone names the type: no schema fingerprint is checked.
    pub fn send_raw(&self, hash: u32, payload: &[u8]) -> Result<bool, Error> {
        let sent = lock(&self.link).send_raw(hash, payload)?;
        self.wake.notify_one();
        Ok(sent)
    }

    /// [`Host::send_raw`] for a payload already encoded as `name` with the fingerprint `schema`,
    /// checked against the peer's current Hello while the frame is queued. `Ok(false)` if the peer
    /// does not subscribe to `name` from this endpoint, [`Error::SchemaMismatch`] if it does with
    /// another fingerprint (`None` matches none).
    ///
    /// Internal to `reiny-engine-link`: may change in any release.
    #[doc(hidden)]
    pub fn send_raw_as(
        &self,
        hash: u32,
        name: &str,
        schema: Option<u64>,
        payload: &[u8],
    ) -> Result<bool, Error> {
        let sent = {
            let mut link = lock(&self.link);
            match link.peer_schema(hash, flags::SUB, name) {
                None => return Ok(false),
                Some(expected) if schema != Some(expected) => return Err(Error::SchemaMismatch),
                Some(_) => link.send_raw(hash, payload)?,
            }
        };
        self.wake.notify_one();
        Ok(sent)
    }

    /// Send the request type `S` and wait for the response.
    ///
    /// The request waits behind what was accepted for sending before it. A call that times out
    /// may still be executed, later.
    pub async fn call<S: Service>(
        &self,
        name: &str,
        req: &S,
        timeout: Duration,
    ) -> Result<S::Response, CallError> {
        let hash = lock(&self.link)
            .request_hash::<S>(name)
            .map_err(CallError::Link)?;
        let (schema, bytes) = self.call_raw(hash, req.encode_to_vec(), timeout).await?;
        if schema != S::Response::SCHEMA_FINGERPRINT {
            return Err(CallError::Link(Error::SchemaMismatch));
        }
        S::Response::decode(bytes.as_slice()).map_err(CallError::Decode)
    }

    /// The pre-encoded form of [`Host::call`]. Returns the response fingerprint and prost bytes.
    ///
    /// For engine implementations, which carry already encoded payloads.
    /// The response fingerprint is returned unchecked: the caller compares it.
    pub async fn call_raw(
        &self,
        hash: u32,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> Result<(u64, Vec<u8>), CallError> {
        self.start_call_raw(hash, &payload)?.wait(timeout).await
    }

    /// Queue a request now and wait for its response later: the first half of
    /// [`Host::call_raw`].
    fn start_call_raw(&self, hash: u32, payload: &[u8]) -> Result<PendingReply, CallError> {
        self.queue_call(lock(&self.link), hash, payload)
    }

    /// Queue a request already encoded as `name` with the fingerprint `schema`, checked like
    /// [`Host::send_raw_as`] against the server's current declaration, and wait for its response
    /// later.
    ///
    /// Internal to `reiny-engine-link`: may change in any release.
    #[doc(hidden)]
    pub fn start_call_raw_as(
        &self,
        hash: u32,
        name: &str,
        schema: Option<u64>,
        payload: &[u8],
    ) -> Result<PendingReply, CallError> {
        let link = lock(&self.link);
        match link.peer_schema(hash, flags::SERVE, name) {
            None => Err(CallError::NoPeerService),
            Some(expected) if schema != Some(expected) => {
                Err(CallError::Link(Error::SchemaMismatch))
            }
            Some(_) => self.queue_call(link, hash, payload),
        }
    }

    fn queue_call(
        &self,
        mut link: MutexGuard<'_, HostLink>,
        hash: u32,
        payload: &[u8],
    ) -> Result<PendingReply, CallError> {
        let (tx, rx) = oneshot::channel();
        let token = Arc::new(());
        let seq = {
            // Queuing the request and registering it in `pending` happen under the same lock — if
            // the driver got to send it and take the reply in between, the reply would arrive
            // before the registration and be thrown away.
            let seq = link.request_raw(hash, payload).map_err(|e| match e {
                Error::NoPeerService => CallError::NoPeerService,
                e => CallError::Link(e),
            })?;
            let previous = lock(&self.pending).insert(
                (hash, seq),
                PendingCall {
                    token: Arc::clone(&token),
                    reply: tx,
                },
            );
            debug_assert!(previous.is_none(), "Link reserved a live correlation id");
            drop(link);
            seq
        };
        let reservation = CallReservation {
            link: Arc::clone(&self.link),
            pending: Arc::clone(&self.pending),
            hash,
            seq,
            token,
        };
        self.wake.notify_one();
        Ok(PendingReply {
            rx,
            _reservation: reservation,
        })
    }

    /// [`Host::reply_raw`] for a request that [`Host::recv_in_session`] gave with `session`.
    /// `Ok(false)` if that session is over: the reply is thrown away, because the peer's new
    /// session may use the same `seq` for another request.
    ///
    /// Internal to `reiny-engine-link`: may change in any release.
    #[doc(hidden)]
    pub fn reply_raw_in_session(
        &self,
        session: u64,
        seq: u8,
        hash: u32,
        schema: u64,
        payload: &[u8],
    ) -> Result<bool, Error> {
        {
            let mut link = lock(&self.link);
            if session != self.session.load(Ordering::Acquire) {
                return Ok(false);
            }
            link.reply_raw(seq, hash, schema, payload)?;
        }
        self.wake.notify_one();
        Ok(true)
    }

    /// The error form of [`Host::reply_raw_in_session`].
    ///
    /// Internal to `reiny-engine-link`: may change in any release.
    #[doc(hidden)]
    pub fn reply_err_raw_in_session(
        &self,
        session: u64,
        seq: u8,
        hash: u32,
        message: &str,
    ) -> Result<bool, Error> {
        {
            let mut link = lock(&self.link);
            if session != self.session.load(Ordering::Acquire) {
                return Ok(false);
            }
            link.reply_err_raw(seq, hash, message)?;
        }
        self.wake.notify_one();
        Ok(true)
    }

    /// Answer a [`HostEvent::Request`].
    ///
    /// This and the other `reply` methods cannot tell whether the peer has restarted since the
    /// request.
    pub fn reply<S: Service>(&self, name: &str, seq: u8, resp: &S::Response) -> Result<(), Error> {
        lock(&self.link).reply::<S>(name, seq, resp)?;
        self.wake.notify_one();
        Ok(())
    }

    /// The pre-encoded form of [`Host::reply`]. `hash` is the *request* type's.
    ///
    /// For engine implementations, which carry already encoded payloads.
    /// `schema` and `payload` are sent as given, unchecked.
    pub fn reply_raw(&self, seq: u8, hash: u32, schema: u64, payload: &[u8]) -> Result<(), Error> {
        lock(&self.link).reply_raw(seq, hash, schema, payload)?;
        self.wake.notify_one();
        Ok(())
    }

    /// Answer a [`HostEvent::Request`] with an error.
    pub fn reply_err<S: Service>(&self, name: &str, seq: u8, message: &str) -> Result<(), Error> {
        lock(&self.link).reply_err::<S>(name, seq, message)?;
        self.wake.notify_one();
        Ok(())
    }

    /// The type-hash form of [`Host::reply_err`].
    ///
    /// For engine implementations, which carry already encoded payloads.
    /// No schema fingerprint is involved.
    pub fn reply_err_raw(&self, seq: u8, hash: u32, message: &str) -> Result<(), Error> {
        lock(&self.link).reply_err_raw(seq, hash, message)?;
        self.wake.notify_one();
        Ok(())
    }

    /// Whether the peer is connected.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        lock(&self.link).is_connected()
    }

    /// The connected peer's id and types (from its most recent Hello).
    #[must_use]
    pub fn peer(&self) -> Option<(String, Vec<PeerType>)> {
        lock(&self.peer).clone()
    }

    /// The `Link` inside. For statistics ([`Link::stats`]) and as an escape hatch to operations that
    /// are not mirrored here.
    #[must_use]
    pub fn link(&self) -> &Mutex<HostLink> {
        &self.link
    }

    /// Stop the driver: the transport is closed and the link disconnected. Dropping the `Host` does
    /// the same.
    pub fn abort(&self) {
        self.task.abort();
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

#[allow(clippy::cast_possible_truncation)] // Link's clock is u32 ms and is expected to wrap
fn now_ms(start: Instant) -> u32 {
    start.elapsed().as_millis() as u32
}

/// The driver itself. Returns on transport EOF / error, or when the `Host` is dropped (the event
/// receiver disappears).
///
/// It never waits for the consumer of the events: what does not fit the channel waits in the
/// [`Backlog`].
async fn drive<T: Transport>(
    link: Arc<Mutex<HostLink>>,
    mut transport: T,
    wake: Arc<Notify>,
    events: mpsc::Sender<(u64, HostEvent)>,
    pending: Pending,
    peer: Peer,
    session: Arc<AtomicU64>,
) -> io::Result<()> {
    // Also when the task is aborted or panics.
    let _down = LinkDown {
        link: Arc::clone(&link),
        peer: Arc::clone(&peer),
        session: Arc::clone(&session),
    };
    let mut backlog = Backlog::new(session);
    let result = exchange(
        &link,
        &mut transport,
        &wake,
        &events,
        &pending,
        &peer,
        &mut backlog,
    )
    .await;
    // Nothing can be sent any more: from here on a send says so and a new call is refused.
    {
        let mut l = lock(&link);
        l.disconnect();
        backlog.end_session();
    }
    // What was received before the end is still delivered.
    while let Some(event) = backlog.pop() {
        if events.send((backlog.session(), event)).await.is_err() {
            break;
        }
    }
    result
}

/// Dropped with the driver: nothing is sent any more, and the link says so.
struct LinkDown {
    link: Arc<Mutex<HostLink>>,
    peer: Peer,
    session: Arc<AtomicU64>,
}

impl Drop for LinkDown {
    fn drop(&mut self) {
        let mut link = lock(&self.link);
        link.disconnect();
        self.session.fetch_add(1, Ordering::Release);
        *lock(&self.peer) = None;
    }
}

async fn exchange<T: Transport>(
    link: &Mutex<HostLink>,
    transport: &mut T,
    wake: &Notify,
    events: &mpsc::Sender<(u64, HostEvent)>,
    pending: &Pending,
    peer: &Peer,
    backlog: &mut Backlog,
) -> io::Result<()> {
    let start = Instant::now();
    let mut rx = vec![0u8; 16 * 1024];
    // One frame at a time: what goes next is chosen when the line is ready for it.
    let mut tx = vec![0u8; HostLink::MAX_ENCODED];
    let (mut len, mut sent) = (0, 0);
    let mut receive_first = false;
    let mut ticker = tokio::time::interval(Duration::from_millis(100));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tick(link, now_ms(start), events, pending, peer, backlog);
        if sent == len {
            len = lock(link).drain_frame(&mut tx).unwrap_or(0);
            sent = 0;
        }
        receive_first = !receive_first;
        let moved = {
            let io = transport.exchange(&tx[sent..len], &mut rx, receive_first);
            tokio::pin!(io);
            // `io` is left pending only while there is nothing to write: a write under way may not
            // be given up.
            loop {
                tokio::select! {
                    moved = &mut io => break Some(moved?),
                    permit = events.reserve(), if !backlog.is_empty() => {
                        let Ok(permit) = permit else {
                            return Ok(()); // the Host was dropped
                        };
                        if let Some(event) = backlog.pop() {
                            permit.send((backlog.session(), event));
                        }
                    }
                    () = wake.notified(), if sent == len => break None,
                    _ = ticker.tick() => {
                        if sent == len {
                            break None; // the next round ticks, and sends what that queues
                        }
                        tick(link, now_ms(start), events, pending, peer, backlog);
                    }
                }
            }
        };
        match moved {
            Some(Moved::Sent(n)) => sent += n,
            Some(Moved::Received(0)) if !T::DATAGRAM => return Ok(()), // EOF
            Some(Moved::Received(n)) => {
                let mut l = lock(link);
                l.set_clock(now_ms(start));
                let mut rest = &rx[..n];
                while !rest.is_empty() {
                    let accepted = l.feed(rest);
                    rest = &rest[accepted..];
                    collect(&mut l, events, pending, peer, backlog);
                    if accepted == 0 {
                        break; // next() did not free anything: the frame is longer than the buffer
                    }
                }
            }
            None => {}
        }
    }
}

/// Advance the link's clock and take out what it has to report.
fn tick(
    link: &Mutex<HostLink>,
    now_ms: u32,
    events: &mpsc::Sender<(u64, HostEvent)>,
    pending: &Pending,
    peer: &Peer,
    backlog: &mut Backlog,
) {
    let mut l = lock(link);
    if let Some(ev) = l.tick(now_ms)
        && let Some(ev) = convert(&l, ev, pending, peer)
    {
        offer(&mut l, ev, events, backlog);
    }
    collect(&mut l, events, pending, peer, backlog);
    drop(l);
    backlog.report();
}

/// Queue an event and move what fits into the channel.
fn offer(
    l: &mut HostLink,
    event: HostEvent,
    events: &mpsc::Sender<(u64, HostEvent)>,
    backlog: &mut Backlog,
) {
    // What was queued for a session that has ended does not go to the next one. A peer that says
    // Hello again while connected: the `Link` has seen to it.
    if matches!(event, HostEvent::Disconnected) {
        l.discard_queued();
    }
    if let Some((hash, seq)) = backlog.push(event) {
        // A full send buffer leaves the peer to its own timeout; the refusal is counted anyway.
        let _ = l.reply_err_raw(seq, hash, crate::BUSY);
    }
    while !backlog.is_empty() {
        let Ok(permit) = events.try_reserve() else {
            break;
        };
        if let Some(event) = backlog.pop() {
            permit.send((backlog.session(), event));
        }
    }
}

fn collect(
    l: &mut HostLink,
    events: &mpsc::Sender<(u64, HostEvent)>,
    pending: &Pending,
    peer: &Peer,
    backlog: &mut Backlog,
) {
    while let Some(ev) = l.next() {
        if let Some(ev) = convert(l, ev, pending, peer) {
            offer(l, ev, events, backlog);
        }
    }
}

/// Copy a `Link` event into a shape that can be handed out. Reply / Error go to whoever is waiting
/// in `call` and disappear here.
fn convert(l: &HostLink, ev: Event, pending: &Pending, peer: &Peer) -> Option<HostEvent> {
    match ev {
        Event::Connected(f) => {
            let hello = wire::hello_parse(l.payload(&f)).ok()?;
            let types: Vec<PeerType> = hello
                .entries()
                .map(|e| PeerType {
                    hash: e.hash,
                    name: e.name.to_string(),
                    port: e.port.to_string(),
                    response: e.response.map(|r| (r.name.to_string(), r.schema)),
                    sources: e
                        .sources
                        .iter()
                        .map(|s| (s.namespace.to_string(), s.port.to_string()))
                        .collect(),
                    flags: e.flags,
                    schema: e.schema,
                })
                .collect();
            let id = hello.id.to_string();
            *lock(peer) = Some((id.clone(), types.clone()));
            Some(HostEvent::Connected { id, types })
        }
        // Cannot happen: `spawn` keeps every call for its caller.
        Event::Unanswered { .. } => None,
        Event::Disconnected => {
            *lock(peer) = None;
            lock(pending).clear();
            Some(HostEvent::Disconnected)
        }
        Event::Data(f) => Some(HostEvent::Data {
            hash: f.hash,
            name: l.frame_contract(&f)?.0.to_string(),
            namespace: l.frame_address(&f)?.namespace.to_string(),
            port: l.frame_address(&f)?.port.to_string(),
            schema: l.frame_contract(&f)?.1,
            seq: f.seq,
            payload: l.payload(&f).to_vec(),
        }),
        Event::Request(f) => Some(HostEvent::Request {
            hash: f.hash,
            name: l.frame_contract(&f)?.0.to_string(),
            namespace: l.frame_address(&f)?.namespace.to_string(),
            port: l.frame_address(&f)?.port.to_string(),
            schema: l.frame_contract(&f)?.1,
            seq: f.seq,
            payload: l.payload(&f).to_vec(),
        }),
        Event::Reply(f) => {
            if let Some(call) = lock(pending).remove(&(f.hash, f.seq)) {
                let _ = call.reply.send(Ok(l.payload(&f).to_vec()));
            }
            None
        }
        Event::Error(f) => {
            if let Some(call) = lock(pending).remove(&(f.hash, f.seq)) {
                let _ = call.reply.send(Err(l.error_message(&f).to_string()));
            }
            None
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests may fail by panicking
mod tests {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    struct A {
        #[prost(int32, tag = "1")]
        v: i32,
    }
    impl MessageType for A {
        const TYPE_NAME: &'static str = "HostA";
        const SCHEMA_FINGERPRINT: u64 = 0xa;
        const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct B {
        #[prost(int32, tag = "1")]
        v: i32,
    }
    impl MessageType for B {
        const TYPE_NAME: &'static str = "HostB";
        const SCHEMA_FINGERPRINT: u64 = 0xb;
        const DESCRIPTOR: Option<reiny_core::Descriptor> = None;
    }

    fn data(hash: u32, payload: Vec<u8>) -> HostEvent {
        HostEvent::Data {
            hash,
            name: A::TYPE_NAME.into(),
            namespace: "sender".into(),
            port: "state".into(),
            schema: A::SCHEMA_FINGERPRINT,
            seq: 0,
            payload,
        }
    }

    /// `decode` is keyed on the type hash, not on whether the bytes happen to parse. `A` and `B`
    /// have identical wire shapes, so without the hash check the wrong type would decode cleanly —
    /// exactly the silent corruption the type-as-address rule exists to prevent.
    #[test]
    fn decode_matches_on_the_type_hash() {
        let ev = data(wire::type_hash(A::TYPE_NAME), A { v: 7 }.encode_to_vec());
        assert_eq!(ev.decode::<A>(), Some(A { v: 7 }));
        assert_eq!(ev.decode::<B>(), None, "decoded as the wrong type");

        // A Request decodes the same way; the other two events carry no payload at all.
        let req = HostEvent::Request {
            hash: wire::endpoint_hash("sender", "state"),
            name: A::TYPE_NAME.into(),
            namespace: "sender".into(),
            port: "state".into(),
            schema: A::SCHEMA_FINGERPRINT,
            seq: 3,
            payload: A { v: 1 }.encode_to_vec(),
        };
        assert_eq!(req.decode::<A>(), Some(A { v: 1 }));
        assert_eq!(HostEvent::Disconnected.decode::<A>(), None);
        assert_eq!(
            HostEvent::Connected {
                id: "x".into(),
                types: vec![],
            }
            .decode::<A>(),
            None
        );
    }

    /// Undecodable bytes are `None`, not a panic — the payload comes off a wire that anything can
    /// write to.
    #[test]
    fn decode_rejects_garbage_payloads() {
        let ev = data(wire::type_hash(A::TYPE_NAME), vec![0xff, 0xff, 0xff]);
        assert_eq!(ev.decode::<A>(), None);
    }

    #[test]
    fn decode_rejects_another_fingerprint_for_the_same_type_hash() {
        let ev = HostEvent::Data {
            hash: wire::endpoint_hash("sender", "state"),
            name: A::TYPE_NAME.into(),
            namespace: "sender".into(),
            port: "state".into(),
            schema: A::SCHEMA_FINGERPRINT + 1,
            seq: 0,
            payload: A { v: 7 }.encode_to_vec(),
        };
        assert_eq!(ev.decode::<A>(), None);
    }

    const PEER_PORTS: &[StaticPort] = &[StaticPort {
        name: "command",
        direction: reiny_core::PortDirection::Input,
        ty: A::TYPE_NAME,
        schema: A::SCHEMA_FINGERPRINT,
        sources: &[reiny_core::StaticEndpointAddress {
            namespace: "bridge",
            port: "command",
        }],
        response: None,
    }];

    const NEW_PEER_PORTS: &[StaticPort] = &[StaticPort {
        name: "command",
        direction: reiny_core::PortDirection::Input,
        ty: B::TYPE_NAME,
        schema: B::SCHEMA_FINGERPRINT,
        sources: &[reiny_core::StaticEndpointAddress {
            namespace: "bridge",
            port: "command",
        }],
        response: None,
    }];

    /// A peer that has just started, so its first bytes are a Hello that asks for an ack.
    fn booted<T: MessageType>(ports: &'static [StaticPort]) -> HostLink {
        let mut peer = HostLink::host("mcu", ports).unwrap();
        peer.subscribes::<T>("command").unwrap();
        peer
    }

    /// What the driver does with the bytes of `peer`.
    fn exchange_with(bridge: &mut HostLink, peer: &mut HostLink, backlog: &mut Backlog) {
        let (events, _rx) = mpsc::channel(CHANNEL);
        let mut bytes = vec![0; 4096];
        let n = peer.drain(&mut bytes);
        bridge.feed(&bytes[..n]);
        collect(
            bridge,
            &events,
            &Pending::default(),
            &Peer::default(),
            backlog,
        );
    }

    /// The kinds of the frames the link would send.
    fn queued(link: &mut HostLink) -> Vec<wire::Kind> {
        let mut bytes = vec![0; 16 * 1024];
        let n = link.drain(&mut bytes);
        bytes[..n]
            .split_mut(|&b| b == wire::DELIMITER)
            .filter(|frame| !frame.is_empty())
            .map(|frame| {
                let len = wire::decode_in_place(frame).unwrap();
                wire::parse(&frame[..len]).unwrap().0.kind
            })
            .collect()
    }

    #[test]
    fn a_new_session_takes_nothing_queued_for_the_old_one() {
        use wire::Kind;
        let hash = wire::endpoint_hash("bridge", "command");
        let mut backlog = Backlog::default();
        let mut bridge = HostLink::host("bridge", &[]).unwrap().into_bridge();
        bridge.prioritize(); // as `Host::spawn` does
        exchange_with(&mut bridge, &mut booted::<A>(PEER_PORTS), &mut backlog);
        let _ = queued(&mut bridge);

        // The same firmware restarts.
        assert!(bridge.send_raw(hash, b"data").unwrap());
        bridge
            .reply_raw(0, hash, A::SCHEMA_FINGERPRINT, b"reply")
            .unwrap();
        bridge.reply_err_raw(1, hash, "error").unwrap();
        exchange_with(&mut bridge, &mut booted::<A>(PEER_PORTS), &mut backlog);
        assert_eq!(queued(&mut bridge), [Kind::Hello]);

        // Another firmware: the link goes down first, and nothing queued before that is sent.
        assert!(bridge.send_raw(hash, b"data").unwrap());
        exchange_with(&mut bridge, &mut booted::<B>(NEW_PEER_PORTS), &mut backlog);
        assert_eq!(queued(&mut bridge), []);
    }

    /// Every `CallError` says which of the failures it is; `Timeout` and `NoPeerService` in
    /// particular are what callers branch on, and both are reported by different code paths.
    #[test]
    fn call_errors_describe_themselves() {
        assert!(CallError::Timeout.to_string().contains("timed out"));
        assert!(CallError::Busy.to_string().contains("queue"));
        assert!(
            CallError::NoPeerService
                .to_string()
                .contains("does not serve")
        );
        assert_eq!(
            CallError::Remote("refused".into()).to_string(),
            "peer replied with error: refused"
        );
        assert!(CallError::Closed.to_string().contains("stopped"));
        assert!(
            CallError::Link(Error::Full)
                .to_string()
                .contains("tx buffer full")
        );
    }
}
