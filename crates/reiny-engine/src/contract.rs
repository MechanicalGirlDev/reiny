//! Backend-independent transport operations and their declaration and I/O handles.

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use crate::Result;
use crate::delivery::{Delivery, Payload, Sample};
use crate::key::Key;
use reiny_core::Qos;

/// A `Send` boxed future.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
/// A callback an engine invokes. Called from the engine's thread, hence `Send + Sync`.
pub type Callback<T> = Box<dyn Fn(T) + Send + Sync>;
/// A declaration handle. Dropping it undeclares.
pub type Guard = Box<dyn Any + Send + Sync>;
/// One reply to a query. `Err` carries what the other side passed to `reply_err`.
pub type ReplyResult = std::result::Result<Sample, Vec<u8>>;
/// A query reply that may retain native payload ownership.
pub type DeliveryResult = std::result::Result<Delivery, Vec<u8>>;
/// The callback handed to [`Engine::respond`].
pub type QueryCallback = Callback<Box<dyn RawQuery>>;

/// A liveliness join or leave.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Presence {
    /// A token went up on this key (existing ones also arrive right after `watch_alive`).
    Joined(Key),
    /// A token went down (dropped, or the whole process did).
    Left(Key),
}

/// What an engine can do. reiny turns anything missing into a build-time error.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)] // it is a set of flags, not a state machine
pub struct Caps {
    /// subscribe / alive / watch with `source: None` (every publisher). A point-to-point link has none.
    pub wildcard_source: bool,
    /// `declare_alive` / `alive` / `watch_alive` (presence).
    pub liveliness: bool,
    /// `respond` / `query` (latched / services / `@schema`).
    pub query: bool,
    /// A sample can carry an attachment (the fingerprint check). Without it the check passes everything.
    pub attachment: bool,
    /// Both explicit `Drop` and `Block` congestion policies can be enforced.
    /// `BackendDefault` is always accepted and makes no congestion guarantee.
    pub congestion_control: bool,
}

impl Caps {
    /// Everything.
    pub const ALL: Caps = Caps {
        wildcard_source: true,
        liveliness: true,
        query: true,
        attachment: true,
        congestion_control: true,
    };
}

/// The arguments to [`Engine::query`].
#[derive(Clone, Debug)]
pub struct QueryParams {
    /// The request itself. `None` is a latched query (payload presence is what tells it from a service).
    pub payload: Option<Vec<u8>>,
    /// The request type's fingerprint.
    pub attachment: Option<Vec<u8>>,
    /// Past this, the engine closes the reply stream.
    pub timeout: Duration,
}

/// What reiny asks of the bus underneath. Five operations: publish / subscribe / liveliness (three) / queryable + get.
pub trait Engine: Send + Sync + 'static {
    /// The name a deployment calls this engine by. A binary given `--engine` compares it
    /// before anything is opened. A wrapper reports the engine it wraps.
    fn id(&self) -> &str;

    /// The features it has.
    fn caps(&self) -> Caps;

    /// Declare a publisher on `key` (a concrete key).
    /// Reject explicit congestion control when [`Caps::congestion_control`] is false.
    fn publisher(&self, key: &Key, qos: &Qos) -> Result<Box<dyn RawPublisher>>;

    /// Call `on_sample` for every sample matching `key` (a pattern).
    fn subscribe(&self, key: &Key, on_sample: Callback<Sample>) -> Result<Guard>;

    /// Subscribe on the same ordered path, optionally preserving native payloads.
    /// Byte-only engines need no override.
    fn subscribe_delivery(&self, key: &Key, on_sample: Callback<Delivery>) -> Result<Guard> {
        self.subscribe(key, Box::new(move |sample| on_sample(sample.into())))
    }

    /// Raise a presence token on `key` (a concrete key). It falls with the handle, or with the process.
    fn declare_alive(&self, key: &Key) -> Result<Guard>;

    /// The tokens standing on `key` (a pattern). Past `timeout`, return what it has.
    fn alive(&self, key: &Key, timeout: Duration) -> BoxFuture<'_, Result<Vec<Key>>>;

    /// Stream joins / leaves of `key`'s (a pattern) tokens to `on_event`. Existing ones come first as `Joined`.
    fn watch_alive(&self, key: &Key, on_event: Callback<Presence>) -> Result<Guard>;

    /// Answer queries on `key` (a concrete key) through `on_query`. Dropping one unanswered finalizes it.
    /// `on_query`'s type is [`QueryCallback`].
    ///
    /// Hold `on_query` as long as the guard: the SDK takes its drop for the loss of the transport,
    /// so an engine that returns `Ok` and drops it ends a module at its start.
    fn respond(&self, key: &Key, on_query: QueryCallback) -> Result<Guard>;

    /// Fire a query at every responder matching `key` (a pattern).
    fn query(&self, key: &Key, params: QueryParams) -> Result<Box<dyn RawReplies>>;

    /// The downcast door. `cloudy.engine().as_any().downcast_ref::<Local>()`.
    fn as_any(&self) -> &dyn Any;
}

/// The send side [`Engine::publisher`] returns.
pub trait RawPublisher: Send + Sync {
    /// Send one item. Under `Block` it may block until the send path clears.
    /// Success does not promise delivery or retransmission.
    fn put(&self, payload: Vec<u8>, attachment: Option<Vec<u8>>) -> Result<()>;

    /// Publish once, preserving native ownership when supported.
    /// The default encodes and delegates to the existing byte path.
    fn put_payload(&self, payload: Payload, attachment: Option<Vec<u8>>) -> Result<()> {
        self.put(payload.into_bytes(), attachment)
    }
}

/// A received query. Consume it with [`RawQuery::reply`] / [`RawQuery::reply_err`], or drop it to finalize.
pub trait RawQuery: Send {
    /// The query's key (which may be a pattern).
    fn key(&self) -> &Key;
    /// The request itself. `None` is a latched query.
    fn payload(&self) -> Option<&[u8]>;
    /// The request's attachment.
    fn attachment(&self) -> Option<&[u8]>;
    /// Reply on `key` (the answering side's concrete key).
    fn reply(
        self: Box<Self>,
        key: &Key,
        payload: Vec<u8>,
        attachment: Option<Vec<u8>>,
    ) -> Result<()>;
    /// Reply once with an optional shared payload; byte-only engines encode it.
    fn reply_payload(
        self: Box<Self>,
        key: &Key,
        payload: Payload,
        attachment: Option<Vec<u8>>,
    ) -> Result<()> {
        self.reply(key, payload.into_bytes(), attachment)
    }
    /// Answer with an error. The caller receives `Err(message)`.
    fn reply_err(self: Box<Self>, message: Vec<u8>) -> Result<()>;
}

/// The stream of replies to an [`Engine::query`].
pub trait RawReplies: Send {
    /// The next reply. `None` once every responder finalized or `timeout` passed. **Cancel-safe**.
    fn next(&mut self) -> BoxFuture<'_, Option<ReplyResult>>;

    /// The next reply with native ownership when supported. **Cancel-safe**.
    fn next_delivery(&mut self) -> BoxFuture<'_, Option<DeliveryResult>> {
        Box::pin(async move { self.next().await.map(|reply| reply.map(Delivery::from)) })
    }
}
