//! Typed request/response through exact declared output endpoints.
//!
//! ```text
//! server : respond  reiny/v3/<domain>/<namespace>/@out/<port>/<Req>
//! client : query    the exact configured server endpoint
//! presence: <server-key>/@service
//! ```
//!
//! It is the same key shape as publishing, so exact endpoint addressing and presence
//! ([`crate::ModuleContext::servers`] / [`crate::ModuleContext::watch_servers`]) work through the same machinery as pub/sub.
//! It can even share a key with a latched publisher (`pubsub.rs`) — they are told apart by **whether
//! there is a payload**: a latched subscriber's `get` carries none, a service call always does.
//!
//! Correlation, timeouts and "dropped without answering = no replies" belong to the engine's query, so
//! all reiny adds is encode / decode and the fingerprint check.

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;

use crate::bus_metadata::declare_schema;
use crate::deferred_log;
use crate::engine::{Engine, Guard, Key, RawQuery};
use crate::shutdown::Shutdown;
use crate::{MessageType, Result, Service};

mod raw;
use raw::{ClientCore, ServerCore};
pub use raw::{DeclaredRequest, DeclaredRpcClient, DeclaredRpcServer};

/// The same as zenoh's `get` default.
pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
/// How far behind our own deadline the engine's query deadline is put (so our timer fires first).
const ENGINE_TIMEOUT_MARGIN: Duration = Duration::from_secs(1);
/// How many received requests are buffered. The same as zenoh's default queryable channel.
const QUERY_CAPACITY: usize = 256;

// ---------------------------------------------------------------------------
// server
// ---------------------------------------------------------------------------

/// A typed server obtained from [`crate::ModuleContext::rpc_server`].
///
/// It holds 256 requests that [`RpcServer::recv`] has not taken. A further one is answered at
/// once with `busy` (the caller gets [`CallError::Busy`]) and is never handed to the handler.
///
/// A queued request stays queued when its caller gives up, and can be executed long after that.
/// A server that moves something should check the age of a command: put its time or a deadline
/// into the request, and look at it before acting.
///
/// Dropping it drops the liveliness token too, and [`crate::ModuleContext::watch_servers`] reports a `Left`.
pub struct RpcServer<S> {
    core: ServerCore,
    /// The `@schema` queryable, declared only when the request / response have a `DESCRIPTOR` (merely held).
    _schema: Vec<Guard>,
    _marker: PhantomData<S>,
    _lease: Option<Guard>,
}

impl<S: Service> RpcServer<S> {
    pub(crate) fn declare(engine: &dyn Engine, shutdown: Shutdown, key: &Key) -> Result<Self> {
        let core = ServerCore::declare(
            engine,
            shutdown,
            key,
            S::SCHEMA_FINGERPRINT,
            S::Response::SCHEMA_FINGERPRINT,
        )?;
        // `reiny service call` needs both descriptors to translate between JSON and proto.
        let mut schema = Vec::new();
        for descriptor in [S::DESCRIPTOR, S::Response::DESCRIPTOR]
            .into_iter()
            .flatten()
        {
            schema.push(declare_schema(engine, key, descriptor)?);
        }
        tracing::debug!(key = %key, "service declared");
        Ok(Self {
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

    /// Wait for the next request. `None` on shutdown or once the channel ends.
    ///
    /// The request may have waited in the queue, and its caller may have given up long ago; see
    /// [`RpcServer`].
    ///
    /// A request that does not decode is warned about and skipped (the caller gets a `reply_err`).
    /// **A fingerprint mismatch is a `reply_err` too** — dropping it silently, as a subscription would,
    /// would leave the caller misreading "no replies" as "no server". A payload-less query (a latched
    pub async fn recv(&mut self) -> Option<Request<S>> {
        loop {
            let request = self.core.recv().await?;
            match S::decode(request.payload()) {
                Ok(value) => {
                    return Some(Request {
                        value,
                        raw: request,
                    });
                }
                Err(e) => {
                    tracing::warn!(ty = S::TYPE_NAME, error = %e, "skipping undecodable request");
                    if let Err(error) = request.reject(format!("undecodable request: {e}")) {
                        tracing::warn!(%error, "reply_err failed");
                    }
                }
            }
        }
    }
}

fn reply_err(query: Box<dyn RawQuery>, message: String) {
    let key = query.key().clone();
    if let Err(e) = query.reply_err(message.into_bytes()) {
        deferred_log::write(move || {
            tracing::warn!(key = %key, error = %e, "reply_err failed");
        });
    }
}

/// A received request. Consume it with either [`Request::reply`] or [`Request::reply_err`].
///
/// Dropping it without calling either makes the engine finalize the query, and the caller receives a
/// [`CallError::NoReply`] — forgetting to answer never turns into a hang.
pub struct Request<S: Service> {
    /// The decoded request itself.
    pub value: S,
    raw: DeclaredRequest,
}

// Replies stay lazy futures, even though no engine today has an await point in them.
impl<S: Service> Request<S> {
    /// Send the reply. With an `S::Response::SCHEMA_FINGERPRINT`, the fingerprint rides in the attachment.
    pub async fn reply(self, response: S::Response) -> Result<()> {
        self.raw.reply(response.encode_to_vec()).await
    }

    /// Answer with an error. The caller receives this string as [`CallError::Remote`].
    ///
    /// Exactly `busy` is what a full queue sends, and reads as [`CallError::Busy`]; answer it
    /// only for a request you did not carry out.
    pub async fn reply_err(self, message: impl Into<String>) -> Result<()> {
        self.raw.reply_err(message).await
    }
}

// ---------------------------------------------------------------------------
// client
// ---------------------------------------------------------------------------

/// A typed client opened through [`crate::ModuleContext::rpc_client`]. It borrows no `ModuleContext`, so it can live in a struct.
pub struct RpcClient<S> {
    core: ClientCore,
    timeout: Duration,
    exact_target: bool,
    _marker: PhantomData<S>,
    _lease: Option<Guard>,
}

impl<S: Service> RpcClient<S> {
    pub(crate) fn gated(mut self, gate: Shutdown) -> Self {
        self.core.gate = gate;
        self
    }

    pub(crate) fn declare(engine: Arc<dyn Engine>, key: Key, lease: Guard) -> Self {
        Self {
            _lease: Some(lease),
            ..Self::new(engine, key, DEFAULT_TIMEOUT, true)
        }
    }

    pub(crate) fn new(
        engine: Arc<dyn Engine>,
        key: Key,
        timeout: Duration,
        exact_target: bool,
    ) -> Self {
        Self {
            core: ClientCore {
                engine,
                key,
                request_schema: S::SCHEMA_FINGERPRINT,
                response_schema: S::Response::SCHEMA_FINGERPRINT,
                gate: Shutdown::default(),
            },
            timeout,
            exact_target,
            _marker: PhantomData,
            _lease: None,
        }
    }

    /// Send the request and wait for the reply.
    pub async fn call(&self, request: S) -> std::result::Result<S::Response, CallError> {
        self.call_with_timeout(request, self.timeout).await
    }

    /// Call once with an explicit wait budget shared with declared encoded clients.
    /// Dropping the future after dispatch abandons observation, not server execution.
    /// A request still queued at the server when the caller times out **can still be executed**.
    /// A full queue answers [`CallError::Busy`].
    pub async fn call_with_timeout(
        &self,
        request: S,
        timeout: Duration,
    ) -> std::result::Result<S::Response, CallError> {
        let sample = self
            .core
            .call(request.encode_to_vec(), timeout, self.exact_target)
            .await?;
        S::Response::decode(sample.payload.as_slice()).map_err(CallError::Decode)
    }
}

/// A [`RpcClient::call`] failure. `Remote` / `NoReply` / `Busy` are kept apart because callers do branch on
/// "there is no server" versus "the server refused" (whether to enable a GUI button, say).
#[derive(Debug)]
pub enum CallError {
    /// Not one reply arrived: no server, or a server that dropped the request without answering.
    NoReply,
    /// No reply before the timeout.
    Timeout,
    /// The receiving side was not keeping up and refused the request: a server holding 256
    /// requests it has not received, or a link host whose application does not take its events.
    /// A handler that itself answers `busy` reads the same.
    ///
    /// **Sending it again is not safe in general.** With several servers on one key, the refusal
    /// of a full one can arrive although another has executed the request. Retry, after a delay,
    /// only what may run twice or what has a single server.
    Busy,
    /// The server called [`Request::reply_err`]. The payload is the string it passed.
    Remote(String),
    /// The reply's fingerprint differs from `Response::SCHEMA_FINGERPRINT`.
    Schema {
        /// Our own `Response::SCHEMA_FINGERPRINT`.
        expected: u64,
        /// The fingerprint that rode on the reply.
        received: u64,
    },
    /// A response omitted its required schema fingerprint or carried malformed metadata.
    MissingSchema,
    /// The reply does not decode as `Response`.
    Decode(prost::DecodeError),
    /// An engine-layer error.
    Engine(anyhow::Error),
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoReply => write!(f, "no reply (no server, or the server dropped the request)"),
            Self::Timeout => write!(f, "timed out waiting for a reply"),
            Self::Busy => write!(f, "the request queue of the server is full"),
            Self::Remote(msg) => write!(f, "server replied with error: {msg}"),
            Self::Schema { expected, received } => write!(
                f,
                "response schema fingerprint mismatch: expected {expected:016x}, received {received:016x}"
            ),
            Self::MissingSchema => write!(f, "response has no schema fingerprint"),
            Self::Decode(e) => write!(f, "undecodable response: {e}"),
            Self::Engine(e) => write!(f, "engine: {e}"),
        }
    }
}

impl std::error::Error for CallError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Decode(e) => Some(e),
            Self::Engine(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)] // tests may fail by panicking
mod tests {
    use super::*;

    /// The engine's deadline has to sit **behind** ours, or the engine's expiry (which looks exactly
    /// like "no replies") would win the race and a timeout would be reported as `NoReply`.
    #[test]
    fn our_deadline_fires_before_the_engine_one() {
        assert!(ENGINE_TIMEOUT_MARGIN > Duration::ZERO);
        for timeout in [
            Duration::from_millis(1),
            Duration::from_secs(1),
            DEFAULT_TIMEOUT,
        ] {
            assert!(timeout < timeout + ENGINE_TIMEOUT_MARGIN);
        }
    }

    /// Every variant says which failure it is. `NoReply` and `Remote` in particular are what callers
    /// branch on, so neither may read as the other.
    #[test]
    fn call_errors_describe_themselves() {
        assert!(CallError::NoReply.to_string().contains("no reply"));
        assert!(CallError::Timeout.to_string().contains("timed out"));
        assert!(CallError::Busy.to_string().contains("queue"));
        assert_eq!(
            CallError::Remote("refused".into()).to_string(),
            "server replied with error: refused"
        );
        let schema = CallError::Schema {
            expected: 0xdead_beef,
            received: 0x1234,
        }
        .to_string();
        assert!(schema.contains("00000000deadbeef"), "{schema}");
        assert!(schema.contains("0000000000001234"), "{schema}");
    }

    /// `Decode` and `Engine` carry a cause; the rest are self-contained. `{:#}` on an anyhow chain
    /// relies on this.
    #[test]
    fn only_wrapping_variants_have_a_source() {
        use std::error::Error;
        // Tag 0 is invalid, so this is a real DecodeError without the deprecated constructor.
        let err = <() as prost::Message>::decode(&[0u8][..]).unwrap_err();
        let decode = CallError::Decode(err);
        assert!(decode.source().is_some());
        assert!(
            CallError::Engine(anyhow::anyhow!("boom"))
                .source()
                .is_some()
        );
        assert!(CallError::NoReply.source().is_none());
        assert!(CallError::Busy.source().is_none());
        assert!(CallError::Timeout.source().is_none());
        assert!(CallError::Remote("x".into()).source().is_none());
    }
}
