//! Shared encoded query machinery for declared raw and typed services.

use super::{CallError, DEFAULT_TIMEOUT, ENGINE_TIMEOUT_MARGIN, QUERY_CAPACITY, reply_err};
use crate::Result;
use crate::bus_metadata::{attachment_fingerprint, fingerprint};
use crate::deferred_log;
use crate::engine::{Engine, Guard, Key, QueryParams, RawQuery, SERVICE_CHUNK, Sample};
use crate::shutdown::Shutdown;
use reiny_core::BUSY;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub(super) struct ClientCore {
    pub(super) engine: Arc<dyn Engine>,
    pub(super) key: Key,
    pub(super) request_schema: u64,
    pub(super) response_schema: u64,
    pub(super) gate: Shutdown,
}

impl ClientCore {
    pub(super) async fn call(
        &self,
        payload: Vec<u8>,
        timeout: Duration,
        exact_target: bool,
    ) -> std::result::Result<Sample, CallError> {
        self.gate.sending("call").map_err(CallError::Engine)?;
        // The engine's expiry looks like NoReply, so our deadline must fire first.
        let engine_timeout = timeout.checked_add(ENGINE_TIMEOUT_MARGIN).ok_or_else(|| {
            CallError::Engine(anyhow::anyhow!(
                "RPC timeout exceeds the supported duration"
            ))
        })?;
        let params = QueryParams {
            payload: Some(payload),
            attachment: fingerprint(Some(self.request_schema)),
            timeout: engine_timeout,
        };
        let mut replies = self
            .engine
            .query(&self.key, params)
            .map_err(CallError::Engine)?;
        let Some(reply) = tokio::time::timeout(timeout, replies.next())
            .await
            .map_err(|_| CallError::Timeout)?
        else {
            return Err(CallError::NoReply);
        };
        let sample = reply.map_err(|message| {
            if message == BUSY.as_bytes() {
                CallError::Busy
            } else {
                CallError::Remote(String::from_utf8_lossy(&message).into_owned())
            }
        })?;
        if exact_target && self.key != sample.key {
            return Err(CallError::Engine(anyhow::anyhow!(
                "response came from an undeclared target"
            )));
        }
        let Some(received) = attachment_fingerprint(sample.attachment.as_deref()) else {
            return Err(CallError::MissingSchema);
        };
        if self.response_schema != received {
            return Err(CallError::Schema {
                expected: self.response_schema,
                received,
            });
        }
        Ok(sample)
    }
}

/// Thins out the warning about a full queue, so that a caller retrying in a loop does not flood
/// the log: a line at the 1st, 2nd, 4th, 8th, … refusal since the server last caught up.
#[derive(Default)]
struct Refusals(AtomicU64);

impl Refusals {
    /// Count a refusal. The number to log, if this one is logged.
    fn refused(&self) -> Option<u64> {
        let n = self.0.fetch_add(1, Ordering::Relaxed) + 1;
        n.is_power_of_two().then_some(n)
    }

    /// A request was queued and `queued` now wait. With half the queue free again the server has
    /// caught up; a slot freed and filled again by a slow one does not count.
    fn accepted(&self, queued: usize) {
        if queued <= QUERY_CAPACITY / 2 {
            self.0.store(0, Ordering::Relaxed);
        }
    }
}

pub(super) struct ServerCore {
    rx: flume::Receiver<Box<dyn RawQuery>>,
    _guard: Guard,
    _token: Guard,
    key: Key,
    shutdown: Shutdown,
    request_schema: u64,
    response_schema: u64,
}

impl ServerCore {
    pub(super) fn declare(
        engine: &dyn Engine,
        shutdown: Shutdown,
        key: &Key,
        request_schema: u64,
        response_schema: u64,
    ) -> Result<Self> {
        let caps = engine.caps();
        anyhow::ensure!(
            caps.query && caps.liveliness,
            "server of {}: this engine has no query / liveliness, which services need",
            key.ty.as_deref().unwrap_or_default()
        );
        let (tx, rx) = flume::bounded(QUERY_CAPACITY);
        let refusals = Refusals::default();
        let guard = engine.respond(
            key,
            Box::new(move |query| {
                // A payload-less query is a retained-value `get` on a shared key, not a call.
                if query.payload().is_none() {
                    return;
                }
                // Never wait here: this thread also delivers subscriptions, presence and `@stop`.
                match tx.try_send(query) {
                    // Accepted: the count of refusals may start over.
                    Ok(()) => refusals.accepted(tx.len()),
                    Err(flume::TrySendError::Disconnected(_)) => {}
                    Err(flume::TrySendError::Full(query)) => {
                        if let Some(n) = refusals.refused() {
                            let key = query.key().clone();
                            deferred_log::write(move || {
                                tracing::warn!(key = %key, rejected = n, "request queue full: answering busy");
                            });
                        }
                        reply_err(query, BUSY.into());
                }
                }
            }),
        )?;
        let token = engine.declare_alive(&key.with_chunk(SERVICE_CHUNK))?;
        Ok(Self {
            rx,
            _guard: guard,
            _token: token,
            key: key.clone(),
            shutdown,
            request_schema,
            response_schema,
        })
    }

    pub(super) async fn recv(&mut self) -> Option<DeclaredRequest> {
        loop {
            let query = tokio::select! {
                biased;
                () = self.shutdown.wait() => return None,
                query = self.rx.recv_async() => query.ok()?,
            };
            if attachment_fingerprint(query.attachment()) != Some(self.request_schema) {
                reply_err(
                    query,
                    "missing or mismatching request schema fingerprint".into(),
                );
                continue;
            }
            return Some(DeclaredRequest {
                query,
                key: self.key.clone(),
                response_schema: self.response_schema,
                gate: self.shutdown.clone(),
            });
        }
    }
}

/// A declared encoded RPC caller with one exact configured server.
pub struct DeclaredRpcClient {
    pub(super) core: ClientCore,
    _lease: Guard,
}

impl DeclaredRpcClient {
    pub(crate) fn declare(
        engine: Arc<dyn Engine>,
        key: Key,
        request_schema: u64,
        response_schema: u64,
        lease: Guard,
    ) -> Self {
        Self {
            core: ClientCore {
                engine,
                key,
                request_schema,
                response_schema,
                gate: Shutdown::default(),
            },
            _lease: lease,
        }
    }

    pub(crate) fn gated(mut self, gate: Shutdown) -> Self {
        self.core.gate = gate;
        self
    }

    /// Send opaque protobuf bytes and return a schema-checked reply from the declared source.
    pub async fn call(&self, payload: Vec<u8>) -> std::result::Result<Vec<u8>, CallError> {
        self.call_with_timeout(payload, DEFAULT_TIMEOUT).await
    }

    /// Call once with an explicit wait budget. No automatic retry is performed.
    ///
    /// Dropping this future before its first poll sends nothing. After dispatch,
    /// dropping it or reaching the deadline abandons observation, not server execution.
    pub async fn call_with_timeout(
        &self,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<Vec<u8>, CallError> {
        self.core
            .call(payload, timeout, true)
            .await
            .map(|sample| sample.payload)
    }
}

/// A declared RPC server receiving opaque protobuf request bytes.
pub struct DeclaredRpcServer {
    core: ServerCore,
    _lease: Option<Guard>,
}

impl DeclaredRpcServer {
    pub(crate) fn declare(
        engine: &dyn Engine,
        shutdown: Shutdown,
        key: &Key,
        request_schema: u64,
        response_schema: u64,
    ) -> Result<Self> {
        Ok(Self {
            core: ServerCore::declare(engine, shutdown, key, request_schema, response_schema)?,
            _lease: None,
        })
    }

    pub(crate) fn retain_port_lease(self, lease: Guard) -> Self {
        Self {
            _lease: Some(lease),
            ..self
        }
    }

    /// Receive a fingerprint-checked request, or `None` after shutdown.
    /// Payload-less retention queries are finalized without becoming requests.
    pub async fn recv(&mut self) -> Option<DeclaredRequest> {
        self.core.recv().await
    }
}

/// One received encoded request. Dropping it unanswered finalizes the query.
pub struct DeclaredRequest {
    query: Box<dyn RawQuery>,
    key: Key,
    response_schema: u64,
    gate: Shutdown,
}

impl DeclaredRequest {
    /// The opaque request snapshot. An empty protobuf message is a valid payload.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        self.query.payload().unwrap_or_default()
    }

    /// The SDK's own refusal of a request that it cannot read, also before `run`.
    pub(super) fn reject(self, message: String) -> Result<()> {
        self.query.reply_err(message.into_bytes())
    }

    /// Consume this request with one reply carrying the declared response fingerprint.
    pub async fn reply(self, payload: Vec<u8>) -> Result<()> {
        // A refused request is dropped: its caller reads `NoReply`.
        self.gate.sending("reply")?;
        std::future::ready(self.query.reply(
            &self.key,
            payload,
            fingerprint(Some(self.response_schema)),
        ))
        .await
    }

    /// Consume this request with an application error, distinct from no reply.
    ///
    /// Exactly `busy` is what a full queue sends, and reads as [`CallError::Busy`]; answer it
    /// only for a request you did not carry out.
    pub async fn reply_err(self, message: impl Into<String>) -> Result<()> {
        self.gate.sending("reply")?;
        std::future::ready(self.query.reply_err(message.into().into_bytes())).await
    }
}

#[cfg(test)]
mod refusal_tests {
    use super::{QUERY_CAPACITY, Refusals};

    #[test]
    fn the_warning_starts_over_only_once_the_server_has_caught_up() {
        let refusals = Refusals::default();
        let logged = || {
            (0..5)
                .filter_map(|_| refusals.refused())
                .collect::<Vec<_>>()
        };
        assert_eq!(logged(), [1, 2, 4]);
        refusals.accepted(QUERY_CAPACITY);
        assert_eq!(logged(), [8]);
        refusals.accepted(QUERY_CAPACITY / 2);
        assert_eq!(logged(), [1, 2, 4]);
    }
}
