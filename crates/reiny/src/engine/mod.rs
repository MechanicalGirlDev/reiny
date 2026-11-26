//! The engine abstraction — the five primitives reiny asks of the bus underneath.
//!
//! Everything above the bus (encode / decode, the fingerprint check, latched's "presence first, then
//! get", latest-wins, hooking into `Shutdown`, a service's `NoReply` / `Timeout` decision) is reiny's
//! own code; all it leans on the bus for is publish / subscribe / liveliness / queryable + get
//! (`docs/design/0.5.0.md` §1.1). That much is carved out as [`Engine`], and
//! [`ModuleContext`](crate::ModuleContext) holds an `Arc<dyn Engine>`. The default is zenoh ([`Zenoh`], feature
//! `zenoh`); for tests there is an in-process bus ([`Local`]).
//!
//! # The contract
//!
//! - **reiny owns the receive buffers.** An engine only calls a callback per sample / event / query,
//!   and it must call them from a **non-async thread** (which is what zenoh does; `Local` uses a
//!   dedicated one). reiny's callbacks only push onto a channel, and a full Fifo blocks the engine's
//!   thread (exactly as zenoh's `FifoChannel` does).
//! - **Dropping a [`Guard`] undeclares.** A subscriber / token / responder disappears with its handle.
//! - **Everything but [`Engine::alive`] is synchronous.** `await` on a zenoh 1.x builder is equivalent
//!   to `ready(wait())`, so making it async buys nothing. The only thing that really waits is
//!   [`RawReplies::next`] — which must be **cancel-safe** (it sits in a `Subscriber::recv` select arm).
//! - Features an engine lacks are declared through [`Caps`]. reiny turns a missing feature into a
//!   build-time error (never a silent downgrade). The exception is attachments: without them a

use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(any(test, feature = "conformance"))]
pub mod conformance {
    //! Run SDK-level conformance scenarios against an engine implementation.
    pub use crate::sdk_conformance::{cloudy, exercise};
}
mod local;
#[cfg(any(test, feature = "conformance"))]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
pub mod namespace_conformance;
#[cfg(feature = "zenoh")]
mod routed;
#[cfg(feature = "zenoh")]
mod zenoh;

pub use crate::engine_contract::{
    BoxFuture, Callback, Caps, DeliveryResult, Engine, Guard, Presence, QueryCallback, QueryParams,
    RawPublisher, RawQuery, RawReplies, ReplyResult,
};
pub use crate::engine_delivery::{Delivery, Payload, Sample};
pub use crate::engine_key::{
    EndpointSlot, KEY_ROOT, Key, LAUNCH_CHUNK, READY_CHUNK, SCHEMA_CHUNK, SERVICE_CHUNK,
    STOP_CHUNK, SUB_CHUNK,
};
pub use local::Local;
#[cfg(feature = "zenoh")]
pub use routed::Routed;
#[cfg(feature = "zenoh")]
pub use zenoh::Zenoh;

/// The current time (unix ns). For engines whose samples carry no time of their own.
#[must_use]
pub fn now_unix_ns() -> Option<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_nanos()).ok())
}
