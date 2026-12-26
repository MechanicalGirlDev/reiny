//! The engine abstraction — the five primitives reiny asks of the bus underneath.
//!
//! Everything above the bus (encode / decode, the fingerprint check, latched's "presence first, then
//! get", latest-wins, hooking into `Shutdown`, a service's `NoReply` / `Timeout` decision) is reiny's
//! own code; all it leans on the bus for is publish / subscribe / liveliness / queryable + get
//! (`docs/design/0.5.0.md` §1.1). That much is carved out as [`Engine`], and
//! `reiny::ModuleContext` holds an `Arc<dyn Engine>`. Transports live in their own `reiny-engine-*`
//! crates; this one carries only the in-process bus ([`Local`]).
//!
//! # The contract
//!
//! - **reiny owns the receive buffers.** An engine only calls a callback per sample / event / query,
//!   and it must call them from a **non-async thread** (which is what zenoh does; `Local` uses a
//!   dedicated one). reiny's callbacks only push onto a buffer and never wait for its reader: a
//!   full one drops its oldest sample. A callback that blocks holds up the engine's thread, with
//!   every subscription and `@stop` on it.
//! - **A callback that panics ends the engine.** Nothing may go on looking healthy while its
//!   delivery is dead: from then on publishing fails, the engine's presence tokens are gone for
//!   every observer and new ones are never seen, so that whoever watches can act. The other
//!   callbacks need not be called again. `panic_conformance` (feature `conformance`) checks it.
//! - **An engine that ends drops its responders' callbacks, and before any other callback.** The
//!   SDK takes the drop of its `@stop` responder, while it still holds the [`Guard`], for the loss
//!   of the transport, and has to know of it before its streams end. A connection that is only
//!   lost for a while ends nothing and drops nothing.
//! - **Dropping a [`Guard`] undeclares.** A subscriber / token / responder disappears with its handle.
//! - **Everything but [`Engine::alive`] is synchronous.** `await` on a zenoh 1.x builder is equivalent
//!   to `ready(wait())`, so making it async buys nothing. The only thing that really waits is
//!   [`RawReplies::next`] — which must be **cancel-safe** (it sits in a `Subscriber::recv` select arm).
//! - Features an engine lacks are declared through [`Caps`]. reiny turns a missing feature into a
//!   build-time error (never a silent downgrade). The exception is attachments: without them a

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

use std::time::{SystemTime, UNIX_EPOCH};

mod contract;
mod delivery;
mod key;
mod local;
/// Deterministic namespace conformance every engine must pass.
#[cfg(any(test, feature = "conformance"))]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
pub mod namespace_conformance;
/// What every engine must do when a callback panics.
#[cfg(any(test, feature = "conformance"))]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
pub mod panic_conformance;
mod source;

pub use contract::{
    BoxFuture, Callback, Caps, DeliveryResult, Engine, Guard, Presence, QueryCallback, QueryParams,
    RawPublisher, RawQuery, RawReplies, ReplyResult,
};
pub use delivery::{Delivery, Payload, Sample};
pub use key::{
    EndpointSlot, KEY_ROOT, Key, LAUNCH_CHUNK, READY_CHUNK, SCHEMA_CHUNK, SERVICE_CHUNK,
    STOP_CHUNK, SUB_CHUNK, validate_segment,
};
pub use local::Local;
pub use source::{ChildEngineConfig, EngineChoice, EngineSource, MainEngine};

/// reiny's result type. Failures all funnel into [`anyhow::Error`].
pub type Result<T> = anyhow::Result<T>;

/// The current time (unix ns). For engines whose samples carry no time of their own.
#[must_use]
pub fn now_unix_ns() -> Option<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_nanos()).ok())
}
