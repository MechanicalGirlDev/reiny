//! The engine abstraction. The contract itself lives in `reiny-engine` and is re-exported here.

#[cfg(any(test, feature = "conformance"))]
pub mod conformance {
    //! Run SDK-level conformance scenarios against an engine implementation.
    pub use crate::sdk_conformance::{cloudy, exercise};
}
#[cfg(feature = "zenoh")]
mod routed;
#[cfg(feature = "zenoh")]
mod zenoh;

#[cfg(any(test, feature = "conformance"))]
pub use reiny_engine::namespace_conformance;
pub use reiny_engine::{
    BoxFuture, Callback, Caps, Delivery, DeliveryResult, EndpointSlot, Engine, Guard, KEY_ROOT,
    Key, LAUNCH_CHUNK, Local, Payload, Presence, QueryCallback, QueryParams, READY_CHUNK,
    RawPublisher, RawQuery, RawReplies, ReplyResult, SCHEMA_CHUNK, SERVICE_CHUNK, STOP_CHUNK,
    SUB_CHUNK, Sample, now_unix_ns,
};
#[cfg(feature = "zenoh")]
pub use routed::Routed;
#[cfg(feature = "zenoh")]
pub use zenoh::Zenoh;
