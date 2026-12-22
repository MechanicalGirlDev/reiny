//! The engine abstraction. The contract itself lives in `reiny-engine` and is re-exported here.

#[cfg(any(test, feature = "conformance"))]
pub mod conformance {
    //! Run SDK-level conformance scenarios against an engine implementation.
    pub use crate::sdk_conformance::{cloudy, cloudy_in, exercise};
    pub use crate::standalone::{
        PublisherBuilder, RawSubscriberBuilder, RpcClientBuilder, Standalone, SubscriberBuilder,
    };
}
pub use reiny_engine::{
    BoxFuture, Callback, Caps, ChildEngineConfig, Delivery, DeliveryResult, EndpointSlot, Engine,
    EngineChoice, EngineSource, Guard, KEY_ROOT, Key, LAUNCH_CHUNK, Local, MainEngine, Payload,
    Presence, QueryCallback, QueryParams, READY_CHUNK, RawPublisher, RawQuery, RawReplies,
    ReplyResult, SCHEMA_CHUNK, SERVICE_CHUNK, STOP_CHUNK, SUB_CHUNK, Sample, now_unix_ns,
};
