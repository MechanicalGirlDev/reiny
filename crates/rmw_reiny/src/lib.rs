//! `rmw_reiny`: a ROS 2 middleware that runs an unmodified ROS 2 node as a reiny module.
//!
//! Inside it is an ordinary reiny program: an engine, one `ModuleContext` with the bindings of
//! the leaf, and raw ports. Presence, readiness, `@stop`, the report, the owner lease and the
//! fingerprints are the SDK's. What is here is the C interface that `librmw_implementation`
//! forwards to, and the rules for what a node may open.
//!
//! ```text
//! rcl -> context, node, publisher, subscription, service, client, wait_set   the C functions
//!            |         names, qos                                    what a node may open
//!            v                                                       how it is waited for: waiting
//!        module (engine, ModuleContext, ready, stop)
//!            v
//!        ports, calls (one reiny port per declared topic or service), message (ROS <-> protobuf), shim (C++ calls)
//! ```
//!
//! One of the features `humble`, `jazzy` and `lyrical` selects the distribution; `sys` holds all in
//! which they differ. The crate is empty without such a feature and outside Linux.

#[cfg(all(
    any(feature = "humble", feature = "jazzy", feature = "lyrical"),
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod linux {
    #[macro_use]
    mod ffi;

    #[macro_use]
    mod absent;
    mod calls;
    mod client;
    mod context;
    mod graph;
    #[macro_use]
    mod graph_ffi;
    #[macro_use]
    mod message;
    mod module;
    mod names;
    mod node;
    mod open;
    mod ports;
    mod publisher;
    mod qos;
    mod service;
    mod shim;
    mod subscription;
    mod sys;
    mod wait_set;
    mod waiting;
}
