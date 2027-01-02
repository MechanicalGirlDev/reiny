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
//! The crate is empty without a distribution feature and outside Linux.

#[cfg(all(
    feature = "jazzy",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod linux {
    #[macro_use]
    mod ffi;

    mod absent;
    mod calls;
    mod client;
    mod context;
    mod graph;
    mod graph_ffi;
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
    mod wait_set;
    mod waiting;

    pub(crate) use reiny_rmw_sys::jazzy as sys;
}
