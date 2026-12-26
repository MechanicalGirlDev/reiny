//! reiny on zenoh: the [`Zenoh`] engine, the host-local [`Routed`] engine and the options a launch
//! opens them from.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

mod end;
mod engine;
mod hosted;
mod options;
mod routed;

pub use engine::Zenoh;
pub use options::{ZenohOptions, ZenohSource};
pub use routed::Routed;
/// The transport dependency, for control-plane tooling that shares its version.
pub use zenoh;
