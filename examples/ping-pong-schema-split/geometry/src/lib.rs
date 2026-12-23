//! Leaf schema crate. `Point` is generated only here.
//!
//! The `msg` protos import `geometry.proto` too, but reiny-build feeds this crate's list of
//! FQNs into prost's `extern_path`, so it is not generated over there; it becomes a reference
//! to `::pingpong_geometry::__pb::pingpong::Point`.

reiny::schema!();
