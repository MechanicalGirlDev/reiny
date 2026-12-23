//! Schema crate for Ping / Pong. `Point` is not regenerated; geometry's is used.

reiny::schema!();

/// Re-export `Point` as is (so that users need not name both crates).
pub use pingpong_geometry::shared_types::Point;
