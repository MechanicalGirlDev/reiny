//! Shared schema crate. Generates the `[shared_types]` types once here, exposed as `shared_types::*`.
//!
//! `reiny::schema!()` pulls in the build.rs output (`$OUT_DIR/reiny_generated.rs`) and provides
//! `pingpong_schema::shared_types::{Ping, Pong}` with each type's `impl reiny::MessageType` / prost
//! `Message`. A consuming launch (ping/pong) only needs a Cargo dependency on this crate and does
//! not recompile protos of its own.

reiny::schema!();
