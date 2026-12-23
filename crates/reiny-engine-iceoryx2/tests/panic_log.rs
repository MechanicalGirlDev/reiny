//! The end of the engine must not depend on the log: a log that cannot be written is one of the
//! things that panics in a callback.

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

use std::sync::Arc;

use iceoryx2::prelude::*;
use reiny_engine::Engine;
use reiny_engine::panic_conformance::{Panicking, exercise};
use reiny_engine_iceoryx2::Iceoryx2;

/// Every event from now on panics, as printing to a stderr whose reader has gone does.
fn break_logging() {
    tracing_subscriber::fmt()
        .with_writer(|| -> std::io::Sink { panic!("the log cannot be written") })
        .try_init()
        .expect("the only subscriber in this test binary");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_with_a_broken_log_still_ends_the_engine() {
    let mut config = Config::default();
    let prefix = format!("reiny_panic_log_{}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    let open = || -> Arc<dyn Engine> {
        Arc::new(Iceoryx2::with_config(config.clone()).expect("engine"))
    };
    let (engine, peer) = (open(), open());
    break_logging();
    exercise(Panicking::Sample, (engine, "a"), (peer, "b")).await;
}
