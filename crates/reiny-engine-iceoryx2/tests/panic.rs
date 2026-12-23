//! A callback that panics must not leave an engine that looks healthy
//! (`reiny_engine`, "The contract").

#![allow(clippy::expect_used)] // tests may fail by panicking

use std::sync::Arc;

use iceoryx2::prelude::*;
use reiny_engine::Engine;
use reiny_engine::panic_conformance::{Panicking, exercise};
use reiny_engine_iceoryx2::Iceoryx2;

async fn run(kind: Panicking) {
    let mut config = Config::default();
    let prefix = format!("reiny_panic_{}_{kind:?}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    let open = || -> Arc<dyn Engine> {
        Arc::new(Iceoryx2::with_config(config.clone()).expect("engine"))
    };
    exercise(kind, (open(), "a"), (open(), "b")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_subscriber_ends_the_engine() {
    run(Panicking::Sample).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_watcher_ends_the_engine() {
    run(Panicking::Presence).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_responder_ends_the_engine() {
    run(Panicking::Query).await;
}
