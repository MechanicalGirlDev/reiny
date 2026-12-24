//! The end of the engine must not wait for the log either: a write to a pipe that nobody reads
//! never returns.

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use iceoryx2::prelude::*;
use reiny_engine::Engine;
use reiny_engine::panic_conformance::{Panicking, exercise};
use reiny_engine_iceoryx2::Iceoryx2;

/// Holds the writer of the line about the panic for longer than the test waits for anything.
struct Blocked;

impl Write for Blocked {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains("a callback panicked") {
            std::thread::sleep(Duration::from_secs(30));
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn block_logging() {
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(|| Blocked)
        .try_init()
        .expect("the only subscriber in this test binary");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_with_a_blocked_log_still_ends_the_engine() {
    let mut config = Config::default();
    let prefix = format!("reiny_panic_blocked_{}_", std::process::id());
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("prefix");
    let open =
        || -> Arc<dyn Engine> { Arc::new(Iceoryx2::with_config(config.clone()).expect("engine")) };
    let (engine, peer) = (open(), open());
    block_logging();
    exercise(Panicking::Sample, (engine, "a"), (peer, "b")).await;
}
