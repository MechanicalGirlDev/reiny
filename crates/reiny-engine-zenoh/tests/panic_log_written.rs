//! The line about a panicked callback is written, by the subscriber of the thread the callback ran
//! on, before that thread gets its call back.

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

#[allow(dead_code)] // only the address to listen on is needed here
mod locator;

use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use reiny_core::Qos;
use reiny_engine::{Engine, Key};
use reiny_engine_zenoh::{Zenoh, zenoh};

/// What the log holds. Writing to it takes a moment, as a busy disk does.
#[derive(Clone, Default)]
struct Slow(Arc<Mutex<Vec<u8>>>);

impl Write for Slow {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        std::thread::sleep(Duration::from_millis(20));
        let mut log = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        log.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_line_is_out_when_the_publishing_thread_is_back() {
    let mut config = zenoh::Config::default();
    for (key, value) in [
        ("scouting/multicast/enabled", "false"),
        ("listen/endpoints", &format!("[\"{}\"]", locator::LISTEN)),
    ] {
        config.insert_json5(key, value).expect("config");
    }
    let engine = Zenoh::from_session(zenoh::open(config).await.expect("session"));
    let key = Key::output("panic", "a", "loop", "Probe");
    let _subscriber = engine
        .subscribe(&key, Box::new(|_| panic!("panicking callback")))
        .expect("subscriber");
    let publisher = engine.publisher(&key, &Qos::DEFAULT).expect("publisher");
    let log = Slow::default();
    let written = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || written.clone())
        .finish();
    let _default = tracing::subscriber::set_default(subscriber);
    assert!(publisher.put(vec![0], None).is_err());
    let log = log.0.lock().unwrap_or_else(PoisonError::into_inner);
    let log = String::from_utf8_lossy(&log);
    assert!(log.contains("a callback panicked"), "{log:?}");
}
