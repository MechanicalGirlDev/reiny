//! An engine that closes under a module takes the `@stop` responder with it, and the module
//! ends itself (`tests/transport_closed.rs`). The module's own end drops the responder too.

use super::*;
use crate::Result;
use crate::engine::{
    BoxFuture, Callback, Caps, Guard, Presence, QueryCallback, QueryParams, RawPublisher,
    RawReplies, Sample,
};
use std::any::Any;

/// The end of a module drops the responder too, and is no fault. Contexts that come and go on one
/// engine, as a program that opens session after session, leave no trace either.
#[tokio::test]
async fn the_end_of_a_module_is_not_a_closed_transport() {
    let bus: Arc<dyn Engine> = Arc::new(Local::new());
    for _ in 0..3 {
        let cloudy = ModuleContext::open(options(bus.clone(), bindings(SENDER)))
            .await
            .expect("module");
        let shutdown = cloudy.shutdown_handle();
        drop(cloudy);
        // The engine takes this after the release of the responder.
        bus.alive(&Key::module(DOMAIN, Some(SENDER), "@ready"), PATIENCE)
            .await
            .expect("alive");
        assert!(!shutdown.is_transport_closed());
    }
}

/// `Local`, except that it takes no responder.
struct NoResponder(Local);

impl Engine for NoResponder {
    fn caps(&self) -> Caps {
        self.0.caps()
    }

    fn publisher(&self, key: &Key, qos: &crate::Qos) -> Result<Box<dyn RawPublisher>> {
        self.0.publisher(key, qos)
    }

    fn subscribe(&self, key: &Key, callback: Callback<Sample>) -> Result<Guard> {
        self.0.subscribe(key, callback)
    }

    fn declare_alive(&self, key: &Key) -> Result<Guard> {
        self.0.declare_alive(key)
    }

    fn alive(&self, key: &Key, timeout: Duration) -> BoxFuture<'_, Result<Vec<Key>>> {
        self.0.alive(key, timeout)
    }

    fn watch_alive(&self, key: &Key, callback: Callback<Presence>) -> Result<Guard> {
        self.0.watch_alive(key, callback)
    }

    fn respond(&self, _: &Key, _: QueryCallback) -> Result<Guard> {
        anyhow::bail!("this engine takes no responder")
    }

    fn query(&self, key: &Key, params: QueryParams) -> Result<Box<dyn RawReplies>> {
        self.0.query(key, params)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Default)]
struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut log = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        log.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The engine that fails to declare the responder has not closed: the error says it all.
#[tokio::test]
async fn a_responder_that_cannot_be_declared_is_not_a_closed_transport() {
    let log = Log::default();
    let writer = log.clone();
    let _log = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .finish(),
    );
    let engine: Arc<dyn Engine> = Arc::new(NoResponder(Local::new()));
    let opened = ModuleContext::open(options(engine, bindings(SENDER))).await;
    assert!(opened.is_err());
    let log = log
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let said = String::from_utf8_lossy(&log);
    assert!(!said.contains("the transport closed"), "{said}");
}
