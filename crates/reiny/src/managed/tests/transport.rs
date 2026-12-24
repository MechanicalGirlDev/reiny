//! An engine that closes under a module takes the `@stop` responder with it, and the module
//! ends itself (`tests/transport_closed.rs`). The module's own end drops the responder too.

use super::*;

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
