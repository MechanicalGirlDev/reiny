//! A dropped launch gives its listening socket back, with or without an explicit shutdown.

#![allow(clippy::expect_used)] // tests may fail by panicking

mod reservation;

use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use reiny::bindings::{MODULE_BINDINGS_VERSION, ModuleBindings};
use reiny::{ModuleContext, RuntimeOptions};
use reiny_engine_zenoh::{ZenohOptions, ZenohSource};

fn listening(address: SocketAddr) -> bool {
    TcpStream::connect_timeout(&address, Duration::from_secs(1)).is_ok()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_launch_releases_its_listening_port() {
    for shutdown_first in [false, true] {
        // Held to the end, so that nobody else can listen there once the launch is gone.
        let (_reserved, endpoint) = reservation::reserve();
        let address: SocketAddr = endpoint
            .strip_prefix("tcp/")
            .and_then(|address| address.parse().ok())
            .expect("reserved address");
        let mut engine = ZenohOptions {
            source: Some(ZenohSource::Default),
            ..ZenohOptions::default()
        };
        engine.override_zenoh("listen/endpoints", format!(r#"["{endpoint}"]"#));
        engine.override_zenoh("scouting/multicast/enabled", "false".into());
        let bindings: ModuleBindings = serde_json::from_value(serde_json::json!({
            "version": MODULE_BINDINGS_VERSION,
            "namespace": "m", "endpoint_namespace": "m", "inputs": {}, "outputs": {}
        }))
        .expect("bindings");
        let cloudy = ModuleContext::open(
            RuntimeOptions::new("m", engine)
                .with_bindings(bindings)
                .without_module_report(),
        )
        .await
        .expect("open");
        assert!(listening(address), "not listening at {address}");
        if shutdown_first {
            cloudy.shutdown_now();
        }
        drop(cloudy);
        let deadline = Instant::now() + Duration::from_secs(5);
        while listening(address) {
            assert!(
                Instant::now() < deadline,
                "still listening at {address} (shutdown first: {shutdown_first})"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
