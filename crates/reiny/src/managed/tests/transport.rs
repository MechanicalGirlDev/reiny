//! An engine that closes under a module takes the `@stop` responder with it: the module can no
//! longer be stopped from outside, so it ends itself, as after a fault.

use std::io::Write;
use std::sync::{Mutex, PoisonError};

use super::*;

/// What the module's log holds.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Log {
    fn reasons(&self) -> usize {
        let log = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        String::from_utf8_lossy(&log)
            .matches("the transport closed:")
            .count()
    }
}

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut log = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        log.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Make a callback of `bus` panic, which ends a `Local`.
#[expect(clippy::panic, reason = "the fault under test")]
fn close_the_transport(bus: &Arc<dyn Engine>) {
    let key = Key::output(DOMAIN, SENDER, "fault", "Probe");
    let _subscriber = bus
        .subscribe(&key, Box::new(|_| panic!("the transport closes")))
        .expect("subscriber");
    bus.publisher(&key, &Qos::DEFAULT)
        .expect("publisher")
        .put(vec![0], None)
        .expect("put");
}

#[test]
fn a_closed_transport_ends_the_module_with_an_error() {
    let directory = tempfile::tempdir().expect("directory");
    let report = directory.path().join("report.json");
    let mark = directory.path().join("report.json.withdrawn");
    let bus: Arc<dyn Engine> = Arc::new(Local::new());
    let mut binding = bindings(SENDER);
    binding.outputs.insert(
        "outgoing".to_owned(),
        OutputBinding {
            contract: contract("test.Probe"),
        },
    );
    let mut options = options(bus.clone(), binding).without_tracing();
    options.module_report_path = Some(report);
    let log = Log::default();
    let written = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || written.clone())
        .finish();
    let _default = tracing::subscriber::set_default(subscriber);

    let logged = log.clone();
    let result = crate::run_with(options, |cloudy| async move {
        // Held to the end: a module that keeps its ports learns of the loss from nothing else.
        let _output = cloudy.output::<Probe>("outgoing")?;
        cloudy.ready()?;
        close_the_transport(&bus);
        timeout(PATIENCE, cloudy.shutdown())
            .await
            .map_err(|_| anyhow::anyhow!("no shutdown was requested"))?;
        // The owner has to hear of it while the module is still cleaning up.
        timeout(PATIENCE, async {
            while !mark.exists() || logged.reasons() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|_| anyhow::anyhow!("mark {}, reasons {}", mark.exists(), logged.reasons()))?;
        Ok(())
    });

    let error = format!("{:#}", result.expect_err("the module ends with an error"));
    assert!(error.contains("the transport closed"), "{error}");
    assert_eq!(log.reasons(), 1);
}
