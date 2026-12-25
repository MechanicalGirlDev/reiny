//! A module whose transport closes under it can no longer be stopped from outside: it ends
//! itself, as after a fault. In a process of its own, for the log.

#![allow(clippy::expect_used, clippy::panic)] // tests may fail by panicking

use std::collections::BTreeMap;
use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use prost::Message;
use reiny::bindings::{EndpointContract, MODULE_BINDINGS_VERSION, ModuleBindings, OutputBinding};
use reiny::engine::{Engine, Key, Local};
use reiny::{Descriptor, MessageType, Qos, RuntimeOptions};
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, PartialEq, Message)]
struct Probe {
    #[prost(uint32, tag = "1")]
    value: u32,
}

impl MessageType for Probe {
    const TYPE_NAME: &'static str = "test.Probe";
    const SCHEMA_FINGERPRINT: u64 = 0x1234;
    const DESCRIPTOR: Option<Descriptor> = Some(Descriptor {
        message: "test.Probe",
        file_set: b"transport-closed-descriptor",
    });
}

/// What the log holds.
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

fn bindings() -> ModuleBindings {
    let contract = EndpointContract {
        type_name: Probe::TYPE_NAME.to_owned(),
        ..EndpointContract::default()
    };
    ModuleBindings {
        version: MODULE_BINDINGS_VERSION,
        namespace: "lab/module".to_owned(),
        endpoint_namespace: "lab/module".to_owned(),
        inputs: BTreeMap::new(),
        outputs: BTreeMap::from([("outgoing".to_owned(), OutputBinding { contract })]),
        children: BTreeMap::new(),
        executables: Vec::new(),
    }
}

/// Make a callback of `bus` panic, which ends a `Local`.
fn close_the_transport(bus: &Arc<dyn Engine>) {
    let key = Key::output("lab", "lab/module", "fault", "Probe");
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
    let mark = directory.path().join("report.json.withdrawn");
    let bus: Arc<dyn Engine> = Arc::new(Local::new());
    let mut options = RuntimeOptions::new("lab/module", bus.clone())
        .with_bindings(bindings())
        .without_tracing();
    options.domain = "lab".to_owned();
    options.module_report_path = Some(directory.path().join("report.json"));
    let log = Log::default();
    let written = log.clone();
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || written.clone())
        .try_init()
        .expect("the only subscriber in this test binary");

    let logged = log.clone();
    let result = reiny::run_with(options, |cloudy| async move {
        // Held to the end: a module that keeps its ports learns of the loss from nothing else.
        let _output = cloudy.output::<Probe>("outgoing")?;
        cloudy.ready()?;
        close_the_transport(&bus);
        timeout(WAIT, cloudy.shutdown())
            .await
            .map_err(|_| anyhow::anyhow!("no shutdown was requested"))?;
        // The owner has to hear of it while the module is still cleaning up.
        timeout(WAIT, async {
            while !mark.exists() || logged.reasons() == 0 {
                sleep(Duration::from_millis(5)).await;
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
