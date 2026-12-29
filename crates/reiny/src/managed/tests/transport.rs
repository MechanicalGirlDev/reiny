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

/// `Local`, except that it drops the callback of a responder at once, and says that it failed or
/// that it did not.
struct NoResponder {
    local: Local,
    takes: bool,
}

impl Engine for NoResponder {
    fn id(&self) -> &str {
        self.local.id()
    }

    fn caps(&self) -> Caps {
        self.local.caps()
    }

    fn publisher(&self, key: &Key, qos: &crate::Qos) -> Result<Box<dyn RawPublisher>> {
        self.local.publisher(key, qos)
    }

    fn subscribe(&self, key: &Key, callback: Callback<Sample>) -> Result<Guard> {
        self.local.subscribe(key, callback)
    }

    fn declare_alive(&self, key: &Key) -> Result<Guard> {
        self.local.declare_alive(key)
    }

    fn alive(&self, key: &Key, timeout: Duration) -> BoxFuture<'_, Result<Vec<Key>>> {
        self.local.alive(key, timeout)
    }

    fn watch_alive(&self, key: &Key, callback: Callback<Presence>) -> Result<Guard> {
        self.local.watch_alive(key, callback)
    }

    fn respond(&self, key: &Key, callback: QueryCallback) -> Result<Guard> {
        drop(callback);
        anyhow::ensure!(self.takes, "this engine takes no responder");
        self.local.respond(key, Box::new(|_| {}))
    }

    fn query(&self, key: &Key, params: QueryParams) -> Result<Box<dyn RawReplies>> {
        self.local.query(key, params)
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
    let engine: Arc<dyn Engine> = Arc::new(NoResponder {
        local: Local::new(),
        takes: false,
    });
    let opened = ModuleContext::open(options(engine, bindings(SENDER))).await;
    assert!(opened.is_err());
    let log = log
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let said = String::from_utf8_lossy(&log);
    assert!(!said.contains("the transport closed"), "{said}");
}

/// A program that goes by `is_shutdown()` may exit as soon as it sees it, so the mark that says
/// why has to be there by then, however long it takes to write.
#[tokio::test]
#[expect(clippy::panic, reason = "the fault under test")]
async fn the_mark_is_there_when_the_shutdown_can_first_be_seen() {
    let directory = tempfile::tempdir().expect("directory");
    let report = directory.path().join("report.json");
    let bus = Local::new();
    let mut options = options(Arc::new(bus.clone()), bindings(SENDER));
    options.module_report_path = Some(report.clone());
    let cloudy = ModuleContext::open(options).await.expect("module");
    let shutdown = cloudy.shutdown_handle();
    // What the mark waits for, held for a while by someone else.
    let ports = Arc::clone(&cloudy.module.ports);
    let (holding, held) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let _ports = ports
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        holding.send(()).expect("held");
        std::thread::sleep(Duration::from_millis(100));
    });
    held.recv().expect("held");

    let key = Key::output(DOMAIN, SENDER, "fault", "Probe");
    let subscriber = bus
        .subscribe(&key, Box::new(|_| panic!("the transport closes")))
        .expect("subscriber");
    bus.publisher(&key, &crate::Qos::DEFAULT)
        .expect("publisher")
        .put(vec![0], None)
        .expect("put");
    let deadline = std::time::Instant::now() + PATIENCE;
    while !shutdown.is_triggered() {
        assert!(std::time::Instant::now() < deadline, "no shutdown");
        std::thread::sleep(Duration::from_millis(1));
    }
    let mark = super::super::report::withdrawal_mark(&report);
    assert!(mark.exists(), "no mark for an older launcher");
    let why = super::super::report::transport_closed_mark(&mark);
    assert_eq!(std::fs::read(why).ok(), Some(Vec::new()), "not named");
    holder.join().expect("holder");
    std::mem::forget(subscriber);
}

/// A disk that hangs must not keep a program from releasing its ports and reaching its cleanup.
#[cfg(unix)]
#[tokio::test]
#[expect(clippy::panic, reason = "the fault under test")]
async fn a_mark_that_cannot_be_written_yet_does_not_hold_the_ports() {
    let directory = tempfile::tempdir().expect("directory");
    let report = directory.path().join("report.json");
    let bus = Local::new();
    let mut bindings = bindings(SENDER);
    bindings.outputs.insert(
        "outgoing".to_owned(),
        OutputBinding {
            contract: contract("test.Probe"),
        },
    );
    let mut options = options(Arc::new(bus.clone()), bindings);
    options.module_report_path = Some(report.clone());
    let cloudy = ModuleContext::open(options).await.expect("module");
    let output = cloudy.output::<Probe>("outgoing").expect("output");
    cloudy.ready().expect("ready");
    let shutdown = cloudy.shutdown_handle();
    // Opening a FIFO to write it blocks until someone reads: a write that hangs.
    let mark = super::super::report::withdrawal_mark(&report);
    let made = std::process::Command::new("mkfifo")
        .arg(&mark)
        .status()
        .expect("mkfifo");
    assert!(made.success());

    let key = Key::output(DOMAIN, SENDER, "fault", "Probe");
    let subscriber = bus
        .subscribe(&key, Box::new(|_| panic!("the transport closes")))
        .expect("subscriber");
    bus.publisher(&key, &crate::Qos::DEFAULT)
        .expect("publisher")
        .put(vec![0], None)
        .expect("put");
    let deadline = std::time::Instant::now() + PATIENCE;
    while !shutdown.is_triggered() {
        assert!(std::time::Instant::now() < deadline, "no shutdown");
        std::thread::sleep(Duration::from_millis(1));
    }

    let (done, released) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(output);
        drop(cloudy);
        let _ = done.send(());
    });
    let released = released.recv_timeout(Duration::from_secs(2));
    // A module whose mark hangs is ended like one whose mark fails.
    let ending = std::time::Instant::now() + Duration::from_secs(6);
    let ended = || {
        let ended = super::super::unmarked::ENDED.lock().expect("ended");
        ended.contains(&mark)
    };
    while !ended() && std::time::Instant::now() < ending {
        std::thread::sleep(Duration::from_millis(20));
    }
    let ended = ended();
    // Lets the writer go on, so that no thread stays behind.
    let _reader = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&mark);
    assert!(ended, "never ended");
    assert!(released.is_ok(), "the ports were not released");
    std::mem::forget(subscriber);
}

/// An engine that says `Ok` and has dropped the callback has no responder for this module.
#[tokio::test]
async fn a_responder_dropped_by_an_engine_that_says_ok_ends_the_module() {
    let engine: Arc<dyn Engine> = Arc::new(NoResponder {
        local: Local::new(),
        takes: true,
    });
    let cloudy = ModuleContext::open(options(engine, bindings(SENDER)))
        .await
        .expect("module");
    let shutdown = cloudy.shutdown_handle();
    assert!(shutdown.is_transport_closed() && shutdown.is_triggered());
    assert!(cloudy.transport_closed());
}

/// Until the reason is written no shutdown shows, but the loss counts already: `ready` must not
/// remove the mark with a new report.
#[cfg(unix)]
#[tokio::test]
#[expect(clippy::panic, reason = "the fault under test")]
async fn the_loss_counts_while_the_mark_is_still_being_written() {
    let directory = tempfile::tempdir().expect("directory");
    let report = directory.path().join("report.json");
    let bus = Local::new();
    let mut options = options(Arc::new(bus.clone()), bindings(SENDER));
    options.module_report_path = Some(report.clone());
    let cloudy = ModuleContext::open(options).await.expect("module");
    let shutdown = cloudy.shutdown_handle();
    let mark = super::super::report::withdrawal_mark(&report);
    let made = std::process::Command::new("mkfifo")
        .arg(&mark)
        .status()
        .expect("mkfifo");
    assert!(made.success());

    let key = Key::output(DOMAIN, SENDER, "fault", "Probe");
    let subscriber = bus
        .subscribe(&key, Box::new(|_| panic!("the transport closes")))
        .expect("subscriber");
    bus.publisher(&key, &crate::Qos::DEFAULT)
        .expect("publisher")
        .put(vec![0], None)
        .expect("put");
    let deadline = std::time::Instant::now() + PATIENCE;
    while !shutdown.is_transport_closed() {
        assert!(std::time::Instant::now() < deadline, "no loss");
        std::thread::sleep(Duration::from_millis(1));
    }
    let seen = shutdown.is_triggered();
    let refused = cloudy.ready().map_err(|error| error.to_string());
    // Lets the writer go on, so that no thread stays behind.
    let _reader = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&mark);
    assert!(!seen, "the loss showed only with the shutdown");
    assert_eq!(refused, Err("module is shutting down".to_owned()));
    std::mem::forget(subscriber);
}
