//! The mark an SDK leaves beside its report before it withdraws readiness itself, which is
//! what tells its owner a fault or an end apart from a network that lost the token.

use std::sync::{Mutex, PoisonError};

use super::*;
use crate::engine::{
    BoxFuture, Callback, Caps, Guard, QueryCallback, READY_CHUNK, RawPublisher, RawReplies, Sample,
};
use crate::{Publisher, Result};

/// The name the SDK gives the mark of `report.json`; the deployment owner looks for it.
const MARK: &str = "report.json.withdrawn";

/// Whether the mark was there at the moment something went away; `None` while it has not.
type Seen = Arc<Mutex<Option<bool>>>;

fn seen(state: &Seen) -> Option<bool> {
    *state.lock().unwrap_or_else(PoisonError::into_inner)
}

fn look(state: &Seen, mark: &std::path::Path) {
    *state.lock().unwrap_or_else(PoisonError::into_inner) = Some(mark.exists());
}

/// The ordered local engine, looking for the mark when the readiness token and when the
/// engine itself are dropped.
struct Watching {
    local: Local,
    mark: PathBuf,
    token_gone: Seen,
    engine_gone: Seen,
}

struct Token {
    _guard: Guard,
    mark: PathBuf,
    gone: Seen,
}

impl Drop for Token {
    fn drop(&mut self) {
        // Runs before `_guard` is dropped, so this is the state the withdrawal leaves in.
        look(&self.gone, &self.mark);
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        look(&self.engine_gone, &self.mark);
    }
}

impl Engine for Watching {
    fn id(&self) -> &str {
        self.local.id()
    }

    fn caps(&self) -> Caps {
        self.local.caps()
    }
    fn publisher(&self, key: &Key, qos: &Qos) -> Result<Box<dyn RawPublisher>> {
        self.local.publisher(key, qos)
    }
    fn subscribe(&self, key: &Key, callback: Callback<Sample>) -> Result<Guard> {
        self.local.subscribe(key, callback)
    }
    fn declare_alive(&self, key: &Key) -> Result<Guard> {
        let token = self.local.declare_alive(key)?;
        if *key != Key::module(DOMAIN, Some(SENDER), READY_CHUNK) {
            return Ok(token);
        }
        Ok(Box::new(Token {
            _guard: token,
            mark: self.mark.clone(),
            gone: self.token_gone.clone(),
        }))
    }
    fn alive(&self, key: &Key, duration: Duration) -> BoxFuture<'_, Result<Vec<Key>>> {
        self.local.alive(key, duration)
    }
    fn watch_alive(&self, key: &Key, callback: Callback<Presence>) -> Result<Guard> {
        self.local.watch_alive(key, callback)
    }
    fn respond(&self, key: &Key, callback: QueryCallback) -> Result<Guard> {
        self.local.respond(key, callback)
    }
    fn query(&self, key: &Key, params: QueryParams) -> Result<Box<dyn RawReplies>> {
        self.local.query(key, params)
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// A module reporting into its own directory. The context holds the only handle to the
/// engine.
struct Module {
    cloudy: ModuleContext,
    directory: Directory,
    token_gone: Seen,
    engine_gone: Seen,
}

async fn module(outputs: &[&str]) -> Module {
    let directory = Directory::new();
    let token_gone = Seen::default();
    let engine_gone = Seen::default();
    let bus = Arc::new(Watching {
        local: Local::new(),
        mark: directory.0.join(MARK),
        token_gone: token_gone.clone(),
        engine_gone: engine_gone.clone(),
    });
    let mut binding = bindings(SENDER);
    for name in outputs {
        binding.outputs.insert(
            (*name).to_owned(),
            OutputBinding {
                contract: contract("test.Probe"),
            },
        );
    }
    let mut options = options(bus, binding);
    options.module_report_path = Some(directory.0.join("report.json"));
    let cloudy = ModuleContext::open(options).await.expect("module");
    Module {
        cloudy,
        directory,
        token_gone,
        engine_gone,
    }
}

fn open(cloudy: &ModuleContext) -> Publisher<Probe> {
    cloudy.output::<Probe>("outgoing").expect("output")
}

#[tokio::test]
async fn a_dropped_context_marks_the_withdrawal_before_the_token_goes() {
    let module = module(&["outgoing"]).await;
    let _output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    let mark = module.directory.0.join(MARK);
    // Nothing but the SDK letting go of its own token leaves a mark.
    assert!(!mark.exists());

    drop(module.cloudy);

    assert_eq!(seen(&module.token_gone), Some(true));
    assert!(mark.exists());
}

#[tokio::test]
async fn the_mark_is_there_before_the_engine_is_dropped() {
    // Closing a transport takes its tokens with it, so the context lets go of readiness first.
    let module = module(&[]).await;
    module.cloudy.ready().expect("ready");

    drop(module.cloudy);

    assert_eq!(seen(&module.engine_gone), Some(true));
}

#[tokio::test]
async fn a_dropped_port_marks_the_withdrawal_before_the_token_goes() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");

    drop(output);

    assert_eq!(seen(&module.token_gone), Some(true));
}

#[tokio::test]
async fn a_port_dropped_before_readiness_leaves_no_mark() {
    let module = module(&["outgoing"]).await;

    drop(open(&module.cloudy));
    drop(module.cloudy);

    assert!(!module.directory.0.join(MARK).exists());
}

#[tokio::test]
async fn ready_removes_the_mark_of_an_earlier_readiness() {
    // A report path can outlive one context, or one process.
    let module = module(&[]).await;
    let mark = module.directory.0.join(MARK);
    std::fs::write(&mark, "").expect("earlier mark");

    module.cloudy.ready().expect("ready");

    assert!(!mark.exists());
}

#[tokio::test]
async fn readiness_is_withdrawn_even_when_the_mark_cannot_be_written() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    // A directory where the mark belongs: creating the file fails.
    std::fs::create_dir(module.directory.0.join(MARK)).expect("obstacle");

    drop(output);

    assert!(seen(&module.token_gone).is_some());
    timeout(PATIENCE, module.cloudy.shutdown())
        .await
        .expect("shutdown is still requested");
}

#[tokio::test]
async fn ready_removes_what_said_why_an_earlier_readiness_was_withdrawn() {
    let module = module(&[]).await;
    let why = module
        .directory
        .0
        .join("report.json.withdrawn.transport-closed");
    std::fs::write(&why, "").expect("earlier reason");

    module.cloudy.ready().expect("ready");

    assert!(!why.exists());
}

/// Longer than the module is given before it ends itself.
const PAST_THE_END: Duration = Duration::from_secs(5);

fn ended(module: &Module) -> bool {
    let mark = module.directory.0.join(MARK);
    let ended = super::super::unmarked::ENDED.lock();
    ended
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&mark)
}

#[tokio::test]
async fn a_withdrawal_that_cannot_be_marked_ends_the_module_after_the_owners_grace() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    std::fs::create_dir(module.directory.0.join(MARK)).expect("obstacle");
    let withdrawn = std::time::Instant::now();

    drop(output);

    while !ended(&module) {
        assert!(withdrawn.elapsed() < PAST_THE_END + PATIENCE, "never ended");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(withdrawn.elapsed() >= Duration::from_secs(4), "ended early");
}

#[tokio::test]
async fn a_withdrawal_that_is_marked_is_left_to_the_owner() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");

    drop(output);
    tokio::time::sleep(PAST_THE_END).await;

    assert!(!ended(&module));
}

#[tokio::test]
async fn a_module_that_is_ready_again_in_time_is_not_ended() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    // Withdrawn by the drop of the last context handle alone, without a shutdown, is what a
    // module that sets itself up again does; here the mark is all that is in the way.
    let mark = module.directory.0.join(MARK);
    std::fs::create_dir(&mark).expect("obstacle");
    module.cloudy.module.ports.lock().expect("ports").ready = None;
    std::fs::remove_dir(&mark).expect("obstacle gone");

    module.cloudy.ready().expect("ready again");
    tokio::time::sleep(PAST_THE_END).await;

    assert!(!ended(&module));
    drop(output);
}

/// Another context of this process, under the same report as `first`.
async fn second_context(first: &Module) -> ModuleContext {
    let bus = Arc::new(Watching {
        local: Local::new(),
        mark: first.directory.0.join(MARK),
        token_gone: Seen::default(),
        engine_gone: Seen::default(),
    });
    let mut binding = bindings(SENDER);
    binding.outputs.insert(
        "outgoing".to_owned(),
        OutputBinding {
            contract: contract("test.Probe"),
        },
    );
    let mut options = options(bus, binding);
    options.module_report_path = Some(first.directory.0.join("report.json"));
    ModuleContext::open(options).await.expect("second")
}

fn withdraw(cloudy: &ModuleContext) {
    cloudy.module.ports.lock().expect("ports").ready = None;
}

/// The owner sees the token of the other one, and would stop nothing.
#[tokio::test]
async fn an_unmarked_withdrawal_ends_nothing_while_another_context_is_ready() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let _first_output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("first ready");
    second.ready().expect("second ready");
    std::fs::create_dir(module.directory.0.join(MARK)).expect("obstacle");

    withdraw(&module.cloudy);
    tokio::time::sleep(PAST_THE_END).await;
    assert!(!ended(&module), "ended while a context is ready");

    withdraw(&second);
    tokio::time::sleep(PAST_THE_END).await;
    assert!(ended(&module), "the last one is gone as well");
}

/// Without a port that goes, which would request the shutdown by itself.
#[tokio::test]
async fn a_module_that_cannot_mark_its_withdrawal_is_asked_to_stop_after_the_grace() {
    let module = module(&["outgoing"]).await;
    let _output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    std::fs::create_dir(module.directory.0.join(MARK)).expect("obstacle");

    withdraw(&module.cloudy);

    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!module.cloudy.shutdown.is_triggered(), "asked early");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(module.cloudy.shutdown.is_triggered(), "never asked");
}

/// Opening a FIFO to write it blocks until somebody reads: a disk that does not answer.
#[cfg(unix)]
fn mark_hangs(module: &Module) {
    let made = std::process::Command::new("mkfifo")
        .arg(module.directory.0.join(MARK))
        .status()
        .expect("mkfifo");
    assert!(made.success());
}

/// The disk answers again, for as long as this is held.
#[cfg(unix)]
fn mark_answers(module: &Module) -> std::fs::File {
    use std::os::unix::fs::OpenOptionsExt;
    let mark = module.directory.0.join(MARK);
    let reader = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&mark)
        .expect("reader");
    // Nothing of the SDK still writes there when the fixture is removed.
    super::super::files::start(&mark, || ())
        .expect("queued")
        .recv_timeout(PATIENCE)
        .expect("the disk answers");
    reader
}

/// Drop `value` on a thread of its own, as it may not return.
#[cfg(unix)]
fn drop_aside<T: Send + 'static>(value: T) -> std::sync::mpsc::Receiver<()> {
    let (done, dropped) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(value);
        done.send(()).ok();
    });
    dropped
}

/// The program's cleanup starts behind this, so the SDK must not stand in it.
#[cfg(unix)]
#[tokio::test]
async fn a_mark_that_hangs_does_not_hold_up_the_release_of_a_port() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    mark_hangs(&module);

    let released = drop_aside(output).recv_timeout(Duration::from_secs(2));
    let asked = module.cloudy.shutdown.is_triggered();
    let _reader = mark_answers(&module);

    assert!(released.is_ok(), "the release waits for the disk");
    assert!(asked, "not asked to shut down");
}

#[cfg(unix)]
#[tokio::test]
async fn a_module_whose_mark_hangs_is_ended_all_the_same() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    mark_hangs(&module);
    let withdrawn = std::time::Instant::now();

    let _released = drop_aside(output);
    while !ended(&module) && withdrawn.elapsed() < PAST_THE_END + PATIENCE {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let took = withdrawn.elapsed();
    let ended = ended(&module);
    let _reader = mark_answers(&module);

    assert!(ended, "never ended");
    assert!(took >= Duration::from_secs(4), "ended early");
    assert!(took < PAST_THE_END, "ended late: {took:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn a_mark_that_is_only_slow_leaves_the_module_to_the_owner() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    mark_hangs(&module);

    let _released = drop_aside(output);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let _reader = mark_answers(&module);
    tokio::time::sleep(PAST_THE_END).await;

    assert!(!ended(&module));
}

/// The owner stops a module that it finds marked, and does not restart it.
#[tokio::test]
async fn a_mark_that_can_be_written_at_the_end_leaves_the_module_to_the_owner() {
    let module = module(&["outgoing"]).await;
    let _output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    let mark = module.directory.0.join(MARK);
    std::fs::create_dir(&mark).expect("obstacle");
    let withdrawn = std::time::Instant::now();
    withdraw(&module.cloudy);
    tokio::time::sleep(Duration::from_secs(3)).await;
    std::fs::remove_dir(&mark).expect("the disk is back");

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(mark.is_file(), "not marked");
    assert!(!ended(&module), "ended before the owner could stop it");

    // For an owner that does not stop it after all.
    while !ended(&module) {
        assert!(withdrawn.elapsed() < Duration::from_secs(12), "never ended");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The thread that writes the files of `module` is busy until the returned sender goes, or for
/// 5 s.
fn disk_hangs(module: &Module) -> std::sync::mpsc::Sender<()> {
    let (answer, hung) = std::sync::mpsc::channel::<()>();
    super::super::files::start(&module.directory.0.join(MARK), move || {
        hung.recv_timeout(Duration::from_secs(5)).ok();
    })
    .expect("queued");
    answer
}

#[tokio::test]
async fn a_disk_that_hangs_in_ready_holds_neither_a_release_nor_a_stop() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    let answer = disk_hangs(&module);
    std::thread::scope(|scope| {
        let ready = scope.spawn(|| module.cloudy.ready().is_ok());
        std::thread::sleep(Duration::from_millis(200));
        let released = std::time::Instant::now();
        module.cloudy.shutdown.trigger();
        drop(output);
        assert!(
            released.elapsed() < Duration::from_secs(1),
            "the release waits"
        );

        assert!(!ready.join().expect("ready"), "announced");
        assert!(released.elapsed() < Duration::from_secs(2), "ready() waits");
    });
    drop(answer);
    disk_idle(&module);
}

#[tokio::test]
async fn a_port_released_while_the_report_is_written_is_not_announced() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    let answer = disk_hangs(&module);
    std::thread::scope(|scope| {
        let ready = scope.spawn(|| module.cloudy.ready().is_ok());
        std::thread::sleep(Duration::from_millis(200));
        drop(output);
        // The disk answers.
        drop(answer);

        assert!(!ready.join().expect("ready"), "announced without its port");
    });
    assert!(
        module
            .cloudy
            .module
            .ports
            .lock()
            .expect("ports")
            .ready
            .is_none()
    );
}

/// The owner kills the process 2 s after it asked it to stop; the cleanup needs that time.
#[cfg(unix)]
#[tokio::test]
async fn a_release_waits_less_once_shutdown_is_requested() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    mark_hangs(&module);
    module.cloudy.shutdown.trigger();
    let released = std::time::Instant::now();

    let dropped = drop_aside(output).recv_timeout(Duration::from_secs(2));
    let took = released.elapsed();
    let _reader = mark_answers(&module);

    assert!(dropped.is_ok(), "the release waits for the disk");
    assert!(took < Duration::from_millis(400), "{took:?}");
}

/// Wait until everything handed to the file thread of `module` is done.
fn disk_idle(module: &Module) {
    super::super::files::start(&module.directory.0.join(MARK), || ())
        .expect("queued")
        .recv_timeout(PATIENCE)
        .expect("the disk answers");
}

/// Long past the last moment at which a module that was not ready again is ended.
const PAST_THE_LAST_END: Duration = Duration::from_secs(10);

/// A has withdrawn, the mark hangs, and B becomes ready once the disk is back.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_context_ready_once_a_hung_disk_is_back_is_not_ended() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("first ready");
    mark_hangs(&module);
    let _released = drop_aside(output);
    // Past the check at 2 s, before the end at 4 s.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let _reader = mark_answers(&module);
    second.ready().expect("second ready");

    tokio::time::sleep(PAST_THE_LAST_END).await;

    assert!(
        !module.directory.0.join(MARK).exists(),
        "a mark beside a ready report"
    );
    assert!(!ended(&module), "ended although B is ready");
}

/// The same with a disk that fails.
#[tokio::test(flavor = "multi_thread")]
async fn a_context_ready_once_a_failing_disk_is_back_is_not_ended() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let _first_output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("first ready");
    let mark = module.directory.0.join(MARK);
    std::fs::create_dir(&mark).expect("obstacle");
    withdraw(&module.cloudy);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    std::fs::remove_dir(&mark).expect("disk back");
    second.ready().expect("second ready");

    tokio::time::sleep(PAST_THE_LAST_END).await;

    assert!(!mark.exists(), "a mark beside a ready report");
    assert!(!ended(&module), "ended although B is ready");
}

/// A second `ready` that fails has not made anyone ready.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_ready_that_fails_does_not_keep_the_module_alive() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let _first_output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("first ready");
    std::fs::create_dir(module.directory.0.join(MARK)).expect("obstacle");
    withdraw(&module.cloudy);
    let temporary = format!("report.{}.tmp", std::process::id());
    std::fs::create_dir(module.directory.0.join(temporary)).expect("obstacle");
    assert!(second.ready().is_err(), "ready");

    tokio::time::sleep(PAST_THE_LAST_END).await;

    assert!(ended(&module), "lives on with nobody ready");
}

/// A thread that dies drops its port while another is still in `ready`: the module has to be
/// asked to stop all the same, as nothing else would.
#[cfg(unix)]
#[tokio::test]
async fn a_port_dropped_while_ready_hangs_withdraws_as_after_it() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    let answer = disk_hangs(&module);
    std::thread::scope(|scope| {
        let ready = scope.spawn(|| module.cloudy.ready().is_ok());
        std::thread::sleep(Duration::from_millis(200));
        let dropped = std::time::Instant::now();
        drop(output);
        assert!(
            dropped.elapsed() < Duration::from_secs(1),
            "the release waits"
        );
        assert!(module.cloudy.shutdown.is_triggered(), "not asked to stop");
        assert!(!ready.join().expect("ready"), "announced");
        while !ended(&module) && dropped.elapsed() < PAST_THE_END + PATIENCE {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(ended(&module), "never ended");
        assert!(dropped.elapsed() >= Duration::from_secs(4), "ended early");
    });
    drop(answer);
    disk_idle(&module);
}

/// Seen at the check after 2 s, a mark that was late leaves the module alone: nothing asks it
/// to stop.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_mark_seen_at_the_check_asks_nothing_of_the_module() {
    let module = module(&["outgoing"]).await;
    let _output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    mark_hangs(&module);
    withdraw(&module.cloudy);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let _reader = mark_answers(&module);

    tokio::time::sleep(Duration::from_secs(3)).await;

    assert!(!module.cloudy.shutdown.is_triggered(), "asked to stop");
    assert!(!ended(&module));
}

#[tokio::test]
async fn a_report_that_changed_while_it_was_written_is_written_again() {
    let module = module(&["outgoing"]).await;
    let _output = open(&module.cloudy);
    let answer = disk_hangs(&module);
    let live = Arc::new(());
    std::thread::scope(|scope| {
        let ready = scope.spawn(|| module.cloudy.ready().is_ok());
        std::thread::sleep(Duration::from_millis(200));
        {
            let mut ports = module.cloudy.module.ports.lock().expect("ports");
            let first = &ports.outputs["outgoing"];
            let more = super::super::Registration {
                contract: first.contract.clone(),
                transport_type: first.transport_type.clone(),
                live: Arc::downgrade(&live),
            };
            ports.outputs.insert("later".to_owned(), more);
        }
        drop(answer);
        assert!(ready.join().expect("ready"), "not ready");
    });
    let report = std::fs::read_to_string(module.directory.0.join("report.json")).expect("report");
    assert!(report.contains("later"), "{report}");
}

/// A log that never returns: a disk that hangs under it.
struct Stuck(Arc<Mutex<std::sync::mpsc::Receiver<()>>>);

impl std::io::Write for Stuck {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let hung = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        hung.recv().ok();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_log_that_hangs_does_not_hold_up_the_release_of_a_port() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    // The SDK has something to say when the mark cannot be made.
    std::fs::create_dir(module.directory.0.join(MARK)).expect("obstacle");
    let (answer, hung) = std::sync::mpsc::channel::<()>();
    let hung = Arc::new(Mutex::new(hung));
    let log = tracing_subscriber::fmt()
        .with_writer(move || Stuck(Arc::clone(&hung)))
        .finish();
    let log = tracing::Dispatch::new(log);
    let (done, dropped) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        tracing::dispatcher::with_default(&log, move || drop(output));
        done.send(()).ok();
    });

    let released = dropped.recv_timeout(Duration::from_secs(2));
    drop(answer);

    assert!(released.is_ok(), "the release waits for the log");
}

/// Keep the file thread of `module` busy until the returned sender goes.
fn gate(module: &Module) -> std::sync::mpsc::Sender<()> {
    let (open, shut) = std::sync::mpsc::channel::<()>();
    drop(super::super::files::start(
        &module.directory.0.join(MARK),
        move || {
            let _ = shut.recv_timeout(Duration::from_secs(20));
        },
    ));
    open
}

/// B hands its report over, A withdraws while B is writing, B becomes ready, and A's mark
/// hangs afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn a_context_that_was_writing_when_another_withdrew_is_not_ended() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let _first_output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("first ready");
    let before_report = gate(&module);
    std::thread::scope(|scope| {
        let writing = scope.spawn(|| second.ready());
        std::thread::sleep(Duration::from_millis(200));
        let before_mark = gate(&module);
        withdraw(&module.cloudy);
        drop(before_report);
        writing.join().expect("join").expect("second ready");
        std::thread::sleep(PAST_THE_LAST_END);
        assert!(!ended(&module), "ended although B is ready");
        drop(before_mark);
    });
    disk_idle(&module);
    assert!(
        !module.directory.0.join(MARK).exists(),
        "a mark beside a ready report"
    );
}

/// A withdrew on a disk that hangs, and B's report never gets written.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_report_that_never_returns_cancels_nothing() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let _first_output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("first ready");
    mark_hangs(&module);
    withdraw(&module.cloudy);
    std::thread::scope(|scope| {
        let writing = scope.spawn(|| second.ready().is_ok());
        std::thread::sleep(PAST_THE_END);
        let asked = module.cloudy.shutdown.is_triggered();
        let ended = ended(&module);
        let _reader = mark_answers(&module);
        writing.join().expect("join");
        assert!(asked, "not asked to stop");
        assert!(ended, "lives on with nobody ready");
    });
}

/// The report of a second `ready` has taken the place of the mark, and the call fails after
/// that: the mark is made again at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_mark_removed_for_a_ready_that_fails_is_made_again_at_once() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let _first_output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("first ready");
    withdraw(&module.cloudy);
    let mark = module.directory.0.join(MARK);
    assert!(mark.exists(), "not marked");
    let before_report = gate(&module);
    std::thread::scope(|scope| {
        let writing = scope.spawn(|| second.ready().is_ok());
        std::thread::sleep(Duration::from_millis(200));
        {
            // Gone without a drop, which would be a withdrawal of its own.
            let mut ports = second.module.ports.lock().expect("ports");
            let port = ports.outputs.get_mut("outgoing").expect("port");
            port.live = std::sync::Weak::new();
        }
        drop(before_report);
        assert!(!writing.join().expect("join"), "announced");
    });
    std::thread::sleep(Duration::from_millis(500));

    assert!(
        mark.exists(),
        "nobody is ready, and no mark tells the owner"
    );
}

/// A mark that landed beside a newer report is removed, and the SDK knows that it is gone: a
/// later withdrawal on a disk that hangs still ends the module.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn after_a_late_mark_was_removed_a_later_withdrawal_still_ends_the_module() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let _first_output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("first ready");
    let before_report = gate(&module);
    std::thread::scope(|scope| {
        let writing = scope.spawn(|| second.ready());
        std::thread::sleep(Duration::from_millis(200));
        let before_mark = gate(&module);
        withdraw(&module.cloudy);
        drop(before_report);
        writing.join().expect("join").expect("second ready");
        drop(before_mark);
    });
    disk_idle(&module);
    assert!(!module.directory.0.join(MARK).exists(), "not removed");
    mark_hangs(&module);

    withdraw(&second);
    std::thread::sleep(PAST_THE_END);

    let ended = ended(&module);
    let _reader = mark_answers(&module);
    assert!(ended, "lives on with nobody ready");
}

/// A context is made anew on a disk that does not come back: the old one is asked at 2 s all
/// the same, so that its cleanup has 2 s before the end.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_ready_that_waits_for_a_hanging_disk_does_not_put_off_the_request() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let _first_output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("first ready");
    mark_hangs(&module);
    withdraw(&module.cloudy);
    std::thread::scope(|scope| {
        let writing = scope.spawn(|| second.ready().is_ok());
        std::thread::sleep(Duration::from_secs(3));
        let asked = module.cloudy.shutdown.is_triggered();
        let early = ended(&module);
        std::thread::sleep(Duration::from_secs(2));
        let ended = ended(&module);
        let _reader = mark_answers(&module);
        writing.join().expect("join");
        assert!(asked, "not asked at 2 s");
        assert!(!early, "ended early");
        assert!(ended, "not ended at 4 s");
    });
}

/// Ending waits for a child that is being started. Meanwhile others release what they hold.
#[tokio::test(flavor = "multi_thread")]
async fn an_end_that_hangs_holds_up_no_other_release() {
    let hung = module(&["outgoing"]).await;
    let other = module(&["outgoing"]).await;
    let first = open(&hung.cloudy);
    let second = open(&other.cloudy);
    hung.cloudy.ready().expect("ready");
    other.cloudy.ready().expect("ready");
    let (held, holding) = std::sync::mpsc::channel::<()>();
    let mark = hung.directory.0.join(MARK);
    std::fs::create_dir(&mark).expect("obstacle");
    super::super::unmarked::HELD
        .lock()
        .expect("held")
        .insert(mark, holding);
    drop(first);
    std::thread::sleep(PAST_THE_END);
    assert!(ended(&hung), "not ended");

    let released = drop_aside(second).recv_timeout(Duration::from_secs(2));
    drop(held);

    assert!(released.is_ok(), "the release waits for the end of another");
}

/// From now on no thread can be started for the file of `module`; with `hung`, the start does
/// not even return until that sender goes.
fn no_more_threads(module: &Module, hung: Option<std::sync::mpsc::Receiver<()>>) {
    super::super::files::NO_THREADS
        .lock()
        .expect("threads")
        .insert(module.directory.0.join(MARK), hung);
}

/// The thread of a mark is there since `ready`: ending it while idle would leave a driver
/// that ignores the shutdown running, unmarked, where no thread can be started any more.
#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawal_is_marked_where_no_thread_can_be_started_any_more() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    tokio::time::sleep(Duration::from_millis(200)).await;
    no_more_threads(&module, None);

    drop(output);

    assert!(module.directory.0.join(MARK).exists(), "not marked");
}

/// Nor does a release wait for the start of a thread, which can hang: the motor stays on.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_does_not_wait_for_a_thread_to_be_started() {
    let module = module(&["outgoing"]).await;
    let second = second_context(&module).await;
    let output = open(&module.cloudy);
    let _second_output = open(&second);
    module.cloudy.ready().expect("ready");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (hung, holding) = std::sync::mpsc::channel::<()>();
    no_more_threads(&module, Some(holding));

    let released = drop_aside(output).recv_timeout(Duration::from_secs(2));
    drop(hung);

    assert!(released.is_ok(), "the release waits for a thread");
    assert!(module.directory.0.join(MARK).exists(), "not marked");
}

/// Decided to end, and a context is ready before it is carried out.
#[tokio::test(flavor = "multi_thread")]
async fn a_context_ready_before_the_end_is_carried_out_keeps_the_process() {
    let module = module(&["outgoing"]).await;
    let output = open(&module.cloudy);
    module.cloudy.ready().expect("ready");
    let mark = module.directory.0.join(MARK);
    std::fs::create_dir(&mark).expect("obstacle");
    super::super::unmarked::READY_BEFORE_END
        .lock()
        .expect("marks")
        .push(mark.clone());

    drop(output);
    std::thread::sleep(PAST_THE_END);

    let waiting = super::super::unmarked::READY_BEFORE_END
        .lock()
        .expect("marks")
        .contains(&mark);
    assert!(!waiting, "the end was never decided");
    assert!(!ended(&module), "ended although a context is ready");
}
