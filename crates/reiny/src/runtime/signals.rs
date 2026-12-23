//! The process's termination signals: the first asks every running `run_with` to shut down, and
//! one that comes later than [`REPEAT_WINDOW`] after it ends the process at once. On unix they are
//! SIGINT and SIGTERM, on Windows Ctrl+C.
//!
//! Only signals are counted: a stop from the deployment owner, or a shutdown the program asked
//! for, is not one. They are watched on a thread of their own, so that a later one is taken even
//! while the runtime is blocked or being dropped. The watch lasts as long as the process.

use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError, mpsc};
use std::time::{Duration, Instant};

use crate::shutdown::Shutdown;

/// A signal this soon after the first one is taken for a copy of it, not for a second request. A
/// parent that passes signals on (GNU `timeout`, a wrapper script) turns one key press into two,
/// and the forced exit would then skip the cooperative cleanup, the release of motors say. A
/// copy that arrives later than this still forces the exit.
const REPEAT_WINDOW: Duration = Duration::from_millis(500);

/// How long a signal waits for its log line, so that the line is written before the process can
/// end. A sink that is not drained delays the signal by this and no more.
const LOG_PATIENCE: Duration = Duration::from_millis(100);

/// What a signal does.
#[derive(Debug, PartialEq, Eq)]
enum Response {
    /// The first one: the running `run_with`s have been asked to shut down, or, with none to
    /// ask, the next one will be.
    Shutdown,
    /// A copy of the first one.
    Ignore,
    /// End the process.
    Exit,
}

struct Watched {
    /// The shutdown of every `run_with` that has not returned.
    running: Vec<(u64, Shutdown)>,
    /// When the first signal arrived. Forgotten when a `run_with` starts and no other is running,
    /// unless no run has answered it yet.
    first: Option<Instant>,
    /// The first signal found no run to ask: the next `run_with` is still to be asked.
    unanswered: bool,
    next: u64,
}

impl Watched {
    const fn new() -> Self {
        Self {
            running: Vec::new(),
            first: None,
            unanswered: false,
            next: 0,
        }
    }

    /// Whether a signal has someone to ask: a run that is already ending cannot answer it.
    fn has_a_run_to_ask(&self) -> bool {
        self.running
            .iter()
            .any(|(_, shutdown)| !shutdown.is_triggered())
    }

    fn register(&mut self, shutdown: Shutdown) -> u64 {
        if self.running.is_empty() && !self.unanswered {
            self.first = None;
        } else if self.first.is_some() {
            // The process is being stopped, or was asked to while no run could answer: this one
            // is not to run on until a forced exit.
            shutdown.trigger();
            self.unanswered = false;
        }
        self.next += 1;
        self.running.push((self.next, shutdown));
        self.next
    }

    fn unregister(&mut self, id: u64) {
        self.running.retain(|(other, _)| *other != id);
    }

    /// `announce` is called for the first signal, before the runs are asked: they may end the
    /// process at once.
    fn signal(&mut self, now: Instant, announce: impl FnOnce()) -> Response {
        match self.first {
            Some(first) if now.saturating_duration_since(first) <= REPEAT_WINDOW => {
                Response::Ignore
            }
            Some(_) => Response::Exit,
            None => {
                announce();
                self.first = Some(now);
                self.unanswered = !self.has_a_run_to_ask();
                for (_, shutdown) in &self.running {
                    shutdown.trigger();
                }
                Response::Shutdown
            }
        }
    }
}

static WATCHED: Mutex<Watched> = Mutex::new(Watched::new());

fn watched() -> MutexGuard<'static, Watched> {
    WATCHED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One `run_with`'s interest in the signals; dropping it ends that.
pub(super) struct Registration(u64);

impl Drop for Registration {
    fn drop(&mut self) {
        watched().unregister(self.0);
    }
}

/// Trigger `shutdown` on the first termination signal from now on. The signals are subscribed when
/// this returns. One that cannot be subscribed never triggers it and keeps its default action,
/// which ends the process without cleanup and leaves owned children behind: "cannot wait" must
/// not mean "exit right now".
pub(super) fn watch(shutdown: Shutdown) -> Registration {
    static SUBSCRIBED: OnceLock<()> = OnceLock::new();
    let id = watched().register(shutdown);
    SUBSCRIBED.get_or_init(|| {
        if let Err(error) = subscribe(spawn) {
            tracing::warn!(
                %error,
                "cannot watch for termination signals; one that is not subscribed ends the \
                 process without cleanup, and owned children remain"
            );
        }
    });
    Registration(id)
}

/// `code` is what the process exits with when this signal forces the exit.
fn received(name: &'static str, code: i32) {
    let now = Instant::now();
    let mut watched = watched();
    // Only for the wording.
    let asking = watched.has_a_run_to_ask();
    let response = watched.signal(now, || {
        log_aside(move || {
            if asking {
                tracing::info!(
                    "{name} received; shutting down (another signal after {REPEAT_WINDOW:?} exits at once)"
                );
            } else {
                tracing::info!(
                    "{name} received with no run_with left to ask; the program goes on, a \
                     run_with that starts now is asked to shut down at once, and another signal \
                     after {REPEAT_WINDOW:?} ends the program"
                );
            }
        });
    });
    drop(watched);
    match response {
        Response::Shutdown => {}
        Response::Ignore => log_aside(move || {
            tracing::debug!("{name} received within {REPEAT_WINDOW:?} of the first; ignored");
        }),
        Response::Exit => {
            log_aside(move || {
                tracing::warn!(
                    "{name} received; exiting at once with status {code}: owned children are \
                     killed, nothing else is cleaned up"
                );
            });
            crate::managed::exit_now(code)
        }
    }
}

/// Log on a thread of its own: a log sink that is not drained must not keep the next signal from
/// being taken.
fn log_aside(log: impl FnOnce() + Send + 'static) {
    let (done, logged) = mpsc::channel::<()>();
    let line = move || {
        log();
        drop(done);
    };
    // Without a thread the line is lost, which is better than a deaf watch.
    if std::thread::Builder::new().spawn(line).is_ok() {
        // Returns when the line is written, or when the patience runs out.
        let _ = logged.recv_timeout(LOG_PATIENCE);
    }
}

/// What the watching thread runs.
type Watch = Box<dyn FnOnce() + Send>;

/// Start the watching thread and subscribe the signals on it. Nothing is installed before the
/// thread that reads it runs: a handler without a reader would swallow the signal for good.
fn subscribe(start: impl FnOnce(Watch) -> std::io::Result<()>) -> std::io::Result<()> {
    let (report, subscribed) = mpsc::channel();
    start(Box::new(move || run_watch(&report)))?;
    subscribed
        .recv()
        .unwrap_or_else(|_| Err(std::io::Error::other("the watching thread ended")))
}

/// The watching thread. It never returns once it has a runtime.
fn run_watch(report: &mpsc::Sender<std::io::Result<()>>) {
    match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime.block_on(async {
            let _ = report.send(listen());
            std::future::pending::<()>().await;
        }),
        Err(error) => {
            let _ = report.send(Err(error));
        }
    }
}

/// Subscribe the signals, each with a task that reads it, so that one which was subscribed
/// before another failed is still read.
#[cfg(unix)]
fn listen() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut outcome = Ok(());
    for (kind, name, code) in [
        (SignalKind::interrupt(), "Ctrl+C", 130),
        (SignalKind::terminate(), "SIGTERM", 143),
    ] {
        match signal(kind) {
            Ok(mut signals) => {
                tokio::spawn(async move {
                    while signals.recv().await.is_some() {
                        received(name, code);
                    }
                });
            }
            Err(error) => outcome = Err(error),
        }
    }
    outcome
}

#[cfg(windows)]
fn listen() -> std::io::Result<()> {
    let mut interrupt = tokio::signal::windows::ctrl_c()?;
    tokio::spawn(async move {
        while interrupt.recv().await.is_some() {
            received("Ctrl+C", 130);
        }
    });
    Ok(())
}

fn spawn(watch: Watch) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name("reiny-signals".into())
        .spawn(watch)
        .map(drop)
}

#[cfg(test)]
#[allow(clippy::expect_used)] // tests may fail by panicking
mod tests {
    use std::time::Duration;

    use super::*;

    fn one_run() -> (Watched, u64, Shutdown) {
        let mut watched = Watched::new();
        let shutdown = Shutdown::new();
        let id = watched.register(shutdown.clone());
        (watched, id, shutdown)
    }

    fn after(first: Instant, millis: u64) -> Instant {
        first + Duration::from_millis(millis)
    }

    #[test]
    fn a_signal_within_half_a_second_of_the_first_is_not_counted() {
        let (mut watched, _, shutdown) = one_run();
        let first = Instant::now();
        assert_eq!(watched.signal(first, || {}), Response::Shutdown);
        assert!(shutdown.is_triggered());
        for millis in [0, 1, 250, 500] {
            let response = watched.signal(after(first, millis), || {});
            assert_eq!(response, Response::Ignore, "{millis} ms");
        }
    }

    #[test]
    fn the_window_is_counted_from_the_first_signal_however_many_follow() {
        let (mut watched, ..) = one_run();
        let first = Instant::now();
        assert_eq!(watched.signal(first, || {}), Response::Shutdown);
        for millis in [100, 200, 300, 400, 499] {
            let response = watched.signal(after(first, millis), || {});
            assert_eq!(response, Response::Ignore, "{millis} ms");
        }
        assert_eq!(watched.signal(after(first, 501), || {}), Response::Exit);
    }

    #[test]
    fn a_run_that_starts_when_no_other_is_running_begins_again() {
        let (mut watched, id, _) = one_run();
        let first = Instant::now();
        assert_eq!(watched.signal(first, || {}), Response::Shutdown);
        watched.unregister(id);
        let next = Shutdown::new();
        watched.register(next.clone());
        assert!(!next.is_triggered());
        assert_eq!(
            watched.signal(after(first, 10_000), || {}),
            Response::Shutdown
        );
        assert!(next.is_triggered());
    }

    #[test]
    fn a_run_that_joins_a_stopping_process_is_asked_to_shut_down() {
        let (mut watched, ..) = one_run();
        assert_eq!(watched.signal(Instant::now(), || {}), Response::Shutdown);
        let joining = Shutdown::new();
        watched.register(joining.clone());
        assert!(joining.is_triggered());
    }

    #[test]
    fn only_the_signal_that_asks_is_announced_and_before_the_runs_are_asked() {
        let (mut watched, _, shutdown) = one_run();
        let first = Instant::now();
        let mut announced = 0;
        watched.signal(first, || {
            assert!(!shutdown.is_triggered());
            announced += 1;
        });
        watched.signal(after(first, 10), || announced += 1);
        watched.signal(after(first, 600), || announced += 1);
        assert_eq!(announced, 1);
    }

    // A handler that nothing reads would leave the process deaf to the signal. In a child
    // process, as dispositions are process-wide.
    #[cfg(unix)]
    #[test]
    fn without_the_watching_thread_the_signals_keep_their_default_action() {
        use std::os::unix::process::ExitStatusExt;

        const CASE: &str = "REINY_TEST_NO_SIGNAL_THREAD";
        const NAME: &str = "runtime::signals::tests::without_the_watching_thread_the_signals_keep_their_default_action";
        if let Some(signal) = std::env::var(CASE).ok().and_then(|case| case.parse().ok()) {
            // Whatever the runner's parent ignores, start from the default.
            // SAFETY: changes only the disposition of one signal of this process.
            unsafe { libc::signal(signal, libc::SIG_DFL) };
            let refused = subscribe(|_| Err(std::io::Error::other("no thread")));
            assert!(refused.is_err());
            // SAFETY: raising a signal touches no memory.
            unsafe { libc::raise(signal) };
            return;
        }
        for signal in [libc::SIGINT, libc::SIGTERM] {
            let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", NAME])
                .env(CASE, signal.to_string())
                .output()
                .expect("child process");
            assert_eq!(output.status.signal(), Some(signal), "{:?}", output.status);
        }
    }

    #[test]
    fn with_no_run_left_only_a_later_second_signal_ends_the_process() {
        let (mut watched, id, shutdown) = one_run();
        watched.unregister(id);
        let first = Instant::now();
        assert_eq!(watched.signal(first, || {}), Response::Shutdown);
        assert!(!shutdown.is_triggered());
        assert_eq!(watched.signal(after(first, 500), || {}), Response::Ignore);
        assert_eq!(watched.signal(after(first, 501), || {}), Response::Exit);
    }

    #[test]
    fn a_signal_between_two_runs_asks_the_next_one_and_only_that() {
        let mut watched = Watched::new();
        let first = Instant::now();
        assert_eq!(watched.signal(first, || {}), Response::Shutdown);
        let next = Shutdown::new();
        let id = watched.register(next.clone());
        assert!(next.is_triggered());
        assert_eq!(watched.signal(after(first, 501), || {}), Response::Exit);
        // That run answers it by ending: it is not carried over again.
        watched.unregister(id);
        let later = Shutdown::new();
        watched.register(later.clone());
        assert!(!later.is_triggered());
        assert_eq!(watched.signal(after(first, 502), || {}), Response::Shutdown);
    }

    #[test]
    fn a_run_that_is_already_ending_does_not_answer_a_signal() {
        let (mut watched, id, ending) = one_run();
        ending.trigger();
        assert_eq!(watched.signal(Instant::now(), || {}), Response::Shutdown);
        watched.unregister(id);
        let next = Shutdown::new();
        watched.register(next.clone());
        assert!(next.is_triggered());
    }

    #[test]
    fn a_run_that_starts_beside_an_ending_one_is_the_next_and_answers() {
        let (mut watched, ending_id, ending) = one_run();
        ending.trigger();
        assert_eq!(watched.signal(Instant::now(), || {}), Response::Shutdown);
        let next = Shutdown::new();
        let next_id = watched.register(next.clone());
        assert!(next.is_triggered());
        watched.unregister(ending_id);
        watched.unregister(next_id);
        let later = Shutdown::new();
        watched.register(later.clone());
        assert!(!later.is_triggered());
    }

    #[test]
    fn a_copy_of_the_signal_that_stopped_the_runs_is_ignored_after_they_returned() {
        let (mut watched, id, _) = one_run();
        let first = Instant::now();
        assert_eq!(watched.signal(first, || {}), Response::Shutdown);
        watched.unregister(id);
        assert_eq!(watched.signal(after(first, 10), || {}), Response::Ignore);
        assert_eq!(watched.signal(after(first, 600), || {}), Response::Exit);
    }
}
