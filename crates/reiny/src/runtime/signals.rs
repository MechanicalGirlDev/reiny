//! The process's termination signals: the first asks every running `run_with` to shut down, a
//! second one ends the process at once. On unix they are SIGINT and SIGTERM, on Windows Ctrl+C.
//!
//! Only signals are counted: a stop from the deployment owner, or a shutdown the program asked
//! for, is not one. They are watched on a thread of their own, so that a second one is taken even
//! while the runtime is blocked or being dropped. The watch lasts as long as the process.

use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Instant;

use crate::shutdown::Shutdown;

/// What a signal does.
#[derive(Debug, PartialEq, Eq)]
enum Response {
    /// The first one: the running `run_with`s have been asked to shut down.
    Shutdown,
    /// A copy of the first one.
    #[allow(dead_code)]
    Ignore,
    /// End the process.
    Exit,
}

struct Watched {
    /// The shutdown of every `run_with` that has not returned.
    running: Vec<(u64, Shutdown)>,
    received: u32,
    next: u64,
}

impl Watched {
    const fn new() -> Self {
        Self {
            running: Vec::new(),
            received: 0,
            next: 0,
        }
    }

    fn register(&mut self, shutdown: Shutdown) -> u64 {
        if self.running.is_empty() {
            self.received = 0;
        }
        self.next += 1;
        self.running.push((self.next, shutdown));
        self.next
    }

    fn unregister(&mut self, id: u64) {
        self.running.retain(|(other, _)| *other != id);
    }

    fn signal(&mut self, _now: Instant) -> Response {
        self.received += 1;
        if self.received > 1 {
            return Response::Exit;
        }
        for (_, shutdown) in &self.running {
            shutdown.trigger();
        }
        Response::Shutdown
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
/// this returns. Where they cannot be, none arrives: "cannot wait" must not mean "exit right now".
pub(super) fn watch(shutdown: Shutdown) -> Registration {
    static SUBSCRIBED: OnceLock<()> = OnceLock::new();
    let id = watched().register(shutdown);
    SUBSCRIBED.get_or_init(|| {
        if let Err(error) = subscribe() {
            tracing::warn!(%error, "cannot watch for termination signals");
        }
    });
    Registration(id)
}

/// `code` is what the process exits with when this signal forces the exit.
fn received(name: &str, code: i32) {
    let mut watched = watched();
    if watched.received == 0 {
        tracing::info!("{name} received; shutting down (a second signal exits at once)");
    }
    let response = watched.signal(Instant::now());
    drop(watched);
    if response == Response::Exit {
        crate::managed::exit_now(code);
    }
}

#[cfg(unix)]
fn subscribe() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (mut interrupt, mut terminate) = {
        let _entered = runtime.enter();
        (
            signal(SignalKind::interrupt())?,
            signal(SignalKind::terminate())?,
        )
    };
    spawn(move || {
        runtime.block_on(async {
            loop {
                tokio::select! {
                    Some(()) = interrupt.recv() => received("Ctrl+C", 130),
                    Some(()) = terminate.recv() => received("SIGTERM", 143),
                    else => break,
                }
            }
        });
    })
}

#[cfg(windows)]
fn subscribe() -> std::io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut interrupt = {
        let _entered = runtime.enter();
        tokio::signal::windows::ctrl_c()?
    };
    spawn(move || {
        runtime.block_on(async {
            while interrupt.recv().await.is_some() {
                received("Ctrl+C", 130);
            }
        });
    })
}

fn spawn(watch: impl FnOnce() + Send + 'static) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name("reiny-signals".into())
        .spawn(watch)
        .map(drop)
}

#[cfg(test)]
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
        assert_eq!(watched.signal(first), Response::Shutdown);
        assert!(shutdown.is_triggered());
        for millis in [0, 1, 250, 500] {
            let response = watched.signal(after(first, millis));
            assert_eq!(response, Response::Ignore, "{millis} ms");
        }
    }

    #[test]
    fn the_window_is_counted_from_the_first_signal_however_many_follow() {
        let (mut watched, ..) = one_run();
        let first = Instant::now();
        assert_eq!(watched.signal(first), Response::Shutdown);
        for millis in [100, 200, 300, 400, 499] {
            let response = watched.signal(after(first, millis));
            assert_eq!(response, Response::Ignore, "{millis} ms");
        }
        assert_eq!(watched.signal(after(first, 501)), Response::Exit);
    }

    #[test]
    fn a_run_that_starts_when_no_other_is_running_begins_again() {
        let (mut watched, id, _) = one_run();
        let first = Instant::now();
        assert_eq!(watched.signal(first), Response::Shutdown);
        watched.unregister(id);
        let next = Shutdown::new();
        watched.register(next.clone());
        assert!(!next.is_triggered());
        assert_eq!(watched.signal(after(first, 10_000)), Response::Shutdown);
        assert!(next.is_triggered());
    }

    #[test]
    fn a_run_that_joins_a_stopping_process_is_asked_to_shut_down() {
        let (mut watched, ..) = one_run();
        assert_eq!(watched.signal(Instant::now()), Response::Shutdown);
        let joining = Shutdown::new();
        watched.register(joining.clone());
        assert!(joining.is_triggered());
    }

    #[test]
    fn with_no_run_left_to_ask_the_first_signal_ends_the_process() {
        let (mut watched, id, _) = one_run();
        watched.unregister(id);
        assert_eq!(watched.signal(Instant::now()), Response::Exit);
    }

    #[test]
    fn a_copy_of_the_signal_that_stopped_the_runs_is_ignored_after_they_returned() {
        let (mut watched, id, _) = one_run();
        let first = Instant::now();
        assert_eq!(watched.signal(first), Response::Shutdown);
        watched.unregister(id);
        assert_eq!(watched.signal(after(first, 10)), Response::Ignore);
        assert_eq!(watched.signal(after(first, 600)), Response::Exit);
    }
}
