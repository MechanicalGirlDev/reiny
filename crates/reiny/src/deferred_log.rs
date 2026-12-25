//! Log lines of the engine's threads, written on a thread of their own.
//!
//! Writing a log line can block, when standard output is a pipe that nobody reads, or panic, when
//! the disk is full and so is the error that would say so. A thread that receives for the engine
//! and does either stops what the module receives, the request of `reiny stop` among it. So a
//! callback hands its line over and never waits: the queue is bounded, and what does not fit is
//! dropped.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::LazyLock;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::time::Duration;

use tracing::{Dispatch, dispatcher};

/// Lines that may wait to be written.
const CAPACITY: usize = 64;

/// A line, and the subscriber of the thread that handed it over.
type Line = (Dispatch, Box<dyn FnOnce() + Send>);

static LINES: LazyLock<LogThread> = LazyLock::new(|| LogThread::new(CAPACITY));

/// Run `line`, which logs, on the log thread.
pub(crate) fn write(line: impl FnOnce() + Send + 'static) {
    LINES.write(line);
}

/// Wait until the lines handed over so far are written, for at most `patience`.
pub(crate) fn flush(patience: Duration) {
    LINES.flush(patience);
}

struct LogThread {
    /// `None` when no thread could be started: the lines are lost.
    lines: Option<SyncSender<Line>>,
}

impl LogThread {
    fn new(capacity: usize) -> Self {
        let (lines, waiting) = sync_channel::<Line>(capacity);
        let thread = std::thread::Builder::new().name("reiny-log".into());
        let spawned = thread.spawn(move || {
            for (subscriber, line) in waiting {
                // A line that panics is lost; the thread goes on with the next.
                let write = AssertUnwindSafe(|| dispatcher::with_default(&subscriber, line));
                let _ = catch_unwind(write);
            }
        });
        Self {
            lines: spawned.is_ok().then_some(lines),
        }
    }

    fn write(&self, line: impl FnOnce() + Send + 'static) {
        if let Some(lines) = &self.lines {
            let subscriber = dispatcher::get_default(Clone::clone);
            let _ = lines.try_send((subscriber, Box::new(line)));
        }
    }

    fn flush(&self, patience: Duration) {
        let (written, done) = sync_channel(1);
        self.write(move || {
            let _ = written.send(());
        });
        // A marker that was not taken goes with its sender, which ends the wait at once.
        let _ = done.recv_timeout(patience);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use std::sync::mpsc;
    use std::time::Instant;

    use super::*;

    const WAIT: Duration = Duration::from_secs(5);

    /// A line that does not return until the sender is dropped, once the log thread has it.
    fn block(log: &LogThread) -> mpsc::Sender<()> {
        let (release, gate) = mpsc::channel::<()>();
        let (entered, taken) = mpsc::channel();
        log.write(move || {
            let _ = entered.send(());
            let _ = gate.recv();
        });
        taken.recv_timeout(WAIT).expect("taken");
        release
    }

    #[test]
    fn a_blocked_log_holds_nobody_and_keeps_no_more_than_its_queue() {
        let log = std::sync::Arc::new(LogThread::new(2));
        let release = block(&log);
        let (written, lines) = mpsc::channel();
        // On a thread of its own: a `write` that waits must fail the test, not hang it.
        let (returned, all_returned) = mpsc::channel();
        let writer = std::sync::Arc::clone(&log);
        std::thread::spawn(move || {
            for line in 0..5 {
                let written = written.clone();
                writer.write(move || {
                    let _ = written.send(line);
                });
            }
            let _ = returned.send(());
        });
        all_returned
            .recv_timeout(WAIT)
            .expect("a full queue held up who writes");
        drop(release);
        assert_eq!(lines.iter().collect::<Vec<_>>(), [0, 1]);
    }

    /// The count a subscription hands over when it is dropped would else end with the process.
    #[test]
    fn the_end_of_a_module_waits_for_its_last_lines() {
        let (written, line) = mpsc::channel();
        write(move || {
            std::thread::sleep(Duration::from_millis(50));
            let _ = written.send(());
        });
        drop(crate::managed::ModuleRuntime::default());
        assert_eq!(line.try_recv(), Ok(()));
    }

    #[test]
    fn a_line_that_panics_does_not_end_the_thread() {
        let log = LogThread::new(4);
        log.write(|| panic!("no space left on device"));
        let (written, line) = mpsc::channel();
        log.write(move || {
            let _ = written.send(std::thread::current().name().map(str::to_owned));
        });
        let thread = line.recv_timeout(WAIT).expect("the next line");
        assert_eq!(thread.as_deref(), Some("reiny-log"));
    }

    #[test]
    fn a_flush_waits_for_what_was_handed_over_but_not_for_ever() {
        let log = LogThread::new(4);
        let (written, line) = mpsc::channel();
        log.write(move || {
            std::thread::sleep(Duration::from_millis(50));
            let _ = written.send(());
        });
        log.flush(WAIT);
        assert_eq!(line.try_recv(), Ok(()));

        let release = block(&log);
        let began = Instant::now();
        log.flush(Duration::from_millis(100));
        let waited = began.elapsed();
        assert!(
            waited >= Duration::from_millis(100) && waited < WAIT,
            "{waited:?}"
        );
        drop(release);
    }
}
