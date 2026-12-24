//! A callback that panics ends the session (`reiny_engine`, "The contract").

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Weak};
use std::time::Duration;

use reiny_engine::Result;
use zenoh::{Session, Wait};

/// How long the thread of a panicked callback waits for the line about it to be written.
const LOG_PATIENCE: Duration = Duration::from_millis(100);

/// What a callback holds to end the session it was declared on.
#[derive(Clone)]
pub(crate) struct End {
    /// Weak: the session keeps its callbacks, and would not close on drop if they kept it.
    session: Weak<Session>,
    dead: Arc<AtomicBool>,
}

impl End {
    pub(crate) fn new(session: &Arc<Session>) -> Self {
        Self {
            session: Arc::downgrade(session),
            dead: Arc::default(),
        }
    }

    /// Run `callback` and end the session if it panics. The panic stops here: the thread belongs
    /// to zenoh, which would go on with one link never read again, or to whoever called the engine.
    pub(crate) fn run(&self, callback: impl FnOnce()) {
        if catch_unwind(AssertUnwindSafe(callback)).is_err() {
            self.end();
        }
    }

    /// [`run`](Self::run) for a delivery that handles its own end, which the panic must reach.
    pub(crate) fn run_and_unwind(&self, callback: impl FnOnce()) {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(callback)) {
            self.end();
            resume_unwind(panic);
        }
    }

    /// `Err` once a callback has panicked.
    pub(crate) fn check(&self) -> Result<()> {
        anyhow::ensure!(
            !self.dead.load(Ordering::Acquire),
            "zenoh: a callback panicked and the session was closed"
        );
        Ok(())
    }

    fn end(&self) {
        if self.dead.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(session) = self.session.upgrade() {
            // On a thread of its own: closing waits for zenoh's tasks, and this may be one.
            let closing = std::thread::Builder::new()
                .name("reiny-zenoh-close".into())
                // Unlogged: zenoh logs on this thread before it closes anything, and a log that
                // cannot be written would stop it there.
                .spawn(move || {
                    tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
                        session.close().wait()
                    })
                });
            // Without the thread every call still fails; only the peers are not told.
            drop(closing);
        }
        // Last, and on a thread of its own. Writing it can panic, or block for ever, and the
        // callback's thread has to return: closing the session waits for it. Waited for briefly,
        // so that the line is out before the module ends.
        let subscriber = tracing::dispatcher::get_default(Clone::clone);
        let (written, done) = sync_channel::<()>(0);
        let line = std::thread::Builder::new()
            .name("reiny-zenoh-log".into())
            .spawn(move || {
                // Dropped, ending the wait, when the line is written or its writing unwinds.
                let _written = written;
                tracing::dispatcher::with_default(&subscriber, || {
                    tracing::error!("zenoh: a callback panicked; closing the session");
                });
            });
        drop(line);
        let _ = done.recv_timeout(LOG_PATIENCE);
    }
}
