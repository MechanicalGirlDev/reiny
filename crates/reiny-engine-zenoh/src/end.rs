//! A callback that panics ends the session (`reiny_engine`, "The contract").

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use reiny_engine::QueryCallback;

use reiny_engine::Result;
use zenoh::{Session, Wait};

/// How long the thread of a panicked callback waits for the line about it to be written.
const LOG_PATIENCE: Duration = Duration::from_millis(500);

/// A responder's callback, where the end of the session can take it before anything else goes.
pub(crate) type Responder = Mutex<Option<Arc<QueryCallback>>>;

/// What the callback of a subscription or a watcher holds. The fields go in this order.
pub(crate) struct Delivering<T> {
    _first: RespondersFirst,
    pub(crate) on_event: T,
}

/// zenoh closes a session by dropping the queryables last. So when the program closes it, the
/// first other callback to go takes the responders' with it, before its stream ends.
struct RespondersFirst(End);

impl Drop for RespondersFirst {
    fn drop(&mut self) {
        if self.0.session.upgrade().is_some_and(|it| it.is_closed()) {
            self.0.drop_responders();
        }
    }
}

/// What a callback holds to end the session it was declared on.
#[derive(Clone)]
pub(crate) struct End {
    /// Weak: the session keeps its callbacks, and would not close on drop if they kept it.
    session: Weak<Session>,
    dead: Arc<AtomicBool>,
    responders: Arc<Mutex<Vec<Weak<Responder>>>>,
}

impl End {
    pub(crate) fn new(session: &Arc<Session>) -> Self {
        Self {
            session: Arc::downgrade(session),
            dead: Arc::default(),
            responders: Arc::default(),
        }
    }

    /// Hold the callback of a subscription or a watcher.
    pub(crate) fn delivering<T>(&self, on_event: T) -> Delivering<T> {
        Delivering {
            _first: RespondersFirst(self.clone()),
            on_event,
        }
    }

    /// Hold the callback of a responder for its queryable, so that [`end`](Self::end) can drop it.
    pub(crate) fn hold(&self, callback: QueryCallback) -> Arc<Responder> {
        let held = Arc::new(Mutex::new(Some(Arc::new(callback))));
        let mut responders = lock(&self.responders);
        responders.retain(|responder| responder.strong_count() > 0);
        responders.push(Arc::downgrade(&held));
        held
    }

    /// Closing the session drops the callbacks in an order of its own, and the responders have to
    /// go first.
    fn drop_responders(&self) {
        let responders = std::mem::take(&mut *lock(&self.responders));
        for responder in responders.iter().filter_map(Weak::upgrade) {
            let callback = lock(&responder).take();
            // Outside the lock, and caught: a destructor of the program's.
            let _ = catch_unwind(AssertUnwindSafe(|| drop(callback)));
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
        self.drop_responders();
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

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
