//! The owner is never held up by the bus. Every call on it runs on a thread of its own and is
//! waited for only so long. A thread that is late is left behind, and its answer goes with
//! it: what comes late is never taken for the answer to a later call.
//!
//! ```text
//! owner loop ── ready / request_stop / configure ──> Bounded ── a thread per call ──> Bus
//!     ^                                                 |
//!     └────── answer, or after the limit "no answer" ───┘
//! ```

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::mem::ManuallyDrop;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use reiny_launch::{ModuleObserver, PreparedDeployment, StopNotice};

/// Stop requests for one module that may hang before no further one is sent.
const HUNG_STOPS: usize = 8;
/// A wait for sessions is given up for a stop only after this long: an owner that has nothing
/// to open must not fail for the stop it is about to carry out.
const SETTLE: Duration = Duration::from_secs(1);
/// How often a wait for sessions looks whether a stop was asked for.
const SLICE: Duration = Duration::from_millis(100);
/// A working bus answers a readiness query within this, as the query's own limit is 200 ms.
/// A stop cuts the wait for one that takes longer.
const PROMPT: Duration = Duration::from_millis(250);

/// The bus as the owner uses it, each call as slow as the bus is.
pub(crate) trait Bus: Send + Sync + 'static {
    /// What a new plan needs, built while the old one stays in use.
    type Plan: Send + 'static;
    /// Calls `opened` after each session.
    fn open(&self, prepared: &PreparedDeployment, opened: &dyn Fn()) -> Result<Self::Plan>;
    /// Use `plan` from now on. Must not wait for the bus.
    fn install(&self, plan: Self::Plan) -> Result<()>;
    fn ready(&self, namespace: &str) -> Result<bool>;
    /// Who makes the requests from now on. Must not wait.
    fn owned_by(&self, _owner_generation: &str) {}
    /// What a request made now carries, to say whom it is meant for. Must not wait.
    fn stamp(&self) -> Vec<u8> {
        Vec::new()
    }
    /// `Ok` only when the module has answered: the owner gives such a module longer to end.
    /// No answer, however it came about, is an `Err`.
    fn request_stop(&self, namespace: &str, stamp: Vec<u8>) -> Result<()>;
}

#[derive(Clone, Copy)]
pub(crate) struct Limits {
    /// Far above the query's own 200 ms, which a hanging bus does not keep: a loaded host
    /// must not be taken for one. Below the 5 s after which `reiny status` says that the
    /// owner does not answer, which it cannot while it waits here.
    pub(crate) ready: Duration,
    /// As long as the request itself waits for its answer. A module that has not answered by
    /// then loses nothing: the owner ends its lease, and it has the grace of a stop from
    /// there, so it is gone at most 4 s after the request.
    pub(crate) stop: Duration,
    /// For each session of a plan.
    pub(crate) open: Duration,
}

pub(crate) const LIMITS: Limits = Limits {
    ready: Duration::from_secs(3),
    stop: Duration::from_secs(2),
    open: Duration::from_secs(30),
};

pub(crate) struct Bounded<B: Bus> {
    /// Never dropped: closing a session may wait for the bus, and the owner ends with this.
    bus: ManuallyDrop<Arc<B>>,
    limits: Limits,
    /// Set when the owner was signalled to stop.
    stop: Arc<AtomicBool>,
    /// Per module, the thread of a readiness query that is late. Until it ends no other is
    /// started for that module.
    late_ready: Mutex<BTreeMap<String, JoinHandle<()>>>,
    late_stops: Mutex<BTreeMap<String, Vec<JoinHandle<()>>>>,
    late_open: Mutex<Option<JoinHandle<()>>>,
    silent: AtomicBool,
    /// Watched from the first opening on, which is the owner's start: a stop asked for
    /// before a later one, while replaced modules were ending, counts for it too.
    stops: OnceLock<StopNotice>,
    /// The deployment this is the bus of.
    root: OnceLock<PathBuf>,
    /// Set by a test: no thread can be started.
    #[cfg(test)]
    pub(crate) no_threads: AtomicBool,
}

impl<B: Bus> Bounded<B> {
    pub(crate) fn new(bus: B, limits: Limits, stop: Arc<AtomicBool>) -> Self {
        Self {
            bus: ManuallyDrop::new(Arc::new(bus)),
            limits,
            stop,
            late_ready: Mutex::default(),
            late_stops: Mutex::default(),
            late_open: Mutex::default(),
            silent: AtomicBool::new(false),
            stops: OnceLock::new(),
            root: OnceLock::new(),
            #[cfg(test)]
            no_threads: AtomicBool::new(false),
        }
    }

    /// The answer to the readiness query just made. It is waited for up to the limit, or, once
    /// it is late and a stop has been asked for, no longer: the loop has to carry that out.
    fn readiness(
        &self,
        answers: &Receiver<Result<bool>>,
        limit: Duration,
    ) -> std::result::Result<Result<bool>, RecvTimeoutError> {
        // Watched anew for each query: a note that never stopped the owner cuts no later one.
        let noted = self.root.get().map(|root| StopNotice::watch(root));
        let asked = Instant::now();
        loop {
            let waited = asked.elapsed();
            if waited >= limit {
                if limit == self.limits.ready {
                    self.heard(false);
                }
                return Err(RecvTimeoutError::Timeout);
            }
            if waited >= PROMPT
                && (self.stop.load(Ordering::Acquire)
                    || noted.as_ref().is_some_and(StopNotice::arrived))
            {
                return Err(RecvTimeoutError::Timeout);
            }
            // Not past the moment from which a stop cuts the wait.
            let next = if waited < PROMPT {
                PROMPT.min(limit)
            } else {
                limit
            };
            match answers.recv_timeout(SLICE.min(next.saturating_sub(waited))) {
                Err(RecvTimeoutError::Timeout) => {}
                answer => return answer,
            }
        }
    }

    /// Say once per change whether the bus answers the readiness queries.
    fn heard(&self, answered: bool) {
        if self.silent.swap(!answered, Ordering::Relaxed) == answered {
            if answered {
                tracing::info!("the bus answers again");
            } else {
                tracing::warn!("the bus does not answer: modules count as not ready until it does");
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Run `call` on a thread of its own. The answer is handed over to a caller that still
/// waits; otherwise the thread drops it.
fn start<T: Send + 'static>(
    call: impl FnOnce() -> T + Send + 'static,
) -> Result<(JoinHandle<()>, Receiver<T>)> {
    let (answer, answers) = sync_channel(0);
    let thread = std::thread::Builder::new()
        .name("reiny-bus".into())
        .spawn(move || {
            // Nobody waits any more: the answer is not wanted.
            let _ = answer.send(call());
        })
        .context("starting a bus call")?;
    Ok((thread, answers))
}

impl<B: Bus> Bounded<B> {
    /// [`start`], which a test can make fail.
    #[cfg_attr(
        not(test),
        expect(clippy::unused_self, reason = "the switch of the tests is a field")
    )]
    fn call<T: Send + 'static>(
        &self,
        call: impl FnOnce() -> T + Send + 'static,
    ) -> Result<(JoinHandle<()>, Receiver<T>)> {
        #[cfg(test)]
        ensure!(!self.no_threads.load(Ordering::Relaxed), "no threads");
        start(call)
    }
}

impl<B: Bus> ModuleObserver for Bounded<B> {
    fn owned_by(&self, owner_generation: &str) {
        self.bus.owned_by(owner_generation);
    }

    /// Gives up, too, when a stop is asked for meanwhile.
    fn configure(&self, prepared: &PreparedDeployment) -> Result<()> {
        let earlier = lock(&self.late_open).take();
        if let Some(thread) = earlier
            && !thread.is_finished()
        {
            *lock(&self.late_open) = Some(thread);
            bail!("the bus does not answer: sessions asked for earlier are still being opened");
        }
        let stops = self.stops.get_or_init(|| StopNotice::watch(&prepared.root));
        self.root.get_or_init(|| prepared.root.clone());
        let (bus, plan) = (Arc::clone(&self.bus), prepared.clone());
        let (report, reports) = channel();
        let (thread, answers) = self.call(move || {
            bus.open(&plan, &|| {
                // Nobody waits any more: nothing to tell.
                let _ = report.send(());
            })
        })?;
        let asked = Instant::now();
        // Since the last session was opened.
        let mut since = asked;
        let given_up = loop {
            match answers.recv_timeout(SLICE) {
                Ok(plan) => return self.bus.install(plan?),
                Err(RecvTimeoutError::Disconnected) => bail!("opening the bus sessions panicked"),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if asked.elapsed() >= SETTLE && (self.stop.load(Ordering::Acquire) || stops.arrived()) {
                break "a stop was asked for";
            }
            if reports.try_iter().count() > 0 {
                since = Instant::now();
            }
            if since.elapsed() >= self.limits.open {
                break "the bus does not answer";
            }
        };
        *lock(&self.late_open) = Some(thread);
        bail!("{given_up} while its sessions were being opened")
    }

    /// An `Err` of [`ErrorKind::TimedOut`] while the bus does not answer: nothing is known.
    fn ready(&self, namespace: &str) -> Result<bool> {
        let unanswered = || Err(std::io::Error::from(ErrorKind::TimedOut).into());
        {
            let mut late = lock(&self.late_ready);
            late.retain(|_, thread| !thread.is_finished());
            if late.contains_key(namespace) {
                return unanswered();
            }
        }
        let (bus, name) = (Arc::clone(&self.bus), namespace.to_owned());
        let (thread, answers) = match self.call(move || bus.ready(&name)) {
            Ok(started) => started,
            // No answer either: any other `Err` would end the whole deployment.
            Err(error) => {
                if !self.silent.swap(true, Ordering::Relaxed) {
                    tracing::warn!(%error, "the bus cannot be asked: modules count as not ready");
                }
                return unanswered();
            }
        };
        match self.readiness(&answers, self.limits.ready) {
            Ok(answer) => {
                if lock(&self.late_ready).is_empty() {
                    self.heard(true);
                }
                answer
            }
            Err(RecvTimeoutError::Timeout) => {
                lock(&self.late_ready).insert(namespace.to_owned(), thread);
                unanswered()
            }
            Err(RecvTimeoutError::Disconnected) => bail!("the readiness query panicked"),
        }
    }

    fn request_stop(&self, namespace: &str) -> Result<()> {
        // Every request has a thread of its own: one that hangs for an earlier process of
        // this module must not keep this one from being sent.
        {
            let mut late = lock(&self.late_stops);
            let hung = late.entry(namespace.to_owned()).or_default();
            hung.retain(|thread| !thread.is_finished());
            ensure!(
                hung.len() < HUNG_STOPS,
                "the bus does not answer; no further stop request is sent"
            );
        }
        // Now, not when the call leaves: a request that is slow to go still says when it was
        // made.
        let stamp = self.bus.stamp();
        let (bus, name) = (Arc::clone(&self.bus), namespace.to_owned());
        let (thread, answers) = self.call(move || bus.request_stop(&name, stamp))?;
        match answers.recv_timeout(self.limits.stop) {
            Ok(answer) => answer,
            Err(RecvTimeoutError::Timeout) => {
                lock(&self.late_stops)
                    .entry(namespace.to_owned())
                    .or_default()
                    .push(thread);
                // The bus or the module: which of them is silent cannot be told here.
                bail!("no answer within {:?}", self.limits.stop)
            }
            Err(RecvTimeoutError::Disconnected) => bail!("the stop request panicked"),
        }
    }
}
