//! Modules being stopped while the owner goes on: each asked off the loop, with a deadline
//! of its own. What a user sees of that (`Stopping` with the reason per module, the
//! deployment `Degraded` while only a part is being stopped) is decided here.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel};
use std::thread::Scope;

use super::super::lease::OwnerLease;
use super::asking::meaning;
use super::readiness::WITHDREW;
use super::{
    BTreeMap, Context, DeploymentPhase, Duration, FailurePolicy, Instant, ModuleObserver,
    OwnedProcess, Owner, Result, STOP_GRACE, TICK, ensure,
};

/// How long after it was asked a module is killed when the request never returns.
const UNANSWERED: Duration = Duration::from_secs(4);
/// How long a stop waits to hear of the modules, all of them together. It is longer than one
/// readiness question takes (200 ms for the owner of the CLI): on a bus that loses the answers
/// a question says `not ready` only when that time is up.
const LAST_LOOK: Duration = Duration::from_millis(250);

/// Sends one stop request and drops the sender once it is over, however it ended. The lease
/// is the one of the asked process.
pub(super) type Ask<'a> = Box<dyn Fn(String, Option<OwnerLease>, Sender<()>) + 'a>;

pub(super) struct Retiring<'a> {
    pub(super) ask: Ask<'a>,
    modules: BTreeMap<String, Leaving>,
    suspension: Option<Suspension>,
    /// Whether a stop request has waited its whole time in vain, with none answered since
    /// and something still being stopped.
    pub(super) unanswered: Arc<AtomicBool>,
}

/// How far a `suspend_deployment` has come.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Suspension {
    /// The faulty modules are being stopped, since the pass that suspended the deployment.
    Faulty(Option<Instant>),
    /// Every module has been asked.
    Everyone,
}

/// What the healthy modules of a suspended deployment wait for from a module being stopped.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Holds {
    /// From a healthy one, nothing.
    Nothing,
    /// From a faulty one, its end or one grace of the suspension, whichever comes first: it
    /// may need them to end, and one that hangs must not keep them running.
    OneGrace,
    /// From a faulty `suspend_deployment` one, its end.
    ToItsEnd,
}

struct Leaving {
    /// Why it failed; `None` for a healthy module stopped with the deployment.
    reason: Option<String>,
    holds: Holds,
    /// When it is killed; `None` until it has been asked.
    kill_at: Option<Instant>,
    /// Disconnects when the request is over.
    answer: Option<Receiver<()>>,
}

impl<'a> Retiring<'a> {
    /// Requests are made in place until [`Owner::asking_from`] puts threads behind them.
    pub(super) fn new(observer: &'a dyn ModuleObserver) -> Self {
        let unanswered = Arc::new(AtomicBool::new(false));
        let shared = Arc::clone(&unanswered);
        Self {
            ask: Box::new(move |name, lease, answered| {
                request(observer, &name, lease.as_ref(), &shared);
                drop(answered);
            }),
            unanswered,
            modules: BTreeMap::new(),
            suspension: None,
        }
    }

    pub(super) fn contains(&self, name: &str) -> bool {
        self.modules.contains_key(name)
    }

    pub(super) fn suspending(&self) -> bool {
        self.suspension.is_some()
    }

    /// As while something is being stopped, without anything that is.
    #[cfg(test)]
    pub(super) fn hold_busy(&mut self, busy: bool) {
        self.suspension = busy.then_some(Suspension::Everyone);
    }

    pub(super) fn busy(&self) -> bool {
        !self.modules.is_empty() || self.suspending()
    }

    /// Nothing is being stopped. A request left unanswered before says nothing about the next
    /// stop: a module whose fault nobody has noticed yet may need the others during it.
    fn forget_silence(&self) {
        self.unanswered.store(false, Ordering::Relaxed);
    }

    /// A module that is being stopped for a fault, with the reason.
    pub(super) fn fault(&self) -> Option<String> {
        let mut modules = self.modules.iter();
        modules.find_map(|(name, it)| Some(format!("{name}: {}", it.reason.as_ref()?)))
    }
}

/// Ask `name` to stop over the bus and, without an answer, by the end of its lease: a module
/// built on the SDK shuts down when that ends. The thread that asks does both, so that the
/// lease ends when the request is given up, whatever the loop is waiting for meanwhile.
pub(super) fn request(
    observer: &dyn ModuleObserver,
    name: &str,
    lease: Option<&OwnerLease>,
    unanswered: &AtomicBool,
) {
    // A bus that has kept a request for nothing in this stop is not waited for again before
    // the module learns of the stop: the lease ends along with the request.
    if unanswered.load(Ordering::Relaxed)
        && let Some(lease) = lease
    {
        lease.end();
    }
    let began = Instant::now();
    let answer = catch_unwind(AssertUnwindSafe(|| observer.request_stop(name)));
    if matches!(answer, Ok(Ok(()))) {
        unanswered.store(false, Ordering::Relaxed);
        return;
    }
    if began.elapsed() >= STOP_GRACE {
        unanswered.store(true, Ordering::Relaxed);
    }
    // Before the line below, which may have to wait for the log.
    if let Some(lease) = lease {
        lease.end();
    }
    match answer {
        Ok(Err(error)) => {
            tracing::warn!(%name, %error, "cooperative stop unavailable; enforcing owned-process deadline");
        }
        _ => {
            tracing::error!(%name, "the stop request panicked; enforcing owned-process deadline");
        }
    }
}

impl<'a> Owner<'a> {
    /// Make the stop requests from threads of `scope`, so that none of them holds the loop.
    pub(super) fn asking_from<'scope>(self, scope: &'scope Scope<'scope, '_>) -> Owner<'scope>
    where
        'a: 'scope,
    {
        let mut owner: Owner<'scope> = self;
        let observer = owner.observer;
        owner.ask = super::asking::beside(scope, observer);
        let unanswered = Arc::clone(&owner.retiring.unanswered);
        owner.retiring.ask = Box::new(move |name, lease, answered| {
            let unanswered = Arc::clone(&unanswered);
            scope.spawn(move || {
                request(observer, &name, lease.as_ref(), &unanswered);
                drop(answered);
            });
        });
        owner
    }

    /// Stop the running `name`, which has failed for `reason`; it ends as `Failed`. It is
    /// asked at once, not after the rest of the pass.
    pub(super) fn stop_failed(&mut self, name: &str, reason: &str) -> Result<()> {
        let node = self
            .desired
            .nodes
            .iter()
            .find(|node| node.namespace == name);
        let policy = node
            .context("missing failed desired module")?
            .run
            .on_failure;
        let holds = if policy == FailurePolicy::SuspendDeployment {
            self.suspend(name, reason);
            Holds::ToItsEnd
        } else {
            Holds::OneGrace
        };
        self.begin_stopping(name, Some(reason.to_owned()), holds)?;
        self.show_stopping();
        self.ask_the_unasked(Instant::now())
    }

    /// A `suspend_deployment` module has failed for `error`.
    pub(super) fn suspend(&mut self, name: &str, error: &str) {
        if !self.retiring.suspending() {
            self.retiring.suspension = Some(Suspension::Faulty(None));
            self.status.error = Some(format!("{name}: {error}"));
            self.retries.clear();
            self.drop_held();
        }
    }

    fn begin_stopping(&mut self, name: &str, reason: Option<String>, holds: Holds) -> Result<()> {
        let name = name.to_owned();
        self.forget_losses(&[&name]);
        let module = self.status.modules.get_mut(&name);
        let module = module.context("missing stopping module status")?;
        module.phase = DeploymentPhase::Stopping;
        module.error.clone_from(&reason);
        module.report = None;
        let leaving = Leaving {
            reason,
            holds,
            kill_at: None,
            answer: None,
        };
        self.retiring.modules.insert(name, leaving);
        Ok(())
    }

    /// Reap whoever has ended or run out of time, ask whoever has not been asked, and
    /// suspend the deployment once every module of a suspension is gone.
    pub(super) fn advance(&mut self, now: Instant) -> Result<()> {
        if !self.retiring.busy() {
            self.retiring.forget_silence();
            return Ok(());
        }
        let reaped = self.reap_due(now);
        let suspended = self.ask_the_healthy_when_due(now);
        match self.retiring.suspension {
            Some(Suspension::Everyone) if self.retiring.modules.is_empty() => {
                self.retiring.suspension = None;
                self.status.phase = DeploymentPhase::Suspended;
            }
            _ => self.show_stopping(),
        }
        let saved = self.ask_the_unasked(now);
        self.hear_answers(now);
        suspended.and(saved).and(reaped)
    }

    /// In a suspension the healthy modules are asked once every faulty one that suspends
    /// has ended, and every other faulty one has ended or has had one grace.
    fn ask_the_healthy_when_due(&mut self, now: Instant) -> Result<()> {
        let Some(Suspension::Faulty(since)) = self.retiring.suspension else {
            return Ok(());
        };
        let since = since.unwrap_or(now);
        self.retiring.suspension = Some(Suspension::Faulty(Some(since)));
        self.stop_the_reported()?;
        let grace_over = now >= since + STOP_GRACE;
        let waiting = self
            .retiring
            .modules
            .values()
            .any(|leaving| match leaving.holds {
                Holds::Nothing => false,
                Holds::OneGrace => !grace_over,
                Holds::ToItsEnd => true,
            });
        if !waiting {
            let healthy: Vec<_> = self
                .children
                .keys()
                .filter(|name| !self.retiring.contains(name))
                .cloned()
                .collect();
            for name in healthy {
                self.begin_stopping(&name, None, Holds::Nothing)?;
            }
            self.retiring.suspension = Some(Suspension::Everyone);
        }
        Ok(())
    }

    /// `Stopping` once everything is being stopped, `Degraded` while only a part is.
    fn show_stopping(&mut self) {
        match self.retiring.suspension {
            Some(Suspension::Everyone) => self.status.phase = DeploymentPhase::Stopping,
            // A stop has said `Stopping` already, and it stays.
            _ if !self.retiring.modules.is_empty()
                && self.status.phase != DeploymentPhase::Stopping =>
            {
                self.status.phase = DeploymentPhase::Degraded;
            }
            _ => {}
        }
    }

    /// The state is noted first: no request waits for the disk or fails for it.
    fn ask_the_unasked(&mut self, now: Instant) -> Result<()> {
        if self
            .retiring
            .modules
            .values()
            .all(|it| it.kill_at.is_some())
        {
            return Ok(());
        }
        let noted = self.note();
        for (name, leaving) in &mut self.retiring.modules {
            if leaving.kill_at.is_none() {
                let (answered, answer) = channel();
                leaving.kill_at = Some(now + UNANSWERED);
                leaving.answer = Some(answer);
                let lease = self.launcher.lease(name);
                (self.retiring.ask)(name.clone(), lease, answered);
            }
        }
        noted
    }

    /// A module has the grace from the answer to its own request, whoever else is silent.
    fn hear_answers(&mut self, now: Instant) {
        for leaving in self.retiring.modules.values_mut() {
            let over = leaving
                .answer
                .as_ref()
                .is_some_and(|answer| answer.try_recv() == Err(TryRecvError::Disconnected));
            if over {
                leaving.answer = None;
                leaving.kill_at = leaving.kill_at.map(|at| at.min(now + STOP_GRACE));
            }
        }
    }

    fn reap_due(&mut self, now: Instant) -> Result<()> {
        let mut errors = Vec::new();
        let names: Vec<_> = self.retiring.modules.keys().cloned().collect();
        for name in names {
            let exited = self.children.get_mut(&name).map(OwnedProcess::poll_leader);
            let due = match exited {
                Some(Ok(exit)) => {
                    let kill_at = self.retiring.modules.get(&name).and_then(|it| it.kill_at);
                    exit.is_some() || kill_at.is_some_and(|at| now >= at)
                }
                Some(Err(error)) => {
                    errors.push(format!("{name}: observing stopping process: {error}"));
                    true
                }
                None => true,
            };
            if !due {
                continue;
            }
            let leaving = self.retiring.modules.remove(&name);
            if let Err(error) = self.reap(&name) {
                errors.push(error);
            } else if let Some(reason) = leaving.and_then(|it| it.reason)
                && let Some(module) = self.status.modules.get_mut(&name)
            {
                module.phase = DeploymentPhase::Failed;
                module.error = Some(reason);
            }
        }
        ensure!(
            errors.is_empty(),
            "owned process cleanup failed: {}",
            errors.join("; ")
        );
        Ok(())
    }

    /// For `stop_all`, which every end of the deployment goes through: the modules that are
    /// being stopped for a fault end first, as they may need the healthy ones to come to
    /// rest. Nothing is started meanwhile, and the record says `Stopping`.
    pub(super) fn retire_before_stop(&mut self) -> Result<()> {
        if !self.retiring.busy() {
            self.retiring.forget_silence();
        }
        let withdrawing = self.look_for_reports();
        let reported = |it: &OwnedProcess| it.has_withdrawn();
        if !self.retiring.busy() && withdrawing.is_empty() && !self.children.values().any(reported)
        {
            return Ok(());
        }
        self.status.phase = DeploymentPhase::Stopping;
        // Whoever waits is told why the deployment stops, before any module fails for it.
        self.forget_losses(&[]);
        let noted = self.note();
        // While everyone is being suspended, a module's fault gives the deployment no reason.
        self.retiring.suspension = Some(Suspension::Everyone);
        let mut first = self.stop_the_reported();
        // Without a reason: they end as in any other stop.
        for name in withdrawing {
            tracing::info!(
                module = name,
                "withdrew its readiness as the stop began: asked before the others"
            );
            first = first.and(self.begin_stopping(&name, None, Holds::Nothing));
        }
        // A suspension would ask the healthy modules after one grace.
        self.retiring.suspension = None;
        noted.and(first).and(self.finish_retiring())
    }

    /// The modules that have withdrawn since the last observation, which would be asked
    /// together with those they need. This decides the order only, not what is recorded of
    /// them: one that was signalled along with the owner withdraws as it ends, without a fault.
    /// Without an answer in time nothing is concluded.
    pub(super) fn look_for_reports(&mut self) -> Vec<String> {
        let asked: Vec<_> = self
            .children
            .iter()
            .filter(|(name, it)| !self.retiring.contains(name) && !it.has_withdrawn())
            .filter_map(|(name, it)| {
                let report = it.module_readiness().ok()?.0.to_owned();
                Some((name.clone(), (self.ask)(name.clone(), report)))
            })
            .collect();
        let until = Instant::now() + LAST_LOOK;
        asked
            .into_iter()
            .filter(|(_, answers)| {
                let left = until.saturating_duration_since(Instant::now());
                let heard = answers.recv_timeout(left);
                heard.is_ok_and(|it| it.is_ok_and(|heard| meaning(Some(heard), false, false).1))
            })
            .map(|(name, _)| name)
            .collect()
    }

    /// A module that reported a fault and has not ended is faulty too. It is asked with the
    /// faulty ones, so that it has the healthy ones while it ends.
    fn stop_the_reported(&mut self) -> Result<()> {
        let reported: Vec<_> = self
            .children
            .iter()
            .filter(|(name, it)| !self.retiring.contains(name) && it.has_withdrawn())
            .map(|(name, _)| name.clone())
            .collect();
        let mut result = Ok(());
        for name in reported {
            result = result.and(self.stop_failed(&name, WITHDREW));
        }
        result
    }

    /// Bring what is being stopped to its end, for the paths that still block.
    pub(super) fn finish_retiring(&mut self) -> Result<()> {
        if !self.retiring.busy() {
            self.retiring.forget_silence();
            return Ok(());
        }
        let mut result = Ok(());
        while self.retiring.busy() {
            result = result.and(self.advance(Instant::now()));
            std::thread::park_timeout(TICK);
        }
        // Whoever waits for this end is told before anything else happens.
        result.and(self.note())
    }
}
