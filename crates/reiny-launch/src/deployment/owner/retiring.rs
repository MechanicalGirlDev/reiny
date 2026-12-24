//! Modules being stopped while the owner goes on: each asked off the loop, with a deadline
//! of its own. What a user sees of that (`Stopping` with the reason per module, the
//! deployment `Degraded` while only a part is being stopped) is decided here.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel};
use std::thread::Scope;

use super::readiness::WITHDREW;
use super::{
    BTreeMap, Context, DeploymentPhase, Duration, FailurePolicy, Instant, ModuleObserver,
    OwnedProcess, Owner, Result, STOP_GRACE, TICK, ensure,
};

/// How long after it was asked a module is killed when the request never returns.
const UNANSWERED: Duration = Duration::from_secs(4);
/// How long a suspension waits for a faulty module to answer before it goes on without it.
const ANSWER_WAIT: Duration = Duration::from_millis(300);

/// Sends one stop request: a message once it is answered, and the sender dropped once it is
/// over, however it ended.
pub(super) type Ask<'a> = Box<dyn Fn(String, Sender<()>) + 'a>;

pub(super) struct Retiring<'a> {
    pub(super) ask: Ask<'a>,
    modules: BTreeMap<String, Leaving>,
    suspension: Option<Suspension>,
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
    /// From one that reported its fault itself, its end or one grace of the suspension,
    /// whichever comes first: it may need them to end, and may have closed what would
    /// answer a request.
    OneGrace,
    /// From any other faulty one the same, but only while it cooperates: it has answered,
    /// or was asked less than `ANSWER_WAIT` ago. A frozen one must not keep them running.
    WhileAnswering,
    /// From a faulty `suspend_deployment` one, its end.
    ToItsEnd,
}

struct Leaving {
    /// Why it failed; `None` for a healthy module stopped with the deployment.
    reason: Option<String>,
    holds: Holds,
    /// When it is killed; `None` until it has been asked.
    kill_at: Option<Instant>,
    /// The request on its way, if it is.
    answer: Option<Receiver<()>>,
    answered: bool,
}

impl Leaving {
    fn cooperates(&self, now: Instant) -> bool {
        // Until the request is over `kill_at` is `UNANSWERED` after it was sent, and a
        // request that failed brings it closer.
        self.answered
            || self
                .kill_at
                .is_none_or(|at| now + UNANSWERED < at + ANSWER_WAIT)
    }
}

impl<'a> Retiring<'a> {
    /// Requests are made in place until [`Owner::asking_from`] puts threads behind them.
    pub(super) fn new(observer: &'a dyn ModuleObserver) -> Self {
        Self {
            ask: Box::new(move |name, answered| request(observer, &name, answered)),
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

    pub(super) fn busy(&self) -> bool {
        !self.modules.is_empty() || self.suspending()
    }
    /// A module that is being stopped for a fault, with the reason.
    pub(super) fn fault(&self) -> Option<String> {
        let mut modules = self.modules.iter();
        modules.find_map(|(name, it)| Some(format!("{name}: {}", it.reason.as_ref()?)))
    }
}

fn request(observer: &dyn ModuleObserver, name: &str, answered: Sender<()>) {
    match catch_unwind(AssertUnwindSafe(|| observer.request_stop(name))) {
        Ok(Ok(())) => {
            // Nobody hears it once the module has been reaped.
            let _ = answered.send(());
        }
        Ok(Err(error)) => {
            tracing::warn!(%name, %error, "cooperative stop unavailable; enforcing owned-process deadline");
        }
        Err(_) => {
            tracing::error!(%name, "the stop request panicked; enforcing owned-process deadline");
        }
    }
    drop(answered);
}

impl<'a> Owner<'a> {
    /// Make the stop requests from threads of `scope`, so that none of them holds the loop.
    pub(super) fn asking_from<'scope>(self, scope: &'scope Scope<'scope, '_>) -> Owner<'scope>
    where
        'a: 'scope,
    {
        let mut owner: Owner<'scope> = self;
        let observer = owner.observer;
        owner.retiring.ask = Box::new(move |name, answered| {
            scope.spawn(move || request(observer, &name, answered));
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
        } else if self
            .children
            .get(name)
            .is_some_and(OwnedProcess::has_withdrawn)
        {
            Holds::OneGrace
        } else {
            Holds::WhileAnswering
        };
        self.begin_stopping(name, Some(reason.to_owned()), holds)?;
        self.show_stopping();
        self.ask_the_unasked()
    }

    /// A `suspend_deployment` module has failed for `error`.
    pub(super) fn suspend(&mut self, name: &str, error: &str) {
        if !self.retiring.suspending() {
            self.retiring.suspension = Some(Suspension::Faulty(None));
            self.status.error = Some(format!("{name}: {error}"));
            self.retries.clear();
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
            answered: false,
        };
        self.retiring.modules.insert(name, leaving);
        Ok(())
    }

    /// Reap whoever has ended or run out of time, ask whoever has not been asked, and
    /// suspend the deployment once every module of a suspension is gone.
    pub(super) fn advance(&mut self, now: Instant) -> Result<()> {
        if !self.retiring.busy() {
            return Ok(());
        }
        let reaped = self.reap_due(now);
        // An answer that is waiting counts, however late this pass is.
        self.hear_answers(now);
        let suspended = self.ask_the_healthy_when_due(now);
        match self.retiring.suspension {
            Some(Suspension::Everyone) if self.retiring.modules.is_empty() => {
                self.retiring.suspension = None;
                self.status.phase = DeploymentPhase::Suspended;
            }
            _ => self.show_stopping(),
        }
        let saved = self.ask_the_unasked();
        self.hear_answers(now);
        suspended.and(saved).and(reaped)
    }

    /// In a suspension the healthy modules are asked once every faulty one that suspends
    /// has ended, and no other faulty one holds them any longer.
    fn ask_the_healthy_when_due(&mut self, now: Instant) -> Result<()> {
        let Some(Suspension::Faulty(since)) = self.retiring.suspension else {
            return Ok(());
        };
        let since = since.unwrap_or(now);
        self.retiring.suspension = Some(Suspension::Faulty(Some(since)));
        // A module that reported a fault and has not ended is faulty too. It is asked with
        // the faulty ones, so that it has the healthy ones while it ends.
        let reported: Vec<_> = self
            .children
            .iter()
            .filter(|(name, it)| !self.retiring.contains(name) && it.has_withdrawn())
            .map(|(name, _)| name.clone())
            .collect();
        for name in reported {
            self.stop_failed(&name, WITHDREW)?;
        }
        let grace_over = now >= since + STOP_GRACE;
        let waiting = self
            .retiring
            .modules
            .values()
            .any(|leaving| match leaving.holds {
                Holds::Nothing => false,
                Holds::OneGrace => !grace_over,
                Holds::WhileAnswering => !grace_over && leaving.cooperates(now),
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
            _ if !self.retiring.modules.is_empty() => self.status.phase = DeploymentPhase::Degraded,
            _ => {}
        }
    }

    /// The state is saved first; one that cannot be saved holds no request back.
    fn ask_the_unasked(&mut self) -> Result<()> {
        if self
            .retiring
            .modules
            .values()
            .all(|it| it.kill_at.is_some())
        {
            return Ok(());
        }
        let saved = self.publish().context("persisting stopping state");
        // Read after the write: the time to answer counts from the request.
        let sent = Instant::now();
        for (name, leaving) in &mut self.retiring.modules {
            if leaving.kill_at.is_none() {
                let (answered, answer) = channel();
                leaving.kill_at = Some(sent + UNANSWERED);
                leaving.answer = Some(answer);
                (self.retiring.ask)(name.clone(), answered);
            }
        }
        saved
    }

    /// A module has the grace from the answer to its own request, whoever else is silent.
    fn hear_answers(&mut self, now: Instant) {
        for leaving in self.retiring.modules.values_mut() {
            let heard = leaving.answer.as_ref().map(Receiver::try_recv);
            // A message is an answer; a sender dropped without one, a request that failed.
            if let Some(heard @ (Ok(()) | Err(TryRecvError::Disconnected))) = heard {
                leaving.answered = heard.is_ok();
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

    /// Bring what is being stopped to its end, for the paths that still block.
    pub(super) fn finish_retiring(&mut self) -> Result<()> {
        if !self.retiring.busy() {
            return Ok(());
        }
        let mut result = Ok(());
        while self.retiring.busy() {
            result = result.and(self.advance(Instant::now()));
            std::thread::park_timeout(TICK);
        }
        // Whoever waits for this end is told before anything else happens.
        result.and(self.publish())
    }
}
