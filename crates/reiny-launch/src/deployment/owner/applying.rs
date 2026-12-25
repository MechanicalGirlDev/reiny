//! `apply` requests. Each plan is verified on a thread of its own, so that the owner goes on
//! serving and observing; only the owner's loop changes state.

use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, TryRecvError};

use super::super::{atomic_json, reply, validate_prepared};
use super::ahead::{Staging, UNSTAGEABLE};
use super::{Context, DeploymentPhase, Owner, PreparedDeployment, Result, StopNotice, hosted};
use crate::CancelToken;

pub(super) const STOPPED: &str =
    "the deployment was stopped during this apply; nothing was started";
const SUSPENDED: &str =
    "the deployment was suspended during this apply; nothing was started, apply again";
const FAILED: &str = "the deployment failed during this apply; nothing was started, apply again";
const UNSAVABLE: &str = "the state cannot be saved, so nothing was changed";
const UNWRITABLE: &str = "the deployment state cannot be saved: the disk does not answer; nothing was \
     changed";

/// What may have happened to the running deployment since an `apply` of it began.
pub(super) struct Since<'a> {
    /// Whether a `stop` or a signal has arrived.
    pub(super) interrupted: &'a dyn Fn() -> bool,
    /// Whether the deployment had already failed when the request arrived.
    pub(super) failed: bool,
}

pub(super) struct Apply {
    stream: TcpStream,
    stops: StopNotice,
    /// Whether the deployment had already failed when the request arrived.
    failed: bool,
    cancel: CancelToken,
    plan: Plan,
}

enum Plan {
    Queued(Box<PreparedDeployment>),
    Verifying(Receiver<Result<PreparedDeployment>>),
    /// Verified. The disk is asked whether it takes writes before anything relies on it.
    Probing(Box<PreparedDeployment>, Receiver<Result<()>>),
    /// What its new hosts need from the disk is being made, before anything is stopped.
    Staging(Box<PreparedDeployment>, Staging),
}

impl Apply {
    fn refuse(self, reason: &str) {
        self.cancel.cancel();
        reply(self.stream, Err(anyhow::anyhow!("{reason}")));
    }
}

impl Owner<'_> {
    pub(super) fn queue_apply(&mut self, stream: TcpStream, prepared: Box<PreparedDeployment>) {
        self.applies.push_back(Apply {
            stream,
            stops: StopNotice::watch(&self.desired.root),
            failed: self.failure().is_some(),
            cancel: CancelToken::default(),
            plan: Plan::Queued(prepared),
        });
    }

    pub(super) fn refuse_applies(&mut self, reason: &str) {
        while let Some(apply) = self.applies.pop_front() {
            self.refuse(apply, reason);
        }
    }

    fn refuse(&mut self, apply: Apply, reason: &str) {
        if let Plan::Staging(_, staging) = &apply.plan {
            staging.given_up.store(true, Ordering::Release);
            self.restore_record();
        }
        apply.refuse(reason);
    }

    /// How the deployment as a whole has failed, or is about to: `Suspended` or `Failed`.
    pub(super) fn failure(&self) -> Option<DeploymentPhase> {
        let stopping_to = self.hosted.as_ref().and_then(hosted::Hosted::stopping_to);
        // As with hosts, a suspension under way does not show in the phase yet.
        let suspending = self.retiring.suspending();
        stopping_to
            .into_iter()
            .chain(suspending.then_some(DeploymentPhase::Suspended))
            .chain([self.status.phase])
            .find(|phase| matches!(phase, DeploymentPhase::Suspended | DeploymentPhase::Failed))
    }

    /// Why an `apply` must not start anything (any more).
    pub(super) fn overtaken(&self, since: &Since) -> Option<&'static str> {
        if (since.interrupted)() {
            return Some(STOPPED);
        }
        match self.failure() {
            Some(DeploymentPhase::Suspended) if !since.failed => Some(SUSPENDED),
            Some(_) if !since.failed => Some(FAILED),
            _ => None,
        }
    }

    /// Take the oldest `apply` one step further.
    pub(super) fn advance_apply(&mut self, stop: &AtomicBool) {
        let Some(mut apply) = self.applies.pop_front() else {
            return;
        };
        let interrupted = || stop.load(Ordering::Acquire) || apply.stops.arrived();
        let since = Since {
            interrupted: &interrupted,
            failed: apply.failed,
        };
        if let Some(reason) = self.overtaken(&since) {
            return self.refuse(apply, reason);
        }
        // Adopting a plan writes files, which would hold the loop on a disk that does not
        // answer.
        if self.writer.behind() {
            if self.writer.stalled() {
                return self.refuse(apply, UNWRITABLE);
            }
            self.applies.push_front(apply);
            return;
        }
        let prepared = match apply.plan {
            Plan::Queued(prepared) => match verify(*prepared, apply.cancel.clone()) {
                Ok(receiver) => {
                    apply.plan = Plan::Verifying(receiver);
                    return self.applies.push_front(apply);
                }
                // The deployment that runs is not at fault, and goes on.
                Err(error) => return reply(apply.stream, Err(error)),
            },
            Plan::Verifying(ref receiver) => match receiver.try_recv() {
                Ok(Ok(prepared)) => {
                    apply.plan = Plan::Probing(Box::new(prepared), self.probe());
                    return self.applies.push_front(apply);
                }
                Ok(Err(error)) => return reply(apply.stream, Err(error)),
                Err(TryRecvError::Empty) => return self.applies.push_front(apply),
                Err(TryRecvError::Disconnected) => {
                    return reply(
                        apply.stream,
                        Err(anyhow::anyhow!("plan verification panicked")),
                    );
                }
            },
            Plan::Probing(prepared, answer) => match answer.try_recv() {
                Ok(Ok(())) => {
                    let staged = self.hosts_to_stage(&prepared).and_then(|names| {
                        (!names.is_empty())
                            .then(|| self.stage_hosts(&prepared, names))
                            .transpose()
                    });
                    match staged {
                        Ok(Some(staging)) => {
                            apply.plan = Plan::Staging(prepared, staging);
                            return self.applies.push_front(apply);
                        }
                        Ok(None) => *prepared,
                        Err(error) => return reply(apply.stream, Err(error)),
                    }
                }
                Ok(Err(error)) => return reply(apply.stream, Err(error.context(UNSAVABLE))),
                Err(missing) => {
                    // A newer state may have taken the place of the probe: ask again.
                    let answer = match missing {
                        TryRecvError::Empty => answer,
                        TryRecvError::Disconnected => self.probe(),
                    };
                    apply.plan = Plan::Probing(prepared, answer);
                    return self.applies.push_front(apply);
                }
            },
            // The writer has caught up, so the answer is there.
            Plan::Staging(prepared, staging) => match staging.answer.try_recv() {
                Ok(Ok(staged)) => {
                    self.staged = staged
                        .into_iter()
                        .map(|host| (host.name().to_owned(), host))
                        .collect();
                    *prepared
                }
                failed => {
                    self.restore_record();
                    let error = match failed {
                        Ok(Err(error)) => error.context(UNSTAGEABLE),
                        _ => anyhow::anyhow!(UNSTAGEABLE),
                    };
                    return reply(apply.stream, Err(error));
                }
            },
        };
        let interrupted = || stop.load(Ordering::Acquire) || apply.stops.arrived();
        let since = Since {
            interrupted: &interrupted,
            failed: apply.failed,
        };
        let result = self.adopt(prepared, &since).map(|()| self.status.clone());
        self.staged.clear();
        let result = self.lifelines.check().and(result);
        reply(apply.stream, result);
    }

    /// Write the recorded state again. Whether that works is told to the caller alone: a
    /// failure refuses an `apply` and leaves the owner as it was.
    fn probe(&self) -> Receiver<Result<()>> {
        let (sender, answer) = std::sync::mpsc::sync_channel(1);
        let state = self.published.as_ref().unwrap_or(&self.status).clone();
        self.writer
            .write(self.cache.join("state.json"), move |path| {
                // Nobody listens once the apply is refused.
                sender.send(atomic_json(path, &state)).ok();
                Ok(())
            });
        answer
    }
}

/// Check `prepared` away from the owner's loop: it reads every byte of every bundle.
fn verify(
    mut prepared: PreparedDeployment,
    cancel: CancelToken,
) -> Result<Receiver<Result<PreparedDeployment>>> {
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("reiny-verify".into())
        .spawn(move || {
            let verified = (|| {
                prepared.root = std::fs::canonicalize(&prepared.root)?;
                validate_prepared(&prepared, &cancel)?;
                Ok(prepared)
            })();
            if sender.send(verified).is_err() {
                tracing::debug!("cancelled plan verification finished");
            }
        })
        .context("starting plan verification")?;
    Ok(receiver)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Read;
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::mpsc::{SyncSender, sync_channel};
    use std::time::{Duration, Instant};

    use reiny_core::host_protocol::StopReason;

    use super::*;
    use crate::ModuleObserver;
    use crate::deployment::IO_TIMEOUT;

    struct NoProcesses;

    impl ModuleObserver for NoProcesses {
        fn ready(&self, _: &str) -> Result<bool> {
            Ok(false)
        }

        fn request_stop(&self, _: &str) -> Result<()> {
            Ok(())
        }
    }

    fn empty(root: &std::path::Path) -> Result<PreparedDeployment> {
        // Unique, as an owner locks its deployment's name.
        let name = format!(
            "applying-{}",
            root.file_name()
                .context("temporary directory")?
                .to_string_lossy()
                .trim_start_matches('.')
        );
        Ok(PreparedDeployment {
            root: std::fs::canonicalize(root)?,
            deployment: name.clone(),
            domain: name,
            nodes: Vec::new(),
            components: Vec::new(),
            component_hosts: BTreeMap::new(),
            resources: BTreeMap::new(),
        })
    }

    /// Put an `apply` whose verification the test finishes into the queue.
    fn verifying(
        owner: &mut Owner<'_>,
        cancel: CancelToken,
    ) -> Result<(TcpStream, SyncSender<Result<PreparedDeployment>>)> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let client = TcpStream::connect(listener.local_addr()?)?;
        client.set_read_timeout(Some(IO_TIMEOUT))?;
        let (sender, receiver) = sync_channel(1);
        owner.applies.push_back(Apply {
            stream: listener.accept()?.0,
            stops: StopNotice::watch(&owner.desired.root),
            failed: false,
            cancel,
            plan: Plan::Verifying(receiver),
        });
        Ok((client, sender))
    }

    /// The reply as it was sent; reading it ends when the owner drops the connection.
    fn answer(client: &mut TcpStream) -> Result<String> {
        let mut reply = Vec::new();
        client.read_to_end(&mut reply)?;
        Ok(String::from_utf8_lossy(&reply).into_owned())
    }

    /// A newer state takes the place of a probe that the writer has not begun, and that
    /// probe then answers nobody. The disk must be asked again, not taken to be fine.
    #[test]
    fn a_probe_that_was_replaced_unanswered_is_asked_again() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        let (mut client, verification) = verifying(&mut owner, CancelToken::default())?;
        verification.send(Ok(prepared))?;
        let stop = AtomicBool::new(false);
        owner.advance_apply(&stop);
        let Some(Plan::Probing(_, probe)) = owner.applies.front_mut().map(|it| &mut it.plan) else {
            anyhow::bail!("the disk was not asked");
        };
        // What the writer does to a replaced write: it drops it unrun.
        *probe = sync_channel(1).1;
        let _refused = crate::deployment::io::held::refuse(&owner.desired.root);

        let deadline = Instant::now() + IO_TIMEOUT;
        while !owner.applies.is_empty() {
            anyhow::ensure!(Instant::now() < deadline, "the apply is never answered");
            owner.advance_apply(&stop);
            std::thread::sleep(Duration::from_millis(1));
        }

        let error = answer(&mut client)?;
        assert!(error.contains(UNSAVABLE), "{error}");
        Ok(())
    }

    #[test]
    fn a_stop_note_refuses_the_apply_and_cancels_its_verification() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut owner = Owner::new(empty(root.path())?, &NoProcesses, BTreeMap::new())?;
        let cancel = CancelToken::default();
        let (mut client, _verification) = verifying(&mut owner, cancel.clone())?;
        std::fs::write(owner.desired.root.join(".reiny/stop-request"), "stop")?;

        owner.advance_apply(&AtomicBool::new(false));

        let error = answer(&mut client)?;
        assert!(error.contains("was stopped"), "{error}");
        assert!(cancel.check().is_err(), "the verification goes on");
        Ok(())
    }

    #[test]
    fn an_apply_verified_while_the_deployment_fails_is_refused() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        let (mut client, verification) = verifying(&mut owner, CancelToken::default())?;
        owner.status.phase = DeploymentPhase::Failed;
        verification.send(Ok(prepared))?;

        owner.advance_apply(&AtomicBool::new(false));

        let error = answer(&mut client)?;
        assert!(error.contains("failed during this apply"), "{error}");
        Ok(())
    }

    #[test]
    fn an_apply_verified_while_hosts_are_failing_is_refused() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        let (mut client, verification) = verifying(&mut owner, CancelToken::default())?;
        let mut hosted = hosted::Hosted::new(&prepared, 1, Arc::clone(&owner.writer))?;
        hosted.stop_all(
            &prepared,
            &mut owner.status,
            StopReason::AdmissionAborted,
            DeploymentPhase::Failed,
        )?;
        owner.hosted = Some(hosted);
        verification.send(Ok(prepared))?;

        owner.advance_apply(&AtomicBool::new(false));

        let error = answer(&mut client)?;
        assert!(error.contains("failed during this apply"), "{error}");
        Ok(())
    }

    /// A suspension is under way while its faulty modules are still being stopped.
    #[test]
    fn an_apply_verified_while_a_suspension_is_under_way_is_refused() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        let (mut client, verification) = verifying(&mut owner, CancelToken::default())?;
        owner.suspend("module", "broken");
        verification.send(Ok(prepared))?;

        owner.advance_apply(&AtomicBool::new(false));

        let error = answer(&mut client)?;
        assert!(error.contains("was suspended"), "{error}");
        Ok(())
    }

    /// An `apply` sent during a suspension asks for a new start, as one sent after it.
    #[test]
    fn an_apply_sent_while_a_suspension_is_under_way_is_not_refused_for_it() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let _client = TcpStream::connect(listener.local_addr()?)?;
        owner.suspend("module", "broken");

        owner.queue_apply(listener.accept()?.0, Box::new(prepared));

        assert!(owner.applies.iter().all(|apply| apply.failed));
        Ok(())
    }

    /// The hosts of a suspending deployment take a while to end, during which the phase
    /// does not say yet that it is suspended.
    #[test]
    fn an_apply_verified_while_hosts_are_being_suspended_is_refused() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        let (mut client, verification) = verifying(&mut owner, CancelToken::default())?;
        let mut hosted = hosted::Hosted::new(&prepared, 1, Arc::clone(&owner.writer))?;
        hosted.stop_all(
            &prepared,
            &mut owner.status,
            StopReason::DeploymentFailure,
            DeploymentPhase::Suspended,
        )?;
        owner.hosted = Some(hosted);
        verification.send(Ok(prepared))?;

        owner.advance_apply(&AtomicBool::new(false));

        let error = answer(&mut client)?;
        assert!(error.contains("was suspended"), "{error}");
        Ok(())
    }

    /// The hosts are looked at again before any is replaced. What is seen then counts: a
    /// deployment suspended in the meantime is not started again.
    #[test]
    fn hosts_found_suspended_while_being_replaced_are_not_started_again() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        let mut hosted = hosted::Hosted::new(&prepared, 1, Arc::clone(&owner.writer))?;
        hosted.stop_all(
            &prepared,
            &mut owner.status,
            StopReason::DeploymentFailure,
            DeploymentPhase::Suspended,
        )?;
        owner.hosted = Some(hosted);
        let since = Since {
            interrupted: &|| false,
            failed: false,
        };

        let replaced = owner.replace_hosts(&prepared, &since);

        let error = format!("{:#}", replaced.err().context("left to a full restart")?);
        assert!(error.contains("was suspended"), "{error}");
        Ok(())
    }

    /// The running plan, a plan that differs from it, and an owner of the first.
    fn owner_and_another_plan(
        root: &std::path::Path,
    ) -> Result<(Owner<'static>, PreparedDeployment)> {
        let owner = Owner::new(empty(root)?, &NoProcesses, BTreeMap::new())?;
        let mut other = owner.desired.clone();
        other.domain.push_str("-other");
        Ok((owner, other))
    }

    fn record(owner: &Owner<'_>) -> Option<serde_json::Value> {
        let bytes = std::fs::read(owner.cache.join("prepared.json")).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// Staging whose `apply` was refused while it waited must not record the refused plan,
    /// also when nothing puts the record back afterwards.
    #[test]
    fn a_given_up_staging_does_not_record_its_plan() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (mut owner, other) = owner_and_another_plan(root.path())?;
        let before = record(&owner);
        let (release, held) = sync_channel::<()>(0);
        owner.writer.write(owner.cache.join("held"), move |_| {
            let _ = held.recv();
            Ok(())
        });
        let staging = owner.stage_hosts(&other, Vec::new())?;

        staging.given_up.store(true, Ordering::Release);
        release.send(())?;

        assert!(staging.answer.recv_timeout(IO_TIMEOUT)?.is_err());
        assert_eq!(record(&owner), before);
        Ok(())
    }

    /// Refused after its plan was recorded: the record is that of the running plan again.
    #[test]
    fn a_refusal_after_staging_puts_the_record_back() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (mut owner, other) = owner_and_another_plan(root.path())?;
        let (mut client, _verification) = verifying(&mut owner, CancelToken::default())?;
        let mut apply = owner.applies.pop_front().context("queued apply")?;
        let staging = owner.stage_hosts(&other, Vec::new())?;
        let deadline = Instant::now() + IO_TIMEOUT;
        while owner.writer.behind() {
            anyhow::ensure!(Instant::now() < deadline, "staging does not end");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(record(&owner), Some(serde_json::to_value(&other)?));
        apply.plan = Plan::Staging(Box::new(other), staging);

        owner.refuse(apply, "refused");

        while owner.writer.behind() {
            anyhow::ensure!(Instant::now() < deadline, "the record is not written");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(record(&owner), Some(serde_json::to_value(&owner.desired)?));
        assert!(answer(&mut client)?.contains("refused"));
        Ok(())
    }

    /// Once the hosts have been let go of, no further one is started.
    #[test]
    fn no_host_is_started_after_the_hosts_were_let_go_of() -> Result<()> {
        let root = tempfile::tempdir()?;
        for directory in ["bin", "app"] {
            std::fs::create_dir(root.path().join(directory))?;
        }
        let host = format!("host{}", std::env::consts::EXE_SUFFIX);
        std::fs::write(root.path().join("bin").join(host), "host bytes")?;
        std::fs::write(
            root.path().join("app/main.yaml"),
            "version: 4\ncomponent: {factory: unit, factory_revision: '1'}\n",
        )?;
        let name = empty(root.path())?.deployment;
        std::fs::write(
            root.path().join("main.yaml"),
            format!(
                "version: 4\ndeployment: {name}\ndomain: {name}\nproviders:\n  local: \
                 {{type: process, bin_dir: bin}}\ncomponent_hosts:\n  host: {{provider: local, \
                 bin: host}}\nplacement:\n  {name}/app: host\nmodules:\n  app: {{source: app}}\n"
            ),
        )?;
        let prepared = crate::DeploymentPlan::load(root.path(), false)?.prepare()?;
        let mut owner = Owner::new(prepared, &NoProcesses, BTreeMap::new())?;
        owner.lifelines.let_go();

        let started = owner.start_hosted();

        let error = format!("{:#}", started.err().context("a host was started")?);
        assert!(error.contains("let go of all of them"), "{error}");
        Ok(())
    }
}
