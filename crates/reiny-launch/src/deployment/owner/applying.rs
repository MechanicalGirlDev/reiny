//! `apply` requests. Each plan is verified on a thread of its own, so that the owner goes on
//! serving and observing; only the owner's loop changes state.

use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, TryRecvError};

use super::super::{atomic_json, reply, validate_prepared};
use super::ahead::{Staging, UNSTAGEABLE};
use super::plan_record::StagedPlan;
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
    /// The revision at which the sender saw the deployment run as its `apply` began, if it
    /// says so.
    pub(super) ran_at: Option<u64>,
}

pub(super) struct Apply {
    stream: TcpStream,
    stops: StopNotice,
    /// Whether the deployment had already failed when the request arrived.
    failed: bool,
    /// See [`Since::ran_at`].
    ran_at: Option<u64>,
    cancel: CancelToken,
    plan: Plan,
}

enum Plan {
    Queued(Box<PreparedDeployment>),
    Verifying(Receiver<Result<PreparedDeployment>>),
    /// Verified. The disk is asked whether it takes writes before anything relies on it.
    Probing(Box<PreparedDeployment>, Receiver<Result<()>>),
    /// What it needs from the disk is being made, before anything is stopped.
    Staging(Box<PreparedDeployment>, Staging),
}

impl Apply {
    fn refuse(self, reason: &str) {
        self.cancel.cancel();
        reply(self.stream, Err(anyhow::anyhow!("{reason}")));
    }
}

impl Owner<'_> {
    pub(super) fn queue_apply(
        &mut self,
        stream: TcpStream,
        prepared: Box<PreparedDeployment>,
        ran_at: Option<u64>,
    ) {
        self.applies.push_back(Apply {
            stream,
            stops: StopNotice::watch(&self.desired.root),
            failed: self.failure().is_some(),
            ran_at,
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
        if matches!(apply.plan, Plan::Staging(..)) {
            // In place of a staging that still waits for the writer, too.
            self.discard_plan();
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
        // What had failed when the request arrived is what its sender asks to start anew,
        // unless it says that it saw the deployment run.
        let now = self
            .failure()
            .filter(|_| !since.failed || since.ran_at.is_some());
        // Another `apply` may have started it again meanwhile.
        let overcome = self
            .overcome
            .filter(|(at, _)| since.ran_at.is_some_and(|ran_at| *at >= ran_at))
            .map(|(_, how)| how);
        match now.or(overcome) {
            Some(DeploymentPhase::Suspended) => Some(SUSPENDED),
            Some(_) => Some(FAILED),
            None => None,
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
            ran_at: apply.ran_at,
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
        let (prepared, staged) = match apply.plan {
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
                    let staged = self
                        .same_deployment(&prepared)
                        .and_then(|()| self.hosts_to_stage(&prepared))
                        .and_then(|names| self.stage_hosts(&prepared, names));
                    match staged {
                        Ok(staging) => {
                            apply.plan = Plan::Staging(prepared, staging);
                            return self.applies.push_front(apply);
                        }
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
                Ok(Ok((hosts, staged))) => {
                    self.staged = hosts
                        .into_iter()
                        .map(|host| (host.name().to_owned(), host))
                        .collect();
                    (*prepared, staged)
                }
                failed => {
                    let refusal = if staging.hosts {
                        UNSTAGEABLE
                    } else {
                        "nothing was changed"
                    };
                    let error = match failed {
                        Ok(Err(error)) => error.context(refusal),
                        _ => anyhow::anyhow!(refusal),
                    };
                    return reply(apply.stream, Err(error));
                }
            },
        };
        let interrupted = || stop.load(Ordering::Acquire) || apply.stops.arrived();
        let since = Since {
            interrupted: &interrupted,
            failed: apply.failed,
            ran_at: apply.ran_at,
        };
        self.conclude(apply.stream, prepared, &staged, &since);
    }

    /// Adopt the plan of an `apply` and answer it.
    fn conclude(
        &mut self,
        stream: TcpStream,
        prepared: PreparedDeployment,
        staged: &StagedPlan,
        since: &Since,
    ) {
        let failed = self.failure().map(|how| (self.status.revision, how));
        let result = self
            .adopt(prepared, staged, since)
            .map(|()| self.status.clone());
        if self.failure().is_none() {
            self.overcome = failed.or(self.overcome);
        }
        self.staged.clear();
        self.discard_plan();
        // The one place that puts the record back: an `apply` that failed may have renamed
        // its plan without adopting it.
        if result.is_err() {
            self.write_running_plan();
        }
        let result = self.lifelines.check().and(result);
        reply(stream, result);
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
    use crate::deployment::io::held;
    use crate::deployment::owner::tests::failed_starts::one_module;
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
            engine: None,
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
            ran_at: None,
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

        owner.queue_apply(listener.accept()?.0, Box::new(prepared), None);

        assert!(owner.applies.iter().all(|apply| apply.failed));
        Ok(())
    }

    /// Send an `apply` of `prepared` as the CLI does, with its verification left to the test.
    fn sent(
        owner: &mut Owner<'_>,
        prepared: &PreparedDeployment,
        ran_at: Option<u64>,
    ) -> Result<TcpStream> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let client = TcpStream::connect(listener.local_addr()?)?;
        client.set_read_timeout(Some(IO_TIMEOUT))?;
        owner.queue_apply(listener.accept()?.0, Box::new(prepared.clone()), ran_at);
        Ok(client)
    }

    /// Take every `apply` to its answer.
    fn answered(owner: &mut Owner<'_>, client: &mut TcpStream) -> Result<String> {
        let stop = AtomicBool::new(false);
        let deadline = Instant::now() + IO_TIMEOUT;
        while !owner.applies.is_empty() {
            anyhow::ensure!(Instant::now() < deadline, "the apply is never answered");
            owner.advance_apply(&stop);
            std::thread::sleep(Duration::from_millis(1));
        }
        answer(client)
    }

    /// The failure comes before the request: the sender says that it saw the deployment run.
    #[test]
    fn an_apply_of_a_running_deployment_that_arrives_after_it_failed_is_refused() -> Result<()> {
        for (phase, said) in [
            (
                DeploymentPhase::Suspended,
                "was suspended during this apply",
            ),
            (DeploymentPhase::Failed, "failed during this apply"),
        ] {
            let root = tempfile::tempdir()?;
            let prepared = empty(root.path())?;
            let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
            let ran_at = owner.status.revision;
            owner.status.phase = phase;

            let mut client = sent(&mut owner, &prepared, Some(ran_at))?;

            let reply = answered(&mut owner, &mut client)?;
            assert!(reply.contains(said), "{reply}");
            assert_eq!(owner.status.phase, phase);
        }
        Ok(())
    }

    #[test]
    fn an_apply_of_a_running_deployment_that_arrives_while_it_suspends_is_refused() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        let ran_at = owner.status.revision;
        owner.suspend("module", "broken");

        let mut client = sent(&mut owner, &prepared, Some(ran_at))?;

        let reply = answered(&mut owner, &mut client)?;
        assert!(reply.contains("was suspended"), "{reply}");
        Ok(())
    }

    /// Another `apply` has started a failed deployment again before this one arrives. This
    /// one began while it ran the first time; one that begins afterwards is not concerned.
    #[test]
    fn a_failure_that_another_apply_has_overcome_still_refuses_what_began_before_it() -> Result<()>
    {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        owner.status.revision = 5;
        let before = owner.status.revision;
        owner.status.phase = DeploymentPhase::Suspended;
        let mut again = sent(&mut owner, &prepared, None)?;
        let reply = answered(&mut owner, &mut again)?;
        assert!(reply.contains(r#""error":null"#), "{reply}");
        assert_eq!(owner.failure(), None);
        // One that overcomes nothing does not take the mark away.
        let mut healthy = sent(&mut owner, &prepared, None)?;
        let reply = answered(&mut owner, &mut healthy)?;
        assert!(reply.contains(r#""error":null"#), "{reply}");

        let mut old = sent(&mut owner, &prepared, Some(before))?;
        let reply = answered(&mut owner, &mut old)?;
        assert!(reply.contains("was suspended during this apply"), "{reply}");

        let after = owner.status.revision;
        let mut new = sent(&mut owner, &prepared, Some(after))?;
        let reply = answered(&mut owner, &mut new)?;
        assert!(reply.contains(r#""error":null"#), "{reply}");
        Ok(())
    }

    /// An `apply` that fails nothing and overcomes nothing leaves no mark behind.
    #[test]
    fn an_apply_of_a_healthy_deployment_does_not_refuse_the_next_one() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = empty(root.path())?;
        let mut owner = Owner::new(prepared.clone(), &NoProcesses, BTreeMap::new())?;
        let ran_at = owner.status.revision;
        for _ in 0..2 {
            let mut client = sent(&mut owner, &prepared, Some(ran_at))?;
            let reply = answered(&mut owner, &mut client)?;
            assert!(reply.contains(r#""error":null"#), "{reply}");
        }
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
            ran_at: None,
        };

        let staged = owner.stage_plan(&prepared).recv()??;
        let replaced = owner.replace_hosts(&prepared, &staged, &since);

        let error = format!("{:#}", replaced.err().context("left to a full restart")?);
        assert!(error.contains("was suspended"), "{error}");
        Ok(())
    }

    /// A plan of one component host, whose executable is `host`.
    fn hosted_plan(root: &std::path::Path) -> Result<PreparedDeployment> {
        hosted_plan_of(root, b"host bytes")
    }

    fn hosted_plan_of(root: &std::path::Path, bytes: &[u8]) -> Result<PreparedDeployment> {
        for directory in ["bin", "app"] {
            std::fs::create_dir(root.join(directory))?;
        }
        let host = format!("host{}", std::env::consts::EXE_SUFFIX);
        std::fs::write(root.join("bin").join(&host), bytes)?;
        #[cfg(unix)]
        std::fs::set_permissions(
            root.join("bin").join(&host),
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )?;
        std::fs::write(
            root.join("app/main.yaml"),
            "version: 4\ncomponent: {factory: unit, factory_revision: '1'}\n",
        )?;
        let name = empty(root)?.deployment;
        std::fs::write(
            root.join("main.yaml"),
            format!(
                "version: 4\ndeployment: {name}\ndomain: {name}\nproviders:\n  local: \
                 {{type: process, bin_dir: bin}}\ncomponent_hosts:\n  host: {{provider: local, \
                 bin: host}}\nplacement:\n  {name}/app: host\nmodules:\n  app: {{source: app}}\n"
            ),
        )?;
        crate::DeploymentPlan::load(root, false)?.prepare()
    }

    fn record(owner: &Owner<'_>) -> Result<serde_json::Value> {
        let path = owner.cache.join("prepared.json");
        Ok(serde_json::from_slice(&std::fs::read(path)?)?)
    }

    /// An owner whose running plan is on record.
    fn recorded(plan: &PreparedDeployment) -> Result<Owner<'static>> {
        let owner = Owner::new(plan.clone(), &NoProcesses, BTreeMap::new())?;
        crate::deployment::replace_json(&owner.cache.join("prepared.json"), &owner.desired)?;
        Ok(owner)
    }

    fn drain(owner: &Owner<'_>) -> Result<()> {
        let deadline = Instant::now() + IO_TIMEOUT;
        while owner.writer.behind() {
            anyhow::ensure!(Instant::now() < deadline, "the writer does not end");
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    #[test]
    fn an_apply_of_another_domain_is_refused_before_anything_is_staged() -> Result<()> {
        let root = tempfile::tempdir()?;
        let plan = hosted_plan(root.path())?;
        let mut owner = recorded(&plan)?;
        let before = record(&owner)?;
        let mut other = owner.desired.clone();
        other.domain.push_str("-other");
        let (mut client, verification) = verifying(&mut owner, CancelToken::default())?;
        verification.send(Ok(other))?;

        let deadline = Instant::now() + IO_TIMEOUT;
        while !owner.applies.is_empty() {
            anyhow::ensure!(Instant::now() < deadline, "the apply is never answered");
            owner.advance_apply(&AtomicBool::new(false));
            std::thread::sleep(Duration::from_millis(1));
        }
        drain(&owner)?;

        let error = answer(&mut client)?;
        assert!(error.contains("cannot change owner root"), "{error}");
        assert_eq!(record(&owner)?, before);
        assert!(!owner.launcher.directory(1).exists(), "a host was staged");
        Ok(())
    }

    /// Stage a plan for a running component deployment and adopt it over a stop: the error,
    /// with the record left alone. `admitted` says whether the hosts can be observed.
    fn adopting_fails(admitted: bool) -> Result<String> {
        let root = tempfile::tempdir()?;
        let plan = hosted_plan(root.path())?;
        let mut owner = recorded(&plan)?;
        let before = record(&owner)?;
        let mut hosted = hosted::Hosted::new(&plan, 1, Arc::clone(&owner.writer))?;
        if admitted {
            hosted.retire(&mut owner.status, std::collections::BTreeSet::new(), &plan)?;
        }
        owner.hosted = Some(hosted);
        let mut next = owner.desired.clone();
        next.components[0].component.factory_revision = "2".into();
        let staging = owner.stage_hosts(&next, Vec::new())?;
        let (_, staged) = staging.answer.recv_timeout(IO_TIMEOUT)??;
        let since = Since {
            interrupted: &|| true,
            failed: false,
            ran_at: None,
        };

        let adopted = owner.adopt(next, &staged, &since);
        drain(&owner)?;

        assert_eq!(record(&owner)?, before);
        Ok(format!("{:#}", adopted.err().context("adopted")?))
    }

    #[test]
    fn an_apply_overtaken_after_staging_leaves_the_record() -> Result<()> {
        let error = adopting_fails(true)?;
        assert!(error.contains(STOPPED), "{error}");
        Ok(())
    }

    #[test]
    fn an_apply_whose_hosts_cannot_be_observed_leaves_the_record() -> Result<()> {
        let error = adopting_fails(false)?;
        assert!(error.contains("empty hosted admission"), "{error}");
        Ok(())
    }

    /// The stop is seen only once the rename has gone through: the plan is not adopted,
    /// and the record is that of the running one again.
    #[test]
    fn a_stop_that_races_the_rename_leaves_the_record() -> Result<()> {
        let root = tempfile::tempdir()?;
        let plan = hosted_plan(root.path())?;
        let mut owner = recorded(&plan)?;
        let before = record(&owner)?;
        let mut next = owner.desired.clone();
        next.components[0].component.factory_revision = "2".into();
        let (mut client, _verification) = verifying(&mut owner, CancelToken::default())?;
        let apply = owner.applies.pop_front().context("queued apply")?;
        let staged = owner.stage_plan(&next).recv()??;
        let asked = std::cell::Cell::new(0);
        let since = Since {
            interrupted: &|| asked.replace(asked.get() + 1) > 0,
            failed: false,
            ran_at: None,
        };

        owner.conclude(apply.stream, next, &staged, &since);
        drain(&owner)?;

        let error = answer(&mut client)?;
        assert!(error.contains(STOPPED), "{error}");
        assert_eq!(record(&owner)?, before);
        Ok(())
    }

    /// Queue `plan` as verified and drive it to its answer.
    fn applied(owner: &mut Owner<'_>, plan: PreparedDeployment) -> Result<String> {
        let (mut client, verification) = verifying(owner, CancelToken::default())?;
        verification.send(Ok(plan))?;
        let deadline = Instant::now() + IO_TIMEOUT;
        while !owner.applies.is_empty() {
            anyhow::ensure!(Instant::now() < deadline, "the apply is never answered");
            owner.advance_apply(&AtomicBool::new(false));
            std::thread::sleep(Duration::from_millis(1));
        }
        answer(&mut client)
    }

    /// A write that had failed before this `apply` is no failure of it: the `apply` is
    /// refused with what failed, before anything is stopped, and the next one goes through.
    #[test]
    fn an_old_write_error_refuses_one_apply() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut owner = recorded(&empty(root.path())?)?;
        let next = owner.desired.clone();
        owner.writer.write(owner.cache.join("old"), |_| {
            Err(anyhow::anyhow!("disk full"))
        });
        drain(&owner)?;

        let refused = applied(&mut owner, next.clone())?;

        assert!(
            refused.contains("an earlier write of the state failed, so nothing was changed"),
            "{refused}"
        );
        assert!(refused.contains("apply again: disk full"), "{refused}");
        let second = applied(&mut owner, next)?;
        assert!(!second.contains("disk full"), "{second}");
        assert!(second.contains("owner_generation"), "{second}");
        Ok(())
    }

    /// Hosts that are stopped for a plan of process modules count as stopped: the record is
    /// waited for, and a failure there is one.
    #[cfg(unix)]
    #[test]
    fn hosts_stopped_for_a_plan_of_processes_count_as_stopped() -> Result<()> {
        let root = tempfile::tempdir()?;
        let plan = hosted_plan_of(root.path(), b"#!/bin/sh\nexec sleep 60\n")?;
        let mut owner = recorded(&plan)?;
        owner.start_hosted(&crate::deployment::gate::Locks::default())?;
        assert!(
            owner
                .hosted
                .as_ref()
                .is_some_and(hosted::Hosted::has_children)
        );
        let mut next = owner.desired.clone();
        next.components.clear();
        next.component_hosts.clear();
        let staged = owner.stage_plan(&next).recv()??;
        let _refused = held::refuse(&owner.cache.join("prepared.rename"));
        let since = Since {
            interrupted: &|| false,
            failed: false,
            ran_at: None,
        };

        let adopted = owner.adopt(next, &staged, &since);

        let error = format!("{:#}", adopted.err().context("adopted")?);
        assert!(error.contains("cannot be recorded"), "{error}");
        assert!(
            !owner
                .hosted
                .as_ref()
                .is_some_and(hosted::Hosted::has_children)
        );
        Ok(())
    }

    /// Processes that are stopped for a plan of hosts count as stopped: with no host that
    /// starts and a state that cannot be written, everything is given up.
    #[cfg(unix)]
    #[test]
    fn processes_stopped_for_a_plan_of_hosts_count_as_stopped() -> Result<()> {
        let (root, hosts) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let plan = one_module(root.path(), "exec sleep 60", |_| {})?;
        let mut owner = Owner::new(plan.clone(), &NoProcesses, BTreeMap::new())?;
        owner.reconcile()?;
        assert!(!owner.children.is_empty());
        let mut next = hosted_plan(hosts.path())?;
        next.root.clone_from(&plan.root);
        next.deployment.clone_from(&plan.deployment);
        next.domain.clone_from(&plan.domain);
        let staged = owner.stage_plan(&next).recv()??;
        // A file where a host would make its directory: none of them starts.
        for generation in 2..8 {
            std::fs::write(owner.launcher.directory(generation), "")?;
        }
        let _refused = held::refuse(&owner.cache.join("state.json"));
        let since = Since {
            interrupted: &|| false,
            failed: false,
            ran_at: None,
        };

        let adopted = owner.adopt(next, &staged, &since);

        let error = format!("{:#}", adopted.err().context("adopted")?);
        assert!(error.contains("the state cannot be saved"), "{error}");
        Ok(())
    }

    /// The waits for the disk have a limit of their own: the watch over the hosts does not
    /// take them for a hang of the loop.
    #[test]
    fn a_wait_for_the_disk_is_no_hang_of_the_loop() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut owner = Owner::new(empty(root.path())?, &NoProcesses, BTreeMap::new())?;
        let staged = owner.stage_plan(&owner.desired).recv()??;
        for state in [false, true] {
            owner.lifelines.answering();
            owner.lifelines.watch()?;
            // What the loop did before the wait.
            std::thread::sleep(Duration::from_secs(5));
            let file = if state {
                "state.json"
            } else {
                "prepared.rename"
            };
            let hang = held::hold(&owner.cache.join(file));
            let waited = if state {
                owner
                    .write_present_state(&|| false)?
                    .context("a stop was seen")?
            } else {
                owner.commit_plan(&staged, &|| false)
            };
            drop(hang);
            assert!(waited.is_err(), "the disk answered");
            owner.lifelines.check()?;
            drain(&owner)?;
        }
        Ok(())
    }

    /// An `apply` that ends without its plan leaves nothing staged behind.
    #[test]
    fn an_apply_that_fails_removes_the_staged_plan() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut owner = recorded(&empty(root.path())?)?;
        let next = owner.desired.clone();
        let (mut client, _verification) = verifying(&mut owner, CancelToken::default())?;
        let apply = owner.applies.pop_front().context("queued apply")?;
        let staged = owner.stage_plan(&next).recv()??;
        let since = Since {
            interrupted: &|| true,
            failed: false,
            ran_at: None,
        };

        owner.conclude(apply.stream, next, &staged, &since);
        drain(&owner)?;

        assert!(answer(&mut client)?.contains(STOPPED));
        assert!(!owner.cache.join("prepared.json.next").exists());
        Ok(())
    }

    #[test]
    fn a_refused_apply_removes_the_staged_plan() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut owner = recorded(&empty(root.path())?)?;
        let next = owner.desired.clone();
        let (mut client, _verification) = verifying(&mut owner, CancelToken::default())?;
        let mut apply = owner.applies.pop_front().context("queued apply")?;
        let staging = owner.stage_hosts(&next, Vec::new())?;
        drain(&owner)?;
        assert!(owner.cache.join("prepared.json.next").exists());
        apply.plan = Plan::Staging(Box::new(next), staging);

        owner.refuse(apply, "refused");
        drain(&owner)?;

        assert!(answer(&mut client)?.contains("refused"));
        assert!(!owner.cache.join("prepared.json.next").exists());
        Ok(())
    }

    /// Once the hosts have been let go of, no further one is started.
    #[test]
    fn no_host_is_started_after_the_hosts_were_let_go_of() -> Result<()> {
        let root = tempfile::tempdir()?;
        let prepared = hosted_plan(root.path())?;
        let mut owner = Owner::new(prepared, &NoProcesses, BTreeMap::new())?;
        owner.lifelines.let_go();

        let started = owner.start_hosted(&crate::deployment::gate::Locks::default());

        let error = format!("{:#}", started.err().context("a host was started")?);
        assert!(error.contains("let go of all of them"), "{error}");
        Ok(())
    }
}
