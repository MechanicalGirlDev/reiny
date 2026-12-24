//! `apply` requests. Each plan is verified on a thread of its own, so that the owner goes on
//! serving and observing; only the owner's loop changes state.

use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, TryRecvError};

use super::super::{reply, validate_prepared};
use super::{Context, DeploymentPhase, Owner, PreparedDeployment, Result, StopNotice, hosted};
use crate::CancelToken;

pub(super) const STOPPED: &str =
    "the deployment was stopped during this apply; nothing was started";
const SUSPENDED: &str =
    "the deployment was suspended during this apply; nothing was started, apply again";
const FAILED: &str = "the deployment failed during this apply; nothing was started, apply again";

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
        for apply in self.applies.drain(..) {
            apply.refuse(reason);
        }
    }

    /// How the deployment as a whole has failed, or is about to: `Suspended` or `Failed`.
    fn failure(&self) -> Option<DeploymentPhase> {
        let stopping_to = self.hosted.as_ref().and_then(hosted::Hosted::stopping_to);
        // As with hosts, a suspension under way does not show in the phase yet.
        let suspending = self.retiring.suspending();
        stopping_to
            .into_iter()
            .chain(suspending.then_some(DeploymentPhase::Suspended))
            .chain([self.status.phase])
            .find(|phase| matches!(phase, DeploymentPhase::Suspended | DeploymentPhase::Failed))
    }

    /// Take the oldest `apply` one step further.
    pub(super) fn advance_apply(&mut self, stop: &AtomicBool) {
        let failure = self.failure();
        let Some(mut apply) = self.applies.pop_front() else {
            return;
        };
        if stop.load(Ordering::Acquire) || apply.stops.arrived() {
            return apply.refuse(STOPPED);
        }
        match failure {
            Some(DeploymentPhase::Suspended) if !apply.failed => return apply.refuse(SUSPENDED),
            Some(_) if !apply.failed => return apply.refuse(FAILED),
            _ => {}
        }
        let verified = match apply.plan {
            Plan::Queued(prepared) => match verify(*prepared, apply.cancel.clone()) {
                Ok(receiver) => {
                    apply.plan = Plan::Verifying(receiver);
                    None
                }
                // The deployment that runs is not at fault, and goes on.
                Err(error) => return reply(apply.stream, Err(error)),
            },
            Plan::Verifying(ref receiver) => match receiver.try_recv() {
                Ok(verified) => Some(verified),
                Err(TryRecvError::Empty) => None,
                Err(TryRecvError::Disconnected) => {
                    Some(Err(anyhow::anyhow!("plan verification panicked")))
                }
            },
        };
        let Some(verified) = verified else {
            self.applies.push_front(apply);
            return;
        };
        let interrupted = || stop.load(Ordering::Acquire) || apply.stops.arrived();
        let result = verified
            .and_then(|prepared| self.adopt(prepared, &interrupted))
            .map(|()| self.status.clone());
        reply(apply.stream, result);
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
    use std::sync::mpsc::{SyncSender, sync_channel};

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
        let mut hosted = hosted::Hosted::new(&prepared, 1)?;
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
        let mut hosted = hosted::Hosted::new(&prepared, 1)?;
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
}
