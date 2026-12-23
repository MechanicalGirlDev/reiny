//! `apply` requests. Each plan is verified on a thread of its own, so that the owner goes on
//! serving and observing; only the owner's loop changes state.

use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, TryRecvError};

use super::super::{reply, validate_prepared};
use super::{Context, DeploymentPhase, Owner, PreparedDeployment, Result, StopRequests, hosted};
use crate::CancelToken;

pub(super) const STOPPED: &str =
    "the deployment was stopped during this apply; nothing was started";
const SUSPENDED: &str =
    "the deployment was suspended during this apply; nothing was started, apply again";

pub(super) struct Apply {
    stream: TcpStream,
    stops: StopRequests,
    /// Whether the deployment was already suspended when the request arrived.
    suspended: bool,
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
            stops: StopRequests::watch(&self.desired.root),
            suspended: self.suspended(),
            cancel: CancelToken::default(),
            plan: Plan::Queued(prepared),
        });
    }

    pub(super) fn refuse_applies(&mut self, reason: &str) {
        for apply in self.applies.drain(..) {
            apply.refuse(reason);
        }
    }

    fn suspended(&self) -> bool {
        self.status.phase == DeploymentPhase::Suspended
            || self.hosted.as_ref().is_some_and(hosted::Hosted::suspending)
    }

    /// Take the oldest `apply` one step further.
    pub(super) fn advance_apply(&mut self, stop: &AtomicBool) {
        let suspended = self.suspended();
        let Some(mut apply) = self.applies.pop_front() else {
            return;
        };
        if stop.load(Ordering::Acquire) || apply.stops.arrived() {
            return apply.refuse(STOPPED);
        }
        if suspended && !apply.suspended {
            return apply.refuse(SUSPENDED);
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
