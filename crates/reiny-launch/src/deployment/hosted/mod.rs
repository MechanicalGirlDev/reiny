//! A staged graph inside the existing owner, never a second process supervisor.

use std::collections::{BTreeMap, BTreeSet};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use reiny_core::host_protocol::{
    self as protocol, ComponentAssignment, HostMessage, HostPhase, OwnerMessage, SessionIdentity,
    StopReason, TransportSettings,
};

use super::state_writer::StateWriter;
use super::{DeploymentPhase, DeploymentStatus, OwnedProcess, START_GRACE, STOP_GRACE};

mod assignment;
mod channel;
mod codec;
mod door;
mod events;
mod replace;
mod shutdown;
mod spawn;
use super::lifelines::Lifelines;
pub(super) use spawn::{Staged, stage};
mod status;
mod tick;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Authenticating,
    Preparing,
    Prepared,
    Committing,
    Committed,
    Activating,
    Running,
    Stopping,
    Terminal,
}

enum Admission {
    Preparing,
    Committing,
    Activating,
    Active,
    Aborting(DeploymentPhase),
    Finished,
}

struct Session {
    door: Option<door::Door>,
    channel: Option<channel::Channel>,
    identity: SessionIdentity,
    nonce: Option<protocol::Nonce>,
    assignments: Vec<ComponentAssignment>,
    transport: TransportSettings,
    phase: Phase,
    reports: BTreeSet<String>,
    /// The engine its components have to report, in a version 5 deployment.
    engine: Option<String>,
    /// Where the host writes why it ends.
    log: std::path::PathBuf,
    startup_deadline: Instant,
    stop_deadline: Option<Instant>,
    stop_reason: Option<StopReason>,
    /// The owner asked for the stop, before the host reported an outcome of its own.
    stop_requested: bool,
    failure: Option<String>,
    remote: Option<super::remote::RemoteOwnership>,
    gate: Option<super::remote::Gate>,
    writer: Arc<StateWriter>,
}

pub(super) struct Hosted {
    /// Set by the owner, which watches its loop while hosts are replaced.
    pub(in crate::deployment) lifelines: Lifelines,
    // Drop the processes before sessions: SSH verification readers wait for EOF.
    children: BTreeMap<String, OwnedProcess>,
    sessions: BTreeMap<String, Session>,
    graph_generation: u64,
    admission: Admission,
    deadline: Instant,
    digest: String,
    /// Hosts of an earlier admission that a replacement leaves running.
    kept: BTreeSet<String>,
    /// Whether the plan that a replacement takes the place of has a host that suspends the
    /// deployment.
    replaced_suspends: bool,
    writer: Arc<StateWriter>,
}

impl Hosted {
    pub(super) fn new(
        prepared: &crate::PreparedDeployment,
        graph_generation: u64,
        writer: Arc<StateWriter>,
    ) -> Result<Self> {
        Ok(Self {
            lifelines: Lifelines::default(),
            writer,
            children: BTreeMap::new(),
            sessions: BTreeMap::new(),
            graph_generation,
            admission: Admission::Preparing,
            deadline: Instant::now() + START_GRACE,
            digest: super::digest(&serde_json::to_vec(prepared)?),
            kept: BTreeSet::new(),
            replaced_suspends: false,
        })
    }

    pub(super) fn drop_children(&mut self) {
        self.children.clear();
    }

    pub(super) fn has_children(&self) -> bool {
        !self.children.is_empty()
    }

    /// The phase that the hosts are being stopped to reach.
    pub(super) fn stopping_to(&self) -> Option<DeploymentPhase> {
        match self.admission {
            Admission::Aborting(phase) => Some(phase),
            _ => None,
        }
    }

    pub(super) fn matches(&self, digest: &str) -> bool {
        matches!(
            self.admission,
            Admission::Preparing
                | Admission::Committing
                | Admission::Activating
                | Admission::Active
        ) && self.digest == digest
    }
}

pub(super) fn validate(
    prepared: &crate::PreparedDeployment,
    cancel: &crate::CancelToken,
) -> Result<()> {
    prepared.verify_with(cancel)?;
    ensure!(
        prepared.component_hosts.len() <= 64,
        "too many component hosts"
    );
    ensure!(
        prepared.components.len() <= 1024,
        "too many hosted component instances"
    );
    for host in prepared.component_hosts.values() {
        assignment::transport(host, prepared)?;
    }
    Ok(())
}

pub use replace::restarts_every_component_host;
pub(super) use status::install;
