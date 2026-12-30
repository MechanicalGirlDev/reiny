use std::path::Path;

use super::super::{PreparedDeployment, suspends_anywhere};
use protocol::{HostOutcome, Milliseconds};

use super::{
    Admission, BTreeSet, Context, DeploymentPhase, DeploymentStatus, HostPhase, Hosted, Instant,
    OwnerMessage, Phase, Result, STOP_GRACE, Session, StopReason, ensure, protocol, status,
};

impl Session {
    pub(super) fn outcome(
        &mut self,
        root: &Path,
        deployment: &mut DeploymentStatus,
        outcome: HostOutcome,
    ) -> Result<()> {
        let status = deployment
            .component_hosts
            .get_mut(&self.identity.host_id.0)
            .context("missing host status")?;
        ensure!(status.outcome.is_none(), "duplicate terminal host outcome");
        match &outcome {
            HostOutcome::Stopped {} | HostOutcome::Failed { .. } => {}
            HostOutcome::Unresponsive { instances, .. } => {
                let unique: BTreeSet<_> = instances.iter().collect();
                ensure!(
                    unique.len() == instances.len()
                        && instances.iter().all(|namespace| self
                            .assignments
                            .iter()
                            .any(|entry| &entry.bindings.namespace == namespace)),
                    "invalid unresponsive instance set"
                );
            }
        }
        status.outcome = Some(outcome.clone());
        if let Some(record) = &mut self.remote {
            record.cooperative_outcome = Some(outcome);
            super::super::remote::persist_later(&self.writer, root, record, false)?;
        }
        let stopping = self.phase == Phase::Stopping;
        self.phase = Phase::Terminal;
        if self.remote.is_some() {
            // SSH waits for forwarded channels even after command exit. Once
            // the terminal outcome is authenticated and retained, close our
            // half instead of forcing a healthy client to hit the kill deadline.
            self.channel = None;
        }
        self.stop_deadline
            .get_or_insert_with(|| Instant::now() + STOP_GRACE);
        if !stopping {
            self.failure
                .get_or_insert_with(|| "unexpected host terminal outcome".to_owned());
        }
        Ok(())
    }
}

pub(super) fn suspends(desired: &PreparedDeployment, name: &str) -> bool {
    desired
        .component_hosts
        .get(name)
        .is_some_and(|host| host.spec.on_failure == crate::FailurePolicy::SuspendDeployment)
}

impl Hosted {
    /// Stop the hosts being admitted and leave the kept ones running.
    fn abandon_admission(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
    ) -> Result<()> {
        self.admission = Admission::Active;
        deployment.phase = DeploymentPhase::Degraded;
        let stop = (StopReason::AdmissionAborted, Instant::now() + STOP_GRACE);
        for name in desired.component_hosts.keys() {
            if !self.kept.contains(name) {
                self.request_stop(deployment, name, stop)?;
            }
        }
        Ok(())
    }

    pub(in crate::deployment) fn fail(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
        name: &str,
        error: &str,
    ) -> Result<()> {
        // One that never connected has no other way to say why.
        let said = self
            .sessions
            .get(name)
            .filter(|session| session.phase == Phase::Authenticating)
            .map(|session| super::super::process::last_words(&session.log))
            .filter(|said| !said.is_empty());
        let error = &said.map_or_else(
            || error.to_owned(),
            |said| format!("{error}; it said: {said}"),
        );
        let turned_away = self
            .sessions
            .get(name)
            .and_then(|session| session.door.as_ref()?.turned_away());
        match turned_away {
            Some(why) => {
                let error = format!("{error}; {why}");
                record(deployment, name, &error)?;
            }
            None => record(deployment, name, error)?,
        }
        // A host that was asked to stop has nothing left to decide.
        if self
            .sessions
            .get(name)
            .is_some_and(|session| session.stop_requested)
        {
            return Ok(());
        }
        match self.admission {
            Admission::Preparing | Admission::Committing | Admission::Activating
                if self.kept.is_empty() =>
            {
                self.stop_all(
                    desired,
                    deployment,
                    StopReason::AdmissionAborted,
                    DeploymentPhase::Failed,
                )
            }
            // A replacement failed: the new hosts are stopped, or everything is.
            Admission::Preparing | Admission::Committing | Admission::Activating
                if !self.kept.contains(name) =>
            {
                if self.replaced_suspends || suspends_anywhere(desired) {
                    self.suspend(desired, deployment)
                } else {
                    self.abandon_admission(desired, deployment)
                }
            }
            // A host that runs: its own policy decides.
            Admission::Preparing
            | Admission::Committing
            | Admission::Activating
            | Admission::Active => {
                if suspends(desired, name) {
                    self.suspend(desired, deployment)
                } else {
                    deployment.phase = DeploymentPhase::Degraded;
                    self.stop_one(deployment, name)
                }
            }
            Admission::Aborting(_) | Admission::Finished => Ok(()),
        }
    }

    fn suspend(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
    ) -> Result<()> {
        self.stop_all(
            desired,
            deployment,
            StopReason::DeploymentFailure,
            DeploymentPhase::Suspended,
        )
    }

    pub(in crate::deployment) fn stop_all(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
        reason: StopReason,
        final_phase: DeploymentPhase,
    ) -> Result<()> {
        self.admission = Admission::Aborting(final_phase);
        deployment.phase = DeploymentPhase::Stopping;
        let deadline = Instant::now() + STOP_GRACE;
        let names: Vec<_> = desired.component_hosts.keys().cloned().collect();
        for name in names {
            self.request_stop(deployment, &name, (reason, deadline))?;
        }
        Ok(())
    }

    fn stop_one(&mut self, deployment: &mut DeploymentStatus, name: &str) -> Result<()> {
        self.request_stop(
            deployment,
            name,
            (StopReason::DeploymentFailure, Instant::now() + STOP_GRACE),
        )
    }

    pub(super) fn request_stop(
        &mut self,
        deployment: &mut DeploymentStatus,
        name: &str,
        stop: (StopReason, Instant),
    ) -> Result<()> {
        let Some(session) = self.sessions.get_mut(name) else {
            status::phase(deployment, name, HostPhase::Stopped);
            return Ok(());
        };
        if session.stop_deadline.is_some() {
            return Ok(());
        }
        session.stop_deadline = Some(stop.1);
        session.stop_requested = true;
        session.door = None;
        session.nonce = None;
        session.phase = Phase::Stopping;
        status::phase(deployment, name, HostPhase::Stopping);
        if let Some(channel) = &mut session.channel {
            let result = channel.queue(OwnerMessage::Stop {
                reason: stop.0,
                remaining_budget: Milliseconds(u64::try_from(
                    stop.1.saturating_duration_since(Instant::now()).as_millis(),
                )?),
            });
            if let Err(error) = result {
                deployment
                    .component_hosts
                    .get_mut(name)
                    .context("stopping host status missing")?
                    .cleanup_errors
                    .push(format!("stop delivery failed: {error:#}"));
                session.channel = None;
            } else {
                session.stop_reason = Some(stop.0);
            }
        }
        Ok(())
    }

    pub(super) fn observe_exit(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
        name: &str,
    ) -> Result<()> {
        let session = self.sessions.get(name).context("missing host session")?;
        let process = self.children.get_mut(name).context("missing owned host")?;
        let exit = process.poll_leader()?;
        let expired = session
            .stop_deadline
            .is_some_and(|deadline| Instant::now() >= deadline);
        if exit.is_none() && !expired {
            return Ok(());
        }
        let unexpected = session.stop_deadline.is_none();
        let remote = session.remote.is_some();
        let verified = session.gate.as_ref().is_some_and(|gate| gate.verified);
        let description = exit.map_or_else(
            || "owned process tree killed after shutdown deadline".to_owned(),
            |exit| format!("process exited: {exit}"),
        );
        // Always terminate/reap the tree, even when the process leader exited.
        process.terminate()?;
        self.children.remove(name);
        if let Some(record) = self
            .sessions
            .get_mut(name)
            .and_then(|session| session.remote.as_mut())
        {
            record.local_client_reaped = true;
            record.remote_command_exit = exit
                .and_then(|exit| exit.code())
                .filter(|code| verified && *code != 255);
            super::super::remote::persist_later(&self.writer, &desired.root, record, false)?;
        }
        if unexpected {
            self.fail(desired, deployment, name, &description)?;
        }
        let status = deployment
            .component_hosts
            .get_mut(name)
            .context("missing exited host status")?;
        status.pid = None;
        status.exit = Some(if remote {
            format!("local SSH client: {description}; remote tree cleanup Unknown")
        } else {
            description
        });
        let phase = match &status.outcome {
            Some(HostOutcome::Stopped {})
                if status.error.is_none() && exit.is_some_and(|exit| exit.success()) =>
            {
                HostPhase::Stopped
            }
            Some(HostOutcome::Stopped {} | HostOutcome::Failed { .. }) => HostPhase::Failed,
            Some(HostOutcome::Unresponsive { .. }) | None => HostPhase::Unresponsive,
        };
        if status.outcome.is_none() {
            status.error.get_or_insert_with(|| {
                if remote {
                    "remote task cleanup unconfirmed; only local SSH client tree reaped".to_owned()
                } else {
                    "local task cleanup unconfirmed; owned process tree reaped".to_owned()
                }
            });
        }
        if remote {
            status.cleanup_errors.push(
                "remote tree cleanup Unknown; SSH exit is not descendant containment".to_owned(),
            );
        }
        status::phase(
            deployment,
            name,
            if remote {
                HostPhase::Unresponsive
            } else {
                phase
            },
        );
        let session = self
            .sessions
            .get_mut(name)
            .context("missing reaped host session")?;
        session.channel = None;
        session.door = None;
        session.gate = None;
        session.phase = Phase::Terminal;
        Ok(())
    }
}

fn record(deployment: &mut DeploymentStatus, name: &str, error: &str) -> Result<()> {
    let status = deployment
        .component_hosts
        .get_mut(name)
        .context("failed host status missing")?;
    if status.error.is_none() {
        status.error = Some(error.to_owned());
    } else if !status
        .cleanup_errors
        .iter()
        .any(|existing| existing == error)
    {
        status.cleanup_errors.push(error.to_owned());
    }
    for instance in deployment
        .components
        .values_mut()
        .filter(|instance| instance.host == name)
    {
        instance.error.get_or_insert_with(|| error.to_owned());
    }
    deployment
        .error
        .get_or_insert_with(|| format!("{name}: {error}"));
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::mpsc::sync_channel;
    use std::time::Duration;

    use reiny_core::host_protocol as protocol;

    use super::*;
    use crate::deployment::io::held::hold;
    use crate::deployment::state_writer::StateWriter;
    use crate::deployment::{
        ComponentHostStatus, ProcessLauncher, ProcessObservation, private_directory, remote,
        remote_ownership,
    };

    const HOST: &str = "remote";

    fn record() -> remote::RemoteOwnership {
        remote::RemoteOwnership {
            identity: protocol::SessionIdentity {
                owner_generation: protocol::OwnerGeneration(1),
                graph_generation: protocol::GraphGeneration(1),
                host_id: protocol::HostId(HOST.to_owned()),
                host_generation: protocol::HostGeneration(1),
                graph_digest: protocol::PreparedDigest("graph".to_owned()),
                bundle_digest: protocol::PreparedDigest("bundle".to_owned()),
            },
            target_digest: "target".to_owned(),
            local_client_reaped: false,
            cooperative_outcome: None,
            remote_command_exit: None,
            tree_cleanup: remote::RemoteTreeCleanup::Unknown,
            reconciliation: None,
        }
    }

    /// A host that is being stopped, with its remote record.
    fn session(writer: &Arc<StateWriter>) -> Session {
        Session {
            writer: Arc::clone(writer),
            door: None,
            channel: None,
            identity: record().identity,
            nonce: None,
            assignments: Vec::new(),
            transport: protocol::TransportSettings::Local {
                domain: "domain".to_owned(),
                placement: std::collections::BTreeMap::new(),
            },
            phase: Phase::Stopping,
            reports: BTreeSet::new(),
            engine: None,
            log: std::path::PathBuf::new(),
            startup_deadline: Instant::now(),
            stop_deadline: Some(Instant::now()),
            stop_reason: Some(StopReason::Requested),
            stop_requested: true,
            failure: None,
            remote: Some(record()),
            gate: None,
        }
    }

    fn status(root: &Path) -> DeploymentStatus {
        let host = ComponentHostStatus {
            pid: None,
            generation: 1,
            graph_generation: 1,
            desired_fingerprint: "bundle".to_owned(),
            phase: HostPhase::Stopping,
            error: None,
            failure: None,
            outcome: None,
            exit: None,
            cleanup_errors: Vec::new(),
        };
        DeploymentStatus {
            version: 4,
            root: root.to_owned(),
            deployment: "deployment".to_owned(),
            domain: "domain".to_owned(),
            owner_generation: "owner".to_owned(),
            owner_pid: std::process::id(),
            owner_alive: true,
            revision: 1,
            phase: DeploymentPhase::Stopping,
            modules: std::collections::BTreeMap::new(),
            component_hosts: [(HOST.to_owned(), host)].into(),
            components: std::collections::BTreeMap::new(),
            resources: std::collections::BTreeMap::new(),
            error: None,
        }
    }

    /// While hosts are being stopped, the owner's loop saves in the record of a remote host
    /// what it learns. It goes on to the next host without waiting for the disk.
    #[test]
    fn a_remote_host_is_stopped_while_the_disk_does_not_answer() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = std::fs::canonicalize(root.path())?;
        private_directory(&path.join(".reiny"))?;
        remote::persist(&path, &record(), true)?;
        let writer = Arc::new(StateWriter::new()?);
        let prepared = PreparedDeployment {
            engine: None,
            root: path.clone(),
            deployment: "deployment".to_owned(),
            domain: "domain".to_owned(),
            nodes: Vec::new(),
            components: Vec::new(),
            component_hosts: std::collections::BTreeMap::new(),
            resources: std::collections::BTreeMap::new(),
        };
        let mut hosted = Hosted::new(&prepared, 1, Arc::clone(&writer))?;
        let launcher = ProcessLauncher::new(path.join(".reiny/generations"))?;
        let child = launcher.spawn(Command::new("true"), ProcessObservation::Hosted)?;
        hosted.children.insert(HOST.to_owned(), child);
        let mut session = session(&writer);
        let held = hold(&path);

        let (sender, done) = sync_channel(1);
        let stopping = std::thread::spawn(move || {
            let mut status = status(&prepared.root);
            let result = session
                .outcome(&prepared.root, &mut status, HostOutcome::Stopped {})
                .and_then(|()| {
                    hosted.sessions.insert(HOST.to_owned(), session);
                    hosted.observe_exit(&prepared, &mut status, HOST)
                });
            sender.send(result).ok();
        });

        done.recv_timeout(Duration::from_secs(5))
            .context("waited for the disk")??;
        stopping
            .join()
            .map_err(|_| anyhow::anyhow!("stopping panicked"))?;
        drop(held);
        ensure!(writer.wait(Duration::from_secs(5)), "never saved");
        let saved = remote_ownership(&path)?.remove(0);
        assert!(saved.local_client_reaped && saved.cooperative_outcome.is_some());
        Ok(())
    }

    /// No SSH effect may precede the reservation, so a start does wait, but not for ever.
    #[test]
    fn no_remote_host_is_started_while_its_reservation_cannot_be_saved() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = std::fs::canonicalize(root.path())?;
        private_directory(&path.join(".reiny"))?;
        let writer = StateWriter::new()?;
        let held = hold(&path);
        let began = Instant::now();

        let reserved = remote::reserve(&writer, &path, &record());

        let error = format!("{:#}", reserved.err().context("reserved")?);
        assert!(error.contains("does not answer"), "{error}");
        assert!(began.elapsed() < Duration::from_secs(20));
        drop(held);
        ensure!(writer.wait(Duration::from_secs(5)), "never saved");
        Ok(())
    }
}
