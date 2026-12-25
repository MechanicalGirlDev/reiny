use std::io::ErrorKind;
use std::path::Path;

use super::super::PreparedDeployment;
use super::super::lifelines::Lifelines;

use reiny_core::bindings::{ReportEntry, validate_graph};

use super::{
    Admission, Context, DeploymentPhase, DeploymentStatus, Hosted, Instant, OwnerMessage, Phase,
    Result, Session, channel, ensure, replace, shutdown,
};

impl Hosted {
    pub(in crate::deployment) fn tick(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
    ) -> Result<()> {
        let names: Vec<_> = self.sessions.keys().cloned().collect();
        for name in names {
            if !self.children.contains_key(&name) {
                continue;
            }
            let session = self
                .sessions
                .get_mut(&name)
                .context("missing host session")?;
            let result = session.poll(&desired.root, deployment, &self.lifelines);
            if let Some(error) = self
                .sessions
                .get_mut(&name)
                .context("missing host session")?
                .failure
                .take()
            {
                self.fail(desired, deployment, &name, &error)?;
            }
            if let Err(error) = result {
                self.sessions
                    .get_mut(&name)
                    .context("missing host session")?
                    .channel = None;
                self.fail(desired, deployment, &name, &format!("{error:#}"))?;
            }
            self.observe_exit(desired, deployment, &name)?;
        }
        match self.admission {
            Admission::Preparing | Admission::Committing | Admission::Activating => {
                if Instant::now() >= self.deadline {
                    let name = self.lagging(desired)?;
                    self.fail(
                        desired,
                        deployment,
                        &name,
                        "whole hosted admission timed out",
                    )?;
                } else if let Err(error) = self.advance(desired, deployment) {
                    let name = self.lagging(desired)?;
                    self.fail(desired, deployment, &name, &format!("{error:#}"))?;
                }
            }
            Admission::Aborting(final_phase) if self.children.is_empty() => {
                if self
                    .sessions
                    .values()
                    .any(|session| session.remote.is_some())
                {
                    deployment.phase = DeploymentPhase::Failed;
                    deployment.error.get_or_insert_with(|| "remote tree cleanup Unknown; exact-generation operator reconciliation required".to_owned());
                } else {
                    deployment.phase = final_phase;
                }
                self.admission = Admission::Finished;
            }
            Admission::Active | Admission::Aborting(_) | Admission::Finished => {}
        }
        Ok(())
    }

    fn advance(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
    ) -> Result<()> {
        ensure!(!self.sessions.is_empty(), "empty hosted deployment");
        match self.admission {
            Admission::Preparing if self.admitting().all(|host| host.phase == Phase::Prepared) => {
                ensure!(
                    self.sessions.len() == desired.component_hosts.len(),
                    "incomplete host set"
                );
                let entries = desired
                    .components
                    .iter()
                    .map(|component| {
                        Ok(ReportEntry {
                            bindings: &component.bindings,
                            report: deployment
                                .components
                                .get(&component.namespace)
                                .and_then(|status| status.report.as_ref())
                                .context("missing assigned report")?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                validate_graph(&entries)?;
                self.send_all(&OwnerMessage::Commit {})?;
                self.admission = Admission::Committing;
                self.advance_admitted(Phase::Committing);
            }
            Admission::Committing
                if self.admitting().all(|host| host.phase == Phase::Committed) =>
            {
                // Queue only after every acknowledgement. Delivery is not atomic:
                // a failure can race Run and cannot undo an earlier publication.
                self.send_all(&OwnerMessage::Run {})?;
                self.admission = Admission::Activating;
                self.advance_admitted(Phase::Activating);
            }
            Admission::Activating if self.admitting().all(|host| host.phase == Phase::Running) => {
                self.admission = Admission::Active;
                replace::settle(deployment);
            }
            Admission::Preparing
            | Admission::Committing
            | Admission::Activating
            | Admission::Active
            | Admission::Aborting(_)
            | Admission::Finished => {}
        }
        Ok(())
    }

    /// The sessions of the graph being admitted: all but the kept ones.
    fn admitting(&self) -> impl Iterator<Item = &Session> {
        self.sessions
            .iter()
            .filter(|(name, _)| !self.kept.contains(*name))
            .map(|(_, session)| session)
    }

    fn advance_admitted(&mut self, phase: Phase) {
        for (name, session) in &mut self.sessions {
            if !self.kept.contains(name) {
                session.phase = phase;
            }
        }
    }

    /// The host to name for a failed admission: one that has not reached the step awaited,
    /// and among those one that stops the deployment.
    fn lagging(&self, desired: &PreparedDeployment) -> Result<String> {
        let awaited = match self.admission {
            Admission::Committing => Phase::Committed,
            Admission::Activating => Phase::Running,
            _ => Phase::Prepared,
        };
        let admitting = || {
            self.sessions
                .iter()
                .filter(|(name, _)| !self.kept.contains(*name))
        };
        let behind = || admitting().filter(|(_, session)| session.phase != awaited);
        behind()
            .find(|(name, _)| shutdown::suspends(desired, name))
            .or_else(|| behind().next())
            .or_else(|| admitting().next())
            .map(|(name, _)| name.clone())
            .context("empty hosted admission")
    }

    fn send_all(&mut self, message: &OwnerMessage) -> Result<()> {
        for (name, session) in &mut self.sessions {
            if self.kept.contains(name) {
                continue;
            }
            session
                .channel
                .as_mut()
                .context("host channel lost before admission")?
                .queue(message.clone())?;
        }
        Ok(())
    }
}

impl Session {
    fn poll(
        &mut self,
        root: &Path,
        deployment: &mut DeploymentStatus,
        lifelines: &Lifelines,
    ) -> Result<()> {
        if self.phase == Phase::Authenticating
            && let Some(gate) = &mut self.gate
        {
            gate.poll()?;
        }
        if let Some(listener) = &self.listener {
            match listener.accept() {
                Ok((stream, address)) => {
                    ensure!(address.ip().is_loopback(), "non-loopback host connection");
                    let channel = channel::Channel::new(stream, self.identity.clone())?;
                    lifelines.hold_stream(channel.socket());
                    self.channel = Some(channel);
                    self.listener = None;
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(()),
                Err(error) => return Err(error.into()),
            }
        }
        if self.phase == Phase::Terminal {
            return Ok(());
        }
        let Some(channel) = self.channel.as_mut() else {
            return Ok(());
        };
        channel.flush()?;
        for _ in 0..32 {
            let Some(message) = self
                .channel
                .as_mut()
                .context("missing host channel")?
                .next()?
            else {
                break;
            };
            self.message(root, deployment, message)?;
            if self.phase == Phase::Terminal {
                break;
            }
        }
        Ok(())
    }
}
