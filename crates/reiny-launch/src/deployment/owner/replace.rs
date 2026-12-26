//! A changed `apply` of a component deployment that leaves some hosts running.

use super::super::gate::{Answer, Locks};
use super::applying::{STOPPED, Since};
use super::plan_record::StagedPlan;
use super::{Context, DeploymentPhase, Owner, PreparedDeployment, Result, TICK, digest, hosted};

impl Owner<'_> {
    /// Replace the affected component hosts. `false` if no host can stay, which leaves the
    /// plan to the caller, to be applied to the whole deployment.
    pub(super) fn replace_hosts(
        &mut self,
        prepared: &PreparedDeployment,
        staged: &StagedPlan,
        since: &Since,
    ) -> Result<bool> {
        // A host that has just exited must not count as running.
        self.observe_hosted()?;
        if let Some(reason) = self.overtaken(since) {
            anyhow::bail!(reason);
        }
        if let Some(reason) = hosted::restarts_every_component_host(&self.status, prepared) {
            tracing::warn!("apply restarts every component host: {reason}");
            return Ok(false);
        }
        let keep = self
            .hosted
            .as_ref()
            .context("missing hosted owner state")?
            .unaffected(prepared, &self.status);
        if keep.is_empty() {
            return Ok(false);
        }
        let digest = digest(&serde_json::to_vec(prepared)?);
        self.retire(&[], prepared)?;
        // From the first stop on. A hang before it leaves every host running.
        self.lifelines.watch()?;
        self.status.error = None;
        self.status.phase = DeploymentPhase::Starting;
        let running = self.hosted.as_mut().context("missing hosted owner state")?;
        running.retire(&mut self.status, keep.clone(), &self.desired)?;
        while self.hosted.as_ref().is_some_and(hosted::Hosted::retiring) {
            self.observe_hosted()?;
            // `publish` would take a failed write out of the writer and leave here, with
            // the old hosts ending and no new one started. The loop finds it afterwards.
            self.note()?;
            std::thread::park_timeout(TICK);
        }
        // What the old hosts started may still be there.
        let mut starting = self.local_hosts(prepared);
        starting.retain(|name| !keep.contains(name));
        let refused = self.wait_at_the_gate(&starting, since)?;
        // Retiring takes a while, in which a stop may arrive or a kept host may end the
        // deployment.
        let stopped = (since.interrupted)();
        if stopped || self.hosted.as_ref().is_some_and(hosted::Hosted::abandoned) {
            if stopped {
                self.stop_all()?;
                self.status.phase = DeploymentPhase::Stopped;
                self.note()?;
            }
            // What stopped the replacement is the answer, not what fails in going back.
            if let Err(error) = self.observer.configure(&self.desired) {
                tracing::warn!(%error, "could not restore the observer of the running plan");
            }
            if stopped {
                anyhow::bail!(STOPPED);
            }
            anyhow::bail!(
                "the deployment stopped while its hosts were being replaced, and nothing new was \
                 started: {}",
                self.status.error.as_deref().unwrap_or("unknown failure")
            );
        }
        self.record_later(staged);
        let hosts = self.status.component_hosts.clone();
        let components = self.status.components.clone();
        self.desired = prepared.clone();
        self.install_desired_status();
        self.status
            .component_hosts
            .extend(hosts.into_iter().filter(|(name, _)| keep.contains(name)));
        self.status.components.extend(
            components
                .into_iter()
                .filter(|(_, component)| keep.contains(&component.host)),
        );
        // What failed in a retired host went with it; a kept one may have failed meanwhile.
        self.status.error = self
            .status
            .component_hosts
            .iter()
            .find_map(|(name, host)| Some(format!("{name}: {}", host.error.as_ref()?)));
        self.graph_generation = self
            .graph_generation
            .checked_add(1)
            .context("graph generation exhausted")?;
        self.hosted
            .as_mut()
            .context("missing hosted owner state")?
            .adopt(
                &self.desired,
                &mut self.status,
                self.graph_generation,
                digest,
            );
        self.spawn_replacements(starting.first(), refused)?;
        self.observe()?;
        self.publish()?;
        Ok(true)
    }

    /// Wait until the hosts `starting` may be started, watching those that stay; the
    /// answer says why they may not. A stop ends the wait and is left to the caller.
    fn wait_at_the_gate(&mut self, starting: &[String], since: &Since) -> Result<Option<String>> {
        // A host that stays may end the deployment, after which nothing is started.
        while !(since.interrupted)() && !self.hosted.as_ref().is_some_and(hosted::Hosted::abandoned)
        {
            match self.gate.ask(starting, false) {
                Answer::Free(locks) => {
                    self.launcher.locks = locks;
                    break;
                }
                Answer::Refused(why) => return Ok(Some(format!("not started: {why}"))),
                Answer::Wait => {}
            }
            self.observe_hosted()?;
            self.note()?;
            std::thread::park_timeout(TICK);
        }
        Ok(None)
    }

    /// Start the hosts that are new in the adopted plan, or record on `first` of them why
    /// they are not.
    fn spawn_replacements(
        &mut self,
        first: Option<&String>,
        refused: Option<String>,
    ) -> Result<()> {
        let running = self.hosted.as_mut().context("missing hosted owner state")?;
        if let (Some(why), Some(name)) = (refused, first) {
            tracing::error!(host = %name, "{why}");
            self.staged.clear();
            return running.fail(&self.desired, &mut self.status, name, &why);
        }
        let spawned = running.spawn(
            &self.desired,
            &mut self.status,
            &self.remote,
            &mut self.launcher,
            &mut self.staged,
        );
        // From here on only the hosts hold their locks.
        self.launcher.locks = Locks::default();
        spawned
    }
}
