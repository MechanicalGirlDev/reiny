//! What the owner starts, and what it holds back while something of the process before is
//! left.

use std::sync::Arc;

use super::super::gate::{Answer, Locks};
use super::{
    Context, DeploymentPhase, NOT_STARTED, Owner, PreparedDeployment, PreparedModule, Result,
    hosted,
};

impl Owner<'_> {
    pub(super) fn reconcile(&mut self) -> Result<()> {
        if !self.cleared && !self.clear_to_start() {
            return Ok(());
        }
        if !self.desired.components.is_empty() {
            return self.start_hosted_when_free();
        }
        // Clone the small desired descriptions so spawning can mutate ownership.
        let missing: Vec<_> = self
            .desired
            .nodes
            .iter()
            .filter(|node| {
                !self.children.contains_key(&node.namespace)
                    && !self
                        .status
                        .modules
                        .get(&node.namespace)
                        .is_some_and(|status| status.phase == DeploymentPhase::Completed)
            })
            .cloned()
            .collect();
        for node in missing {
            self.start(&node, false)?;
            if self.retiring.suspending() {
                break;
            }
        }
        Ok(())
    }

    /// Whether nothing of the generation before is left, at all.
    pub(super) fn clear_to_start(&mut self) -> bool {
        match self.gate.ask(&[], true) {
            Answer::Free(_) => self.cleared = true,
            Answer::Wait => self.status.phase = DeploymentPhase::Starting,
            Answer::Refused(refusal) => self.refuse_all(&refusal.why),
        }
        self.cleared
    }

    pub(super) fn refuse_all(&mut self, why: &str) {
        let error = format!("nothing was started: {why}");
        tracing::error!("{error}");
        // Nothing of the plan is on its way any more.
        for (name, module) in &mut self.status.modules {
            if !self.children.contains_key(name) {
                module.phase = DeploymentPhase::Stopped;
            }
        }
        self.status.phase = DeploymentPhase::Failed;
        self.status.error = Some(error);
    }

    /// Start the module of `node` if nothing of the process before it is left; hold it back
    /// while that may still end.
    pub(super) fn start(&mut self, node: &PreparedModule, restart: bool) -> Result<()> {
        let name = &node.namespace;
        match self.gate.ask(std::slice::from_ref(name), false) {
            Answer::Free(locks) => {
                self.held.remove(name);
                // Dropped here: from then on only the process holds its lock.
                if let Err(error) = self.spawn(node, &locks) {
                    self.failed(name, &format!("{error:#}"), restart)?;
                }
            }
            Answer::Wait => {
                self.held.insert(name.clone(), restart);
                let status = self
                    .status
                    .modules
                    .get_mut(name)
                    .context("missing held module status")?;
                status.phase = DeploymentPhase::Starting;
                status.pid = None;
                status.error = None;
                status.report = None;
            }
            Answer::Refused(refusal) => {
                self.held.remove(name);
                let error = format!("{NOT_STARTED}{}", refusal.why);
                tracing::error!(module = %name, "{error}");
                self.failed(name, &error, false)?;
            }
        }
        Ok(())
    }

    /// Forget what is held back: a stop or another plan has taken its place.
    pub(super) fn drop_held(&mut self) {
        self.gate.clear();
        self.hosts_held = false;
        for name in std::mem::take(&mut self.held).into_keys() {
            if let Some(status) = self.status.modules.get_mut(&name) {
                status.phase = DeploymentPhase::Stopped;
            }
        }
    }

    /// The names of the component hosts that run on this machine.
    pub(super) fn local_hosts(&self, plan: &PreparedDeployment) -> Vec<String> {
        plan.component_hosts
            .keys()
            .filter(|name| !self.remote.contains_key(*name))
            .cloned()
            .collect()
    }

    pub(super) fn start_hosted_when_free(&mut self) -> Result<()> {
        let names = self.local_hosts(&self.desired);
        self.hosts_held = false;
        match self.gate.ask(&names, false) {
            Answer::Free(locks) => return self.start_hosted(&locks),
            Answer::Wait => {
                self.hosts_held = true;
                self.status.phase = DeploymentPhase::Starting;
            }
            Answer::Refused(refusal) => self.refuse_all(&refusal.why),
        }
        Ok(())
    }

    pub(super) fn start_hosted(&mut self, locks: &Locks) -> Result<()> {
        self.graph_generation = self
            .graph_generation
            .checked_add(1)
            .context("graph generation exhausted")?;
        let mut hosted = hosted::Hosted::new(
            &self.desired,
            self.graph_generation,
            Arc::clone(&self.writer),
        )?;
        hosted.lifelines = self.lifelines.clone();
        self.hosted.insert(hosted).spawn(
            &self.desired,
            &mut self.status,
            &self.remote,
            &mut self.launcher,
            &mut self.staged,
            locks,
        )
    }

    pub(super) fn spawn(&mut self, node: &PreparedModule, locks: &Locks) -> Result<()> {
        let (generation, process) = self.launcher.launch_module(
            node,
            &self.desired.domain,
            self.desired.engine.as_deref(),
            &self.status.owner_generation,
            locks,
        )?;
        let pid = process.id().context("spawned child has no process ID")?;
        self.children.insert(node.namespace.clone(), process);
        let status = self
            .status
            .modules
            .get_mut(&node.namespace)
            .context("missing desired module status")?;
        status.pid = Some(pid);
        status.generation = generation;
        status.actual_fingerprint = Some(node.fingerprint.clone());
        status.phase = DeploymentPhase::Starting;
        status.error = None;
        status.report = None;
        Ok(())
    }

    /// The module `name` of the plan, apart from `self`.
    pub(super) fn node(&self, name: &str) -> Result<PreparedModule> {
        self.desired
            .nodes
            .iter()
            .find(|node| node.namespace == name)
            .context("missing module to start")
            .cloned()
    }
}
