//! Which component hosts a new plan replaces in a running deployment, and the admission of
//! the replacements next to the hosts that stay.

use std::collections::BTreeSet;
use std::time::Instant;

use anyhow::Result;

use super::{
    Admission, DeploymentPhase, DeploymentStatus, Hosted, Phase, START_GRACE, STOP_GRACE,
    StopReason,
};
use crate::deployment::suspends_anywhere;
use crate::prepared::PreparedDeployment;

/// Why applying `prepared` to the `running` component deployment restarts every component
/// host, or `None` if it replaces only the affected ones.
///
/// Every host is given the placement of all components when it starts, so a host that
/// keeps running does not know a namespace that was added or has moved since.
#[must_use]
pub fn restarts_every_component_host(
    running: &DeploymentStatus,
    prepared: &PreparedDeployment,
) -> Option<String> {
    if prepared.component_hosts.is_empty()
        || running
            .component_hosts
            .values()
            .all(|host| host.pid.is_none())
    {
        return None;
    }
    if let Some(host) = prepared
        .component_hosts
        .keys()
        .find(|host| !running.component_hosts.contains_key(*host))
    {
        return Some(format!("component host {host} is added"));
    }
    prepared.components.iter().find_map(|component| {
        let namespace = &component.namespace;
        match running.components.get(namespace) {
            None => Some(format!("{namespace} is added")),
            Some(now) if now.host != component.host => Some(format!(
                "{namespace} moves from {} to {}",
                now.host, component.host
            )),
            Some(_) => None,
        }
    })
}

impl Hosted {
    /// The hosts that run without error and that `desired` leaves as they are.
    pub(in crate::deployment) fn unaffected(
        &self,
        desired: &PreparedDeployment,
        deployment: &DeploymentStatus,
    ) -> BTreeSet<String> {
        if matches!(self.admission, Admission::Aborting(_) | Admission::Finished) {
            return BTreeSet::new();
        }
        let same_host = |name: &String| {
            deployment.component_hosts.get(name).is_some_and(|now| {
                now.error.is_none()
                    && desired
                        .component_hosts
                        .get(name)
                        .is_some_and(|new| new.fingerprint == now.desired_fingerprint)
            })
        };
        let same_components = |name: &String| {
            desired
                .components
                .iter()
                .filter(|component| &component.host == name)
                .all(|component| {
                    deployment
                        .components
                        .get(&component.namespace)
                        .is_some_and(|now| {
                            now.error.is_none() && now.desired_fingerprint == component.fingerprint
                        })
                })
        };
        self.sessions
            .iter()
            .filter(|(name, session)| {
                session.phase == Phase::Running
                    && session.stop_deadline.is_none()
                    && self.children.contains_key(*name)
                    && same_host(name)
                    && same_components(name)
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Ask every host outside `keep` to stop. Meanwhile the kept ones are governed by their
    /// own `on_failure`, as in an admitted graph.
    pub(in crate::deployment) fn retire(
        &mut self,
        deployment: &mut DeploymentStatus,
        keep: BTreeSet<String>,
        replaced: &PreparedDeployment,
    ) -> Result<()> {
        self.replaced_suspends = suspends_anywhere(replaced);
        self.admission = Admission::Active;
        self.kept = keep;
        let stop = (StopReason::Requested, Instant::now() + STOP_GRACE);
        for name in self.sessions.keys().cloned().collect::<Vec<_>>() {
            if !self.kept.contains(&name) {
                self.request_stop(deployment, &name, stop)?;
            }
        }
        Ok(())
    }

    /// Whether a retired host still has a process.
    pub(in crate::deployment) fn retiring(&self) -> bool {
        self.children.keys().any(|name| !self.kept.contains(name))
    }

    /// Whether the whole deployment is being stopped, or has been.
    pub(in crate::deployment) fn abandoned(&self) -> bool {
        matches!(self.admission, Admission::Aborting(_) | Admission::Finished)
    }

    /// Whether the graph is admitted and no host is still on its way out.
    pub(in crate::deployment) fn settled(&self) -> bool {
        matches!(self.admission, Admission::Active)
            && self.children.keys().all(|name| {
                self.sessions
                    .get(name)
                    .is_none_or(|session| session.stop_deadline.is_none())
            })
    }

    /// Take over `desired` once the retired hosts are gone. The kept sessions keep their
    /// identity; [`Hosted::spawn`] then starts the hosts that have no session.
    pub(in crate::deployment) fn adopt(
        &mut self,
        desired: &PreparedDeployment,
        deployment: &mut DeploymentStatus,
        graph_generation: u64,
        digest: String,
    ) {
        self.sessions.retain(|name, _| self.kept.contains(name));
        self.graph_generation = graph_generation;
        self.digest = digest;
        self.deadline = Instant::now() + START_GRACE;
        if desired
            .component_hosts
            .keys()
            .all(|name| self.kept.contains(name))
        {
            settle(deployment);
        } else {
            self.admission = Admission::Preparing;
        }
    }
}

/// The phase of an admitted graph.
pub(super) fn settle(deployment: &mut DeploymentStatus) {
    deployment.phase = if deployment
        .component_hosts
        .values()
        .any(|host| host.error.is_some())
    {
        DeploymentPhase::Degraded
    } else {
        DeploymentPhase::Ready
    };
}
