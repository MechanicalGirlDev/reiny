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
/// host, or `None` if it replaces only the affected ones, or if the user changed each of
/// them.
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
    let placed = prepared.components.iter().find_map(|component| {
        let namespace = &component.namespace;
        match running.components.get(namespace) {
            None => Some(format!("{namespace} is added")),
            Some(now) if now.host != component.host => Some(format!(
                "{namespace} moves from {} to {}",
                now.host, component.host
            )),
            Some(_) => None,
        }
    });
    placed.or_else(|| every_host_changes(running, prepared))
}

/// Why no running host stays, where the manifests may not say so: hosts that share a
/// `bin_dir` share its bundle, so one binary in it changes all of those.
fn every_host_changes(running: &DeploymentStatus, prepared: &PreparedDeployment) -> Option<String> {
    const SHARED: &str = "hosts that share a `bin_dir` change together; a `bin_dir` for each \
                          host restarts only what changed";
    let remaining: Vec<_> = prepared
        .component_hosts
        .iter()
        .filter_map(|(name, new)| {
            let now = running.component_hosts.get(name)?;
            now.pid.map(|_| (name, new, now))
        })
        .collect();
    let same_components = |host: &str| {
        prepared
            .components
            .iter()
            .filter(|component| component.host == host)
            .all(|component| {
                running
                    .components
                    .get(&component.namespace)
                    .is_some_and(|now| now.desired_fingerprint == component.fingerprint)
            })
    };
    if remaining.is_empty()
        || remaining.iter().any(|(name, new, now)| {
            new.fingerprint == now.desired_fingerprint && same_components(name)
        })
    {
        return None;
    }
    if let Some((removed, _)) = running
        .component_hosts
        .iter()
        .find(|(name, now)| now.pid.is_some() && !prepared.component_hosts.contains_key(*name))
    {
        return Some(format!(
            "component host {removed} is removed and every other one has changed ({SHARED})"
        ));
    }
    // A host that does not run shares its `bin_dir` all the same.
    let known: Vec<_> = prepared
        .component_hosts
        .iter()
        .filter(|(name, _)| running.component_hosts.contains_key(*name))
        .collect();
    let bundles: BTreeSet<_> = known.iter().map(|(_, new)| &new.bundle_dir).collect();
    (bundles.len() < known.len()).then(|| format!("every component host has changed ({SHARED})"))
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use anyhow::{Context, Result};
    use reiny_core::bindings::MODULE_BINDINGS_VERSION;
    use reiny_core::host_protocol::HostPhase;
    use serde_json::json;

    use super::*;
    use crate::deployment::{ComponentHostStatus, ComponentStatus};
    use crate::prepared::PreparedComponentHost;

    /// Running hosts with these fingerprints.
    fn running(hosts: &[(&str, &str)]) -> DeploymentStatus {
        let host = |fingerprint: &str| ComponentHostStatus {
            pid: Some(1),
            generation: 1,
            graph_generation: 1,
            desired_fingerprint: fingerprint.to_owned(),
            phase: HostPhase::Running,
            error: None,
            failure: None,
            outcome: None,
            exit: None,
            cleanup_errors: Vec::new(),
        };
        DeploymentStatus {
            version: 4,
            root: PathBuf::new(),
            deployment: "deployment".to_owned(),
            domain: "domain".to_owned(),
            owner_generation: "owner".to_owned(),
            owner_pid: 1,
            owner_alive: true,
            revision: 1,
            phase: DeploymentPhase::Ready,
            modules: BTreeMap::new(),
            component_hosts: hosts
                .iter()
                .map(|(name, fingerprint)| ((*name).to_owned(), host(fingerprint)))
                .collect(),
            components: BTreeMap::new(),
            resources: BTreeMap::new(),
            error: None,
        }
    }

    /// A plan of hosts with these fingerprints and bundles.
    fn plan(hosts: &[(&str, &str, &str)]) -> Result<PreparedDeployment> {
        let mut planned = BTreeMap::new();
        for (name, fingerprint, bundle) in hosts {
            planned.insert(
                (*name).to_owned(),
                PreparedComponentHost {
                    engine_config: None,
                    module_dir: PathBuf::new(),
                    executable: PathBuf::new(),
                    bundle_dir: PathBuf::from(bundle),
                    spec: serde_json::from_value(json!({"provider": "p", "bin": "host"}))?,
                    provider: serde_json::from_value(json!({"type": "process"}))?,
                    instances: Vec::new(),
                    fingerprint: (*fingerprint).to_owned(),
                },
            );
        }
        Ok(PreparedDeployment {
            engine: None,
            root: PathBuf::new(),
            deployment: "deployment".to_owned(),
            domain: "domain".to_owned(),
            nodes: Vec::new(),
            components: Vec::new(),
            component_hosts: planned,
            resources: BTreeMap::new(),
        })
    }

    #[test]
    fn hosts_that_all_change_with_a_shared_bin_dir_are_announced() -> Result<()> {
        let now = running(&[("a", "1"), ("b", "1")]);

        let shared = plan(&[("a", "2", "x"), ("b", "2", "x")])?;
        let said = restarts_every_component_host(&now, &shared);
        assert!(said.is_some_and(|said| said.contains("`bin_dir`")));

        let one_stays = plan(&[("a", "2", "x"), ("b", "1", "x")])?;
        assert_eq!(restarts_every_component_host(&now, &one_stays), None);
        // Each with its own bundle, the user changed them all.
        let apart = plan(&[("a", "2", "x"), ("b", "2", "y")])?;
        assert_eq!(restarts_every_component_host(&now, &apart), None);
        let single = running(&[("a", "1")]);
        assert_eq!(
            restarts_every_component_host(&single, &plan(&[("a", "2", "x")])?),
            None
        );
        Ok(())
    }

    #[test]
    fn a_removed_host_that_changes_every_other_one_is_announced() -> Result<()> {
        let now = running(&[("a", "1"), ("b", "1")]);

        let said = restarts_every_component_host(&now, &plan(&[("a", "2", "x")])?);
        assert!(said.is_some_and(|said| said.contains("component host b is removed")));

        let kept = plan(&[("a", "1", "x")])?;
        assert_eq!(restarts_every_component_host(&now, &kept), None);
        Ok(())
    }

    /// Give `host` a component with these fingerprints, in what runs and in the plan.
    fn component(
        now: &mut DeploymentStatus,
        next: &mut PreparedDeployment,
        host: &str,
        fingerprints: (&str, &str),
    ) -> Result<()> {
        let namespace = format!("deployment/{host}");
        now.components.insert(
            namespace.clone(),
            ComponentStatus {
                host: host.to_owned(),
                desired_fingerprint: fingerprints.0.to_owned(),
                phase: HostPhase::Running,
                report: None,
                error: None,
            },
        );
        next.components.push(serde_json::from_value(json!({
            "namespace": namespace,
            "module_dir": "",
            "component": {"factory": "f", "factory_revision": "1"},
            "host": host,
            "config_dir": null,
            "config_bundle_dir": null,
            "bindings": {
                "version": MODULE_BINDINGS_VERSION,
                "namespace": namespace,
                "endpoint_namespace": namespace,
                "inputs": {},
                "outputs": {},
            },
            "fingerprint": fingerprints.1,
        }))?);
        Ok(())
    }

    #[test]
    fn two_hosts_that_share_a_bin_dir_are_enough_to_announce_a_full_restart() -> Result<()> {
        let now = running(&[("a", "1"), ("b", "1"), ("c", "1")]);

        let next = plan(&[("a", "2", "x"), ("b", "2", "x"), ("c", "2", "y")])?;

        let said = restarts_every_component_host(&now, &next);
        assert!(said.is_some_and(|said| said.contains("`bin_dir`")));
        Ok(())
    }

    #[test]
    fn a_host_changed_by_the_config_of_its_component_counts_as_changed() -> Result<()> {
        for (config, announced) in [("2", true), ("1", false)] {
            let mut now = running(&[("a", "1"), ("b", "1"), ("c", "1")]);
            let mut next = plan(&[("a", "2", "x"), ("b", "2", "x"), ("c", "1", "y")])?;
            component(&mut now, &mut next, "c", ("1", config))?;

            let said = restarts_every_component_host(&now, &next);

            assert_eq!(said.is_some(), announced, "config {config}: {said:?}");
        }
        Ok(())
    }

    /// B is stopped and its binary mended: A shares the `bin_dir` and restarts with it.
    #[test]
    fn a_stopped_host_that_shares_a_bin_dir_is_counted() -> Result<()> {
        let mut now = running(&[("a", "1"), ("b", "1")]);
        now.component_hosts.get_mut("b").context("b")?.pid = None;

        let said = restarts_every_component_host(&now, &plan(&[("a", "2", "x"), ("b", "2", "x")])?);

        assert!(said.is_some_and(|said| said.contains("`bin_dir`")));
        Ok(())
    }

    #[test]
    fn a_host_that_does_not_run_is_none_that_stays() -> Result<()> {
        let mut now = running(&[("a", "1"), ("b", "1"), ("c", "1")]);
        now.component_hosts.get_mut("c").context("c")?.pid = None;

        let next = plan(&[("a", "2", "x"), ("b", "2", "x"), ("c", "1", "x")])?;
        assert!(restarts_every_component_host(&now, &next).is_some());

        // Nor is one that does not run a host that is removed.
        let single = plan(&[("a", "2", "x")])?;
        now.component_hosts.get_mut("b").context("b")?.pid = None;
        assert_eq!(restarts_every_component_host(&now, &single), None);
        Ok(())
    }
}
