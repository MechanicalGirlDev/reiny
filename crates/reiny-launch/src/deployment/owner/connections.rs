//! What the owner does when connected modules cannot exchange what they declare.

use super::super::contracts::{Mismatch, connection_mismatches, inputs_pass};
use super::{BTreeSet, DeploymentPhase, FailurePolicy, Owner, Result};

impl Owner<'_> {
    pub(super) fn all_modules_ready(&self) -> bool {
        self.status.modules.values().all(|status| {
            matches!(
                status.phase,
                DeploymentPhase::Ready | DeploymentPhase::Completed
            )
        })
    }

    /// Remember which modules `apply` leaves as they were. Only a module that completed,
    /// or that is proven and running or about to be restarted, counts; repeating
    /// `apply` must not turn an unchecked process into a proven one.
    pub(super) fn keep_proven_modules(&mut self) {
        let kept: BTreeSet<String> = self
            .status
            .modules
            .iter()
            .filter(|(name, module)| {
                module.phase == DeploymentPhase::Completed
                    || (self.proven_fingerprints.get(*name) == Some(&module.desired_fingerprint)
                        && (self.children.contains_key(*name) || self.retries.contains_key(*name)))
            })
            .map(|(name, _)| name.clone())
            .collect();
        // A module that is not kept has to prove itself again.
        self.proven_fingerprints
            .retain(|name, _| kept.contains(name));
        self.kept_by_apply = Some(kept);
    }

    /// A proof holds for the fingerprint, so it outlasts a restart of the process and a
    /// change at the source.
    fn record_proven_modules(&mut self) {
        for node in &self.desired.nodes {
            let reported = self
                .status
                .modules
                .get(&node.namespace)
                .is_some_and(|status| status.report.is_some());
            if reported && inputs_pass(node, &self.status) {
                self.proven_fingerprints
                    .insert(node.namespace.clone(), node.fingerprint.clone());
            }
        }
    }

    /// Act on mismatched connections and return whether that stopped the deployment.
    ///
    /// Before any `apply` they are checked once every module is ready, and stop all of
    /// them. After one, a module it added or changed is stopped alone, as soon as both
    /// ends have reported.
    pub(super) fn enforce_connections(&mut self) -> Result<bool> {
        self.record_proven_modules();
        let all_ready = self.all_modules_ready();
        if !all_ready && self.kept_by_apply.is_none() {
            return Ok(false);
        }
        let mut mismatches = connection_mismatches(&self.desired, &self.status);
        if !all_ready {
            mismatches.retain(|mismatch| self.all_reported(&mismatch.modules));
        }
        if mismatches.is_empty() {
            return Ok(false);
        }
        let suspend = self
            .desired
            .nodes
            .iter()
            .any(|node| node.run.on_failure == FailurePolicy::SuspendDeployment);
        if let Some(kept) = &self.kept_by_apply {
            let only_kept = |mismatch: &Mismatch| mismatch.modules.iter().all(|m| kept.contains(m));
            if !(all_ready && mismatches.iter().any(only_kept)) {
                let added: BTreeSet<String> = mismatches
                    .iter()
                    .flat_map(|mismatch| &mismatch.modules)
                    .filter(|name| !kept.contains(*name))
                    .cloned()
                    .collect();
                if added.is_empty() {
                    return Ok(false);
                }
                if !suspend {
                    self.reject_modules(added, &mismatches)?;
                    return Ok(false);
                }
            }
        }
        self.status.error = Some(joined(mismatches.iter()));
        self.stop_all()?;
        self.status.phase = if suspend {
            DeploymentPhase::Suspended
        } else {
            DeploymentPhase::Failed
        };
        Ok(true)
    }

    fn all_reported(&self, names: &[String]) -> bool {
        names.iter().all(|name| {
            self.status
                .modules
                .get(name)
                .is_some_and(|status| status.report.is_some())
        })
    }

    /// Stop `names` for good and keep their mismatches as their errors.
    fn reject_modules(&mut self, names: BTreeSet<String>, mismatches: &[Mismatch]) -> Result<()> {
        let names: Vec<_> = names.into_iter().collect();
        // Not `stop_names`: a `Stopping` deployment would end the waiting `apply`
        // before it could learn the reason.
        self.end_processes(&names)?;
        for name in &names {
            if let Some(status) = self.status.modules.get_mut(name) {
                status.phase = DeploymentPhase::Failed;
                // Cleared as for any failed module; a completed task still has one.
                status.report = None;
                status.error = Some(joined(
                    mismatches
                        .iter()
                        .filter(|mismatch| mismatch.modules.contains(name)),
                ));
            }
        }
        Ok(())
    }
}

fn joined<'a>(mismatches: impl Iterator<Item = &'a Mismatch>) -> String {
    let errors: Vec<_> = mismatches.map(|mismatch| mismatch.error.as_str()).collect();
    errors.join("; ")
}
