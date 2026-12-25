//! What a process's readiness, or its absence, means for the deployment.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use super::super::process::Sight;
use super::{Context, DeploymentPhase, Owner, Result, STOP_GRACE};

/// Why a module that withdrew its readiness itself, and did not end, has failed.
pub(super) const WITHDREW: &str = "application withdrew its readiness";

/// Whether the SDK left its mark beside `report`: it withdrew the readiness itself, after a
/// fault or at the end of the module. A lost connection or a stalled process leaves none, and
/// neither does an SDK older than the mark.
pub(super) fn mark_length(report: &Path) -> Option<u64> {
    std::fs::metadata(mark(report)).ok().map(|it| it.len())
}

/// Whether the SDK said, by the name of a second file, that the transport closed under the
/// module. Without it a mark is a withdrawal like any other, as the mark of an older SDK.
pub(super) fn transport_closed(report: &Path) -> bool {
    let mut closed = mark(report).into_os_string();
    closed.push(".transport-closed");
    Path::new(&closed).is_file()
}

fn mark(report: &Path) -> PathBuf {
    let mut mark = report.as_os_str().to_owned();
    mark.push(".withdrawn");
    mark.into()
}

impl Owner<'_> {
    /// Whether the running process of `name` may be stopped for lack of readiness, whether it
    /// is ready, and whether it is not because it withdrew the readiness itself.
    ///
    /// While something is being stopped the loop must not be waiting when a kill is due: the
    /// bus is not asked and the disk is not read, only what was looked up beside the loop.
    pub(super) fn readiness(&mut self, name: &str, report: &Path) -> Result<(bool, bool, bool)> {
        let marked = self.marks.found(report);
        let process = self.children.get_mut(name);
        let process = process.context("missing owned process")?;
        if !self.retiring.busy() {
            let ready = self.observer.ready(name)?;
            let length = (!ready).then(|| mark_length(report)).flatten();
            let withdrawn = length.is_some_and(|length| !process.is_old_mark(length));
            process.note_answer(ready, marked, withdrawn);
            return Ok((true, ready, withdrawn));
        }
        let new = matches!(marked, Sight::Mark(length) if process.is_new_mark(length));
        let reported = process.has_withdrawn() || new;
        let phase = self.status.modules.get(name).map(|module| module.phase);
        let ready = phase == Some(DeploymentPhase::Ready) && !reported;
        // A mark first found without the bus may be of one context of several.
        Ok((process.has_reported(), ready, reported))
    }

    /// Record whether the running process of `name`, whose report was accepted, is
    /// `ready`. Once it has been, losing readiness leaves it running as `Degraded`,
    /// unless the process withdrew it itself and does not end.
    pub(super) fn record_readiness(&mut self, name: &str, ready: bool) {
        let Some(module) = self.status.modules.get_mut(name) else {
            return;
        };
        if ready {
            if module.phase == DeploymentPhase::Degraded {
                tracing::info!(module = name, "application readiness returned");
            }
            module.phase = DeploymentPhase::Ready;
            module.error = None;
        } else if module.phase == DeploymentPhase::Ready {
            tracing::warn!(module = name, "application readiness lost");
            module.phase = DeploymentPhase::Degraded;
            module.error = Some(format!(
                "application readiness lost at {}",
                humantime::format_rfc3339_seconds(SystemTime::now())
            ));
        }
    }

    /// Why the running process of `name` has to be stopped for lack of readiness, if it
    /// has to. `overdue` once its start deadline has passed, `withdrawn` while it is not
    /// ready because it withdrew the readiness itself.
    pub(super) fn readiness_failure(
        &mut self,
        name: &str,
        overdue: bool,
        withdrawn: bool,
    ) -> Result<Option<&'static str>> {
        let withdrawn_for = self
            .children
            .get_mut(name)
            .context("missing owned process")?
            .withdrawn_for(withdrawn);
        let phase = self.status.modules.get(name).map(|module| module.phase);
        Ok(match phase {
            Some(DeploymentPhase::Starting) if overdue => Some("application readiness timed out"),
            // A fault or the end of the module, and it has not exited within the grace of a
            // stop. It has been `Ready`, so the start deadline says nothing about it.
            Some(DeploymentPhase::Degraded) if withdrawn_for.is_some_and(|it| it >= STOP_GRACE) => {
                Some(WITHDREW)
            }
            _ => None,
        })
    }

    /// The modules that are running but no longer ready, each with its reason.
    pub(super) fn degraded_modules(&self) -> impl Iterator<Item = (&String, &String)> {
        self.status
            .modules
            .iter()
            .filter(|(_, module)| module.phase == DeploymentPhase::Degraded)
            .filter_map(|(name, module)| Some((name, module.error.as_ref()?)))
    }

    /// The deployment's `error` while modules are `Degraded`.
    pub(super) fn losses(&self) -> Option<String> {
        let lost: Vec<_> = self
            .degraded_modules()
            .map(|(name, error)| format!("{name}: {error}"))
            .collect();
        (!lost.is_empty()).then(|| lost.join("; "))
    }

    /// Before the processes of `stopping` are stopped, drop the texts of losses that stop
    /// mattering: theirs, and the deployment's, which is not why anything is stopped.
    pub(super) fn forget_losses(&mut self, stopping: &[&String]) {
        if self.status.error == self.losses() {
            self.status.error = None;
        }
        for name in stopping {
            if let Some(module) = self.status.modules.get_mut(*name)
                && module.phase == DeploymentPhase::Degraded
            {
                module.error = None;
            }
        }
    }
}
