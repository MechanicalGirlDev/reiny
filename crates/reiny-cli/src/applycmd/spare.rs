//! Whether a failed `apply` leaves the deployment to its owner.

use std::path::Path;

use anyhow::Result;
use reiny_launch::{DeploymentPhase, DeploymentStatus};

use crate::control::Control;

/// A deployment that a failed `apply` does not stop.
pub(super) struct Spared {
    /// What to tell the user; absent when the status could not be read.
    note: Option<String>,
}

impl Spared {
    pub(super) fn annotate(&self, error: anyhow::Error) -> anyhow::Error {
        match &self.note {
            Some(note) => anyhow::anyhow!("{error:#}\n{note}"),
            None => error,
        }
    }
}

/// Decide for a deployment that was running before the failed `apply`; `None` stops it,
/// as when nothing in it is left to run.
pub(super) fn spare(
    read_status: impl FnOnce() -> Result<DeploymentStatus>,
    control: &Control,
    root: &Path,
) -> Option<Spared> {
    let status = read_status();
    // Checked after the status request, so that Ctrl+C during it still stops.
    if control.check().is_err() {
        return None;
    }
    let Ok(status) = status else {
        return Some(Spared { note: None });
    };
    let state = if status
        .component_hosts
        .values()
        .any(|host| host.pid.is_some())
    {
        "so apply did not stop it; changing a component deployment restarts every \
         component host, so the processes running now may be new"
    } else if status.modules.values().any(|module| module.pid.is_some()) {
        "so apply did not stop it"
    } else if matches!(
        status.phase,
        DeploymentPhase::Starting | DeploymentPhase::Degraded
    ) {
        "so apply left its owner running; no module is running now"
    } else {
        return None;
    };
    let root = root.display();
    Some(Spared {
        note: Some(format!(
            "the deployment was running before this apply, {state}; \
             see `reiny status {root}`, stop it with `reiny stop {root}`"
        )),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn status(
        phase: &str,
        module_pid: Option<u32>,
        host_pid: Option<u32>,
    ) -> Result<DeploymentStatus> {
        let module = json!({
            "namespace": "d/m", "desired_fingerprint": "f", "actual_fingerprint": null,
            "pid": module_pid, "generation": 1, "phase": "failed", "error": null, "report": null,
        });
        let mut status = json!({
            "version": 2, "root": "/d", "deployment": "d", "domain": "d",
            "owner_generation": "g", "owner_pid": 1, "owner_alive": true, "revision": 1,
            "phase": phase, "modules": { "d/m": module }, "resources": {}, "error": null,
        });
        if let Some(pid) = host_pid {
            let host: Value = json!({
                "pid": pid, "generation": 1, "graph_generation": 1, "desired_fingerprint": "f",
                "phase": "running", "error": null, "failure": null, "outcome": null,
                "exit": null, "cleanup_errors": [],
            });
            status["component_hosts"]["h"] = host;
        }
        Ok(serde_json::from_value(status)?)
    }

    fn note(phase: &str, module_pid: Option<u32>, host_pid: Option<u32>) -> Result<Option<String>> {
        let status = status(phase, module_pid, host_pid)?;
        Ok(spare(|| Ok(status), &Control::default(), Path::new("/d"))
            .map(|spared| spared.note.unwrap_or_default()))
    }

    #[test]
    fn a_running_module_is_reported_as_left_running() -> Result<()> {
        let note = note("degraded", Some(7), None)?.unwrap_or_default();
        assert!(note.contains("so apply did not stop it"), "{note}");
        assert!(note.contains("reiny stop /d"), "{note}");
        Ok(())
    }

    #[test]
    fn a_deployment_with_nothing_left_to_run_is_stopped() -> Result<()> {
        for phase in ["suspended", "failed", "stopped", "completed"] {
            assert_eq!(note(phase, None, None)?, None, "{phase}");
        }
        Ok(())
    }

    #[test]
    fn an_owner_that_may_still_restart_is_left_without_claiming_a_running_module() -> Result<()> {
        for phase in ["degraded", "starting"] {
            let note = note(phase, None, None)?.unwrap_or_default();
            assert!(note.contains("no module is running"), "{phase}: {note}");
            assert!(!note.contains("restart"), "{phase}: {note}");
            assert!(!note.contains("so apply did not stop it"), "{note}");
            assert!(note.contains("reiny stop /d"), "{note}");
        }
        Ok(())
    }

    #[test]
    fn running_component_hosts_may_have_been_restarted() -> Result<()> {
        let note = note("degraded", None, Some(7))?.unwrap_or_default();
        assert!(note.contains("restarts every component host"), "{note}");
        Ok(())
    }

    #[test]
    fn a_deployment_whose_status_cannot_be_read_is_left_alone() {
        let spared = spare(
            || Err(anyhow::anyhow!("owner did not answer")),
            &Control::default(),
            Path::new("/d"),
        );
        assert!(spared.is_some_and(|spared| spared.note.is_none()));
    }

    #[test]
    fn cancellation_while_reading_the_status_stops_the_deployment() -> Result<()> {
        let control = Control::default();
        let status = status("degraded", Some(7), None)?;
        let spared = spare(
            || {
                control.request(None);
                Ok(status)
            },
            &control,
            Path::new("/d"),
        );
        assert!(spared.is_none());
        Ok(())
    }
}
