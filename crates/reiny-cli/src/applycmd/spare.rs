//! Whether a failed or cancelled `apply` leaves the deployment to its owner.

use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::Result;
use reiny_launch::{DeploymentPhase, DeploymentStatus};

use super::running::find_owner;
use crate::control::Control;

const POLL: Duration = Duration::from_millis(50);
/// How long a cancelled `apply` asks for the owner that it reports on, which may be busy
/// for a few seconds.
const PATIENCE: Duration = Duration::from_secs(5);

/// What became of the plan this `apply` had for a running owner.
pub(super) enum Plan {
    NotSent,
    /// Sent, but the owner answered with an error or not at all.
    Unconfirmed(String),
    Applied,
}

/// A deployment that this `apply` does not stop.
pub(super) struct Spared {
    /// What to tell the user; absent after a failure whose status could not be read.
    note: Option<String>,
    cancelled: bool,
}

impl Spared {
    pub(super) fn annotate(&self, error: anyhow::Error) -> anyhow::Error {
        match &self.note {
            // Kept as context so that the error still reads as a cancellation.
            Some(note) if self.cancelled => error.context(note.clone()),
            Some(note) => anyhow::anyhow!("{error:#}\n{note}"),
            None => error,
        }
    }
}

/// The deployment running at `path` when `apply` is cancelled before reaching its owner.
pub(super) fn unsent(path: Option<&Path>, control: &Control) -> Option<Spared> {
    control.check().err()?;
    let root = crate::modulecmd::root_dir(path?).ok()?;
    // Ctrl+C has been pressed by now, so an owner that does not answer is not waited for.
    let asked = Instant::now();
    let client = find_owner(&root, || asked.elapsed() >= PATIENCE).ok()??;
    spare(|| client.status(), control, &root, &Plan::NotSent)
}

/// The status once nothing is being stopped, or the last one after `limit`. The owner
/// answers while it stops modules, and what it leaves running can be told only afterwards.
/// Component hosts stop without holding the owner, so theirs is taken as it is.
pub(super) fn settled(
    mut read_status: impl FnMut() -> Result<DeploymentStatus>,
    control: &Control,
    limit: Duration,
) -> Result<DeploymentStatus> {
    let deadline = Instant::now() + limit;
    loop {
        let status = read_status()?;
        let stopping = status.component_hosts.is_empty()
            && (status.phase == DeploymentPhase::Stopping
                || status
                    .modules
                    .values()
                    .any(|module| module.phase == DeploymentPhase::Stopping));
        if !stopping || control.check().is_err() || Instant::now() >= deadline {
            return Ok(status);
        }
        std::thread::sleep(POLL);
    }
}

/// Decide for a deployment that was running before this `apply`; `None` stops it, as
/// after a failure that left nothing to run. Cancellation never stops it.
pub(super) fn spare(
    read_status: impl FnOnce() -> Result<DeploymentStatus>,
    control: &Control,
    root: &Path,
    plan: &Plan,
) -> Option<Spared> {
    let status = read_status();
    // Checked after the status request, so that Ctrl+C during it counts.
    let cancelled = control.check().is_err();
    let state = match &status {
        Ok(status)
            if status.phase == DeploymentPhase::Stopping
                && status
                    .component_hosts
                    .values()
                    .any(|host| host.pid.is_some()) =>
        {
            Some("so apply did not stop it; its owner is stopping every component host")
        }
        Ok(status)
            if status
                .component_hosts
                .values()
                .any(|host| host.pid.is_some()) =>
        {
            Some(
                "so apply did not stop it; component hosts that the new plan does not affect \
                 keep running, and the others may be new or stopped",
            )
        }
        Ok(status) if status.modules.values().any(|module| module.pid.is_some()) => {
            Some("so apply did not stop it")
        }
        Ok(status)
            if matches!(
                status.phase,
                DeploymentPhase::Starting | DeploymentPhase::Degraded
            ) =>
        {
            Some("so apply left its owner running; no module is running now")
        }
        Ok(_) if !cancelled => return None,
        _ => None,
    };
    let root = root.display();
    // `reiny stop` needs an owner that answers.
    let advice = match &status {
        Ok(_) => format!("see `reiny status {root}`, stop it with `reiny stop {root}`"),
        Err(_) => format!(
            "the owner did not answer, so modules may still be running and `reiny stop {root}` \
             cannot reach them"
        ),
    };
    let note = if cancelled {
        let plan = match plan {
            Plan::NotSent => "the new plan was not applied".to_owned(),
            Plan::Unconfirmed(error) if error.contains("nothing was changed") => {
                format!("the owner refused the new plan ({error})")
            }
            Plan::Unconfirmed(error) => format!(
                "the owner did not confirm the new plan ({error}), so it may be partly applied"
            ),
            Plan::Applied => "the new plan was applied".to_owned(),
        };
        let running = match &status {
            Ok(status)
                if status.modules.values().any(|module| module.pid.is_some())
                    || status
                        .component_hosts
                        .values()
                        .any(|host| host.pid.is_some()) =>
            {
                "did not stop the deployment, which is still running"
            }
            Ok(_) => "did not stop the deployment; no module is running now",
            Err(_) => "did not stop the deployment",
        };
        Some(format!(
            "apply was cancelled and {running}; {plan}; {advice}"
        ))
    } else {
        state
            .map(|state| format!("the deployment was running before this apply, {state}; {advice}"))
    };
    Some(Spared { note, cancelled })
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
        Ok(spare(
            || Ok(status),
            &Control::default(),
            Path::new("/d"),
            &Plan::Applied,
        )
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
    fn hosts_that_are_being_stopped_are_not_said_to_keep_running() -> Result<()> {
        let note = note("stopping", None, Some(7))?.unwrap_or_default();
        assert!(note.contains("stopping every component host"), "{note}");
        assert!(!note.contains("keep running"), "{note}");
        Ok(())
    }

    #[test]
    fn running_component_hosts_may_have_been_restarted() -> Result<()> {
        let note = note("degraded", None, Some(7))?.unwrap_or_default();
        assert!(note.contains("may be new or stopped"), "{note}");
        Ok(())
    }

    #[test]
    fn the_status_is_read_again_while_a_module_is_being_stopped() -> Result<()> {
        let mut stopping = status("degraded", Some(7), None)?;
        for module in stopping.modules.values_mut() {
            module.phase = DeploymentPhase::Stopping;
        }
        let suspended = status("suspended", None, None)?;
        let mut answers = vec![suspended, stopping.clone()];
        let control = Control::default();
        let minute = Duration::from_secs(60);

        let read = || {
            answers
                .pop()
                .ok_or_else(|| anyhow::anyhow!("read too often"))
        };
        assert_eq!(
            settled(read, &control, minute)?.phase,
            DeploymentPhase::Suspended
        );
        // Not for ever.
        let read = || Ok(stopping.clone());
        assert_eq!(
            settled(read, &control, Duration::ZERO)?.phase,
            DeploymentPhase::Degraded
        );
        Ok(())
    }

    #[test]
    fn a_deployment_whose_status_cannot_be_read_is_left_alone() {
        let spared = spare(
            || Err(anyhow::anyhow!("owner did not answer")),
            &Control::default(),
            Path::new("/d"),
            &Plan::Applied,
        );
        assert!(spared.is_some_and(|spared| spared.note.is_none()));
    }

    fn cancelled_note(status: Result<DeploymentStatus>, plan: &Plan) -> Option<String> {
        let control = Control::default();
        spare(
            || {
                // Ctrl+C while the status is being read.
                control.request(None);
                status
            },
            &control,
            Path::new("/d"),
            plan,
        )
        .and_then(|spared| spared.note)
    }

    #[test]
    fn cancellation_leaves_a_running_deployment_and_says_so() -> Result<()> {
        let status = status("degraded", Some(7), None)?;
        let note = cancelled_note(Ok(status), &Plan::Applied).unwrap_or_default();
        assert!(note.contains("which is still running"), "{note}");
        assert!(note.contains("the new plan was applied"), "{note}");
        assert!(note.contains("reiny stop /d"), "{note}");
        Ok(())
    }

    #[test]
    fn cancellation_claims_no_running_module_when_none_runs() -> Result<()> {
        for phase in ["failed", "suspended", "degraded"] {
            let status = status(phase, None, None)?;
            let note = cancelled_note(Ok(status), &Plan::NotSent).unwrap_or_default();
            assert!(note.contains("no module is running"), "{phase}: {note}");
            assert!(!note.contains("still running"), "{phase}: {note}");
            assert!(note.contains("the new plan was not applied"), "{note}");
        }
        Ok(())
    }

    #[test]
    fn a_refusal_that_changed_nothing_is_not_called_partly_applied() {
        let plan = Plan::Unconfirmed("the disk does not answer; nothing was changed".into());
        let note = cancelled_note(Err(anyhow::anyhow!("gone")), &plan).unwrap_or_default();
        assert!(!note.contains("partly applied"), "{note}");
        assert!(note.contains("nothing was changed"), "{note}");
    }

    #[test]
    fn cancellation_reports_an_unconfirmed_plan_and_an_unreadable_status() {
        let plan = Plan::Unconfirmed("owner did not answer".into());
        let note = cancelled_note(Err(anyhow::anyhow!("gone")), &plan).unwrap_or_default();
        assert!(note.contains("may be partly applied"), "{note}");
        assert!(note.contains("the owner did not answer"), "{note}");
        assert!(note.contains("modules may still be running"), "{note}");
        assert!(note.contains("`reiny stop /d` cannot reach them"), "{note}");
        assert!(!note.contains("stop it with"), "{note}");
    }
}
