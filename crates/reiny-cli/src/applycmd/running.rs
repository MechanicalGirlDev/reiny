//! An `apply` that began while a deployment was running starts nothing once that
//! deployment has stopped or failed, whatever did it: a signal, another reiny's `stop`,
//! a failure policy.

use std::fmt::Write;
use std::path::Path;
use std::sync::mpsc::{RecvTimeoutError, sync_channel};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use reiny_launch::{DeploymentClient, DeploymentPhase, DeploymentStatus};

use crate::control::Control;

/// How often a wait for the owner looks whether to give up.
const POLL: Duration = Duration::from_millis(50);

/// `DeploymentClient::find`, which waits up to 30 s for an owner that does not answer,
/// given up as soon as `give_up` says so: there is no owner to use then.
pub(super) fn find_owner(
    root: &Path,
    give_up: impl Fn() -> bool,
) -> Result<Option<DeploymentClient>> {
    let (sender, receiver) = sync_channel(1);
    let root = root.to_owned();
    std::thread::Builder::new()
        .name("reiny-find".into())
        .spawn(move || {
            if sender.send(DeploymentClient::find(&root)).is_err() {
                tracing::debug!("nobody waited for the owner any longer");
            }
        })
        .context("looking for the owner")?;
    loop {
        match receiver.recv_timeout(POLL) {
            Ok(found) => return found,
            Err(RecvTimeoutError::Timeout) if !give_up() => {}
            Err(RecvTimeoutError::Timeout) => return Ok(None),
            Err(RecvTimeoutError::Disconnected) => bail!("looking for the owner panicked"),
        }
    }
}

/// The deployment that was running when this `apply` began.
pub(super) struct Running(Option<Began>);

struct Began {
    /// The `owner_generation` of its owner.
    owner: String,
    /// The revision it was seen at, if that owner can be told.
    revision: Option<u64>,
}

impl Running {
    /// What this `apply` finds at `root` as it begins.
    ///
    /// Fails if the owner is of an older reiny, which may not be given a plan.
    pub(super) fn at(root: Option<&Path>, control: &Control) -> Result<Self> {
        let cancelled = || control.check().is_err();
        let owner = root.and_then(|root| find_owner(root, cancelled).ok().flatten());
        // Told by the answer it has been found with, so this asks nothing.
        if let Some(owner) = &owner {
            owner.require_current()?;
        }
        let seen = owner.and_then(|owner| {
            match owner.begin_apply() {
                Ok(status) => Some((Some(status.revision), status)),
                // No answer to the question: an older owner closes the connection, but a
                // time limit, a refused connection or an owner that has just gone end
                // here too. Such an `apply` is judged by `check` alone.
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "the running owner did not answer the question this apply begins with \
                         (an owner of reiny 0.12.2 or before never does): if the deployment \
                         fails while this apply is under way, everything may be started again"
                    );
                    owner.status().ok().map(|status| (None, status))
                }
            }
        });
        Ok(Self(seen.and_then(|(revision, status)| {
            began(status).map(|owner| Began { owner, revision })
        })))
    }

    /// The revision to tell `owner` with the plan, so that it starts nothing if the
    /// deployment has been suspended or has failed by the time the plan arrives.
    pub(super) fn revision(&self, owner: &DeploymentClient) -> Option<u64> {
        let began = self.0.as_ref()?;
        began
            .revision
            .filter(|_| began.owner == owner.owner_generation())
    }

    /// Fail if that deployment has ended; asked before the plan is handed over to `owner`.
    pub(super) fn check(&self, root: &Path, owner: Option<&DeploymentClient>) -> Result<()> {
        let Some(Began {
            owner: generation, ..
        }) = &self.0
        else {
            return Ok(());
        };
        let status = match owner {
            Some(owner) => owner.status()?,
            None => reiny_launch::last_status(root)?.context("the deployment state is gone")?,
        };
        let Some(ended) = ended(generation, &status, owner.is_some()) else {
            return Ok(());
        };
        bail!(
            "the deployment {ended} while this apply was preparing; nothing was started, apply \
             again{}",
            causes(&status)
        )
    }
}

/// The owner of a deployment that counts as running.
fn began(status: DeploymentStatus) -> Option<String> {
    matches!(
        status.phase,
        DeploymentPhase::Starting
            | DeploymentPhase::Ready
            | DeploymentPhase::Degraded
            | DeploymentPhase::Stopping
    )
    .then_some(status.owner_generation)
}

/// How the deployment that the owner `generation` ran has ended, going by `status`.
/// `answered` says whether a live owner gave it.
fn ended(generation: &str, status: &DeploymentStatus, answered: bool) -> Option<&'static str> {
    // Also after its owner was ended, which leaves the tasks as they were.
    let done = status.phase == DeploymentPhase::Completed
        || !status.modules.is_empty()
            && status
                .modules
                .values()
                .all(|module| module.phase == DeploymentPhase::Completed);
    match status.phase {
        DeploymentPhase::Suspended => Some("was suspended"),
        DeploymentPhase::Failed => Some("failed"),
        _ if done => None,
        DeploymentPhase::Stopped => Some("was stopped"),
        _ if !answered => Some("lost its owner, or that owner does not answer,"),
        DeploymentPhase::Stopping => Some("is being stopped"),
        _ if status.owner_generation == generation => None,
        // Another owner: it was stopped and then started by someone else.
        _ => Some("was stopped"),
    }
}

/// What the status records as the reason, naming the modules and hosts that failed.
fn causes(status: &DeploymentStatus) -> String {
    let mut causes = status
        .error
        .as_ref()
        .map_or_else(String::new, |error| format!("\n  {error}"));
    let modules = status
        .modules
        .iter()
        .filter_map(|(name, module)| Some(("module", name, module.error.as_ref()?)));
    let hosts = status
        .component_hosts
        .iter()
        .filter_map(|(name, host)| Some(("host", name, host.error.as_ref()?)));
    for (kind, name, error) in modules.chain(hosts) {
        if let Err(error) = write!(causes, "\n  {kind} {name}: {error}") {
            tracing::debug!(%error, "formatting a failure");
        }
    }
    causes
}

/// `older`, with the `reiny check` of `path` that tells before the stop whether the files are
/// ready.
pub(super) fn name_check(older: &anyhow::Error, path: &Path) -> anyhow::Error {
    let check = if path == Path::new(".") {
        "reiny check".to_owned()
    } else {
        format!(
            "reiny check {}",
            reiny_launch::shell_word(&path.display().to_string())
        )
    };
    anyhow::anyhow!(
        "{older:#}. Before you stop it, `{check}` tells whether the files are ready for this \
         release"
    )
}

/// Whether `bytes`, a root manifest or a prepared file, say one of the versions `old`.
///
/// With an older owner running, the files are looked at only to choose what is said: nothing
/// but this number is read unless it is one that is refused.
pub(super) fn says_version(bytes: &[u8], old: [u64; 2]) -> bool {
    serde_yaml::from_slice::<serde_yaml::Value>(bytes).is_ok_and(|value| {
        value
            .get("version")
            .and_then(serde_yaml::Value::as_u64)
            .is_some_and(|version| old.contains(&version))
    })
}

/// Whether the root that `path` stands for is of version 3 or 4.
pub(super) fn old_root(path: &Path) -> bool {
    let file = if path.is_dir() {
        reiny_launch::root_manifest(path).ok().flatten()
    } else {
        Some(path.to_path_buf())
    };
    file.filter(|file| file.is_file())
        .and_then(|file| std::fs::read(file).ok())
        .is_some_and(|bytes| says_version(&bytes, [3, 4]))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A status of the owner `g` with one module in the phase `module`.
    fn status(phase: &str, module: &str) -> Result<DeploymentStatus> {
        Ok(serde_json::from_value(json!({
            "version": 2, "root": "/d", "deployment": "d", "domain": "d",
            "owner_generation": "g", "owner_pid": 1, "owner_alive": true, "revision": 1,
            "phase": phase, "error": null,
            "modules": { "d/m": {
                "namespace": "d/m", "desired_fingerprint": "f", "actual_fingerprint": null,
                "pid": null, "generation": 1, "phase": module, "error": null, "report": null,
            }},
        }))?)
    }

    #[test]
    fn one_finished_task_beside_another_module_is_not_the_end_of_them() -> Result<()> {
        let mut status = status("stopped", "completed")?;
        let other = serde_json::from_value(json!({
            "namespace": "d/n", "desired_fingerprint": "f", "actual_fingerprint": null,
            "pid": null, "generation": 1, "phase": "stopped", "error": null, "report": null,
        }))?;
        status.modules.insert("d/n".into(), other);

        assert_eq!(ended("g", &status, false), Some("was stopped"));
        Ok(())
    }

    /// A component deployment lists no modules. None of them left to complete says nothing.
    #[test]
    fn a_stopped_component_deployment_counts_as_stopped() -> Result<()> {
        let mut status = status("stopped", "completed")?;
        status.modules.clear();

        assert_eq!(ended("g", &status, false), Some("was stopped"));
        Ok(())
    }

    #[test]
    fn a_deployment_counts_as_running_until_it_has_ended() -> Result<()> {
        for phase in ["starting", "ready", "degraded", "stopping"] {
            assert_eq!(
                began(status(phase, "ready")?).as_deref(),
                Some("g"),
                "{phase}"
            );
        }
        for phase in ["stopped", "failed", "suspended", "completed"] {
            assert_eq!(began(status(phase, "failed")?), None, "{phase}");
        }
        Ok(())
    }

    #[test]
    fn a_running_deployment_that_has_ended_is_told_apart() -> Result<()> {
        const LOST: &str = "lost its owner, or that owner does not answer,";
        // The status, whether it is of the owner the apply began with, and whether a live
        // owner gave it.
        for (phase, module, same, answered, expected) in [
            ("starting", "starting", true, true, None),
            ("ready", "ready", true, true, None),
            ("degraded", "failed", true, true, None),
            ("completed", "completed", true, true, None),
            ("completed", "completed", false, false, None),
            ("stopped", "completed", true, false, None),
            ("stopping", "completed", true, true, None),
            ("stopped", "stopped", true, false, Some("was stopped")),
            ("stopped", "stopped", false, true, Some("was stopped")),
            ("suspended", "failed", true, true, Some("was suspended")),
            ("failed", "failed", true, false, Some("failed")),
            ("failed", "completed", true, true, Some("failed")),
            ("ready", "ready", true, false, Some(LOST)),
            ("degraded", "failed", true, false, Some(LOST)),
            ("stopping", "stopping", true, true, Some("is being stopped")),
            ("ready", "ready", false, true, Some("was stopped")),
        ] {
            let generation = if same { "g" } else { "other" };
            assert_eq!(
                ended(generation, &status(phase, module)?, answered),
                expected,
                "{phase} {module} same={same} answered={answered}"
            );
        }
        Ok(())
    }
}
