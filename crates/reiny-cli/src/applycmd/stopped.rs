//! A `reiny stop` that arrives while `apply` is still preparing cancels it, the same way
//! Ctrl+C does.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use reiny_launch::{DeploymentPhase, StopNotice};

use crate::control::Control;

const POLL: Duration = Duration::from_millis(50);
/// How long a cancelled `apply` waits to see the stop take effect before it says that the
/// deployment may still be running.
const STOP_SEEN: Duration = Duration::from_secs(5);

pub(super) struct StopWatch {
    root: Option<PathBuf>,
    control: Control,
    note: Arc<Note>,
}

struct Note {
    notice: Option<StopNotice>,
    stopped: AtomicBool,
    /// Held while looking, so that nothing is looked at after `hand_over` returns.
    watching: Mutex<bool>,
}

impl Note {
    /// Cancel the apply if a stop has arrived. One that is cancelled already stops the
    /// deployment itself, and its own stop must not read as another's.
    fn look(&self, control: &Control) {
        let watching = self
            .watching
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *watching
            && control.check().is_ok()
            && self.notice.as_ref().is_some_and(StopNotice::arrived)
        {
            self.stopped.store(true, Ordering::Release);
            control.request(None);
        }
    }

    fn watching(&self) -> bool {
        *self
            .watching
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl StopWatch {
    /// Watch the deployment of `root`, when the arguments name one; with `since`, a stop
    /// asked for after that time counts too.
    pub(super) fn start(
        root: Option<&Path>,
        control: &Control,
        since: Option<SystemTime>,
    ) -> Result<Self> {
        let note = Arc::new(Note {
            notice: root.map(|root| match since {
                Some(since) => StopNotice::watch_since(root, since),
                None => StopNotice::watch(root),
            }),
            stopped: AtomicBool::new(false),
            watching: Mutex::new(true),
        });
        if note.notice.is_some() {
            let note = Arc::clone(&note);
            let control = control.clone();
            std::thread::Builder::new()
                .name("reiny-stop-watch".into())
                .spawn(move || {
                    while note.watching() {
                        note.look(&control);
                        std::thread::sleep(POLL);
                    }
                })
                .context("watching for a stop")?;
        }
        Ok(Self {
            root: root.map(Path::to_owned),
            control: control.clone(),
            note,
        })
    }

    pub(super) fn control(&self) -> &Control {
        &self.control
    }

    /// Look for a stop now: the owner may answer before the watcher has seen it.
    pub(super) fn settle(&self) {
        self.note.look(&self.control);
    }

    /// Fail if a stop has arrived; asked right before the plan is handed to an owner.
    pub(super) fn check(&self) -> Result<()> {
        self.settle();
        self.control.check()
    }

    /// Stops are no longer this apply's business: the deployment is ready, or the apply
    /// is over and cleans up.
    pub(super) fn hand_over(&self) {
        *self
            .note
            .watching
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = false;
    }

    pub(super) fn stopped(&self) -> bool {
        self.note.stopped.load(Ordering::Acquire)
    }

    /// Say why the apply was cancelled, if a stop did it.
    pub(super) fn annotate(&self, error: anyhow::Error) -> anyhow::Error {
        if !self.stopped() {
            return error;
        }
        let dated_ahead = self
            .note
            .notice
            .as_ref()
            .is_some_and(StopNotice::dated_ahead);
        let error = match self.root.as_deref().filter(|_| dated_ahead) {
            Some(root) => error.context(format!(
                "the stop request {} is dated later than now (was the clock set back?), so it \
                 counts as a stop asked for just now: running `reiny stop` once more renews it \
                 (also if it then finds nothing to stop)",
                root.join(".reiny/stop-request").display()
            )),
            None => error,
        };
        // Kept as context so that the error still reads as a cancellation.
        match self.root.as_deref().filter(|root| may_run(root)) {
            Some(root) => error.context(format!(
                "the deployment may still be running, see `reiny status {}`: a stop was asked \
                 for while this apply was preparing it",
                root.display()
            )),
            None => error.context("the deployment was stopped while this apply was preparing it"),
        }
    }
}

/// Whether the stop that cancelled this apply has yet to show, after a moment for it.
fn may_run(root: &Path) -> bool {
    let deadline = Instant::now() + STOP_SEEN;
    loop {
        match reiny_launch::last_status(root) {
            Ok(None) => return false,
            Ok(Some(status))
                if matches!(
                    status.phase,
                    DeploymentPhase::Stopped | DeploymentPhase::Completed
                ) =>
            {
                return false;
            }
            _ if Instant::now() >= deadline => return true,
            _ => std::thread::sleep(POLL),
        }
    }
}

impl Drop for StopWatch {
    fn drop(&mut self) {
        self.hand_over();
    }
}

/// The root that `reiny stop` names, made ready for it to leave its note in. `plan` is
/// the content of a prepared file, `path` what `apply` was given otherwise.
pub(super) fn root(path: Option<&Path>, plan: Option<&[u8]>) -> Option<PathBuf> {
    let root = if let Some(plan) = plan {
        // Without verifying, which takes long and is when a stop may come.
        let plan: serde_json::Value = serde_json::from_slice(plan).ok()?;
        PathBuf::from(plan["deployment"]["root"].as_str()?)
    } else {
        let path = path.unwrap_or_else(|| Path::new("."));
        let root = crate::modulecmd::root_dir(path).ok()?;
        let has_root = || {
            reiny_launch::ROOT_MANIFESTS
                .iter()
                .any(|name| root.join(name).is_file())
        };
        if !path.is_file() && !has_root() {
            return None;
        }
        root
    };
    if root.is_dir() {
        // Without it `reiny stop` has nowhere to leave its note.
        if let Err(error) = std::fs::create_dir_all(root.join(".reiny")) {
            tracing::warn!(%error, "`reiny stop` cannot cancel this apply");
        }
    }
    Some(root)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_root_of_a_prepared_file_is_the_one_it_names() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let target = directory.path().join("target");
        std::fs::create_dir(&target)?;
        let contents = serde_json::json!({ "deployment": { "root": target } });
        let plan = serde_json::to_vec(&contents)?;

        assert_eq!(root(None, Some(&plan)), Some(target.clone()));
        assert!(target.join(".reiny").is_dir());
        Ok(())
    }

    /// An owner may answer before the watcher has looked again.
    #[test]
    fn settle_looks_at_once() -> Result<()> {
        let directory = tempfile::tempdir()?;
        std::fs::create_dir(directory.path().join(".reiny"))?;
        let watch = StopWatch::start(Some(directory.path()), &Control::default(), None)?;
        // Past the watcher's first look, well before its next one.
        std::thread::sleep(POLL / 5);
        std::fs::write(directory.path().join(".reiny/stop-request"), "stop")?;

        watch.settle();

        assert!(watch.stopped());
        Ok(())
    }

    #[test]
    fn either_root_manifest_makes_a_root_to_stop_in() -> Result<()> {
        for name in ["main.yaml", "deployment.yaml"] {
            let directory = tempfile::tempdir()?;
            std::fs::write(directory.path().join(name), "[")?;

            assert!(root(Some(directory.path()), None).is_some(), "{name}");
        }
        Ok(())
    }

    #[test]
    fn a_directory_without_a_manifest_is_left_as_it_was() -> Result<()> {
        let directory = tempfile::tempdir()?;

        assert_eq!(root(Some(directory.path()), None), None);
        assert!(!directory.path().join(".reiny").exists());
        Ok(())
    }
}
