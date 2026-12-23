//! A `reiny stop` that arrives while `apply` is still preparing cancels it, the same way
//! Ctrl+C does.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use reiny_launch::StopRequests;

use crate::control::Control;

const POLL: Duration = Duration::from_millis(50);

pub(super) struct StopWatch {
    control: Control,
    note: Arc<Note>,
}

struct Note {
    requests: Option<StopRequests>,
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
            && self.requests.as_ref().is_some_and(StopRequests::arrived)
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
    /// Watch the deployment of `root`, when the arguments name one.
    pub(super) fn start(root: Option<&Path>, control: &Control) -> Result<Self> {
        let note = Arc::new(Note {
            requests: root.map(StopRequests::watch),
            stopped: AtomicBool::new(false),
            watching: Mutex::new(true),
        });
        if note.requests.is_some() {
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
        if self.stopped() {
            // Kept as context so that the error still reads as a cancellation.
            error.context("the deployment was stopped while this apply was preparing it")
        } else {
            error
        }
    }
}

impl Drop for StopWatch {
    fn drop(&mut self) {
        self.hand_over();
    }
}

/// The root that `reiny stop` names, made ready for it to leave its note in.
pub(super) fn root(path: Option<&Path>, prepared: Option<&Path>) -> Option<PathBuf> {
    let root = if let Some(file) = prepared {
        // Read without verifying, which takes long and is when a stop may come. A pipe
        // can be read only once, so an apply of one is not watched.
        if !std::fs::metadata(file).ok()?.is_file() {
            return None;
        }
        let file: serde_json::Value = serde_json::from_slice(&std::fs::read(file).ok()?).ok()?;
        PathBuf::from(file["deployment"]["root"].as_str()?)
    } else {
        let path = path.unwrap_or_else(|| Path::new("."));
        let root = crate::modulecmd::root_dir(path).ok()?;
        if !path.is_file() && !root.join("main.yaml").is_file() {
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
        let file = directory.path().join("prepared.json");
        let contents = serde_json::json!({ "deployment": { "root": target } });
        std::fs::write(&file, serde_json::to_vec(&contents)?)?;

        assert_eq!(root(None, Some(&file)), Some(target.clone()));
        assert!(target.join(".reiny").is_dir());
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
