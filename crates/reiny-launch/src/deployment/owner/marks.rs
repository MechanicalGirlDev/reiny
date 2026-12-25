//! What the marks beside the reports say, read off the loop: a disk that hangs keeps the one
//! thread that reads them, and neither the loop nor a stop.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender, channel};

use super::super::process::Sight;

/// For each report that was looked at, the length of the mark beside it.
type Found = BTreeMap<PathBuf, Option<u64>>;

pub(super) struct Marks {
    ask: Sender<Vec<PathBuf>>,
    answers: Receiver<Found>,
    /// A look is under way; there is never a second one.
    looking: bool,
    /// What the last finished look found.
    found: Found,
}

impl Marks {
    /// Look with `read`. Without a thread for it nothing is ever found, so no mark counts.
    pub(super) fn new(read: fn(&Path) -> Option<u64>) -> Self {
        let (ask, asked) = channel::<Vec<PathBuf>>();
        let (answer, answers) = channel();
        let looker = std::thread::Builder::new().name("reiny-marks".into());
        let spawned = looker.spawn(move || {
            for reports in asked {
                let found = reports.into_iter().map(|it| {
                    let length = read(&it);
                    (it, length)
                });
                if answer.send(found.collect()).is_err() {
                    break;
                }
            }
        });
        if let Err(error) = spawned {
            tracing::warn!(%error, "cannot look for marks while modules are being stopped");
        }
        Self {
            ask,
            answers,
            looking: false,
            found: Found::new(),
        }
    }

    /// Take over a look that has finished, and start one of `reports` if none is under way.
    pub(super) fn look(&mut self, reports: impl Iterator<Item = PathBuf>) {
        if let Ok(found) = self.answers.try_recv() {
            self.found = found;
            self.looking = false;
        }
        if !self.looking {
            self.looking = self.ask.send(reports.collect()).is_ok();
        }
    }

    /// What the last finished look found beside `report`.
    pub(super) fn found(&self, report: &Path) -> Sight {
        match self.found.get(report) {
            None => Sight::NotLooked,
            Some(None) => Sight::NoMark,
            Some(Some(length)) => Sight::Mark(*length),
        }
    }

    /// Wait for the look that is under way.
    #[cfg(test)]
    pub(super) fn settle(&mut self) {
        if self.looking
            && let Ok(found) = self
                .answers
                .recv_timeout(std::time::Duration::from_secs(10))
        {
            self.found = found;
            self.looking = false;
        }
    }
}
