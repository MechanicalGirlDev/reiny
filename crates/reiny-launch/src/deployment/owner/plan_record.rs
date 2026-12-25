//! The record of the plan that runs, `.reiny/prepared.json`, across a replacement.
//!
//! The new plan is complete beside the record before anything is stopped for it, so that all a
//! disk can refuse afterwards is a rename.

use std::io::Write;
use std::path::Path;
use std::sync::mpsc::{RecvTimeoutError, sync_channel};
use std::time::Instant;

use super::super::replace_json;
use super::super::state_writer::SAVE_LIMIT;
use super::{Context, Owner, PathBuf, PreparedDeployment, Result, TICK, ensure};

pub(super) const STAGED: &str = "prepared.json.next";
pub(super) const UNRECORDABLE: &str = "the new plan cannot be recorded";

/// A plan that is complete on the disk and not yet the record.
pub(super) struct StagedPlan(pub(super) PathBuf);

impl Owner<'_> {
    /// Staging without the rest that `stage_hosts` does.
    ///
    /// Write `plan` beside the record. Whatever an earlier `apply` or owner left there is
    /// written over; nothing reads it.
    #[cfg(test)]
    pub(super) fn stage_plan(
        &self,
        plan: &PreparedDeployment,
    ) -> std::sync::mpsc::Receiver<Result<StagedPlan>> {
        let (sender, answer) = sync_channel(1);
        let plan = plan.clone();
        self.writer.write(self.cache.join(STAGED), move |staged| {
            let written = write_staged(staged, &plan)
                .map(|()| StagedPlan(staged.to_owned()))
                .context(UNRECORDABLE);
            // Nobody listens when the apply was refused meanwhile.
            drop(sender.send(written));
            Ok(())
        });
        answer
    }

    /// Make the staged plan the record, once everything it replaces has stopped. The writer
    /// renames it, so that a disk which hangs holds no `stop` back; one that does not answer
    /// within [`SAVE_LIMIT`] has failed. `Ok` without an answer when `interrupted`, as the
    /// stop then ends everything.
    ///
    /// Besides this only [`Self::write_running_plan`] writes the record of an owner that
    /// runs, after an `apply` that failed.
    pub(super) fn commit_plan(
        &self,
        staged: &StagedPlan,
        interrupted: &dyn Fn() -> bool,
    ) -> Result<()> {
        let (sender, answer) = sync_channel(1);
        let staged = staged.0.clone();
        self.writer
            .write(self.cache.join("prepared.json"), move |record| {
                drop(sender.send(rename(&staged, record)));
                Ok(())
            });
        let deadline = Instant::now() + SAVE_LIMIT;
        loop {
            // The wait is bounded here: it is no hang of the loop.
            self.lifelines.progress();
            match answer.recv_timeout(TICK) {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(error)) => return Err(error.context(UNRECORDABLE)),
                Err(RecvTimeoutError::Timeout) if interrupted() => return Ok(()),
                Err(RecvTimeoutError::Timeout) => ensure!(
                    Instant::now() < deadline,
                    "{UNRECORDABLE}: the disk does not answer"
                ),
                Err(RecvTimeoutError::Disconnected) => anyhow::bail!(UNRECORDABLE),
            }
        }
    }

    /// The same where component hosts are replaced, without waiting: nothing reads the
    /// record, so it is no reason to stop a host or to keep one down. A rename that fails is
    /// logged. One that hangs holds the writer, and with it the state and the next `apply`.
    pub(super) fn record_later(&self, staged: &StagedPlan) {
        let staged = staged.0.clone();
        self.writer
            .write(self.cache.join("prepared.json"), move |record| {
                if let Err(error) = rename(&staged, record) {
                    let error = format!("{error:#}");
                    tracing::warn!(%error, "the plan on record is not the one that runs");
                }
                Ok(())
            });
    }

    /// In place of a rename that still waits, or after one that hangs. Nothing waits for it.
    pub(super) fn write_running_plan(&self) {
        let running = self.desired.clone();
        self.writer
            .write(self.cache.join("prepared.json"), move |record| {
                if let Err(error) = replace_json(record, &running) {
                    let error = format!("{error:#}");
                    tracing::warn!(%error, "the plan on record is not the one that runs");
                }
                Ok(())
            });
    }

    /// Remove what was staged, if it was not committed.
    pub(super) fn discard_plan(&self) {
        self.writer.write(self.cache.join(STAGED), |staged| {
            drop(std::fs::remove_file(staged));
            Ok(())
        });
    }
}

pub(super) fn write_staged(staged: &Path, plan: &PreparedDeployment) -> Result<()> {
    // Tests choose what the disk answers.
    #[cfg(test)]
    super::super::io::held::wait(staged)?;
    let bytes = serde_json::to_vec(plan)?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options
        .open(staged)
        .with_context(|| format!("creating {}", staged.display()))?;
    file.write_all(&bytes)?;
    // A full disk may say so only here.
    file.sync_all()?;
    ensure!(
        std::fs::read(staged)? == bytes,
        "{} does not read back as written",
        staged.display()
    );
    Ok(())
}

fn rename(staged: &Path, record: &Path) -> Result<()> {
    #[cfg(test)]
    super::super::io::held::wait(&record.with_extension("rename"))?;
    std::fs::rename(staged, record).with_context(|| format!("persisting {}", record.display()))
}
