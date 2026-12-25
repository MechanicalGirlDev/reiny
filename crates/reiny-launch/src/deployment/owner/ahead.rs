//! What the new hosts of an `apply` need from the disk, done on the state writer's thread
//! before anything is stopped. The loop goes on meanwhile: a disk that fails or does not
//! answer there refuses the `apply`, and no more.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Receiver;

use super::{Context, Owner, PreparedDeployment, Result, ensure, hosted, replace_json};

pub(super) const UNSTAGEABLE: &str = "the new hosts cannot be made ready, so nothing was changed";

pub(super) struct Staging {
    pub(super) answer: Receiver<Result<Vec<hosted::Staged>>>,
    /// The `apply` has been refused: the plan is not to become the record.
    pub(super) given_up: Arc<AtomicBool>,
}

impl Owner<'_> {
    /// The hosts that `prepared` would start, if it starts any.
    pub(super) fn hosts_to_stage(&self, prepared: &PreparedDeployment) -> Result<Vec<String>> {
        if prepared.components.is_empty()
            || !self.remote.is_empty()
            || (self.hosted.is_some() && self.identical_hosted(prepared)?)
        {
            return Ok(Vec::new());
        }
        let keep = match &self.hosted {
            Some(hosted)
                if hosted::restarts_every_component_host(&self.status, prepared).is_none() =>
            {
                hosted.unaffected(prepared, &self.status)
            }
            _ => BTreeSet::new(),
        };
        Ok(prepared
            .component_hosts
            .keys()
            .filter(|name| !keep.contains(*name))
            .cloned()
            .collect())
    }

    /// Make the directories and logs of the hosts `names`, read what their starts read and
    /// record the plan.
    pub(super) fn stage_hosts(
        &mut self,
        prepared: &PreparedDeployment,
        names: Vec<String>,
    ) -> Result<Staging> {
        let mut starts = Vec::new();
        for name in names {
            let generation = self
                .launcher
                .next_generation()
                .context("host generation exhausted")?;
            starts.push((name, generation, self.launcher.directory(generation)));
        }
        let given_up = Arc::new(AtomicBool::new(false));
        let (plan, refused) = (prepared.clone(), Arc::clone(&given_up));
        let answer = self.writer.ask(
            self.cache.join("prepared.json"),
            move |record| -> Result<Vec<hosted::Staged>> {
                crate::deployment::remote::refuse_unresolved(&plan.root)?;
                let staged = starts
                    .into_iter()
                    .map(|(name, generation, directory)| {
                        hosted::stage(&plan, name, generation, &directory)
                    })
                    .collect::<Result<Vec<_>>>()?;
                ensure!(!refused.load(Ordering::Acquire), "given up");
                replace_json(record, &plan)?;
                Ok(staged)
            },
        );
        Ok(Staging { answer, given_up })
    }

    /// Put the record of the running plan back. Nothing waits for it.
    pub(super) fn restore_record(&self) {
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
}
