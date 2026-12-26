//! What an `apply` needs from the disk, done on the state writer's thread before anything is
//! stopped: the directories and logs of its new hosts, and its plan beside the record. The
//! loop goes on meanwhile: a disk that fails or does not answer there refuses the `apply`,
//! and no more.

use std::collections::BTreeSet;
use std::sync::mpsc::Receiver;

use super::plan_record::{STAGED, StagedPlan, UNRECORDABLE, write_staged};
use super::{Context, Owner, PreparedDeployment, Result, hosted};

pub(super) const UNSTAGEABLE: &str = "the new hosts cannot be made ready, so nothing was changed";

pub(super) struct Staging {
    pub(super) answer: Receiver<Result<(Vec<hosted::Staged>, StagedPlan)>>,
    /// Whether it starts hosts.
    pub(super) hosts: bool,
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
    /// write the plan beside the record.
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
        let hosts = !starts.is_empty();
        let plan = prepared.clone();
        let answer = self.writer.ask(self.cache.join(STAGED), move |path| {
            crate::deployment::remote::refuse_unresolved(&plan.root)?;
            let staged = starts
                .into_iter()
                .map(|(name, generation, directory)| {
                    hosted::stage(&plan, name, generation, &directory)
                })
                .collect::<Result<Vec<_>>>()?;
            write_staged(path, &plan).context(UNRECORDABLE)?;
            Ok((staged, StagedPlan(path.to_owned())))
        });
        Ok(Staging { answer, hosts })
    }
}
