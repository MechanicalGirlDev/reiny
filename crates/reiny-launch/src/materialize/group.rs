use crate::CancelToken;

use super::{
    BTreeMap, BTreeSet, Built, Completed, Context, Events, Group, GroupKind, GroupState, Member,
    Output, Path, PathBuf, PrepareEvent, Result, Work, artifacts, ensure,
};

impl Group {
    pub(super) fn new(id: String, kind: GroupKind, work: Work) -> Self {
        Self {
            id,
            kind,
            members: Vec::new(),
            nodes: Vec::new(),
            bins: BTreeSet::new(),
            work,
        }
    }

    pub(super) fn builds_executables(&self) -> bool {
        matches!(self.work, Work::Build(_) | Work::Prebuilt(_))
    }

    pub(super) fn add_member(&mut self, member: Member, node: &str) {
        self.members.push(member);
        self.nodes.push(node.to_owned());
    }

    pub(super) fn add_bins(&mut self, bins: impl IntoIterator<Item = String>) {
        self.bins.extend(bins);
    }

    /// The packages that hold further binaries of the same Cargo build.
    pub(super) fn add_packages(&mut self, packages: BTreeMap<String, String>) {
        if let Work::Build(build) = &mut self.work {
            build.packages.extend(packages);
        }
    }

    pub(super) fn event(&self, events: &Events<'_>, state: GroupState) {
        events.emit(PrepareEvent::Group {
            id: self.id.clone(),
            kind: self.kind,
            state,
            nodes: self.nodes.clone(),
            bins: self.bins.iter().cloned().collect(),
        });
    }

    pub(super) fn execute(
        &self,
        cache: &Path,
        cancel: &CancelToken,
        events: &Events<'_>,
    ) -> Result<Completed<'_>> {
        let output = self.execute_work(cache, cancel, events)?;
        self.event(
            events,
            if matches!(&output, Output::Build(built) if built.fresh) {
                GroupState::Cached
            } else {
                GroupState::Done
            },
        );
        Ok(Completed {
            members: &self.members,
            output,
        })
    }

    fn execute_work(
        &self,
        cache: &Path,
        cancel: &CancelToken,
        events: &Events<'_>,
    ) -> Result<Output> {
        cancel.check()?;
        match &self.work {
            Work::Build(build) => Ok(Output::Build(build.execute(
                &self.bins,
                &cache.join("build"),
                cancel,
                events,
                &self.id,
            )?)),
            Work::Prebuilt(directory) => {
                let executables: Vec<_> = self
                    .bins
                    .iter()
                    .map(|bin| directory.join(artifacts::executable_name(bin)))
                    .collect();
                let first = executables.first().context("empty prebuilt group")?;
                let staged = artifacts::stage_prebuilt_bundle(
                    first,
                    &executables[1..],
                    &cache.join("build"),
                    cancel,
                )?;
                cancel.check()?;
                let directory = staged.parent().context("prebuilt snapshot directory")?;
                Ok(Output::Build(Built {
                    executables: self
                        .bins
                        .iter()
                        .map(|bin| (bin.clone(), directory.join(artifacts::executable_name(bin))))
                        .collect(),
                    fresh: true,
                }))
            }
            Work::Config { files, entry, slot } => {
                let (path, bundle) =
                    super::config::freeze_config(files, entry, &cache.join("config"), cancel)?;
                Ok(Output::Config {
                    path,
                    bundle,
                    slot: *slot,
                })
            }
            Work::Resource(resource) => {
                let name = PathBuf::from(resource.source.file_name().context("resource filename")?);
                let files = BTreeMap::from([(name.clone(), resource.source.clone())]);
                let path =
                    artifacts::stage_files_with(&files, &cache.join("artifacts"), &name, cancel)?;
                if let Some(expected) = &resource.sha256 {
                    let found = artifacts::integrity::digest_file(&path)?;
                    ensure!(
                        &found == expected,
                        "artifact {} SHA-256 mismatch: expected {expected}, found {found}",
                        resource.address,
                    );
                }
                Ok(Output::Resource {
                    address: resource.address.clone(),
                    path,
                })
            }
        }
    }
}
