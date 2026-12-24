//! Records of the processes of a deployment owner, and what is done about those of an owner
//! that died. Records and signals are Linux only; see `docs/design/owner-gone.md`.

use std::path::{Path, PathBuf};
use std::process::Command;

#[cfg(target_os = "linux")]
use anyhow::Context as _;
use anyhow::Result;

use crate::prepared::PreparedDeployment;

#[cfg(target_os = "linux")]
mod linux;

/// How long one look may take. The waits of a sweep add up to 11 s: what takes longer is a
/// disk or a process that does not answer.
#[cfg(target_os = "linux")]
const LIMIT: std::time::Duration = std::time::Duration::from_secs(20);

/// Run `look` on a thread of its own and give up on it after `LIMIT`, so that nothing holds a
/// command or an owner for good. The thread keeps what it holds, locks included, until it
/// returns or the process ends.
#[cfg(target_os = "linux")]
fn bounded<T: Send + 'static>(look: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("reiny-leftovers".into())
        .spawn(move || {
            if sender.send(look()).is_err() {
                tracing::debug!("nobody waited for the look for left processes");
            }
        })
        .context("starting to look for left processes")?;
    receiver.recv_timeout(LIMIT).map_err(|_| {
        anyhow::anyhow!(
            "the look for processes left by an earlier owner did not finish within {} s: a disk \
             or a process does not answer. Some may still be running: check with `ps` and run \
             the command again.",
            LIMIT.as_secs()
        )
    })
}

/// `bounded` where what went wrong is part of the answer.
#[cfg(target_os = "linux")]
fn bounded_look(look: impl FnOnce() -> Leftovers + Send + 'static) -> Leftovers {
    bounded(look).unwrap_or_else(|error| Leftovers {
        undecided: vec![format!("{error:#}")],
        ..Leftovers::default()
    })
}

/// What a look for processes left by an earlier owner did, and what it could not decide.
#[derive(Debug, Default)]
pub struct Leftovers {
    /// One line per process that was stopped, with how it was told to be ours.
    pub stopped: Vec<String>,
    /// One line per process that was found running and ended by itself during the look.
    pub ended: Vec<String>,
    /// One line per process or record that was not touched, with what to do about it.
    pub undecided: Vec<String>,
}

impl Leftovers {
    /// What could not be decided, as one message; `None` when all is settled.
    #[must_use]
    pub fn failure(&self) -> Option<String> {
        (!self.undecided.is_empty()).then(|| {
            format!(
                "processes left by an earlier owner could not be decided:\n{}",
                self.undecided.join("\n")
            )
        })
    }
}

/// The name under which one deployment locks and records, whatever its root.
pub(super) fn identity(prepared: &PreparedDeployment) -> Result<String> {
    Ok(super::digest(&serde_json::to_vec(&(
        &prepared.domain,
        &prepared.deployment,
    ))?))
}

/// The directory that all owners of this user share, whatever their root.
pub(super) fn shared_directory() -> PathBuf {
    std::env::temp_dir().join("reiny-deployment-owners-v1")
}

/// Stop what owners that died left of this deployment, before a new owner is started. Does
/// nothing while an owner holds the deployment: starting another one fails then anyway.
///
/// # Errors
/// The root or the lock directory cannot be prepared. What could not be decided is not an
/// error here but in [`Leftovers::undecided`].
pub fn clear_leftovers(prepared: &PreparedDeployment) -> Result<Leftovers> {
    #[cfg(target_os = "linux")]
    {
        let (root, identity) = (prepared.root.clone(), identity(prepared)?);
        bounded(move || clear(&root, &identity))?
    }
    #[cfg(not(target_os = "linux"))]
    {
        cannot_look(&prepared.root);
        Ok(Leftovers::default())
    }
}

/// Stop what the dead owners of this root left behind, when there is no owner to ask.
/// `None` when nothing of them was found running, and while an owner holds the root.
///
/// # Errors
/// The records cannot be opened, or the look did not finish in time.
pub fn stop_leftovers(root: &Path) -> Result<Option<Leftovers>> {
    #[cfg(target_os = "linux")]
    {
        let root = root.to_owned();
        bounded(move || linux::stop_root(&root))?
    }
    #[cfg(not(target_os = "linux"))]
    {
        // While an owner holds the root, or may, nothing of it is left behind.
        if !matches!(super::root_is_owned(root), Ok(false)) {
            return Ok(None);
        }
        Ok(cannot_look(root).then(|| Leftovers {
            undecided: vec![
                "reiny cannot look for processes left by an owner on this platform; check for \
                 them by hand"
                    .into(),
            ],
            ..Leftovers::default()
        }))
    }
}

#[cfg(target_os = "linux")]
fn clear(root: &Path, identity: &str) -> Result<Leftovers> {
    let cache = std::fs::canonicalize(root)?.join(".reiny");
    super::private_directory(&cache)?;
    let shared = shared_directory();
    super::private_directory(&shared)?;
    let Ok(_root) = super::lock_file(&cache.join("owner.lock")) else {
        return Ok(Leftovers::default());
    };
    let Ok(_shared) = super::lock_file(&shared.join(format!("{identity}.lock"))) else {
        return Ok(Leftovers::default());
    };
    Ok(sweep_dead_owners(&cache, &shared, identity))
}

/// Say that nobody can look, if the last owner of `root` did not end cleanly. On Windows the
/// job object ends the modules with their owner.
#[cfg(not(target_os = "linux"))]
fn cannot_look(root: &Path) -> bool {
    let unclean = cfg!(unix)
        && super::last_status(root)
            .ok()
            .flatten()
            .is_some_and(|status| status.phase != super::DeploymentPhase::Stopped);
    if unclean {
        tracing::warn!(
            "the last owner of this deployment did not end cleanly; on this platform reiny cannot \
             look for processes it left"
        );
    }
    unclean
}

/// Stop what earlier owners of the deployment left. The caller holds both owner locks.
#[cfg(target_os = "linux")]
pub(super) fn take_over(cache: &Path, shared: &Path, identity: &str) -> Leftovers {
    let (cache, shared, identity) = (cache.to_owned(), shared.to_owned(), identity.to_owned());
    bounded_look(move || sweep_dead_owners(&cache, &shared, &identity))
}

#[cfg(target_os = "linux")]
fn sweep_dead_owners(cache: &Path, shared: &Path, identity: &str) -> Leftovers {
    let mut leftovers = Leftovers::default();
    let mut owners = linux::owners_below(&cache.join("records").join(identity), &mut leftovers);
    owners.extend(linux::owners_below(
        &shared.join(format!("{identity}.records")),
        &mut leftovers,
    ));
    linux::sweep(&owners, true, &mut leftovers);
    linux::log(cache, &leftovers);
    leftovers
}

/// Where one owner and its processes record themselves.
pub(super) struct OwnerRecords {
    #[cfg(target_os = "linux")]
    cache: PathBuf,
    #[cfg(target_os = "linux")]
    token: String,
    #[cfg(target_os = "linux")]
    directories: Vec<PathBuf>,
}

#[cfg(target_os = "linux")]
impl OwnerRecords {
    /// Made before the first process is started, so that even one without a record can be
    /// found by the token. `None` if it cannot be made: that must not stop a start.
    pub(super) fn create(cache: &Path, shared: &Path, identity: &str) -> Option<Self> {
        let token = super::nonce()
            .inspect_err(|error| tracing::warn!(%error, "no records of this owner"))
            .ok()?;
        let directories: Vec<_> = [
            cache.join("records").join(identity),
            shared.join(format!("{identity}.records")),
        ]
        .into_iter()
        .map(|directory| directory.join(&token))
        .filter(|directory| {
            reiny_core::owner_record::create_private_directory(directory)
                .inspect_err(|error| {
                    tracing::warn!(path = %directory.display(), %error, "no records there");
                })
                .is_ok()
        })
        .collect();
        (!directories.is_empty()).then_some(Self {
            cache: cache.to_owned(),
            token,
            directories,
        })
    }

    /// Tell a process of this owner where to record itself.
    pub(super) fn hand_to(records: Option<&Self>, command: &mut Command) {
        use reiny_core::owner_record::{RECORDS_ENV, TOKEN_ENV};

        let Some(records) = records else {
            command.env_remove(TOKEN_ENV).env_remove(RECORDS_ENV);
            return;
        };
        let mut directories = std::ffi::OsString::new();
        for (index, directory) in records.directories.iter().enumerate() {
            if index > 0 {
                directories.push("\n");
            }
            directories.push(directory);
        }
        command
            .env(TOKEN_ENV, &records.token)
            .env(RECORDS_ENV, directories);
    }

    /// Record a process this owner has started and not yet reaped. Returns the files to
    /// remove once it has been.
    pub(super) fn record(&self, pid: u32, module: &str) -> Vec<PathBuf> {
        let record = match reiny_core::owner_record::OwnerRecord::of(pid, module, &self.token) {
            Ok(record) => record,
            Err(error) => {
                tracing::warn!(module, %error, "process is not recorded");
                return Vec::new();
            }
        };
        self.directories
            .iter()
            .map(|directory| {
                if let Err(error) = record.write(directory) {
                    tracing::warn!(module, %error, "process is not recorded");
                }
                directory.join(format!("{}-{}.json", record.pid, record.start_time))
            })
            .collect()
    }

    /// At the end of a live owner: stop the processes that recorded themselves and are still
    /// there, such as a daemon that left the module's process group.
    pub(super) fn finish(&self) -> Leftovers {
        let (cache, directories) = (self.cache.clone(), self.directories.clone());
        bounded_look(move || {
            let mut leftovers = Leftovers::default();
            linux::sweep(&directories, false, &mut leftovers);
            linux::log(&cache, &leftovers);
            leftovers
        })
    }
}

#[cfg(not(target_os = "linux"))]
impl OwnerRecords {
    pub(super) fn create(_: &Path, _: &Path, _: &str) -> Option<Self> {
        None
    }

    pub(super) fn hand_to(_: Option<&Self>, _: &mut Command) {}

    #[allow(clippy::unused_self)]
    pub(super) fn record(&self, _: u32, _: &str) -> Vec<PathBuf> {
        Vec::new()
    }

    #[allow(clippy::unused_self)]
    pub(super) fn finish(&self) -> Leftovers {
        Leftovers::default()
    }
}
