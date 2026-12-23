//! The record a process of a deployment leaves about itself, so that a later owner can tell
//! which processes an owner that died left behind. The launcher and the SDK write it; only the
//! launcher reads it. Linux only. See `docs/design/owner-gone.md`.

use std::format;
use std::fs::{DirBuilder, Metadata, OpenOptions};
use std::io::{Error, ErrorKind, Result, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::string::{String, ToString};

use serde::{Deserialize, Serialize};

/// The unguessable token of one owner, in the environment of the processes it starts.
pub const TOKEN_ENV: &str = "REINY_OWNER_TOKEN";
/// The directories, one per line, in which those processes record themselves.
pub const RECORDS_ENV: &str = "REINY_OWNER_RECORDS";
/// The version of [`OwnerRecord`].
pub const RECORD_VERSION: u32 = 1;

/// Who a process of a deployment is. Boot, pid and start time name exactly one process.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerRecord {
    pub version: u32,
    pub module: String,
    pub token: String,
    pub boot_id: String,
    pub pid: u32,
    pub start_time: u64,
    pub process_group: u32,
}

/// What `/proc/<pid>/stat` says, which every user may read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessStat {
    pub state: u8,
    pub process_group: u32,
    pub start_time: u64,
}

impl ProcessStat {
    /// Parse the text of a `stat` file. The program name may hold spaces and parentheses.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let mut fields = text.rsplit_once(')')?.1.split_ascii_whitespace();
        let state = *fields.next()?.as_bytes().first()?;
        let process_group = fields.nth(1)?.parse().ok()?;
        let start_time = fields.nth(16)?.parse().ok()?;
        Some(Self {
            state,
            process_group,
            start_time,
        })
    }

    /// Read the `stat` of a process; an error when there is no such process.
    pub fn read(pid: u32) -> Result<Self> {
        let text = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
        Self::parse(&text).ok_or_else(|| Error::new(ErrorKind::InvalidData, "unreadable stat"))
    }
}

/// The identifier of the running boot.
pub fn boot_id() -> Result<String> {
    Ok(std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?
        .trim()
        .to_string())
}

/// The user this process acts as, which owns what it creates.
pub fn own_uid() -> Result<u32> {
    Ok(std::fs::metadata("/proc/self")?.uid())
}

fn untrusted(what: &str) -> Error {
    Error::new(ErrorKind::PermissionDenied, what)
}

/// Check that `path` is a directory, not a link to one, of this user and closed to all others.
pub fn check_private_directory(path: &Path) -> Result<()> {
    let found: Metadata = std::fs::symlink_metadata(path)?;
    if !found.is_dir() {
        return Err(untrusted("not a directory"));
    }
    if found.uid() != own_uid()? {
        return Err(untrusted("owned by another user"));
    }
    if found.mode() & 0o077 != 0 {
        return Err(untrusted("open to other users"));
    }
    Ok(())
}

/// Create `path` and what is missing above it for this user alone, then check it.
pub fn create_private_directory(path: &Path) -> Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(path)?;
    check_private_directory(path)
}

impl OwnerRecord {
    /// The record of the running process `pid`.
    pub fn of(pid: u32, module: &str, token: &str) -> Result<Self> {
        let stat = ProcessStat::read(pid)?;
        Ok(Self {
            version: RECORD_VERSION,
            module: module.to_string(),
            token: token.to_string(),
            boot_id: boot_id()?,
            pid,
            start_time: stat.start_time,
            process_group: stat.process_group,
        })
    }

    /// Put the record into `directory` as a whole or not at all. `Some` is the file this call
    /// created; `None` when the process was recorded there already. No `fsync`: a record only
    /// matters during the boot that made it.
    pub fn write(&self, directory: &Path) -> Result<Option<PathBuf>> {
        check_private_directory(directory)?;
        let name = format!("{}-{}", self.pid, self.start_time);
        let partial = directory.join(format!("{name}.{}.tmp", std::process::id()));
        let path = directory.join(format!("{name}.json"));
        let bytes = serde_json::to_vec(self).map_err(Error::other)?;
        let written = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&partial)
            .and_then(|mut file| file.write_all(&bytes))
            // A link, unlike a rename, never replaces a record that is there.
            .and_then(|()| match std::fs::hard_link(&partial, &path) {
                Ok(()) => Ok(Some(path)),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => Ok(None),
                Err(error) => Err(error),
            });
        let removed = std::fs::remove_file(&partial);
        let written = written?;
        removed?;
        Ok(written)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn stat_is_read_past_a_program_name_with_spaces_and_parentheses() {
        let text = "7 (a ) b) S 1 5 5 0 -1 4194560 1 0 0 0 0 0 0 0 20 0 1 0 8812 1 1 1";
        assert_eq!(
            ProcessStat::parse(text),
            Some(ProcessStat {
                state: b'S',
                process_group: 5,
                start_time: 8812,
            })
        );
    }

    #[test]
    fn a_record_is_written_once_and_only_into_a_private_directory() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("records");
        create_private_directory(&directory).unwrap();
        let record = OwnerRecord::of(std::process::id(), "m", "t").unwrap();
        let path = record.write(&directory).unwrap().unwrap();
        assert_eq!(record.write(&directory).unwrap(), None);
        let found: OwnerRecord = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(found, record);
        assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 1);

        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o750)).unwrap();
        assert!(record.write(&directory).is_err());
        let link = root.path().join("link");
        std::os::unix::fs::symlink(&directory, &link).unwrap();
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(check_private_directory(&link).is_err());
    }
}
