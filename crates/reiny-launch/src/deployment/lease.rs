//! The pipe by which modules learn that their owner is gone. The owner never writes to it and
//! holds its only write end until the process ends, so that nothing but the end of that process
//! closes it. See `docs/design/owner-gone.md`.

#[cfg(unix)]
use super::Context as _;
use super::{Command, Result};

/// Read by the SDK, as `<descriptor>:<device>:<inode>` of the pipe's read end.
const OWNER_LEASE_ENV: &str = "REINY_OWNER_LEASE";

#[cfg(unix)]
pub(super) struct OwnerLease {
    read: std::fs::File,
    /// Close-on-exec, so that no child of the owner holds it.
    _write: std::os::fd::OwnedFd,
    device: u64,
    inode: u64,
}

#[cfg(unix)]
impl OwnerLease {
    pub(super) fn new() -> Result<Self> {
        use std::os::fd::OwnedFd;
        use std::os::unix::fs::MetadataExt;

        let (read, write) = std::io::pipe().context("creating the pipe that modules watch")?;
        // `try_clone` never gives a standard stream's number, which a child's would overwrite.
        let read = std::fs::File::from(OwnedFd::from(read).try_clone()?);
        let pipe = read.metadata()?;
        Ok(Self {
            device: pipe.dev(),
            inode: pipe.ino(),
            _write: OwnedFd::from(write).try_clone()?,
            read,
        })
    }

    /// Let the module that `command` starts inherit the read end, and tell it which it is.
    pub(super) fn hand_to(&self, command: &mut Command) {
        use std::os::fd::AsRawFd;
        use std::os::unix::process::CommandExt;

        let descriptor = self.read.as_raw_fd();
        command.env(
            OWNER_LEASE_ENV,
            format!("{descriptor}:{}:{}", self.device, self.inode),
        );
        // SAFETY: `fcntl` is async-signal-safe, and `self` holds the descriptor open beyond
        // every spawn, which the owner makes on its own thread.
        unsafe {
            command.pre_exec(move || {
                if libc::fcntl(descriptor, libc::F_SETFD, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
}

/// Elsewhere the job object ends modules together with their owner.
#[cfg(not(unix))]
pub(super) struct OwnerLease;

#[cfg(not(unix))]
impl OwnerLease {
    pub(super) fn new() -> Result<Self> {
        Ok(Self)
    }

    pub(super) fn hand_to(&self, command: &mut Command) {
        withhold(command);
    }
}

/// Keep a lease that the owner itself inherited from reaching a process that has none.
pub(super) fn withhold(command: &mut Command) {
    command.env_remove(OWNER_LEASE_ENV);
}
