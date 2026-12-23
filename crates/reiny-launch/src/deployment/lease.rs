//! The pipe by which modules learn that their owner is gone. The owner never writes to it and
//! holds its only write end until the process ends, so that nothing but the end of that process
//! closes it. See `docs/design/owner-gone.md`.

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

        let (read, write) = std::io::pipe()?;
        let read = std::fs::File::from(above_stdio(&OwnedFd::from(read))?);
        let pipe = read.metadata()?;
        Ok(Self {
            device: pipe.dev(),
            inode: pipe.ino(),
            _write: above_stdio(&OwnedFd::from(write))?,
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

/// A copy of `descriptor` that a child's standard streams cannot overwrite.
#[cfg(unix)]
fn above_stdio(descriptor: &std::os::fd::OwnedFd) -> Result<std::os::fd::OwnedFd> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    // SAFETY: `descriptor` is open for the duration of the call.
    let copy = unsafe { libc::fcntl(descriptor.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 3) };
    if copy < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: `fcntl` has just created the descriptor, and nothing else owns it.
    Ok(unsafe { OwnedFd::from_raw_fd(copy) })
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
