//! The pipe by which a module learns that its owner is gone, one for each module. The owner
//! never writes to it and holds its only write end until the process ends, so that the end of
//! that process closes it. It closes one before that only to ask a module to stop whose stop
//! request got no answer, or is made after another one got none in the same stop, from the
//! thread that makes the request. See `docs/design/owner-gone.md`.

#[cfg(unix)]
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(unix)]
use super::Context as _;
use super::{Command, Result};

/// Read by the SDK, as `<descriptor>:<device>:<inode>` of the pipe's read end.
const OWNER_LEASE_ENV: &str = "REINY_OWNER_LEASE";

/// The write end of one module's pipe. Close-on-exec, so that no child of the owner holds it.
/// Clones are the same end, which any of them can close; `None` once it is closed.
#[cfg(unix)]
#[derive(Clone)]
pub(super) struct OwnerLease(Arc<Mutex<Option<std::os::fd::OwnedFd>>>);

#[cfg(unix)]
impl OwnerLease {
    /// A new pipe for the module that `command` starts: it inherits the read end and is told
    /// which it is. The file returned with the lease is that end, to be held until the spawn.
    pub(super) fn hand_to(command: &mut Command) -> Result<(Self, std::fs::File)> {
        use std::os::fd::{AsRawFd, OwnedFd};
        use std::os::unix::fs::MetadataExt;
        use std::os::unix::process::CommandExt;

        let (read, write) = std::io::pipe().context("creating the pipe that a module watches")?;
        // `try_clone` never gives a standard stream's number, which a child's would overwrite.
        let read = std::fs::File::from(OwnedFd::from(read).try_clone()?);
        let pipe = read.metadata()?;
        let descriptor = read.as_raw_fd();
        command.env(
            OWNER_LEASE_ENV,
            format!("{descriptor}:{}:{}", pipe.dev(), pipe.ino()),
        );
        // SAFETY: `fcntl` is async-signal-safe, and the caller holds the descriptor open until
        // the spawn is done, which the owner makes on its own thread.
        unsafe {
            command.pre_exec(move || {
                if libc::fcntl(descriptor, libc::F_SETFD, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let write = OwnedFd::from(write).try_clone()?;
        Ok((Self(Arc::new(Mutex::new(Some(write)))), read))
    }

    /// Close the write end, which the module learns as the end of its lease.
    pub(super) fn end(&self) {
        drop(self.0.lock().unwrap_or_else(PoisonError::into_inner).take());
    }

    /// Whether any process still has the read end.
    pub(super) fn is_read(&self) -> bool {
        use std::os::fd::AsRawFd;

        let end = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(end) = end.as_ref() else {
            return false;
        };
        // Linux reports a closed reader whatever is asked for. XNU reports only what was asked
        // for, hence `POLLOUT`, and may say `POLLHUP`; macOS is not tried.
        let mut poll = libc::pollfd {
            fd: end.as_raw_fd(),
            events: libc::POLLOUT,
            revents: 0,
        };
        // SAFETY: one live `pollfd` and no waiting.
        unsafe { libc::poll(&raw mut poll, 1, 0) };
        poll.revents & (libc::POLLERR | libc::POLLHUP) == 0
    }
}

/// Elsewhere the job object ends modules together with their owner.
#[cfg(not(unix))]
#[derive(Clone)]
pub(super) struct OwnerLease;

#[cfg(not(unix))]
impl OwnerLease {
    pub(super) fn hand_to(command: &mut Command) -> Result<(Self, ())> {
        withhold(command);
        Ok((Self, ()))
    }

    #[expect(clippy::unused_self, reason = "there is nothing to close here")]
    pub(super) fn end(&self) {}

    pub(super) fn is_read(&self) -> bool {
        false
    }
}

/// Keep a lease that the owner itself inherited from reaching a process that has none.
pub(super) fn withhold(command: &mut Command) {
    command.env_remove(OWNER_LEASE_ENV);
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn a_lease_is_read_until_its_last_reader_closes_or_it_is_ended() -> Result<()> {
        let (lease, read) = OwnerLease::hand_to(&mut Command::new("true"))?;
        assert!(lease.is_read(), "with a reader");
        let second = read.try_clone()?;
        drop(read);
        assert!(lease.is_read(), "with the second reader");
        drop(second);
        // A child that another test is starting holds a copy until its `exec`.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while lease.is_read() {
            assert!(std::time::Instant::now() < deadline, "without a reader");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }

        let (lease, mut read) = OwnerLease::hand_to(&mut Command::new("true"))?;
        lease.clone().end();
        assert!(!lease.is_read(), "ended");
        let mut byte = [0];
        assert_eq!(
            std::io::Read::read(&mut read, &mut byte)?,
            0,
            "no end of file"
        );
        Ok(())
    }
}
