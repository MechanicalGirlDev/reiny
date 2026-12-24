//! The lease of the deployment owner: the read end of a pipe whose only write end the owner
//! holds. The kernel closes that end when the owner process is gone, whatever ended it, and at
//! no other time: a stopped or slow owner and a failing network leave it open. See
//! `docs/design/owner-gone.md`.

use std::fs::File;
use std::io::{ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use crate::shutdown::Shutdown;

/// `<descriptor>:<device>:<inode>` of the pipe, set by the owner for the modules it starts.
const OWNER_LEASE_ENV: &str = "REINY_OWNER_LEASE";
/// How long the process may take to end after its owner is gone: the grace of `reiny stop`.
const EXIT_GRACE: Duration = Duration::from_secs(2);
/// Where the watched duplicate goes: far above the numbers a program gets for its own files, so
/// that closing one of those a second time does not hit it. Below 1024, for `select`.
const WATCHED_NUMBER: RawFd = 1000;
/// Kept free below a lower limit of open files: shells take the highest numbers, up to 255.
const BELOW_THE_LIMIT: RawFd = 16;

struct Lease {
    /// A duplicate on a high number, so that closing the inherited number, or a number the
    /// program had itself, does not end the watching. A program can still close or replace any
    /// number, so the pipe is checked against device and inode before its end counts.
    pipe: File,
    device: u64,
    inode: u64,
    shutdowns: Mutex<Vec<Shutdown>>,
}

impl Lease {
    /// Whether our number still names the owner's pipe.
    fn intact(&self) -> bool {
        is_pipe(&self.pipe, self.device, self.inode)
    }

    /// Whether the owner's end is closed, without reading.
    fn ended(&self) -> bool {
        let mut poll = libc::pollfd {
            fd: self.pipe.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one live `pollfd` and no waiting.
        self.intact()
            && unsafe { libc::poll(&raw mut poll, 1, 0) } == 1
            && poll.revents & libc::POLLHUP != 0
    }

    fn shut_down(&self) {
        let shutdowns = std::mem::take(
            &mut *self
                .shutdowns
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        for shutdown in shutdowns {
            shutdown.trigger();
        }
    }
}

static LEASE: OnceLock<Option<Arc<Lease>>> = OnceLock::new();

/// A process that has the variable and cannot watch says so, once.
fn lease() -> Option<&'static Arc<Lease>> {
    LEASE
        .get_or_init(|| {
            let value = std::env::var_os(OWNER_LEASE_ENV)?;
            claim(&value.to_string_lossy())
                .and_then(|lease| {
                    let lease = Arc::new(lease);
                    let watched = Arc::clone(&lease);
                    std::thread::Builder::new()
                        .name("reiny-owner-lease".into())
                        .spawn(move || watch_to_the_end(&watched))
                        .map_err(|error| format!("no thread to watch it: {error}"))?;
                    Ok(lease)
                })
                .inspect_err(|reason| {
                    warn(&format!(
                        "cannot watch the deployment owner: {reason}; this process will not stop \
                         if its owner dies"
                    ));
                })
                .ok()
        })
        .as_ref()
}

/// Never silent: the language bindings run without a log subscriber.
pub(super) fn warn(message: &str) {
    if tracing::dispatcher::has_been_set() {
        tracing::warn!("{message}");
    } else {
        // Nothing to do where even this cannot be said.
        drop(writeln!(std::io::stderr(), "reiny: {message}"));
    }
}

/// For the thread that keeps the time of the forced exit: a line on stderr if it can be written
/// without waiting, and none otherwise. A pipe that takes anything takes a line this short.
fn warn_without_waiting(message: &str) {
    let line = format!("reiny: {message}\n");
    let mut poll = libc::pollfd {
        fd: libc::STDERR_FILENO,
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: one live `pollfd` and no waiting.
    if unsafe { libc::poll(&raw mut poll, 1, 0) } == 1 && poll.revents & libc::POLLOUT != 0 {
        // SAFETY: the line is live for the length given; nothing to do if it is not taken.
        unsafe { libc::write(libc::STDERR_FILENO, line.as_ptr().cast(), line.len()) };
    }
}

/// Request `shutdown` when the deployment owner of this process is gone. Without an owner's
/// lease, nothing happens.
pub(crate) fn watch(shutdown: &Shutdown) {
    if let Some(lease) = lease() {
        lease
            .shutdowns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(shutdown.clone());
    }
}

/// Whether the deployment owner of this process is gone already.
pub(crate) fn owner_is_gone() -> bool {
    lease().is_some_and(|lease| lease.ended())
}

/// Hand the lease on to an owned child, the only program of ours that gets it.
pub(crate) fn pass_on(command: &mut tokio::process::Command) {
    let Some(lease) = lease() else {
        command.env_remove(OWNER_LEASE_ENV);
        return;
    };
    let descriptor = lease.pipe.as_raw_fd();
    command.env(
        OWNER_LEASE_ENV,
        format!("{descriptor}:{}:{}", lease.device, lease.inode),
    );
    // SAFETY: `fcntl` is async-signal-safe, and the descriptor stays open as long as the
    // process, which `LEASE` never gives up.
    unsafe {
        command.pre_exec(move || set_close_on_exec(descriptor, false));
    }
}

/// Take the pipe that `value` names, if the descriptor is still that pipe: programs such as
/// `multiprocessing` with `spawn` keep the variable and use the number for something else.
/// Anything that does not match is left alone; the error says why.
fn claim(value: &str) -> Result<Lease, String> {
    let parse = || {
        let mut parts = value.split(':');
        let inherited: RawFd = parts.next()?.parse().ok()?;
        let device: u64 = parts.next()?.parse().ok()?;
        let inode: u64 = parts.next()?.parse().ok()?;
        (inherited >= 3 && parts.next().is_none()).then_some((inherited, device, inode))
    };
    let (inherited, device, inode) = parse()
        .ok_or_else(|| format!("{OWNER_LEASE_ENV}={value} is not <descriptor>:<device>:<inode>"))?;
    let pipe = duplicate_high(inherited)
        .map(File::from)
        .map_err(|error| format!("descriptor {inherited}: {error}"))?;
    if !is_pipe(&pipe, device, inode) {
        return Err(format!("descriptor {inherited} is not the owner's pipe"));
    }
    // Programs this module starts do not get it: only `pass_on` hands it on.
    if let Err(error) = set_close_on_exec(inherited, true) {
        warn(&format!("the owner's lease stays inheritable: {error}"));
    }
    Ok(Lease {
        pipe,
        device,
        inode,
        shutdowns: Mutex::default(),
    })
}

/// Duplicate `inherited`, close-on-exec, to `WATCHED_NUMBER` or above. Where the limit of open
/// files does not reach that far (256 is usual on macOS) it goes just below the limit, and
/// where there is no room either, to half that number and so on.
fn duplicate_high(inherited: RawFd) -> std::io::Result<OwnedFd> {
    let mut lowest = WATCHED_NUMBER.min(open_file_limit().saturating_sub(BELOW_THE_LIMIT));
    loop {
        lowest = lowest.max(3);
        // SAFETY: duplicating only reads the descriptor table; a closed number is an error.
        let duplicate = unsafe { libc::fcntl(inherited, libc::F_DUPFD_CLOEXEC, lowest) };
        if duplicate >= 0 {
            // SAFETY: `fcntl` has just created the descriptor, and nothing else owns it.
            return Ok(unsafe { OwnedFd::from_raw_fd(duplicate) });
        }
        if lowest == 3 {
            return Err(std::io::Error::last_os_error());
        }
        lowest /= 2;
    }
}

/// The soft limit of open files; `RawFd::MAX` where there is none or it cannot be read.
fn open_file_limit() -> RawFd {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` only writes into the struct.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) } != 0 {
        return RawFd::MAX;
    }
    RawFd::try_from(limit.rlim_cur).unwrap_or(RawFd::MAX)
}

fn is_pipe(file: &File, device: u64, inode: u64) -> bool {
    file.metadata().is_ok_and(|found| {
        found.file_type().is_fifo() && found.dev() == device && found.ino() == inode
    })
}

fn set_close_on_exec(descriptor: RawFd, close: bool) -> std::io::Result<()> {
    let flags = if close { libc::FD_CLOEXEC } else { 0 };
    // SAFETY: `F_SETFD` changes only the flags of the descriptor.
    if unsafe { libc::fcntl(descriptor, libc::F_SETFD, flags) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

fn watch_to_the_end(lease: &Arc<Lease>) {
    let mut pipe = &lease.pipe;
    let mut byte = [0_u8; 1];
    loop {
        match pipe.read(&mut byte) {
            Ok(0) => break,
            // The owner writes nothing; whatever arrives means nothing.
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(100));
            }
            // Only the end of the pipe may stop a module.
            Err(error) => {
                warn(&format!("no longer watching the deployment owner: {error}"));
                return;
            }
        }
    }
    // The end of another file that the program put on our number is not the owner's.
    if !lease.intact() {
        warn("no longer watching the deployment owner: the program replaced the descriptor");
        return;
    }
    let cooperative = Arc::clone(lease);
    // Beside this thread, which keeps the time: neither a stop hook nor a full log pipe may
    // hold back the forced exit.
    let spawned = std::thread::Builder::new()
        .name("reiny-owner-gone".into())
        .spawn(move || {
            cooperative.shut_down();
            warn("the deployment owner is gone; stopping");
        });
    if spawned.is_err() {
        // Written first: the process may end as soon as shutdown is requested.
        warn_without_waiting("the deployment owner is gone; stopping");
        lease.shut_down();
    }
    std::thread::sleep(EXIT_GRACE);
    // Only this process ends. Owned children built on the SDK watch the pipe themselves; other
    // owned children and ordinary subprocesses remain.
    super::owned::leave(1)
}
