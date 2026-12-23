//! The lease of the deployment owner: the read end of a pipe whose only write end the owner
//! holds. The kernel closes that end when the owner process is gone, whatever ended it, and at
//! no other time: a stopped or slow owner and a failing network leave it open. See
//! `docs/design/owner-gone.md`.

use std::fs::File;
use std::io::{ErrorKind, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use crate::shutdown::Shutdown;

/// `<descriptor>:<device>:<inode>` of the pipe, set by the owner for the modules it starts.
const OWNER_LEASE_ENV: &str = "REINY_OWNER_LEASE";
/// How long the process may take to end after its owner is gone: the grace of `reiny stop`.
const EXIT_GRACE: Duration = Duration::from_secs(2);

struct Lease {
    /// A descriptor of our own, so that the program cannot close or reuse it by its number.
    pipe: File,
    device: u64,
    inode: u64,
    watchers: Mutex<Watchers>,
}

#[derive(Default)]
struct Watchers {
    gone: bool,
    shutdowns: Vec<Shutdown>,
}

static LEASE: OnceLock<Option<Arc<Lease>>> = OnceLock::new();

fn lease() -> Option<&'static Arc<Lease>> {
    LEASE
        .get_or_init(|| {
            let lease = Arc::new(claim(&std::env::var(OWNER_LEASE_ENV).ok()?)?);
            let watched = Arc::clone(&lease);
            match std::thread::Builder::new()
                .name("reiny-owner-lease".into())
                .spawn(move || watch_to_the_end(&watched))
            {
                Ok(_) => Some(lease),
                Err(error) => {
                    tracing::warn!(%error, "cannot watch the deployment owner");
                    None
                }
            }
        })
        .as_ref()
}

/// Request `shutdown` when the deployment owner of this process is gone. Without an owner's
/// lease, nothing happens.
pub(crate) fn watch(shutdown: &Shutdown) {
    let Some(lease) = lease() else {
        return;
    };
    let mut watchers = lease
        .watchers
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if watchers.gone {
        shutdown.trigger();
    } else {
        watchers.shutdowns.push(shutdown.clone());
    }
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
/// Anything that does not match is left alone.
fn claim(value: &str) -> Option<Lease> {
    let mut parts = value.split(':');
    let inherited: RawFd = parts.next()?.parse().ok()?;
    let device: u64 = parts.next()?.parse().ok()?;
    let inode: u64 = parts.next()?.parse().ok()?;
    if inherited < 3 || parts.next().is_some() {
        return None;
    }
    // SAFETY: duplicating only reads the descriptor table; a closed number is an error.
    let duplicate = unsafe { libc::fcntl(inherited, libc::F_DUPFD_CLOEXEC, 3) };
    if duplicate < 0 {
        return None;
    }
    // SAFETY: `fcntl` has just created the descriptor, and nothing else owns it.
    let pipe = File::from(unsafe { OwnedFd::from_raw_fd(duplicate) });
    let found = pipe.metadata().ok()?;
    if !found.file_type().is_fifo() || found.dev() != device || found.ino() != inode {
        return None;
    }
    // Programs this module starts do not get it: only `pass_on` hands it on.
    if let Err(error) = set_close_on_exec(inherited, true) {
        tracing::warn!(%error, "the owner's lease stays inheritable");
    }
    Some(Lease {
        pipe,
        device,
        inode,
        watchers: Mutex::default(),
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

fn watch_to_the_end(lease: &Lease) {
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
                tracing::warn!(%error, "no longer watching the deployment owner");
                return;
            }
        }
    }
    {
        let mut watchers = lease
            .watchers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        watchers.gone = true;
        for shutdown in watchers.shutdowns.drain(..) {
            shutdown.trigger();
        }
    }
    // The timer comes before the message, which a full log pipe could hold up.
    let timer = std::thread::Builder::new()
        .name("reiny-owner-gone".into())
        .spawn(|| {
            std::thread::sleep(EXIT_GRACE);
            // Owned children have the lease too and end by it.
            std::process::exit(1);
        });
    tracing::warn!("the deployment owner is gone; stopping");
    match timer {
        Ok(timer) => drop(timer.join()),
        Err(error) => {
            tracing::warn!(%error, "no timer for the forced exit");
            std::thread::sleep(EXIT_GRACE);
            std::process::exit(1);
        }
    }
}
