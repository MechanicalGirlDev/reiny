//! A process of a deployment records itself, so that a later owner can stop it should its own
//! owner die without it ending: one behind a wrapper that closes inherited descriptors, an
//! owned child, a daemon that left the module's process group. Outside a deployment nothing is
//! written. See `docs/design/owner-gone.md`.

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::sync::{Mutex, Once};

use reiny_core::owner_record::{OwnerRecord, RECORDS_ENV, TOKEN_ENV};

/// The process that wrote, and the files it created. A forked child has a pid of its own.
static WRITTEN: Mutex<(u32, Vec<PathBuf>)> = Mutex::new((0, Vec::new()));
static AT_END: Once = Once::new();

/// Record this process for the owner that started it, if one did. Returns at once: the
/// writing happens on a thread of its own, and a failure only costs the record.
pub(crate) fn write_own(module: &str) {
    let (Ok(token), Some(directories)) = (std::env::var(TOKEN_ENV), std::env::var_os(RECORDS_ENV))
    else {
        return;
    };
    let pid = std::process::id();
    {
        let Ok(mut written) = WRITTEN.lock() else {
            return;
        };
        if written.0 == pid {
            return;
        }
        *written = (pid, Vec::new());
    }
    AT_END.call_once(|| {
        // SAFETY: `forget` is an ordinary function that lives as long as the program.
        if unsafe { libc::atexit(forget) } != 0 {
            tracing::warn!("the record of this process stays after its end");
        }
    });
    let module = module.to_owned();
    let writer = std::thread::Builder::new()
        .name("reiny-owner-record".into())
        .spawn(move || write(pid, &module, &token, directories.as_bytes()));
    if let Err(error) = writer {
        tracing::warn!(%error, "this process is not recorded for its deployment");
    }
}

fn write(pid: u32, module: &str, token: &str, directories: &[u8]) {
    let record = match OwnerRecord::of(pid, module, token) {
        Ok(record) => record,
        Err(error) => {
            tracing::warn!(%error, "this process is not recorded for its deployment");
            return;
        }
    };
    for directory in directories.split(|byte| *byte == b'\n') {
        match record.write(std::path::Path::new(OsStr::from_bytes(directory))) {
            Ok(Some(path)) => {
                if let Ok(mut written) = WRITTEN.lock() {
                    written.1.push(path);
                }
            }
            // The owner recorded it, and removes what it wrote.
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "this process is not recorded for its deployment");
            }
        }
    }
}

/// The normal end of the process: the records it created go with it.
extern "C" fn forget() {
    if let Ok(written) = WRITTEN.try_lock()
        && written.0 == std::process::id()
    {
        for path in &written.1 {
            // A record left behind is removed by the next owner.
            drop(std::fs::remove_file(path));
        }
    }
}
