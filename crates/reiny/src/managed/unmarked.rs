//! A withdrawal of readiness that could not be marked. The deployment owner cannot tell it from
//! a lost connection and would leave a module that goes on running, so the module does itself
//! what the owner does on seeing the mark: it asks itself to stop, and ends.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use crate::shutdown::Shutdown;

/// How long the owner gives a module that withdrew its readiness to end or be ready again.
const WITHDRAWN_GRACE: Duration = Duration::from_secs(2);
/// How long a module has to end once it is asked to, as under a stop of the owner.
const EXIT_GRACE: Duration = Duration::from_secs(2);

/// How often readiness has been published under each mark: one that is published again in
/// time, also by another context of this process, ends nothing.
static PUBLISHED: Mutex<BTreeMap<PathBuf, u64>> = Mutex::new(BTreeMap::new());

fn count(mark: &Path) -> u64 {
    let published = PUBLISHED.lock().unwrap_or_else(PoisonError::into_inner);
    published.get(mark).copied().unwrap_or_default()
}

pub(super) fn published(mark: &Path) {
    let mut published = PUBLISHED.lock().unwrap_or_else(PoisonError::into_inner);
    *published.entry(mark.to_owned()).or_default() += 1;
}

/// End this process unless it has ended, or published readiness again, in the time the owner
/// would have given it. Cleanup runs, as `shutdown` is requested first.
pub(super) fn end_unless_ready_again(mark: &Path, shutdown: &Shutdown) {
    let before = count(mark);
    let (mark, shutdown) = (mark.to_owned(), shutdown.clone());
    let watching = std::thread::Builder::new()
        .name("reiny-unmarked".into())
        .spawn(move || {
            std::thread::sleep(WITHDRAWN_GRACE);
            if count(&mark) != before {
                return;
            }
            // Beside this thread, which keeps the time: a stop hook must not hold back the
            // forced exit.
            let asking = shutdown.clone();
            let asked = std::thread::Builder::new()
                .name("reiny-unmarked-stop".into())
                .spawn(move || asking.give_up());
            if asked.is_err() {
                shutdown.give_up();
            }
            std::thread::sleep(EXIT_GRACE);
            end(&mark);
        });
    if let Err(error) = watching {
        tracing::error!(%error, "this module cannot end itself; stop it by hand");
    }
}

#[cfg(not(test))]
fn end(_mark: &Path) {
    super::owned::leave(1);
}

/// Tests share one process, which must go on.
#[cfg(test)]
pub(super) static ENDED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

#[cfg(test)]
fn end(mark: &Path) {
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    ended.push(mark.to_owned());
}
