//! Where the gate holds nothing back: on Windows the job object ends the modules together
//! with their owner.

use std::path::PathBuf;

use super::Locks;

pub(super) struct Blocker;

impl Blocker {
    #[expect(clippy::unused_self, reason = "there is never a blocker here")]
    pub(super) fn describe(&self) -> String {
        String::new()
    }
}

#[expect(clippy::unnecessary_wraps, reason = "as on the platforms with a gate")]
pub(super) fn look(_: &[PathBuf; 2], _: &[String], _: bool) -> Result<Locks, Blocker> {
    Ok(Locks::default())
}
