//! The file `bag record` writes: nothing that is there is written over, also by a second recorder
//! with the same `--out`, and the recorder can tell where its own file went.

use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};

/// A new file at `out`, or behind it when it is a link. What was there is moved to the first free
/// `<name>.<n>.<extension>`. What is not a file (a device, a pipe) is written to as it is.
pub(super) fn create(out: &Path) -> Result<File> {
    let target = followed(out);
    let creating = || format!("creating {}", out.display());
    if target.metadata().is_ok_and(|found| !found.is_file()) {
        return File::create(&target).with_context(creating);
    }
    loop {
        match File::create_new(&target) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => set_aside(&target)?,
            created => return created.with_context(creating),
        }
    }
}

/// The path links lead to, whether something is there or not.
fn followed(out: &Path) -> PathBuf {
    let mut path = out.to_path_buf();
    // As many links as Linux follows.
    for _ in 0..40 {
        let Ok(to) = std::fs::read_link(&path) else {
            break;
        };
        path = path
            .parent()
            .map_or_else(|| to.clone(), |dir| dir.join(&to));
    }
    path
}

/// Move what is at `out` to the first free number, replacing nothing.
fn set_aside(out: &Path) -> Result<()> {
    static ASIDE: AtomicU64 = AtomicU64::new(0);
    let name = out.file_name().unwrap_or_default().to_string_lossy();
    // Taken under a name of its own first: of two recorders only one gets this file.
    let claim = out.with_file_name(format!(
        ".{name}.{}.{}.aside",
        std::process::id(),
        ASIDE.fetch_add(1, Ordering::Relaxed)
    ));
    let keeping = || format!("keeping the earlier {}", out.display());
    match std::fs::rename(out, &claim) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        renamed => renamed.with_context(keeping)?,
    }
    let stem = out.file_stem().unwrap_or_default().to_string_lossy();
    let extension = out
        .extension()
        .map(|extension| format!(".{}", extension.to_string_lossy()))
        .unwrap_or_default();
    let mut number = 1_u32;
    let kept = loop {
        let kept = out.with_file_name(format!("{stem}.{number}{extension}"));
        // A link fails where a rename would replace.
        match std::fs::hard_link(&claim, &kept) {
            Ok(()) => {
                std::fs::remove_file(&claim).with_context(keeping)?;
                break kept;
            }
            // A file system without hard links.
            Err(error)
                if error.kind() != ErrorKind::AlreadyExists && kept.symlink_metadata().is_err() =>
            {
                std::fs::rename(&claim, &kept).with_context(keeping)?;
                break kept;
            }
            Err(_) => number += 1,
        }
    };
    tracing::info!(out = %out.display(), kept = %kept.display(), "an earlier recording is kept");
    Ok(())
}

/// Where `file`, created at `out`, is now: a recorder started later with the same `--out` moves
/// it. `None` when it is not in that directory any more.
#[cfg(unix)]
pub(super) fn now_at(file: &File, out: &Path) -> Option<PathBuf> {
    use std::os::unix::fs::MetadataExt;
    let id = |found: std::fs::Metadata| (found.dev(), found.ino());
    let mine = id(file.metadata().ok()?);
    let is_mine = |path: &Path| path.metadata().is_ok_and(|found| id(found) == mine);
    if is_mine(out) {
        return Some(out.to_path_buf());
    }
    let target = followed(out);
    let dir = target
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut claimed = None;
    // Another recorder may be between the two steps of moving it.
    for _ in 0..5 {
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if !is_mine(&path) {
                continue;
            }
            if path
                .extension()
                .is_some_and(|extension| extension == "aside")
            {
                claimed = Some(path);
            } else {
                return Some(path);
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    claimed
}

/// Files cannot be told apart here: the name it was created under.
#[cfg(not(unix))]
pub(super) fn now_at(_file: &File, out: &Path) -> Option<PathBuf> {
    Some(out.to_path_buf())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::io::Write;

    use super::*;

    fn read(path: &Path) -> String {
        std::fs::read_to_string(path).unwrap_or_default()
    }

    #[test]
    fn what_is_there_is_kept_under_the_first_free_number() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("run.mcap");
        std::fs::write(dir.path().join("run.1.mcap"), "older").unwrap();
        std::fs::write(&out, "old").unwrap();
        create(&out).unwrap().write_all(b"new").unwrap();
        assert_eq!(read(&dir.path().join("run.1.mcap")), "older");
        assert_eq!(read(&dir.path().join("run.2.mcap")), "old");
        assert_eq!(read(&out), "new");
    }

    /// Recorders that start at the same moment must not take each other's files away.
    #[test]
    fn recorders_that_start_together_all_keep_their_files() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("run.mcap");
        std::thread::scope(|scope| {
            for n in 0..32 {
                let out = &out;
                scope.spawn(move || {
                    let mut file = create(out).unwrap();
                    write!(file, "{n}").unwrap();
                });
            }
        });
        let mut found: Vec<u32> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| read(&entry.unwrap().path()).parse().unwrap())
            .collect();
        found.sort_unstable();
        assert_eq!(found, (0..32).collect::<Vec<_>>());
    }

    #[cfg(unix)]
    #[test]
    fn a_file_that_was_moved_is_found() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("run.mcap");
        let first = create(&out).unwrap();
        assert_eq!(now_at(&first, &out), Some(out.clone()));
        let second = create(&out).unwrap();
        assert_eq!(now_at(&first, &out), Some(dir.path().join("run.1.mcap")));
        assert_eq!(now_at(&second, &out), Some(out.clone()));
        std::fs::remove_file(&out).unwrap();
        assert_eq!(now_at(&second, &out), None);
    }

    #[cfg(unix)]
    #[test]
    fn a_link_stays_and_what_it_leads_to_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let there = dir.path().join("disk");
        std::fs::create_dir(&there).unwrap();
        let out = dir.path().join("run.mcap");
        std::os::unix::fs::symlink("disk/real.mcap", &out).unwrap();
        // Nothing behind it yet, then something.
        create(&out).unwrap().write_all(b"first").unwrap();
        create(&out).unwrap().write_all(b"second").unwrap();
        assert!(out.symlink_metadata().unwrap().is_symlink());
        assert_eq!(read(&there.join("real.1.mcap")), "first");
        assert_eq!(read(&there.join("real.mcap")), "second");
    }

    #[cfg(unix)]
    #[test]
    fn a_device_is_written_to_as_it_is() {
        let file = create(Path::new("/dev/null")).unwrap();
        assert_eq!(
            now_at(&file, Path::new("/dev/null")),
            Some(PathBuf::from("/dev/null"))
        );
    }
}
