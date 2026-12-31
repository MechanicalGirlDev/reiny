use super::{BTreeSet, Path, PathBuf, Result, collect_libs, ensure};

/// The libraries `executable` needs beside it. A wrapped bundle already carries its own
/// beside the native file, where the copy of its directory takes them from, so only the
/// system ones can be missing.
pub(super) fn needed_libs(
    executable: &Path,
    wrapped: Option<&Path>,
    include_system: bool,
) -> Result<Vec<PathBuf>> {
    let mut libs = Vec::new();
    match wrapped {
        None => collect_libs(executable, None, include_system, &mut libs)?,
        Some(native) if include_system => {
            collect_libs(native, native.parent(), true, &mut libs)?;
        }
        Some(_) => {}
    }
    Ok(libs)
}

pub(super) const BUNDLE_FILES: &str = ".reiny-bundle.json";

/// Retain the exact runtime inventory when this distribution is prepared again.
pub(super) fn write_bundle_files(directory: &Path) -> Result<()> {
    fn collect(root: &Path, directory: &Path, files: &mut BTreeSet<PathBuf>) -> Result<()> {
        for entry in std::fs::read_dir(directory)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                collect(root, &entry.path(), files)?;
            } else {
                ensure!(kind.is_file(), "bundle runtime entry is not a regular file");
                files.insert(entry.path().strip_prefix(root)?.to_owned());
            }
        }
        Ok(())
    }
    let metadata = directory.join(BUNDLE_FILES);
    ensure!(!metadata.try_exists()?, "reserved bundle metadata path");
    let mut files = BTreeSet::new();
    collect(directory, directory, &mut files)?;
    std::fs::write(
        metadata,
        serde_json::to_vec(&serde_json::json!({"v": 1, "files": files}))?,
    )?;
    Ok(())
}
