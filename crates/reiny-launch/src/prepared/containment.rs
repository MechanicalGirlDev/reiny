use std::path::Path;

use anyhow::{Result, ensure};

pub(super) fn contained_file(directory: &Path, path: &Path) -> Result<()> {
    ensure!(
        directory.is_absolute() && path.is_absolute() && path.is_file(),
        "missing absolute prepared file: {}",
        path.display()
    );
    let canonical_directory = directory.canonicalize()?;
    let canonical_path = path.canonicalize()?;
    ensure!(
        path.starts_with(directory) && canonical_path.starts_with(&canonical_directory),
        "prepared file escapes bundle: {}",
        path.display()
    );
    Ok(())
}
