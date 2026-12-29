//! The boundary of a fetched Git checkout, in one place for the launcher and `reiny-build`.

extern crate std;

use std::io;
use std::path::{Path, PathBuf};

/// Set by the launcher to the root of the checkout it builds from.
// Public only so that the launcher and `reiny-build` use one name.
#[doc(hidden)]
pub const SOURCE_ROOT_ENV: &str = "REINY_SOURCE_ROOT";

/// `path` with its symlinks and `..` resolved, or `None` if it then lies outside `root`.
/// Components are compared as the file system spells them: a spelling it does not give
/// back counts as outside.
// Public for the same reason.
#[doc(hidden)]
pub fn inside(root: &Path, path: &Path) -> io::Result<Option<PathBuf>> {
    let root = std::fs::canonicalize(root)?;
    let path = std::fs::canonicalize(path)?;
    Ok(path.starts_with(&root).then_some(path))
}
