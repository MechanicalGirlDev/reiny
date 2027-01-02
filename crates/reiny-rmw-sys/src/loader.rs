use std::{ffi::CStr, fmt, path::Path};

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
use libloading::os::unix::{Library, RTLD_LOCAL, RTLD_NOW};
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
use std::path::PathBuf;

/// Failure to open a ROS library or resolve one of its symbols.
#[derive(Debug)]
pub struct LoadError(String);

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LoadError {}

/// A ROS shared library, such as an installed RMW or a message type support library.
///
/// Open once per library in the consumer. A successful open keeps the OS handle
/// alive for the process lifetime: copied function pointers, allocator callbacks,
/// and type support metadata may outlive this Rust value.
#[derive(Debug)]
pub struct RosLibrary {
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    name: PathBuf,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    library: &'static Library,
    #[cfg(not(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )))]
    _unsupported: (),
}

impl RosLibrary {
    /// Open a library by path or by filename through the system loader's search path.
    /// On unsupported platforms, return an error without loading anything.
    ///
    /// # Safety
    /// The library and its transitive dependencies must be trusted to load in
    /// this process. Loading may execute initialization routines. For a bare
    /// filename this also requires trusting the loader's search configuration.
    pub unsafe fn open(path: impl AsRef<Path>) -> Result<Self, LoadError> {
        let path = path.as_ref();
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        {
            // SAFETY: the caller vouches for the library, dependencies and loader search path.
            let library =
                unsafe { Library::open(Some(path), RTLD_NOW | RTLD_LOCAL) }.map_err(|cause| {
                    LoadError(format!(
                        "cannot open {}: {cause}; source ROS before starting this process",
                        path.display()
                    ))
                })?;
            Ok(Self {
                name: path.into(),
                library: Box::leak(Box::new(library)),
            })
        }
        #[cfg(not(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )))]
        Err(LoadError(format!(
            "no RMW found: cannot open {}; ROS loading requires Linux x86-64 or aarch64",
            path.display()
        )))
    }

    /// Resolve a function pointer with the supplied ABI signature.
    ///
    /// # Safety
    /// If present, `name` must name a function from this library or its dependency
    /// tree and `T` must be its exact `unsafe extern "C" fn` type, including the
    /// ABI of every argument and result. An absent symbol returns an error.
    pub unsafe fn symbol<T: Copy>(&self, name: &CStr) -> Result<T, LoadError> {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        {
            let error = |cause| {
                LoadError(format!(
                    "cannot resolve {} in {}: {cause}; source ROS before starting this process",
                    name.to_string_lossy(),
                    self.name.display()
                ))
            };
            // SAFETY: the caller guarantees the function kind and exact signature.
            // Option handles a null result even on loaders that allow a zero-valued symbol.
            let symbol = unsafe { self.library.get::<Option<T>>(name.to_bytes_with_nul()) }
                .map_err(|cause| error(cause.to_string()))?;
            (*symbol).ok_or_else(|| error("null function address".into()))
        }
        #[cfg(not(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )))]
        Err(LoadError(format!(
            "no RMW found: cannot resolve {}; ROS loading requires Linux x86-64 or aarch64",
            name.to_string_lossy()
        )))
    }
}

#[cfg(all(
    test,
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod tests {
    use super::*;

    #[test]
    fn names_the_missing_symbol_and_library() {
        let name = c"reiny_rmw_sys_test_intentionally_absent_0c22";
        let library = RosLibrary {
            name: PathBuf::from("test process"),
            library: Box::leak(Box::new(Library::this())),
        };
        // SAFETY: this uniquely named test symbol does not exist in the running program.
        let result = unsafe { library.symbol::<unsafe extern "C" fn()>(name) };
        assert!(matches!(result, Err(error) if {
            let text = error.to_string();
            text.contains(&*name.to_string_lossy()) && text.contains("test process") && text.contains("source ROS")
        }));
    }
}
