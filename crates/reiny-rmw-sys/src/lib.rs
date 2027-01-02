//! Raw ROS 2 middleware ABI bindings and runtime loading.
//!
//! Enable exactly one of the features `humble`, `jazzy` and `lyrical` on Linux x86-64 or aarch64
//! to use the bindings in the module of that name and `RosFunctions`. The ABI differs between
//! the distributions, so a program is built for one of them; two features do not compile.
//! Without a distribution feature, only the untyped library loader is available;
//! it cannot choose or verify a ROS ABI. On other platforms loading returns an error.
//!
//! The raw `extern` declarations describe the ABI; calling them by name would
//! require linking ROS. Use the loaded function pointers instead. Follow each
//! upstream function's ownership, validity, and threading rules. Do not create
//! Rust references into memory that ROS may change.
//!
//! Never call the callbacks in the C++ introspection (`_cpp`) tables from Rust.
//! They can throw C++ exceptions through their non-unwinding `extern "C"` pointers.
//! Read only the metadata, such as names, kinds, bounds and offsets.
//!
//! For a Rust RMW implementation, contain panics inside each exported `extern "C"`
//! entry point (and callback) with `catch_unwind` and return the appropriate error
//! value. If state cannot safely be recovered, abort instead of resuming the call.
//! With `panic = "abort"` a panic terminates the process without unwinding into ROS.

mod loader;
pub use loader::{LoadError, RosLibrary};

#[cfg(any(
    all(feature = "humble", feature = "jazzy"),
    all(feature = "humble", feature = "lyrical"),
    all(feature = "jazzy", feature = "lyrical")
))]
compile_error!(
    "more than one ROS 2 distribution is selected: enable exactly one of the features `humble`, \
     `jazzy` and `lyrical`"
);

#[cfg(all(
    any(feature = "humble", feature = "jazzy", feature = "lyrical"),
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod opaque;

/// Humble C ABI, including metadata for C and C++ message and service introspection.
///
/// Generated from the installed ROS headers. Their API contracts also apply here.
/// Never call the callbacks in the C++ introspection (`_cpp`) tables: see the crate documentation.
#[cfg(all(
    feature = "humble",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[allow(
    missing_docs,
    non_camel_case_types,
    non_snake_case,
    non_upper_case_globals,
    clippy::unreadable_literal
)]
pub mod humble;

/// Jazzy C ABI, including metadata for C and C++ message and service introspection.
///
/// Generated from the installed ROS headers. Their API contracts also apply here.
///
/// # C++ introspection
///
/// Never call the callbacks in the C++ introspection (`_cpp`) tables from Rust,
/// including the init, fini, resize and assign functions. A C++ exception escaping
/// through their `extern "C"` ABI is undefined behavior. Use the tables only to read
/// metadata such as names, kinds, bounds and offsets.
#[cfg(all(
    feature = "jazzy",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[allow(
    missing_docs,
    non_camel_case_types,
    non_snake_case,
    non_upper_case_globals,
    clippy::unreadable_literal
)]
pub mod jazzy;

/// Lyrical C ABI, including metadata for C and C++ message and service introspection.
///
/// Generated from the installed ROS headers. Their API contracts also apply here.
/// Never call the callbacks in the C++ introspection (`_cpp`) tables: see the crate documentation.
#[cfg(all(
    feature = "lyrical",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[allow(
    missing_docs,
    non_camel_case_types,
    non_snake_case,
    non_upper_case_globals,
    clippy::unreadable_literal
)]
pub mod lyrical;

#[cfg(all(
    any(feature = "humble", feature = "jazzy", feature = "lyrical"),
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod table;
#[cfg(all(
    any(feature = "humble", feature = "jazzy", feature = "lyrical"),
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub use table::RosFunctions;
