//! Diagnostic checks that do not use an installed ROS distribution.
#![cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#![allow(clippy::expect_used)]

use reiny_rmw_sys::RosLibrary;

#[test]
fn names_the_missing_library() {
    let path = "/dev/null/missing-reiny-rmw-test.so";
    // SAFETY: /dev/null cannot contain or identify a loadable child library.
    let error = unsafe { RosLibrary::open(path) }
        .expect_err("path cannot exist")
        .to_string();
    assert!(error.contains(path), "{error}");
    assert!(error.contains("source ROS"), "{error}");
}
