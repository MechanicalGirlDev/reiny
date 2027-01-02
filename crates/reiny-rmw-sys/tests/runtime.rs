//! Exercise the real Fast DDS and rcutils libraries without opening a ROS context.
#![cfg(all(
    any(feature = "humble", feature = "jazzy", feature = "lyrical"),
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#![allow(clippy::expect_used, clippy::wildcard_imports)]

#[path = "fixtures/build.rs"]
mod build;

use build::ros::*;
use reiny_rmw_sys::{RosFunctions, RosLibrary};
use std::ffi::{CStr, c_void};
use std::path::Path;

type Serialize = unsafe extern "C" fn(
    *const c_void,
    *const rosidl_message_type_support_t,
    *mut rmw_serialized_message_t,
) -> rmw_ret_t;
type Deserialize = unsafe extern "C" fn(
    *const rmw_serialized_message_t,
    *const rosidl_message_type_support_t,
    *mut c_void,
) -> rmw_ret_t;
type RoundTrip =
    unsafe extern "C" fn(Serialize, Deserialize, *mut rmw_serialized_message_t) -> bool;

#[test]
#[ignore = "run in the sourced ros-base container of the distribution without a network"]
fn string_and_laser_scan_round_trip() {
    let scratch = build::Scratch::new("messages");
    let library_path = scratch.0.join("messages.so");
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/messages.cpp");
    build::run(
        build::compiler("c++")
            .args(["-std=c++17", "-shared", "-fPIC", "-Wl,--no-undefined"])
            .arg(source)
            .args([
                &format!("-L{}/lib", build::PREFIX),
                "-lstd_msgs__rosidl_typesupport_c",
                "-lstd_msgs__rosidl_generator_c",
                "-lrosidl_runtime_c",
                "-lsensor_msgs__rosidl_typesupport_cpp",
            ])
            .arg("-o")
            .arg(&library_path),
    );
    // SAFETY: the ignored test runs in a sourced, trusted installation.
    let functions = unsafe { RosFunctions::load() }.expect("load the table");
    // SAFETY: this is the test fixture just compiled from messages.cpp in a private directory.
    let messages = unsafe { RosLibrary::open(library_path) }.expect("open message fixture");
    // SAFETY: messages.cpp declares both functions with this signature.
    let string =
        unsafe { messages.symbol::<RoundTrip>(c"round_trip_string") }.expect("load String fixture");
    // SAFETY: messages.cpp declares both functions with this signature.
    let scan = unsafe { messages.symbol::<RoundTrip>(c"round_trip_scan") }
        .expect("load LaserScan fixture");
    for (name, round_trip) in [
        ("std_msgs/msg/String (C)", string),
        ("sensor_msgs/msg/LaserScan (C++)", scan),
    ] {
        // SAFETY: initialization and finalization use matching functions; the
        // allocator and buffer are live and exclusive for the whole synchronous call.
        let (equal, fini) = unsafe {
            let allocator = (functions.rcutils_get_default_allocator)();
            let mut data = (functions.rcutils_get_zero_initialized_uint8_array)();
            assert_eq!(
                (functions.rcutils_uint8_array_init)(&raw mut data, 1, &raw const allocator),
                RMW_RET_OK
            );
            let equal = round_trip(
                functions.rmw_serialize,
                functions.rmw_deserialize,
                &raw mut data,
            );
            (equal, (functions.rcutils_uint8_array_fini)(&raw mut data))
        };
        assert_eq!(fini, RMW_RET_OK, "finalize {name}");
        assert!(equal, "deserialize {name} with all fields unchanged");
    }
}

#[test]
#[ignore = "run in the sourced ros-base container of the distribution without a network"]
fn rcutils_error_and_arrays() {
    // SAFETY: the ignored test runs in a sourced, trusted installation.
    let functions = unsafe { RosFunctions::load() }.expect("load the table");
    // SAFETY: rcutils copies these live C strings into this thread's error state.
    // rcutils_get_error_string returns an owned, NUL-terminated copy by value.
    let text = unsafe {
        (functions.rcutils_reset_error)();
        (functions.rcutils_set_error_state)(c"test error".as_ptr(), c"runtime.rs".as_ptr(), 17);
        let error = (functions.rcutils_get_error_string)();
        (functions.rcutils_reset_error)();
        CStr::from_ptr((&raw const error.str_).cast())
            .to_string_lossy()
            .into_owned()
    };
    assert!(
        text.contains("test error") && text.contains("runtime.rs:17"),
        "{text}"
    );
    // SAFETY: all-zero is the required initialization state for rcutils_string_array_t
    // (null data, zero size, allocator with nullable callbacks). Both arrays remain
    // exclusively owned here and are initialized before resize or finalization.
    unsafe {
        let allocator = (functions.rcutils_get_default_allocator)();
        let mut strings = std::mem::zeroed::<rcutils_string_array_t>();
        assert_eq!(
            (functions.rcutils_string_array_init)(&raw mut strings, 2, &raw const allocator),
            RMW_RET_OK
        );
        let size = strings.size;
        assert_eq!(
            (functions.rcutils_string_array_fini)(&raw mut strings),
            RMW_RET_OK
        );
        assert_eq!(size, 2);
        let mut bytes = (functions.rcutils_get_zero_initialized_uint8_array)();
        assert_eq!(
            (functions.rcutils_uint8_array_init)(&raw mut bytes, 1, &raw const allocator),
            RMW_RET_OK
        );
        let result = (functions.rcutils_uint8_array_resize)(&raw mut bytes, 32);
        let capacity = bytes.buffer_capacity;
        assert_eq!(
            (functions.rcutils_uint8_array_fini)(&raw mut bytes),
            RMW_RET_OK
        );
        assert_eq!(result, RMW_RET_OK);
        assert_eq!(capacity, 32);
    }
}
