// With two features only the error of `lib.rs` is to be seen.
#[cfg(feature = "humble")]
use crate::humble as ros;
#[cfg(all(feature = "jazzy", not(feature = "humble")))]
use crate::jazzy as ros;
#[cfg(not(any(feature = "humble", feature = "jazzy")))]
use crate::lyrical as ros;
use crate::{LoadError, RosLibrary};
#[cfg(not(feature = "humble"))]
use ros::rmw_discovery_options_t;
use ros::{
    rcutils_allocator_t, rcutils_error_string_t, rcutils_ret_t, rcutils_string_array_t,
    rcutils_uint8_array_t, rmw_init_options_t, rmw_ret_t, rmw_security_options_t,
    rmw_serialized_message_t, rosidl_message_type_support_t,
};
use std::ffi::{c_char, c_void};

// Keep the exported pointer type and the typed lookup in one declaration. `cfg` leaves out what
// a distribution does not have.
macro_rules! table {
    ([$fastdds:ident, $rcutils:ident, $rmw:ident] $($(#[doc = $doc:literal])* $(#[cfg($has:meta)])? $name:ident: $signature:ty = $library:ident / $symbol:literal;)+) => {
        /// External functions used by an RMW implementation for the selected distribution. The
        /// library keeps ownership of returned pointers unless the upstream function documents
        /// a transfer.
        pub struct RosFunctions {
            $($(#[doc = $doc])* $(#[cfg($has)])? pub $name: $signature,)+
        }

        impl RosFunctions {
            /// Load serialization from Fast DDS and helpers from `librmw` and `rcutils`.
            /// Requires a sourced installation of the selected ROS 2 distribution. No ROS
            /// context is created. Load once and reuse the table.
            ///
            /// # Safety
            /// The loader must resolve trusted libraries of the selected distribution for the
            /// current platform and ABI. All transitive libraries must also be trusted,
            /// including their initializers.
            pub unsafe fn load() -> Result<Self, LoadError> {
                // SAFETY: the caller vouches for the ROS installation and search path.
                let $fastdds = unsafe { RosLibrary::open("librmw_fastrtps_cpp.so")? };
                // SAFETY: the caller vouches for the ROS installation and search path.
                let $rcutils = unsafe { RosLibrary::open("librcutils.so")? };
                // SAFETY: the caller vouches for the ROS installation and search path.
                let $rmw = unsafe { RosLibrary::open("librmw.so")? };
                Ok(Self {
                    $(
                        $(#[cfg($has)])?
                        // SAFETY: this symbol and pointer type match the header of the
                        // distribution; the caller vouches for the resolved libraries' ABI.
                        $name: unsafe { $library.symbol::<$signature>($symbol)? },
                    )+
                })
            }
        }

        // Compile-time signature checks against bindgen's declarations from the headers.
        // Unused constants do not link to ROS.
        $($(#[cfg($has)])? const _: $signature = ros::$name;)+
    };
}

table! {
    [fastdds, rcutils, rmw]
    /// Encode a ROS message as CDR using the supplied type support.
    rmw_serialize: unsafe extern "C" fn(*const c_void, *const rosidl_message_type_support_t, *mut rmw_serialized_message_t) -> rmw_ret_t = fastdds / c"rmw_serialize";
    /// Decode CDR into an initialized ROS message using the supplied type support.
    rmw_deserialize: unsafe extern "C" fn(*const rmw_serialized_message_t, *const rosidl_message_type_support_t, *mut c_void) -> rmw_ret_t = fastdds / c"rmw_deserialize";
    /// Obtain zero-initialized init options after finalizing their fields.
    rmw_get_zero_initialized_init_options: unsafe extern "C" fn() -> rmw_init_options_t = rmw / c"rmw_get_zero_initialized_init_options";
    /// Obtain zero-initialized discovery options before initialization or copying.
    #[cfg(not(feature = "humble"))]
    rmw_get_zero_initialized_discovery_options: unsafe extern "C" fn() -> rmw_discovery_options_t = rmw / c"rmw_get_zero_initialized_discovery_options";
    /// Initialize discovery options with room for the given number of static peers.
    #[cfg(not(feature = "humble"))]
    rmw_discovery_options_init: unsafe extern "C" fn(*mut rmw_discovery_options_t, usize, *mut rcutils_allocator_t) -> rmw_ret_t = rmw / c"rmw_discovery_options_init";
    /// Deep-copy discovery options into a zero-initialized destination.
    #[cfg(not(feature = "humble"))]
    rmw_discovery_options_copy: unsafe extern "C" fn(*const rmw_discovery_options_t, *mut rcutils_allocator_t, *mut rmw_discovery_options_t) -> rmw_ret_t = rmw / c"rmw_discovery_options_copy";
    /// Finalize discovery options and free their static peers.
    #[cfg(not(feature = "humble"))]
    rmw_discovery_options_fini: unsafe extern "C" fn(*mut rmw_discovery_options_t) -> rmw_ret_t = rmw / c"rmw_discovery_options_fini";
    /// Obtain the default security options for initialization.
    rmw_get_default_security_options: unsafe extern "C" fn() -> rmw_security_options_t = rmw / c"rmw_get_default_security_options";
    /// Obtain zero-initialized security options before copying.
    rmw_get_zero_initialized_security_options: unsafe extern "C" fn() -> rmw_security_options_t = rmw / c"rmw_get_zero_initialized_security_options";
    /// Deep-copy security options using the given allocator.
    rmw_security_options_copy: unsafe extern "C" fn(*const rmw_security_options_t, *const rcutils_allocator_t, *mut rmw_security_options_t) -> rmw_ret_t = rmw / c"rmw_security_options_copy";
    /// Finalize security options with the allocator that allocated their contents.
    rmw_security_options_fini: unsafe extern "C" fn(*mut rmw_security_options_t, *const rcutils_allocator_t) -> rmw_ret_t = rmw / c"rmw_security_options_fini";
    /// Copy an enclave string, or return null on failure or null input. Free the copy with the same allocator.
    rcutils_strdup: unsafe extern "C" fn(*const c_char, rcutils_allocator_t) -> *mut c_char = rcutils / c"rcutils_strdup";
    /// Obtain the standard ROS allocator and its callbacks.
    rcutils_get_default_allocator: unsafe extern "C" fn() -> rcutils_allocator_t = rcutils / c"rcutils_get_default_allocator";
    /// Set the current thread's ROS error text and source location.
    rcutils_set_error_state: unsafe extern "C" fn(*const c_char, *const c_char, usize) = rcutils / c"rcutils_set_error_state";
    /// Copy the current thread's formatted ROS error text.
    rcutils_get_error_string: unsafe extern "C" fn() -> rcutils_error_string_t = rcutils / c"rcutils_get_error_string";
    /// Clear the current thread's ROS error.
    rcutils_reset_error: unsafe extern "C" fn() = rcutils / c"rcutils_reset_error";
    /// Obtain the zero state of a serialized message buffer.
    rcutils_get_zero_initialized_uint8_array: unsafe extern "C" fn() -> rcutils_uint8_array_t = rcutils / c"rcutils_get_zero_initialized_uint8_array";
    /// Initialize a zero-state serialized message buffer.
    rcutils_uint8_array_init: unsafe extern "C" fn(*mut rcutils_uint8_array_t, usize, *const rcutils_allocator_t) -> rcutils_ret_t = rcutils / c"rcutils_uint8_array_init";
    /// Finalize a serialized message buffer initialized by rcutils.
    rcutils_uint8_array_fini: unsafe extern "C" fn(*mut rcutils_uint8_array_t) -> rcutils_ret_t = rcutils / c"rcutils_uint8_array_fini";
    /// Resize a serialized message buffer; previously obtained buffer pointers can become invalid.
    rcutils_uint8_array_resize: unsafe extern "C" fn(*mut rcutils_uint8_array_t, usize) -> rcutils_ret_t = rcutils / c"rcutils_uint8_array_resize";
    /// Initialize a zero-state string array for graph results.
    rcutils_string_array_init: unsafe extern "C" fn(*mut rcutils_string_array_t, usize, *const rcutils_allocator_t) -> rcutils_ret_t = rcutils / c"rcutils_string_array_init";
    /// Finalize a string array initialized by rcutils.
    rcutils_string_array_fini: unsafe extern "C" fn(*mut rcutils_string_array_t) -> rcutils_ret_t = rcutils / c"rcutils_string_array_fini";
}
