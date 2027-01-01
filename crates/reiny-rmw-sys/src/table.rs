use crate::{
    LoadError, RosLibrary,
    jazzy::{
        rcutils_allocator_t, rcutils_error_string_t, rcutils_ret_t, rcutils_string_array_t,
        rcutils_uint8_array_t, rmw_ret_t, rmw_serialized_message_t, rosidl_message_type_support_t,
    },
};
use std::ffi::{c_char, c_void};

// Keep the exported pointer type and the typed lookup in one declaration.
macro_rules! table {
    ([$fastdds:ident, $rcutils:ident] $($(#[$doc:meta])* $name:ident: $signature:ty = $library:ident / $symbol:literal;)+) => {
        /// External functions used by a Jazzy RMW implementation. The library keeps ownership
        /// of returned pointers unless the upstream function documents a transfer.
        pub struct RosFunctions {
            $($(#[$doc])* pub $name: $signature,)+
        }

        impl RosFunctions {
            /// Load Fast DDS serialization and the rcutils helpers from a sourced ROS 2 Jazzy
            /// installation. No ROS context is created. Load once and reuse the table.
            ///
            /// # Safety
            /// The loader must resolve trusted Jazzy libraries for the current platform and
            /// ABI. All transitive libraries must also be trusted, including their initializers.
            pub unsafe fn load() -> Result<Self, LoadError> {
                // SAFETY: the caller vouches for the ROS installation and search path.
                let $fastdds = unsafe { RosLibrary::open("librmw_fastrtps_cpp.so")? };
                // SAFETY: the caller vouches for the ROS installation and search path.
                let $rcutils = unsafe { RosLibrary::open("librcutils.so")? };
                Ok(Self {
                    $(
                        // SAFETY: this symbol and pointer type match the Jazzy header;
                        // the caller vouches for the resolved libraries' ABI.
                        $name: unsafe { $library.symbol::<$signature>($symbol)? },
                    )+
                })
            }
        }

        // Compile-time signature checks against bindgen's declarations from the headers.
        // Unused constants do not link to ROS.
        $(const _: $signature = crate::jazzy::$name;)+
    };
}

table! {
    [fastdds, rcutils]
    /// Encode a ROS message as CDR using the supplied type support.
    rmw_serialize: unsafe extern "C" fn(*const c_void, *const rosidl_message_type_support_t, *mut rmw_serialized_message_t) -> rmw_ret_t = fastdds / c"rmw_serialize";
    /// Decode CDR into an initialized ROS message using the supplied type support.
    rmw_deserialize: unsafe extern "C" fn(*const rmw_serialized_message_t, *const rosidl_message_type_support_t, *mut c_void) -> rmw_ret_t = fastdds / c"rmw_deserialize";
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
