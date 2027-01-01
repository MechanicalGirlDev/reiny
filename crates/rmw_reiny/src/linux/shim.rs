//! Calls into the C++ of ROS, through `shim.cpp`: what it throws arrives here as a text.
//!
//! These are all: the two conversions of `rmw_fastrtps_cpp` and the lookup of a type support. The
//! other functions that are called are C, from `librmw` and `librcutils`. Loading the libraries
//! runs their C++ initializers, as in every ROS process, where a throw ends the process too.

use std::ffi::{CStr, c_char, c_void};

use super::sys::{rmw_ret_t, rosidl_message_type_support_t as TypeSupport};

unsafe extern "C" {
    fn rmw_reiny_convert(
        function: *const c_void,
        from: *const c_void,
        support: *const TypeSupport,
        to: *mut c_void,
        result: *mut rmw_ret_t,
        what: *mut c_char,
        size: usize,
    ) -> bool;
    fn rmw_reiny_find(
        function: *const c_void,
        support: *const TypeSupport,
        identifier: *const c_char,
        found: *mut *const TypeSupport,
        what: *mut c_char,
        size: usize,
    ) -> bool;
}

/// The result of `call`, or the text of what it caught.
fn caught<T>(
    mut result: T,
    call: impl FnOnce(&mut T, *mut c_char, usize) -> bool,
) -> Result<T, String> {
    let mut what: [c_char; 512] = [0; 512];
    if call(&mut result, what.as_mut_ptr(), what.len()) {
        // SAFETY: `snprintf` has ended the text within the buffer.
        let what = unsafe { CStr::from_ptr(what.as_ptr()) };
        return Err(what.to_string_lossy().into_owned());
    }
    Ok(result)
}

/// Call `rmw_serialize` or `rmw_deserialize`.
///
/// # Safety
/// `function` is one of them, and the rest are its arguments as the ROS header asks for them.
pub(crate) unsafe fn convert(
    function: *const c_void,
    from: *const c_void,
    support: *const TypeSupport,
    to: *mut c_void,
) -> Result<rmw_ret_t, String> {
    // SAFETY: passed on; the other pointers are those of `caught`.
    caught(0, |result, what, size| unsafe {
        rmw_reiny_convert(function, from, support, to, result, what, size)
    })
}

/// Call the lookup function of a type support.
///
/// # Safety
/// `function` is that of `support`, a live handle.
pub(crate) unsafe fn find(
    function: *const c_void,
    support: *const TypeSupport,
    identifier: &CStr,
) -> Result<*const TypeSupport, String> {
    // SAFETY: as in `convert`.
    caught(std::ptr::null(), |found, what, size| unsafe {
        rmw_reiny_find(function, support, identifier.as_ptr(), found, what, size)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    unsafe extern "C" {
        /// `std::__throw_out_of_range(const char *)` of libstdc++.
        #[link_name = "_ZSt20__throw_out_of_rangePKc"]
        fn throw(what: *const c_char);
    }

    #[test]
    fn what_is_thrown_arrives_as_a_text() {
        let (throw, text) = (throw as *const c_void, c"too long");
        let null = std::ptr::null_mut();
        // SAFETY: `throw` reads its first argument only, a C string, and never returns.
        let (converted, found) = unsafe {
            (
                convert(throw, text.as_ptr().cast(), null, null.cast()),
                find(throw, text.as_ptr().cast(), c"any"),
            )
        };
        assert_eq!(converted, Err("too long".into()));
        assert_eq!(found, Err("too long".into()));
    }
}
