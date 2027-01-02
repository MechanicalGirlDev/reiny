//! The C boundary: errors, handles and the frame that every exported function runs in.

use std::ffi::{CStr, CString, c_char, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::OnceLock;

use reiny_rmw_sys::{RosFunctions, RosLibrary};

use super::sys;

pub(crate) static IDENTIFIER: &CStr = c"rmw_reiny";

/// Why a function failed: the code it returns and the text ROS shows.
#[derive(Debug)]
pub(crate) struct Fail {
    pub(crate) code: sys::rmw_ret_t,
    pub(crate) text: String,
}

pub(crate) type Result<T> = std::result::Result<T, Fail>;

impl Fail {
    pub(crate) fn error(text: impl Into<String>) -> Self {
        Self {
            code: sys::RMW_RET_ERROR,
            text: text.into(),
        }
    }

    pub(crate) fn invalid(text: impl Into<String>) -> Self {
        Self {
            code: sys::RMW_RET_INVALID_ARGUMENT,
            text: text.into(),
        }
    }

    pub(crate) fn unsupported(what: &str) -> Self {
        Self {
            code: sys::RMW_RET_UNSUPPORTED,
            text: format!("rmw_reiny does not support {what}"),
        }
    }
}

impl From<anyhow::Error> for Fail {
    fn from(error: anyhow::Error) -> Self {
        Self::error(format!("{error:#}"))
    }
}

type SetError = unsafe extern "C" fn(*const c_char, *const c_char, usize);
type ResetError = unsafe extern "C" fn();

/// The error text of this thread. Looked up apart from [`ros`], so that a missing
/// `rmw_fastrtps_cpp` can be reported.
fn errors() -> Option<(SetError, ResetError)> {
    static ERRORS: OnceLock<Option<(SetError, ResetError)>> = OnceLock::new();
    *ERRORS.get_or_init(|| {
        // SAFETY: the library is the one that the calling ROS process already runs on, and both
        // functions have these signatures in its headers.
        unsafe {
            let library = RosLibrary::open("librcutils.so").ok()?;
            Some((
                library.symbol(c"rcutils_set_error_state").ok()?,
                library.symbol(c"rcutils_reset_error").ok()?,
            ))
        }
    })
}

/// The error that a ROS function left behind, if there is one.
pub(crate) fn error_text() -> Option<String> {
    let ros = ros().ok()?;
    // SAFETY: it copies the error state of this thread into a C string.
    let text = unsafe {
        let text = (ros.rcutils_get_error_string)();
        CStr::from_ptr(text.str_.as_ptr())
            .to_string_lossy()
            .into_owned()
    };
    (text != "error not set").then_some(text)
}

/// Forget the error that a ROS function left behind.
pub(crate) fn reset_error() {
    if let Some((_, reset)) = errors() {
        // SAFETY: it only clears the error state of this thread.
        unsafe { reset() };
    }
}

fn set_error(text: &str) {
    let text = CString::new(text.replace('\0', " ")).unwrap_or_default();
    if let Some((set, reset)) = errors() {
        // SAFETY: both only use the error state of this thread, and the strings are copied.
        unsafe {
            reset();
            set(text.as_ptr(), IDENTIFIER.as_ptr(), 0);
        }
    }
}

/// The functions of the installed ROS, loaded once.
pub(crate) fn ros() -> Result<&'static RosFunctions> {
    static ROS: OnceLock<std::result::Result<RosFunctions, String>> = OnceLock::new();
    ROS.get_or_init(|| {
        // SAFETY: the library path is that of the calling ROS process, whose libraries the user
        // chose by sourcing them.
        let running = unsafe { sys::running() }.map_err(|error| error.to_string())?;
        if running != sys::BUILT_FOR {
            let built_for = sys::BUILT_FOR;
            return Err(format!(
                "this rmw_reiny was built for ROS 2 {built_for}, and the installed ROS is {running}"
            ));
        }
        // SAFETY: as above, and this build is for that distribution.
        unsafe { RosFunctions::load() }.map_err(|error| {
            format!("rmw_reiny converts messages with the installed rmw_fastrtps_cpp: {error}")
        })
    })
    .as_ref()
    .map_err(Fail::error)
}

/// What an exported function returns to C.
pub(crate) trait Returned {
    type Value;
    fn done(value: Self::Value) -> Self;
    fn failed(code: sys::rmw_ret_t) -> Self;
}

impl Returned for sys::rmw_ret_t {
    type Value = ();
    fn done((): ()) -> Self {
        sys::RMW_RET_OK
    }
    fn failed(code: sys::rmw_ret_t) -> Self {
        code
    }
}

impl<T> Returned for *mut T {
    type Value = Self;
    fn done(value: Self) -> Self {
        value
    }
    fn failed(_: sys::rmw_ret_t) -> Self {
        std::ptr::null_mut()
    }
}

impl<T> Returned for *const T {
    type Value = Self;
    fn done(value: Self) -> Self {
        value
    }
    fn failed(_: sys::rmw_ret_t) -> Self {
        std::ptr::null()
    }
}

/// Run the body of an exported function: no panic leaves it, and a failure sets the error text.
pub(crate) fn run<R: Returned>(function: &str, body: impl FnOnce() -> Result<R::Value>) -> R {
    let fail = match catch_unwind(AssertUnwindSafe(body)) {
        Ok(Ok(value)) => return R::done(value),
        Ok(Err(fail)) => fail,
        Err(_) => Fail::error("internal error (panic)"),
    };
    // That nothing came in time is an answer of a wait, and has no text.
    if !fail.text.is_empty() {
        let text = format!("{function}: {}", fail.text);
        // A panic here (out of memory) must not cross into C either.
        let _ = catch_unwind(AssertUnwindSafe(|| {
            // rcl replaces the text of a subscription by one of its own ("invalid allocator"),
            // so what was refused is in the log too.
            if function.starts_with("rmw_create_") {
                tracing::error!("{text}");
            }
            set_error(&text);
        }));
    }
    R::failed(fail.code)
}

/// Define exported functions. Each is checked against the declaration made from the ROS headers.
macro_rules! exports {
    ($($(#[$doc:meta])* fn $name:ident($($arg:ident: $ty:ty),* $(,)?) -> $ret:ty $body:block)+) => {$(
        const _: unsafe extern "C" fn($($ty),*) -> $ret = $crate::linux::sys::$name;
        $(#[$doc])*
        #[unsafe(no_mangle)]
        unsafe extern "C" fn $name($($arg: $ty),*) -> $ret {
            $crate::linux::ffi::run(stringify!($name), move || $body)
        }
    )+};
}

/// A C handle that this library made: its identifier, and our data behind it.
///
/// # Safety
/// `parts` reads the two fields of a live handle, and every handle with our identifier was made
/// with a `data` that points to a `Data`.
pub(crate) unsafe trait Handle: Sized {
    type Data;
    const NAME: &'static str;

    /// # Safety
    /// `this` points to a live handle.
    unsafe fn parts(this: *const Self) -> (*const c_char, *mut c_void);
}

macro_rules! handle {
    ($handle:ty, $data:ty, $name:literal) => {
        // SAFETY: the fields are read through the pointer, and all handles of this kind are made
        // in this module, with this data.
        unsafe impl $crate::linux::ffi::Handle for $handle {
            type Data = $data;
            const NAME: &'static str = $name;
            unsafe fn parts(this: *const Self) -> (*const std::ffi::c_char, *mut std::ffi::c_void) {
                // SAFETY: the caller passes a live handle.
                unsafe { ((*this).implementation_identifier, (*this).data.cast()) }
            }
        }
    };
}

/// Our data behind `handle`, after the checks that the ROS headers ask for.
///
/// # Safety
/// `handle` is null or points to a live handle of this type, which outlives `'a`.
pub(crate) unsafe fn data<'a, H: Handle>(handle: *const H) -> Result<&'a H::Data> {
    if handle.is_null() {
        return Err(Fail::invalid(format!("{} is null", H::NAME)));
    }
    // SAFETY: not null, and live by the caller's word.
    let (identifier, data) = unsafe { H::parts(handle) };
    ours(identifier, H::NAME)?;
    if data.is_null() {
        return Err(Fail::invalid(format!("{} is not initialized", H::NAME)));
    }
    // SAFETY: a handle with our identifier carries our data, which lives as long as the handle.
    Ok(unsafe { &*data.cast::<H::Data>() })
}

/// Check the implementation identifier of a handle.
pub(crate) fn ours(identifier: *const c_char, what: &str) -> Result<()> {
    if std::ptr::eq(identifier, IDENTIFIER.as_ptr()) {
        return Ok(());
    }
    Err(Fail {
        code: sys::RMW_RET_INCORRECT_RMW_IMPLEMENTATION,
        text: format!("{what} belongs to another RMW implementation"),
    })
}

/// # Safety
/// `text` is null or a C string that outlives `'a`.
pub(crate) unsafe fn string<'a>(text: *const c_char, what: &str) -> Result<&'a str> {
    if text.is_null() {
        return Err(Fail::invalid(format!("{what} is null")));
    }
    // SAFETY: not null, and a C string by the caller's word.
    unsafe { CStr::from_ptr(text) }
        .to_str()
        .map_err(|_| Fail::invalid(format!("{what} is not UTF-8")))
}

/// Write a result that C asked for.
///
/// # Safety
/// `to` is null or valid for writing a `T`.
pub(crate) unsafe fn put<T>(to: *mut T, what: &str, value: T) -> Result<()> {
    present(to, what)?;
    // SAFETY: not null, and writable by the caller's word. Nothing is dropped: what was there
    // is C's, and may be uninitialized.
    unsafe { to.write(value) };
    Ok(())
}

pub(crate) fn present<T: ?Sized>(pointer: *const T, what: &str) -> Result<()> {
    if pointer.is_null() {
        return Err(Fail::invalid(format!("{what} is null")));
    }
    Ok(())
}

pub(crate) fn c_string(text: &str) -> Result<CString> {
    CString::new(text).map_err(|_| Fail::invalid("a name with a NUL character"))
}
