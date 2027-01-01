//! Init options, contexts, and starting and shutting down.

use std::ptr::null_mut;
use std::sync::atomic::{AtomicBool, Ordering};

use super::ffi::{Fail, IDENTIFIER, Result, ours, present, ros};
use super::module::{self, Module};
use super::sys::{self, rcutils_allocator_t, rmw_context_t, rmw_init_options_t, rmw_ret_t};

/// Our part of a `rmw_context_t`.
pub(crate) struct Context {
    /// `None` in a process that reiny did not start from a leaf.
    pub(crate) module: Option<&'static Module>,
    shut_down: AtomicBool,
}

impl Context {
    /// # Safety
    /// `context` is null or points to a context, zero-initialized or live.
    unsafe fn of<'a>(context: *const rmw_context_t) -> Result<&'a Self> {
        present(context, "context")?;
        // SAFETY: not null, and a context by the caller's word.
        let (identifier, ours_inside) =
            unsafe { ((*context).implementation_identifier, (*context).impl_) };
        present(identifier, "the implementation identifier of the context")?;
        ours(identifier, "context")?;
        present(ours_inside, "the inside of the context")?;
        // SAFETY: a context with our identifier was filled by `rmw_init`.
        Ok(unsafe { &*ours_inside.cast::<Self>() })
    }

    /// The context, if it has not been shut down.
    ///
    /// # Safety
    /// As for [`Context::of`].
    pub(crate) unsafe fn running<'a>(context: *const rmw_context_t) -> Result<&'a Self> {
        // SAFETY: passed on.
        let context = unsafe { Self::of(context)? };
        if context.shut_down.load(Ordering::SeqCst) {
            return Err(Fail::invalid("the context has been shut down"));
        }
        Ok(context)
    }
}

fn copy_allocator(allocator: &rcutils_allocator_t) -> Result<rcutils_allocator_t> {
    let copy = rcutils_allocator_t { ..*allocator };
    if copy.allocate.is_none() || copy.deallocate.is_none() || copy.reallocate.is_none() {
        return Err(Fail::invalid("the allocator is not valid"));
    }
    Ok(copy)
}

/// # Safety
/// `options` is null or points to init options.
unsafe fn initialized(options: *const rmw_init_options_t) -> Result<()> {
    present(options, "init options")?;
    // SAFETY: not null, and init options by the caller's word.
    let identifier = unsafe { (*options).implementation_identifier };
    present(
        identifier,
        "the implementation identifier of the init options",
    )?;
    ours(identifier, "init options")
}

/// Deep copy `from` into the zero-initialized `to`.
///
/// # Safety
/// `from` holds initialized options, and `to` is writable and holds nothing.
unsafe fn copy_options(from: *const rmw_init_options_t, to: *mut rmw_init_options_t) -> Result<()> {
    // INTERIM until reiny-rmw-sys offers the helpers of librmw.
    // SAFETY: the strings and peers are live with the options, and copied whole.
    unsafe {
        let from = &*from;
        let allocator = copy_allocator(&from.allocator)?;
        let duplicate = |bytes: *const u8, length: usize| -> Result<*mut u8> {
            if bytes.is_null() || length == 0 {
                return Ok(null_mut());
            }
            let copy: *mut u8 = allocator.allocate.map_or(null_mut(), |allocate| {
                allocate(length, allocator.state).cast()
            });
            present(copy, "memory")?;
            std::ptr::copy_nonoverlapping(bytes, copy, length);
            Ok(copy)
        };
        let text = |text: *mut std::ffi::c_char| -> Result<*mut std::ffi::c_char> {
            if text.is_null() {
                return Ok(null_mut());
            }
            let length = std::ffi::CStr::from_ptr(text).to_bytes_with_nul().len();
            Ok(duplicate(text.cast(), length)?.cast())
        };
        let peers = &from.discovery_options;
        let size = size_of::<sys::rmw_peer_address_t>() * peers.static_peers_count;
        to.write(rmw_init_options_t {
            security_options: sys::rmw_security_options_t {
                enforce_security: from.security_options.enforce_security,
                security_root_path: text(from.security_options.security_root_path)?,
            },
            discovery_options: sys::rmw_discovery_options_t {
                static_peers: duplicate(peers.static_peers.cast(), size)?.cast(),
                allocator: copy_allocator(&from.allocator)?,
                ..*peers
            },
            enclave: text(from.enclave)?,
            allocator: copy_allocator(&from.allocator)?,
            ..*from
        });
    }
    Ok(())
}

/// # Safety
/// `options` holds initialized options, which the caller gives up.
unsafe fn free_options(options: *mut rmw_init_options_t) -> Result<()> {
    // SAFETY: all three were allocated with this allocator.
    unsafe {
        let options = &*options;
        let Some(free) = options.allocator.deallocate else {
            return Err(Fail::invalid("the allocator is not valid"));
        };
        let state = options.allocator.state;
        free(options.enclave.cast(), state);
        free(options.security_options.security_root_path.cast(), state);
        free(options.discovery_options.static_peers.cast(), state);
    }
    Ok(())
}

exports! {
    fn rmw_init_options_init(
        options: *mut rmw_init_options_t,
        allocator: rcutils_allocator_t,
    ) -> rmw_ret_t {
        present(options, "init options")?;
        let inner = copy_allocator(&allocator)?;
        // SAFETY: not null and writable. Zero is the state that the header asks for.
        unsafe {
            if !(*options).implementation_identifier.is_null() {
                return Err(Fail::invalid("the init options are not zero-initialized"));
            }
            options.write(rmw_init_options_t {
                instance_id: 0,
                implementation_identifier: IDENTIFIER.as_ptr(),
                domain_id: sys::RMW_DEFAULT_DOMAIN_ID,
                security_options: sys::rmw_security_options_t {
                    enforce_security: sys::RMW_SECURITY_ENFORCEMENT_PERMISSIVE,
                    security_root_path: null_mut(),
                },
                localhost_only: sys::RMW_LOCALHOST_ONLY_DEFAULT,
                discovery_options: sys::rmw_discovery_options_t {
                    automatic_discovery_range: sys::RMW_AUTOMATIC_DISCOVERY_RANGE_NOT_SET,
                    static_peers: null_mut(),
                    static_peers_count: 0,
                    allocator: inner,
                },
                enclave: null_mut(),
                allocator,
                impl_: null_mut(),
            });
        }
        Ok(())
    }

    fn rmw_init_options_copy(
        from: *const rmw_init_options_t,
        to: *mut rmw_init_options_t,
    ) -> rmw_ret_t {
        present(to, "the destination")?;
        // SAFETY: null or init options, as the header asks for both.
        unsafe {
            initialized(from)?;
            if !(*to).implementation_identifier.is_null() {
                return Err(Fail::invalid("the destination is not zero-initialized"));
            }
            copy_options(from, to)
        }
    }

    fn rmw_init_options_fini(options: *mut rmw_init_options_t) -> rmw_ret_t {
        // SAFETY: null or init options, which the caller gives up with this call.
        unsafe {
            initialized(options)?;
            free_options(options)?;
            options.write(std::mem::zeroed());
        }
        Ok(())
    }

    fn rmw_init(options: *const rmw_init_options_t, context: *mut rmw_context_t) -> rmw_ret_t {
        present(context, "context")?;
        // SAFETY: null or init options, and a context, as the header asks for.
        unsafe {
            initialized(options)?;
            present((*options).enclave, "the enclave of the init options")?;
            if !(*context).implementation_identifier.is_null() {
                return Err(Fail::invalid("the context is not zero-initialized"));
            }
            if (*options).security_options.enforce_security
                == sys::RMW_SECURITY_ENFORCEMENT_ENFORCE
            {
                return Err(Fail::unsupported("security (SROS 2), which is enforced here"));
            }
        }
        // Before anything is opened: without it no message could be converted.
        ros()?;
        let inside = Box::new(Context {
            module: module::join()?,
            shut_down: AtomicBool::new(false),
        });
        // SAFETY: checked above. The context is filled only once nothing can fail any more.
        unsafe {
            let mut copy: rmw_init_options_t = std::mem::zeroed();
            copy_options(options, &raw mut copy)?;
            context.write(rmw_context_t {
                instance_id: (*options).instance_id,
                implementation_identifier: IDENTIFIER.as_ptr(),
                // The domain is that of the leaf; ROS_DOMAIN_ID separates nothing here.
                actual_domain_id: match (*options).domain_id {
                    sys::RMW_DEFAULT_DOMAIN_ID => 0,
                    domain => domain,
                },
                options: copy,
                impl_: Box::into_raw(inside).cast(),
            });
        }
        Ok(())
    }

    fn rmw_shutdown(context: *mut rmw_context_t) -> rmw_ret_t {
        // The module goes on: the node may initialize again, and may still be cleaning up.
        // SAFETY: null or a context.
        unsafe { Context::of(context)? }.shut_down.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn rmw_context_fini(context: *mut rmw_context_t) -> rmw_ret_t {
        // SAFETY: null or a context, which the caller gives up with this call.
        unsafe {
            if !Context::of(context)?.shut_down.load(Ordering::SeqCst) {
                return Err(Fail::invalid("the context has not been shut down"));
            }
            drop(Box::from_raw((*context).impl_.cast::<Context>()));
            let freed = free_options(&raw mut (*context).options);
            context.write(std::mem::zeroed());
            freed
        }
    }
}
