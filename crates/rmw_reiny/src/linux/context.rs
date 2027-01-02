//! Init options, contexts, and starting and shutting down.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::ffi::{Fail, IDENTIFIER, Result, ours, present, reset_error, ros};
use super::graph::Graph;
use super::module::{self, Module};
use super::sys::{self, rcutils_allocator_t, rmw_context_t, rmw_init_options_t, rmw_ret_t};

/// Our part of a `rmw_context_t`.
pub(crate) struct Context {
    /// `None` in a process that reiny did not start from a leaf.
    pub(crate) module: Option<&'static Module>,
    pub(super) terminal_graph: Arc<Graph>,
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

/// Pass on what a helper of ROS returned, which has set its own error text.
fn helped(code: rmw_ret_t, what: &str) -> Result<()> {
    if code == sys::RMW_RET_OK {
        return Ok(());
    }
    reset_error();
    Err(Fail {
        code,
        text: format!("ROS cannot {what}"),
    })
}

/// A deep copy of initialized options.
///
/// # Safety
/// `from` holds initialized options.
unsafe fn copy_options(from: *const rmw_init_options_t) -> Result<rmw_init_options_t> {
    let ros = ros()?;
    // SAFETY: the helpers are those of the installed ROS. Each part is copied with the allocator
    // that later frees it, and what was copied is freed if a later part fails.
    unsafe {
        let mut allocator = copy_allocator(&(*from).allocator)?;
        let mut to = rmw_init_options_t {
            security_options: (ros.rmw_get_zero_initialized_security_options)(),
            discovery_options: (ros.rmw_get_zero_initialized_discovery_options)(),
            enclave: std::ptr::null_mut(),
            allocator: copy_allocator(&allocator)?,
            ..from.read()
        };
        let copied = (|| {
            let security = &raw const (*from).security_options;
            let to_security = &raw mut to.security_options;
            helped(
                (ros.rmw_security_options_copy)(security, &raw const allocator, to_security),
                "copy the security options",
            )?;
            let discovery = &raw const (*from).discovery_options;
            let to_discovery = &raw mut to.discovery_options;
            helped(
                (ros.rmw_discovery_options_copy)(discovery, &raw mut allocator, to_discovery),
                "copy the discovery options",
            )?;
            if !(*from).enclave.is_null() {
                to.enclave = (ros.rcutils_strdup)((*from).enclave, copy_allocator(&allocator)?);
                present(to.enclave, "the copy of the enclave")?;
            }
            Ok(())
        })();
        if let Err(fail) = copied {
            let _ = free_options(&raw mut to);
            return Err(fail);
        }
        Ok(to)
    }
}

/// Free what the options hold and leave them zero-initialized.
///
/// # Safety
/// `options` holds initialized options, which the caller gives up.
unsafe fn free_options(options: *mut rmw_init_options_t) -> Result<()> {
    let ros = ros()?;
    // SAFETY: each part was allocated with the allocator of the options.
    unsafe {
        let allocator = copy_allocator(&(*options).allocator)?;
        if let Some(free) = allocator.deallocate {
            free((*options).enclave.cast(), allocator.state);
        }
        let security = &raw mut (*options).security_options;
        let security = (ros.rmw_security_options_fini)(security, &raw const allocator);
        // Options that were copied from none have no allocator of their own.
        let discovery = &raw mut (*options).discovery_options;
        let discovery = if (*discovery).static_peers.is_null() {
            sys::RMW_RET_OK
        } else {
            (ros.rmw_discovery_options_fini)(discovery)
        };
        options.write((ros.rmw_get_zero_initialized_init_options)());
        helped(security, "free the security options")?;
        helped(discovery, "free the discovery options")
    }
}

exports! {
    fn rmw_init_options_init(
        options: *mut rmw_init_options_t,
        allocator: rcutils_allocator_t,
    ) -> rmw_ret_t {
        present(options, "init options")?;
        let mut allocator = copy_allocator(&allocator)?;
        let ros = ros()?;
        // SAFETY: not null and writable, and the helpers are those of the installed ROS.
        unsafe {
            if !(*options).implementation_identifier.is_null() {
                return Err(Fail::invalid("the init options are not zero-initialized"));
            }
            let mut discovery_options = (ros.rmw_get_zero_initialized_discovery_options)();
            let discovery = &raw mut discovery_options;
            helped(
                (ros.rmw_discovery_options_init)(discovery, 0, &raw mut allocator),
                "initialize the discovery options",
            )?;
            options.write(rmw_init_options_t {
                implementation_identifier: IDENTIFIER.as_ptr(),
                domain_id: sys::RMW_DEFAULT_DOMAIN_ID,
                security_options: (ros.rmw_get_default_security_options)(),
                discovery_options,
                allocator,
                ..(ros.rmw_get_zero_initialized_init_options)()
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
            to.write(copy_options(from)?);
        }
        Ok(())
    }

    fn rmw_init_options_fini(options: *mut rmw_init_options_t) -> rmw_ret_t {
        // SAFETY: null or init options, which the caller gives up with this call.
        unsafe {
            initialized(options)?;
            free_options(options)
        }
    }

    fn rmw_init(options: *const rmw_init_options_t, context: *mut rmw_context_t) -> rmw_ret_t {
        present(context, "context")?;
        // SAFETY: null or init options, and a context, as the header asks for. The context is
        // filled only once nothing can fail any more.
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
            // Before the module starts: without them no message could be converted.
            ros()?;
            let module = module::join()?;
            let inside = Box::new(Context {
                module,
                terminal_graph: Arc::new(if module.is_none() { Graph::terminal()? } else { Graph::default() }),
                shut_down: AtomicBool::new(false),
            });
            context.write(rmw_context_t {
                instance_id: (*options).instance_id,
                implementation_identifier: IDENTIFIER.as_ptr(),
                // The domain is that of the leaf; ROS_DOMAIN_ID separates nothing here.
                actual_domain_id: match (*options).domain_id {
                    sys::RMW_DEFAULT_DOMAIN_ID => 0,
                    domain => domain,
                },
                options: copy_options(options)?,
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
        // SAFETY: null or a context, which the caller gives up with this call. All-zero bytes
        // are the zero-initialized context of ROS.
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
