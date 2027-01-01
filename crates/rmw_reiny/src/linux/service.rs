//! Services. Those that every node offers by itself work inside the process, where no request
//! arrives. Declared services are the next part: a service then holds a reiny RPC server and a
//! queue of requests, as a subscription holds its input, and a client the same for replies.

use std::ffi::{CString, c_char, c_void};
use std::sync::Once;

use super::ffi::{Fail, IDENTIFIER, c_string, data, present, put, string};
use super::module::Module;
use super::names;
use super::node::node;
use super::qos;
use super::sys::{self, rmw_client_t, rmw_node_t, rmw_qos_profile_t, rmw_ret_t, rmw_service_t};

pub(crate) struct Service {
    name: CString,
    qos: rmw_qos_profile_t,
}

handle!(rmw_service_t, Service, "service");

pub(crate) fn say_what_stays_inside(module: Option<&Module>) {
    static SAID: Once = Once::new();
    if let Some(module) = module {
        SAID.call_once(|| {
            tracing::info!(
                "leaf `{}`: /rosout, /parameter_events and the parameter and type description \
                 services of its nodes stay inside this process, unless `ros` lists them",
                module.settings.name
            );
        });
    }
}

exports! {
    fn rmw_create_service(
        owner: *const rmw_node_t,
        support: *const sys::rosidl_service_type_support_t,
        name: *const c_char,
        asked: *const rmw_qos_profile_t,
    ) -> *mut rmw_service_t {
        present(support, "type support")?;
        present(asked, "qos profile")?;
        // SAFETY: not null, or checked by the function called; otherwise what the header asks.
        let (node, name, asked) =
            unsafe { (node(owner)?, string(name, "service name")?, &*asked) };
        if !names::is_full_name(name) {
            return Err(Fail::invalid(format!("invalid service name `{name}`")));
        }
        let leaf = node.module.map(|module| &module.settings);
        names::service(leaf, &node.path, name).map_err(Fail::error)?;
        say_what_stays_inside(node.module);
        let service = Box::new(Service {
            name: c_string(name)?,
            qos: qos::inside(asked),
        });
        Ok(Box::into_raw(Box::new(rmw_service_t {
            implementation_identifier: IDENTIFIER.as_ptr(),
            service_name: service.name.as_ptr(),
            data: Box::into_raw(service).cast(),
        })))
    }

    fn rmw_destroy_service(owner: *mut rmw_node_t, service: *mut rmw_service_t) -> rmw_ret_t {
        // SAFETY: null or live, and the caller gives the service up with this call.
        unsafe {
            node(owner)?;
            data(service)?;
            drop(Box::from_raw(Box::from_raw(service).data.cast::<Service>()));
        }
        Ok(())
    }

    fn rmw_take_request(
        service: *const rmw_service_t,
        header: *mut sys::rmw_service_info_t,
        request: *mut c_void,
        taken: *mut bool,
    ) -> rmw_ret_t {
        // SAFETY: null or a live service.
        unsafe { data(service)? };
        present(header, "request header")?;
        present(request, "ROS request")?;
        // SAFETY: null or writable.
        unsafe { put(taken, "taken", false) }
    }

    fn rmw_service_request_subscription_get_actual_qos(
        service: *const rmw_service_t,
        to: *mut rmw_qos_profile_t,
    ) -> rmw_ret_t {
        // SAFETY: null or a live service, and null or writable.
        unsafe { put(to, "qos", qos::copy(&data(service)?.qos)) }
    }

    fn rmw_service_response_publisher_get_actual_qos(
        service: *const rmw_service_t,
        to: *mut rmw_qos_profile_t,
    ) -> rmw_ret_t {
        // SAFETY: null or a live service, and null or writable.
        unsafe { put(to, "qos", qos::copy(&data(service)?.qos)) }
    }

    fn rmw_create_client(
        owner: *const rmw_node_t,
        _support: *const sys::rosidl_service_type_support_t,
        name: *const c_char,
        _asked: *const rmw_qos_profile_t,
    ) -> *mut rmw_client_t {
        // SAFETY: null or live, and null or a C string.
        let (node, name) = unsafe { (node(owner)?, string(name, "service name")?) };
        let leaf = node.module.map(|module| &module.settings);
        Err(Fail::error(names::undeclared(leaf, "service", name)))
    }
}
