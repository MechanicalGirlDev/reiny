//! Services. One that the leaf declares takes the requests of a reiny RPC port. Those that every
//! node offers by itself and the leaf does not declare work inside the process, where no request
//! arrives.

use std::ffi::{CString, c_char, c_void};
use std::sync::{Arc, Once};

use super::calls::{Requests, ServerPort, Types, info};
use super::ffi::{Fail, IDENTIFIER, c_string, data, present, put, string};
use super::graph::Registration;
use super::module::Module;
use super::names::{Direction, Route};
use super::node::node;
use super::ports::{Gid, gid};
use super::publisher::{because, route};
use super::qos;
use super::sys::{self, rmw_node_t, rmw_qos_profile_t, rmw_ret_t, rmw_service_t};
use super::waiting::{Listener, Waitable};

pub(crate) struct Service {
    _graph: Option<Registration>,
    name: CString,
    qos: rmw_qos_profile_t,
    /// `None` for a service that stays inside the process.
    bus: Option<Serving>,
}

struct Serving {
    module: &'static Module,
    types: Types,
    port: Arc<ServerPort>,
    requests: Arc<Requests>,
    /// Stands for every caller: reiny does not say who asks.
    callers: Gid,
}

handle!(rmw_service_t, Service, "service");

impl Service {
    /// What a wait set waits for, if anything can arrive.
    pub(crate) fn waitable(&self) -> Option<Arc<dyn Waitable>> {
        Some(Arc::clone(&self.bus.as_ref()?.requests.next) as _)
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        self.requests.next.fall_silent();
        self.port.leave(self.module);
    }
}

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
        let (qos, bus) = match (route(node, name, Direction::Serve)?, node.module) {
            (Route::Port(port, contract), Some(module)) => {
                let qos = qos::of_service(asked, contract).map_err(because(name, port))?;
                // SAFETY: a live type support, which stays loaded as long as the node.
                let types = unsafe { Types::of(support)? };
                let (served, requests) = module.serve(port, types)
                    .map_err(|error| because(name, port)(format!("{error:#}")))?;
                let callers = gid(&module.bindings.endpoint_namespace, &format!("{port}/callers"));
                (qos, Some(Serving { module, types, port: served, requests, callers }))
            }
            _ => (qos::inside(asked), None),
        };
        let graph = bus.as_ref().and_then(|_| node.endpoint(name, Direction::Serve, &qos, gid(&node.path, name)));
        let service = Box::new(Service { _graph: graph, name: c_string(name)?, qos, bus });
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
        let service = unsafe { data(service)? };
        present(header, "request header")?;
        present(request, "ROS request")?;
        // SAFETY: null or writable.
        unsafe { put(taken, "taken", false)? };
        let Some(bus) = &service.bus else {
            return Ok(());
        };
        let Some((asked, received)) = bus.requests.pop() else {
            return Ok(());
        };
        // SAFETY: a request of the type that this service was created with.
        if let Err(fail) = unsafe { bus.types.request.decode(asked.payload(), request) } {
            tracing::warn!(service = ?service.name, "refusing a request: {}", fail.text);
            bus.module.runtime.spawn(asked.reply_err(fail.text));
            return Ok(());
        }
        let number = bus.requests.take(bus.module, asked);
        // SAFETY: both are not null and writable.
        unsafe {
            put(header, "request header", info(number, bus.callers, received))?;
            put(taken, "taken", true)
        }
    }

    fn rmw_service_set_on_new_request_callback(
        service: *mut rmw_service_t,
        call: sys::rmw_event_callback_t,
        argument: *const c_void,
    ) -> rmw_ret_t {
        // SAFETY: null or a live service; the function stays callable until it is replaced.
        if let (Some(bus), to) = unsafe { (&data(service)?.bus, Listener::new(call, argument)) } {
            bus.requests.next.listen(to);
        }
        Ok(())
    }

    fn rmw_send_response(
        service: *const rmw_service_t,
        header: *mut sys::rmw_request_id_t,
        response: *mut c_void,
    ) -> rmw_ret_t {
        // SAFETY: null or a live service.
        let service = unsafe { data(service)? };
        present(header, "request header")?;
        present(response, "ROS response")?;
        // SAFETY: not null, and a header that a request was taken with.
        let number = unsafe { (*header).sequence_number };
        let bus = service.bus.as_ref();
        let (asked, known) = bus.map_or((None, false), |bus| bus.requests.answered(number));
        let (Some(bus), Some(asked)) = (bus, asked) else {
            let text = format!("no request {number} waits for an answer");
            // The client libraries warn of a timeout, and end the node for an error.
            let code = if known { sys::RMW_RET_TIMEOUT } else { sys::RMW_RET_ERROR };
            return Err(Fail { code, text });
        };
        bus.module.ensure_same_process()?;
        // SAFETY: a response of the type that this service was created with.
        match unsafe { bus.types.response.encode(response) } {
            Ok(payload) => {
                bus.module.runtime.spawn(async move {
                    if let Err(error) = asked.reply(payload).await {
                        tracing::warn!("cannot send an answer: {error:#}");
                    }
                });
                Ok(())
            }
            Err(fail) => {
                // The request was carried out: a reiny client gets to know that and why.
                bus.module.runtime.spawn(asked.reply_err(fail.text.clone()));
                Err(fail)
            }
        }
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
}
