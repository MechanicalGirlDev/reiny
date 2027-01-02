//! Clients of services.

use std::ffi::{CString, c_char, c_void};
use std::sync::Arc;

use super::calls::{Calls, Types, Way, info};
use super::ffi::{Fail, IDENTIFIER, c_string, data, present, put, string};
use super::graph::Registration;
use super::module::Module;
use super::names::{Direction, Route};
use super::node::node;
use super::publisher::{because, route};
use super::qos;
use super::sys::{self, rmw_client_t, rmw_node_t, rmw_qos_profile_t, rmw_ret_t};
use super::waiting::{Listener, Waitable};

/// Always on the bus: no service inside the process has a client here.
pub(crate) struct Client {
    _graph: Option<Registration>,
    name: CString,
    qos: rmw_qos_profile_t,
    module: &'static Module,
    types: Types,
    /// All clients of the node for this service share it, and its order.
    out: Way,
    pub(crate) calls: Arc<Calls>,
}

handle!(rmw_client_t, Client, "client");

impl Client {
    /// What a wait set waits for.
    pub(crate) fn waitable(&self) -> Arc<dyn Waitable> {
        Arc::clone(&self.calls.answers) as _
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.calls.answers.fall_silent();
        let runtime = &self.module.runtime;
        runtime.spawn(Arc::clone(&self.calls).abandon());
    }
}

exports! {
    fn rmw_create_client(
        owner: *const rmw_node_t,
        support: *const sys::rosidl_service_type_support_t,
        name: *const c_char,
        asked: *const rmw_qos_profile_t,
    ) -> *mut rmw_client_t {
        present(support, "type support")?;
        present(asked, "qos profile")?;
        // SAFETY: not null, or checked by the function called; otherwise what the header asks.
        let (node, name, asked) =
            unsafe { (node(owner)?, string(name, "service name")?, &*asked) };
        let (Route::Port(port, contract), Some(module)) =
            (route(node, name, Direction::Call)?, node.module)
        else {
            return Err(Fail::error("a client needs a declared service"));
        };
        let qos = qos::of_service(asked, contract).map_err(because(name, port))?;
        // SAFETY: a live type support, which stays loaded as long as the node.
        let types = unsafe { Types::of(support)? };
        let (out, calls) = module.caller(port, types)
            .map_err(|error| because(name, port)(format!("{error:#}")))?;
        let graph = node.endpoint(name, Direction::Call, &qos, calls.gid);
        let client = Box::new(Client { _graph: graph, name: c_string(name)?, qos, module, types, out, calls });
        Ok(Box::into_raw(Box::new(rmw_client_t {
            implementation_identifier: IDENTIFIER.as_ptr(),
            service_name: client.name.as_ptr(),
            data: Box::into_raw(client).cast(),
        })))
    }

    fn rmw_destroy_client(owner: *mut rmw_node_t, client: *mut rmw_client_t) -> rmw_ret_t {
        // SAFETY: null or live, and the caller gives the client up with this call.
        unsafe {
            node(owner)?;
            data(client)?;
            drop(Box::from_raw(Box::from_raw(client).data.cast::<Client>()));
        }
        Ok(())
    }

    fn rmw_send_request(
        client: *const rmw_client_t,
        request: *const c_void,
        number: *mut i64,
    ) -> rmw_ret_t {
        // SAFETY: null or a live client.
        let client = unsafe { data(client)? };
        present(request, "ROS request")?;
        present(number, "sequence id")?;
        client.module.ensure_same_process()?;
        // SAFETY: a request of the type that this client was created with; the other is writable.
        unsafe {
            let payload = client.types.request.encode(request)?;
            put(number, "sequence id", client.calls.send(&client.out, payload)?)
        }
    }

    fn rmw_take_response(
        client: *const rmw_client_t,
        header: *mut sys::rmw_service_info_t,
        response: *mut c_void,
        taken: *mut bool,
    ) -> rmw_ret_t {
        // SAFETY: null or a live client.
        let client = unsafe { data(client)? };
        present(header, "response header")?;
        present(response, "ROS response")?;
        // SAFETY: null or writable.
        unsafe { put(taken, "taken", false)? };
        while let Some((number, payload, received)) = client.calls.answers.pop() {
            // SAFETY: a response of the type that this client was created with.
            match unsafe { client.types.response.decode(&payload, response) } {
                // SAFETY: both are not null and writable.
                Ok(()) => unsafe {
                    put(header, "response header", info(number, client.calls.gid, received))?;
                    return put(taken, "taken", true);
                },
                Err(fail) => {
                    tracing::warn!(service = ?client.name, "skipping an answer: {}", fail.text);
                }
            }
        }
        Ok(())
    }

    fn rmw_client_set_on_new_response_callback(
        client: *mut rmw_client_t,
        call: sys::rmw_event_callback_t,
        argument: *const c_void,
    ) -> rmw_ret_t {
        // SAFETY: null or a live client; the function stays callable until it is replaced.
        unsafe { data(client)?.calls.answers.listen(Listener::new(call, argument)) };
        Ok(())
    }

    fn rmw_service_server_is_available(
        owner: *const rmw_node_t,
        client: *const rmw_client_t,
        available: *mut bool,
    ) -> rmw_ret_t {
        // SAFETY: null or live.
        let client = unsafe {
            node(owner)?;
            data(client)?
        };
        let servers = client.module.count_servers(client.name.to_str().unwrap_or_default());
        // SAFETY: null or writable.
        unsafe { put(available, "is_available", servers > 0) }
    }

    fn rmw_client_request_publisher_get_actual_qos(
        client: *const rmw_client_t,
        to: *mut rmw_qos_profile_t,
    ) -> rmw_ret_t {
        // SAFETY: null or a live client, and null or writable.
        unsafe { put(to, "qos", qos::copy(&data(client)?.qos)) }
    }

    fn rmw_client_response_subscription_get_actual_qos(
        client: *const rmw_client_t,
        to: *mut rmw_qos_profile_t,
    ) -> rmw_ret_t {
        // SAFETY: null or a live client, and null or writable.
        unsafe { put(to, "qos", qos::copy(&data(client)?.qos)) }
    }
}
