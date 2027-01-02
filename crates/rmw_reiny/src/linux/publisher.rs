//! Publishers.

use std::ffi::{CString, c_char, c_void};
use std::sync::Arc;

use super::ffi::{Fail, IDENTIFIER, Result, c_string, data, ours, present, put, string};
use super::graph::Registration;
use super::message::{Message, bytes};
use super::module::Module;
use super::names::{self, Direction, Route};
use super::node::{Node, node};
use super::open;
use super::ports::{Gid, Output, gid};
use super::qos;
use super::sys::{self, rmw_gid_t, rmw_node_t, rmw_publisher_t, rmw_qos_profile_t, rmw_ret_t};

pub(crate) struct Publisher {
    _graph: Option<Registration>,
    topic: CString,
    qos: rmw_qos_profile_t,
    gid: Gid,
    /// `None` for a topic that stays inside the process.
    bus: Option<(&'static Module, Message, Sending)>,
}

enum Sending {
    Declared(Arc<Output>),
    Open(open::Writer),
}

handle!(rmw_publisher_t, Publisher, "publisher");

/// Check the name and say where the topic or service leads, for all four kinds of endpoint.
pub(crate) fn route<'a>(node: &'a Node, name: &str, direction: Direction) -> Result<Route<'a>> {
    if !names::is_full_name(name) {
        return Err(Fail::invalid(format!("invalid name `{name}`")));
    }
    let leaf = node.module.map(Module::leaf);
    let route = names::route(leaf, &node.path, name, direction).map_err(Fail::error)?;
    if route == Route::Local {
        super::service::say_what_stays_inside(node.module);
    }
    Ok(route)
}

pub(crate) fn no_unique_flow(
    asked: sys::rmw_unique_network_flow_endpoints_requirement_t,
) -> Result<()> {
    if asked == sys::RMW_UNIQUE_NETWORK_FLOW_ENDPOINTS_STRICTLY_REQUIRED {
        return Err(Fail::unsupported("unique network flow endpoints"));
    }
    Ok(())
}

pub(crate) fn because<E: std::fmt::Display>(name: &str, port: &str) -> impl Fn(E) -> Fail {
    move |why| Fail::error(format!("`{name}`, port `{port}`: {why}"))
}

exports! {
    fn rmw_create_publisher(
        owner: *const rmw_node_t,
        support: *const sys::rosidl_message_type_support_t,
        topic: *const c_char,
        asked: *const rmw_qos_profile_t,
        options: *const sys::rmw_publisher_options_t,
    ) -> *mut rmw_publisher_t {
        present(support, "type support")?;
        present(asked, "qos profile")?;
        present(options, "publisher options")?;
        // SAFETY: not null, or checked by the function called; otherwise what the header asks.
        let (node, topic, asked, options) =
            unsafe { (node(owner)?, string(topic, "topic name")?, &*asked, &*options) };
        no_unique_flow(options.require_unique_network_flow_endpoints)?;
        let publisher = match (route(node, topic, Direction::Publish)?, node.module) {
            (Route::Port(port, contract), Some(module)) => {
                let qos = qos::resolve(asked, contract, Direction::Publish)
                    .map_err(because(topic, port))?;
                // SAFETY: a live type support, which stays loaded as long as the node.
                let message = unsafe { Message::of(support)? };
                let output = module.output(port, message.ty)
                    .map_err(|error| because(topic, port)(format!("{error:#}")))?;
                Publisher {
                    _graph: node.endpoint(topic, Direction::Publish, &qos, output.gid),
                    topic: c_string(topic)?,
                    qos,
                    gid: output.gid,
                    bus: Some((module, message, Sending::Declared(output))),
                }
            }
            (Route::Open, Some(module)) => {
                let qos = open::qos(asked, Direction::Publish).map_err(|why| open::refusal(topic, why))?;
                // SAFETY: a live type support, which stays loaded as long as the node.
                let message = unsafe { Message::of(support)? };
                let output = open::Writer::new(module, topic, message.ty)
                    .map_err(|error| open::refusal(topic, format_args!("{error:#}")))?;
                let gid = open::publisher_gid(module, topic);
                Publisher {
                    _graph: node.typed_endpoint(topic, &message.ty.name, Direction::Publish, &qos, gid),
                    topic: c_string(topic)?,
                    qos,
                    gid,
                    bus: Some((module, message, Sending::Open(output))),
                }
            }
            _ => Publisher {
                _graph: None,
                topic: c_string(topic)?,
                qos: qos::inside(asked),
                gid: gid(&node.path, topic),
                bus: None,
            },
        };
        let publisher = Box::new(publisher);
        Ok(Box::into_raw(Box::new(rmw_publisher_t {
            implementation_identifier: IDENTIFIER.as_ptr(),
            topic_name: publisher.topic.as_ptr(),
            data: Box::into_raw(publisher).cast(),
            options: sys::rmw_publisher_options_t { ..*options },
            can_loan_messages: false,
        })))
    }

    fn rmw_destroy_publisher(owner: *mut rmw_node_t, publisher: *mut rmw_publisher_t) -> rmw_ret_t {
        // SAFETY: null or live, and the caller gives the publisher up with this call.
        unsafe {
            node(owner)?;
            data(publisher)?;
            drop(Box::from_raw(Box::from_raw(publisher).data.cast::<Publisher>()));
        }
        Ok(())
    }

    fn rmw_publish(
        publisher: *const rmw_publisher_t,
        message: *const c_void,
        _allocation: *mut sys::rmw_publisher_allocation_t,
    ) -> rmw_ret_t {
        present(message, "ROS message")?;
        // SAFETY: a live publisher and a message of the type it was created with.
        unsafe { data(publisher)?.send(|ty| ty.encode(message)) }
    }

    fn rmw_publish_serialized_message(
        publisher: *const rmw_publisher_t,
        message: *const sys::rmw_serialized_message_t,
        _allocation: *mut sys::rmw_publisher_allocation_t,
    ) -> rmw_ret_t {
        present(message, "serialized message")?;
        // SAFETY: a live publisher and a serialized buffer owned by the caller.
        unsafe { data(publisher)?.send(|ty| ty.cdr_to_payload(bytes(&*message)?)) }
    }

    fn rmw_publisher_count_matched_subscriptions(
        publisher: *const rmw_publisher_t,
        count: *mut usize,
    ) -> rmw_ret_t {
        // SAFETY: null or a live publisher.
        let publisher = unsafe { data(publisher)? };
        // Always allow for a reader outside the process, including tools without a presence
        // token. Otherwise rclcpp may publish only via its intra-process path.
        let matched = match &publisher.bus {
            Some((module, _, Sending::Open(_))) => {
                1 + module.graph.local_subscriptions(publisher.topic.to_str().unwrap_or_default())
            }
            Some(_) => 1,
            None => 0,
        };
        // SAFETY: null or writable.
        unsafe { put(count, "count", matched) }
    }

    fn rmw_publisher_get_actual_qos(
        publisher: *const rmw_publisher_t,
        to: *mut rmw_qos_profile_t,
    ) -> rmw_ret_t {
        // SAFETY: null or a live publisher, and null or writable.
        unsafe { put(to, "qos", qos::copy(&data(publisher)?.qos)) }
    }

    fn rmw_get_gid_for_publisher(
        publisher: *const rmw_publisher_t,
        to: *mut rmw_gid_t,
    ) -> rmw_ret_t {
        // SAFETY: null or a live publisher, and null or writable.
        unsafe { put(to, "gid", c_gid(data(publisher)?.gid)) }
    }

    fn rmw_compare_gids_equal(
        one: *const rmw_gid_t,
        other: *const rmw_gid_t,
        equal: *mut bool,
    ) -> rmw_ret_t {
        present(one, "gid1")?;
        present(other, "gid2")?;
        // SAFETY: both are not null and point to a gid; the result is null or writable.
        unsafe {
            ours((*one).implementation_identifier, "gid1")?;
            ours((*other).implementation_identifier, "gid2")?;
            put(equal, "result", (*one).data == (*other).data)
        }
    }
}

impl Publisher {
    fn send(&self, encode: impl FnOnce(Message) -> Result<Vec<u8>>) -> Result<()> {
        if let Some((module, ty, output)) = &self.bus {
            module.ensure_same_process()?;
            let payload = encode(*ty)?;
            match output {
                Sending::Declared(output) => output.publisher.send(payload)?,
                Sending::Open(output) => output.send(payload, ty.ty)?,
            }
        }
        Ok(())
    }
}

pub(crate) fn c_gid(data: Gid) -> rmw_gid_t {
    rmw_gid_t {
        implementation_identifier: IDENTIFIER.as_ptr(),
        data: sys::stored(data),
    }
}
