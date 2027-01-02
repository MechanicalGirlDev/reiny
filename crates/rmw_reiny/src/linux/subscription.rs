//! Subscriptions.

use std::ffi::{CString, c_char, c_void};
use std::sync::Arc;

use super::ffi::{IDENTIFIER, Result, c_string, data, present, put, string};
use super::graph::Registration;
use super::message::Message;
use super::module::Module;
use super::names::{Direction, Route};
use super::node::node;
use super::open;
use super::ports::{Input, Sample, Samples, gid};
use super::publisher::{because, c_gid, no_unique_flow, route};
use super::qos;
use super::sys::{
    self, rmw_message_info_t, rmw_node_t, rmw_qos_profile_t, rmw_ret_t, rmw_subscription_t,
};
use super::waiting::Queue;

pub(crate) struct Subscription {
    _graph: Option<Registration>,
    topic: CString,
    qos: rmw_qos_profile_t,
    /// `None` for a topic that stays inside the process, where nothing arrives.
    bus: Option<Reading>,
}

struct Reading {
    module: &'static Module,
    message: Message,
    input: Receiving,
    queue: Arc<Samples>,
}

enum Receiving {
    Declared(Arc<Input>),
    Open(open::Reader),
}

handle!(rmw_subscription_t, Subscription, "subscription");

impl Subscription {
    /// What a wait set waits for, if anything can arrive.
    pub(crate) fn queue(&self) -> Option<Arc<Samples>> {
        self.bus.as_ref().map(|bus| Arc::clone(&bus.queue))
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        if let Receiving::Declared(input) = &self.input {
            input.leave(&self.queue);
        }
    }
}

exports! {
    fn rmw_create_subscription(
        owner: *const rmw_node_t,
        support: *const sys::rosidl_message_type_support_t,
        topic: *const c_char,
        asked: *const rmw_qos_profile_t,
        options: *const sys::rmw_subscription_options_t,
    ) -> *mut rmw_subscription_t {
        present(support, "type support")?;
        present(asked, "qos policies")?;
        present(options, "subscription options")?;
        // SAFETY: not null, or checked by the function called; otherwise what the header asks.
        let (node, topic, asked, options) =
            unsafe { (node(owner)?, string(topic, "topic name")?, &*asked, &*options) };
        no_unique_flow(options.require_unique_network_flow_endpoints)?;
        let subscription = match (route(node, topic, Direction::Subscribe)?, node.module) {
            (Route::Port(port, contract), Some(module)) => {
                let qos = qos::resolve(asked, contract, Direction::Subscribe)
                    .map_err(because(topic, port))?;
                // SAFETY: a live type support, which stays loaded as long as the node.
                let message = unsafe { Message::of(support)? };
                let queue = Arc::new(Queue::new(qos::queue_depth(&qos)));
                let outputs = module.bindings.outputs.keys();
                let own = outputs.map(|port| gid(&module.bindings.endpoint_namespace, port));
                let ignored = own.filter(|_| options.ignore_local_publications).collect();
                let input = module.read(port, contract, message.ty, &queue, ignored)
                    .map_err(|error| because(topic, port)(format!("{error:#}")))?;
                Subscription {
                    _graph: node.endpoint(topic, Direction::Subscribe, &qos, gid(&node.path, topic)),
                    topic: c_string(topic)?,
                    qos,
                    bus: Some(Reading { module, message, input: Receiving::Declared(input), queue }),
                }
            }
            (Route::Open, Some(module)) => {
                let qos = open::qos(asked, Direction::Subscribe).map_err(|why| open::refusal(topic, why))?;
                // SAFETY: a live type support, which stays loaded as long as the node.
                let message = unsafe { Message::of(support)? };
                let queue = Arc::new(Queue::new(qos::queue_depth(&qos)));
                let input = open::Reader::new(module, topic, message.ty, &queue, options.ignore_local_publications)
                    .map_err(|error| open::refusal(topic, format_args!("{error:#}")))?;
                Subscription {
                    _graph: node.typed_endpoint(topic, &message.ty.name, Direction::Subscribe, &qos, gid(&node.path, topic)),
                    topic: c_string(topic)?,
                    qos,
                    bus: Some(Reading { module, message, input: Receiving::Open(input), queue }),
                }
            }
            _ => Subscription {
                _graph: None,
                topic: c_string(topic)?,
                qos: qos::inside(asked),
                bus: None,
            },
        };
        let subscription = Box::new(subscription);
        Ok(Box::into_raw(Box::new(rmw_subscription_t {
            implementation_identifier: IDENTIFIER.as_ptr(),
            topic_name: subscription.topic.as_ptr(),
            data: Box::into_raw(subscription).cast(),
            options: sys::rmw_subscription_options_t { ..*options },
            can_loan_messages: false,
            is_cft_enabled: false,
        })))
    }

    fn rmw_destroy_subscription(
        owner: *mut rmw_node_t,
        subscription: *mut rmw_subscription_t,
    ) -> rmw_ret_t {
        // SAFETY: null or live, and the caller gives the subscription up with this call.
        let subscription = unsafe {
            node(owner)?;
            data(subscription)?;
            Box::from_raw(Box::from_raw(subscription).data.cast::<Subscription>())
        };
        if let Some(bus) = &subscription.bus
            && bus.queue.dropped() > 0
        {
            tracing::info!(
                topic = ?subscription.topic,
                dropped = bus.queue.dropped(),
                depth = bus.queue.depth(),
                "this subscription dropped its oldest samples when its queue was full"
            );
        }
        Ok(())
    }

    fn rmw_take(
        subscription: *const rmw_subscription_t,
        message: *mut c_void,
        taken: *mut bool,
        _allocation: *mut sys::rmw_subscription_allocation_t,
    ) -> rmw_ret_t {
        // SAFETY: null or live, and null or writable, as `take` asks.
        unsafe { take(subscription, message, taken) }.map(drop)
    }

    fn rmw_take_with_info(
        subscription: *const rmw_subscription_t,
        message: *mut c_void,
        taken: *mut bool,
        info: *mut rmw_message_info_t,
        _allocation: *mut sys::rmw_subscription_allocation_t,
    ) -> rmw_ret_t {
        present(info, "message info")?;
        // SAFETY: null or live, and null or writable, as `take` asks.
        let Some(sample) = (unsafe { take(subscription, message, taken) })? else {
            return Ok(());
        };
        // 0 stands for a send time that the engine does not carry.
        let time = |time: Option<u64>| time.and_then(|time| i64::try_from(time).ok()).unwrap_or(0);
        // SAFETY: not null and writable.
        unsafe {
            put(info, "message info", rmw_message_info_t {
                source_timestamp: time(sample.sent),
                received_timestamp: time(Some(sample.received)),
                // RMW_MESSAGE_INFO_SEQUENCE_NUMBER_UNSUPPORTED
                publication_sequence_number: u64::MAX,
                reception_sequence_number: u64::MAX,
                publisher_gid: c_gid(sample.gid),
                from_intra_process: false,
            })
        }
    }

    fn rmw_subscription_count_matched_publishers(
        subscription: *const rmw_subscription_t,
        count: *mut usize,
    ) -> rmw_ret_t {
        // SAFETY: null or a live subscription.
        let subscription = unsafe { data(subscription)? };
        let topic = subscription.topic.to_str().unwrap_or_default();
        let bus = subscription.bus.as_ref();
        let matched = bus.map_or(0, |bus| match &bus.input {
            Receiving::Declared(_) => bus.module.count_publishers(topic),
            Receiving::Open(input) => input.matched(),
        });
        // SAFETY: null or writable.
        unsafe { put(count, "count", matched) }
    }

    fn rmw_subscription_get_actual_qos(
        subscription: *const rmw_subscription_t,
        to: *mut rmw_qos_profile_t,
    ) -> rmw_ret_t {
        // SAFETY: null or a live subscription, and null or writable.
        unsafe { put(to, "qos", qos::copy(&data(subscription)?.qos)) }
    }
}

/// Take the next sample into `message`. One that cannot be converted is skipped with a line in
/// the log, as in every reiny subscriber: an error here would end the node for what another
/// process sent.
///
/// # Safety
/// `subscription` is null or live, `message` null or an initialized message of its type, and
/// `taken` null or writable. Nobody else uses the last two meanwhile.
unsafe fn take(
    subscription: *const rmw_subscription_t,
    message: *mut c_void,
    taken: *mut bool,
) -> Result<Option<Arc<Sample>>> {
    // SAFETY: null or live.
    let subscription = unsafe { data(subscription)? };
    present(message, "ROS message")?;
    // SAFETY: null or writable.
    unsafe { put(taken, "taken", false)? };
    let Some(bus) = &subscription.bus else {
        return Ok(None);
    };
    while let Some(sample) = bus.queue.pop() {
        // SAFETY: a message of the type that this subscription was created with.
        match unsafe { bus.message.decode(&sample.payload, message) } {
            Ok(()) => {
                // SAFETY: not null, as written above.
                unsafe { put(taken, "taken", true)? };
                return Ok(Some(sample));
            }
            Err(fail) => {
                tracing::warn!(topic = ?subscription.topic, "skipping a sample: {}", fail.text);
            }
        }
    }
    Ok(None)
}
