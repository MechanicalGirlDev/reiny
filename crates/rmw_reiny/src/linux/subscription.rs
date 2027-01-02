//! Subscriptions.

use std::ffi::{CString, c_char, c_void};
use std::sync::{
    Arc, MutexGuard,
    atomic::{AtomicU64, Ordering},
};

use super::ffi::{Fail, IDENTIFIER, Result, c_string, data, ours, present, put, string};
use super::graph::Registration;
use super::message::{Message, store};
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
use super::waiting::{Bell, Listener, Queue, Waitable};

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
    loss: Arc<Loss>,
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
        self.queue.fall_silent();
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
                    bus: Some(Reading { module, message, input: Receiving::Declared(input), loss: Loss::new(&queue), queue }),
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
                    bus: Some(Reading { module, message, input: Receiving::Open(input), loss: Loss::new(&queue), queue }),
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
            // SAFETY: the rest are flags, off: no loans, no content filter.
            ..unsafe { std::mem::zeroed() }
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
        // SAFETY: null or live, with a writable message of the subscription's type.
        unsafe { take_typed(subscription, message, taken, None) }
    }

    fn rmw_take_with_info(
        subscription: *const rmw_subscription_t,
        message: *mut c_void,
        taken: *mut bool,
        info: *mut rmw_message_info_t,
        _allocation: *mut sys::rmw_subscription_allocation_t,
    ) -> rmw_ret_t {
        present(info, "message info")?;
        // SAFETY: null or live, with writable message and info.
        unsafe { take_typed(subscription, message, taken, Some(info)) }
    }

    fn rmw_take_serialized_message(
        subscription: *const rmw_subscription_t,
        message: *mut sys::rmw_serialized_message_t,
        taken: *mut bool,
        _allocation: *mut sys::rmw_subscription_allocation_t,
    ) -> rmw_ret_t {
        // SAFETY: null or live, with a writable initialized serialized message.
        unsafe { take_serialized(subscription, message, taken, None) }
    }

    fn rmw_take_serialized_message_with_info(
        subscription: *const rmw_subscription_t,
        message: *mut sys::rmw_serialized_message_t,
        taken: *mut bool,
        info: *mut rmw_message_info_t,
        _allocation: *mut sys::rmw_subscription_allocation_t,
    ) -> rmw_ret_t {
        present(info, "message info")?;
        // SAFETY: null or live, with writable initialized serialized message and info.
        unsafe { take_serialized(subscription, message, taken, Some(info)) }
    }

    fn rmw_subscription_set_on_new_message_callback(
        subscription: *mut rmw_subscription_t,
        call: sys::rmw_event_callback_t,
        argument: *const c_void,
    ) -> rmw_ret_t {
        // SAFETY: null or live; the function stays callable until it is replaced.
        if let (Some(bus), to) = unsafe { (&data(subscription)?.bus, Listener::new(call, argument)) } {
            bus.queue.listen(to);
        }
        Ok(())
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

// SAFETY: the arguments follow the corresponding RMW take ABI; `None` omits metadata.
unsafe fn take_typed(
    subscription: *const rmw_subscription_t,
    message: *mut c_void,
    taken: *mut bool,
    info: Option<*mut rmw_message_info_t>,
) -> Result<()> {
    present(message, "ROS message")?;
    // SAFETY: passed on by the caller; each sample uses this subscription's type.
    unsafe {
        take(
            subscription,
            taken,
            info,
            |ty, payload| ty.decode(payload, message),
            |()| Ok(()),
        )
    }
}

// SAFETY: as in `take_typed`, but the message is an initialized rcutils array.
unsafe fn take_serialized(
    subscription: *const rmw_subscription_t,
    message: *mut sys::rmw_serialized_message_t,
    taken: *mut bool,
    info: Option<*mut rmw_message_info_t>,
) -> Result<()> {
    present(message, "serialized message")?;
    // SAFETY: passed on by the caller. Only `store` writes to the initialized buffer.
    unsafe {
        take(subscription, taken, info, Message::payload_to_cdr, |cdr| {
            store(&mut *message, &cdr)
        })
    }
}

/// Skip bad wire samples but return errors writing to the caller's buffer.
/// SAFETY: subscription is null or live; output pointers are null or exclusively writable.
unsafe fn take<T>(
    subscription: *const rmw_subscription_t,
    taken: *mut bool,
    info: Option<*mut rmw_message_info_t>,
    decode: impl Fn(Message, &[u8]) -> Result<T>,
    deliver: impl FnOnce(T) -> Result<()>,
) -> Result<()> {
    // SAFETY: null or live, null or writable.
    let subscription = unsafe { data(subscription)? };
    // SAFETY: checked by `put`.
    unsafe { put(taken, "taken", false)? };
    let Some(bus) = &subscription.bus else {
        return Ok(());
    };
    while let Some(sample) = bus.queue.pop() {
        match decode(bus.message, &sample.payload) {
            Ok(value) => {
                deliver(value)?;
                // SAFETY: both outputs are writable, and `taken` has been checked.
                unsafe {
                    if let Some(info) = info {
                        put(info, "message info", sample_info(&sample))?;
                    }
                    put(taken, "taken", true)?;
                }
                break;
            }
            Err(fail) => {
                tracing::warn!(topic = ?subscription.topic, "skipping a sample: {}", fail.text);
            }
        }
    }
    Ok(())
}

fn sample_info(sample: &Sample) -> rmw_message_info_t {
    // 0 stands for a send time that the engine does not carry.
    let time = |time: Option<u64>| time.and_then(|time| i64::try_from(time).ok()).unwrap_or(0);
    rmw_message_info_t {
        source_timestamp: time(sample.sent),
        received_timestamp: time(Some(sample.received)),
        // RMW_MESSAGE_INFO_SEQUENCE_NUMBER_UNSUPPORTED
        publication_sequence_number: u64::MAX,
        reception_sequence_number: u64::MAX,
        publisher_gid: c_gid(sample.gid),
        from_intra_process: false,
    }
}

// rosbag2 explicitly requests this event. Only losses we observe (queue overflow) are counted.
struct Loss {
    queue: Arc<Samples>,
    reported: AtomicU64,
}

impl Loss {
    fn new(queue: &Arc<Samples>) -> Arc<Self> {
        Arc::new(Self {
            queue: Arc::clone(queue),
            reported: 0.into(),
        })
    }
}

impl Waitable for Loss {
    fn take_ready(&self) -> bool {
        self.queue.dropped() != self.reported.load(Ordering::Relaxed)
    }

    fn bells(&self) -> MutexGuard<'_, Vec<Arc<Bell>>> {
        self.queue.bells()
    }
}

// SAFETY: null or live event with a live subscription, as the RMW ABI requires.
unsafe fn event_subscription<'a>(event: *const sys::rmw_event_t) -> Result<&'a Subscription> {
    present(event, "event")?;
    // SAFETY: checked above and borrowed from the live event.
    let event = unsafe { &*event };
    ours(event.implementation_identifier, "event")?;
    if event.event_type != sys::RMW_EVENT_MESSAGE_LOST {
        return Err(Fail::unsupported("this event type"));
    }
    // SAFETY: init stored the data of the live subscription.
    unsafe { event.data.cast::<Subscription>().as_ref() }
        .ok_or_else(|| Fail::invalid("null event data"))
}

// SAFETY: as in `event_subscription`.
pub(super) unsafe fn wait_event(
    event: *const sys::rmw_event_t,
) -> Result<Option<Arc<dyn Waitable>>> {
    // SAFETY: passed on, and the cloned waitable owns its state.
    Ok(unsafe { event_subscription(event)? }
        .bus
        .as_ref()
        .map(|bus| Arc::clone(&bus.loss) as _))
}

exports! {
    fn rmw_subscription_event_init(
        event: *mut sys::rmw_event_t,
        subscription: *const rmw_subscription_t,
        kind: sys::rmw_event_type_t,
    ) -> rmw_ret_t {
        if kind != sys::RMW_EVENT_MESSAGE_LOST {
            return Err(Fail::unsupported("this event type"));
        }
        // SAFETY: null or live subscription and null or writable event.
        unsafe {
            data(subscription)?;
            put(event, "event", sys::rmw_event_t {
                implementation_identifier: IDENTIFIER.as_ptr(),
                data: (*subscription).data,
                event_type: kind,
            })
        }
    }

    fn rmw_event_set_callback(
        event: *mut sys::rmw_event_t,
        call: sys::rmw_event_callback_t,
        argument: *const c_void,
    ) -> rmw_ret_t {
        // SAFETY: null or live; the function stays callable until it is replaced.
        if let (Some(bus), to) = unsafe { (&event_subscription(event)?.bus, Listener::new(call, argument)) } {
            bus.queue.listen_for_drops(to, bus.loss.reported.load(Ordering::Relaxed));
        }
        Ok(())
    }

    fn rmw_take_event(event: *const sys::rmw_event_t, status: *mut c_void, taken: *mut bool) -> rmw_ret_t {
        // rmw/events_statuses/message_lost.h: two size_t fields, total then change.
        present(status, "event status")?;
        // SAFETY: ABI pointers; a message-lost event borrows its subscription.
        unsafe {
            put(taken, "taken", false)?;
            if let Some(bus) = &event_subscription(event)?.bus {
                let total = bus.loss.queue.dropped();
                let previous = bus.loss.reported.fetch_max(total, Ordering::Relaxed);
                if total > previous {
                    let count = |value| usize::try_from(value).unwrap_or(usize::MAX);
                    put(status.cast::<[usize; 2]>(), "event status", [count(total), count(total - previous)])?;
                    put(taken, "taken", true)?;
                }
            }
        }
        Ok(())
    }
}
