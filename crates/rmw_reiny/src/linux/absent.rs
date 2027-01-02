//! Unsupported functions still need exports: ROS looks up every symbol at startup.

use std::ffi::{c_char, c_void};

use super::ffi::IDENTIFIER;
use super::sys;

#[unsafe(no_mangle)]
extern "C" fn rmw_get_implementation_identifier() -> *const c_char {
    IDENTIFIER.as_ptr()
}

#[unsafe(no_mangle)]
extern "C" fn rmw_get_serialization_format() -> *const c_char {
    c"cdr".as_ptr()
}

#[unsafe(no_mangle)]
extern "C" fn rmw_feature_supported(_feature: sys::rmw_feature_t) -> bool {
    false
}

macro_rules! unsupported {
    ($($what:literal: $(fn $name:ident($($ty:ty),*);)+)+) => {$($(
        const _: unsafe extern "C" fn($($ty),*) -> $crate::linux::sys::rmw_ret_t =
            $crate::linux::sys::$name;
        #[unsafe(no_mangle)]
        extern "C" fn $name($(_: $ty),*) -> $crate::linux::sys::rmw_ret_t {
            $crate::linux::ffi::run(stringify!($name), || Err($crate::linux::ffi::Fail::unsupported($what)))
        }
    )+)+};
}

type Allocator = *mut sys::rcutils_allocator_t;
type Publisher = *const sys::rmw_publisher_t;
type Subscription = *const sys::rmw_subscription_t;
type Message = *const sys::rosidl_message_type_support_t;
type Bounds = *const sys::rosidl_runtime_c__Sequence__bound;
type ForPublisher = *mut sys::rmw_publisher_allocation_t;
type ForSubscription = *mut sys::rmw_subscription_allocation_t;
type Info = *mut sys::rmw_message_info_t;
type Filter = sys::rmw_subscription_content_filter_options_t;
type Flows = *mut sys::rmw_network_flow_endpoint_array_t;
type Callback = sys::rmw_event_callback_t;

unsupported! {
    "sizing a serialized message without a value":
    fn rmw_get_serialized_message_size(Message, Bounds, *mut usize);

    "events":
    fn rmw_publisher_event_init(*mut sys::rmw_event_t, Publisher, sys::rmw_event_type_t);
    fn rmw_event_set_callback(*mut sys::rmw_event_t, Callback, *const c_void);

    "callbacks for new data":
    fn rmw_subscription_set_on_new_message_callback(
        *mut sys::rmw_subscription_t, Callback, *const c_void
    );
    fn rmw_service_set_on_new_request_callback(*mut sys::rmw_service_t, Callback, *const c_void);
    fn rmw_client_set_on_new_response_callback(*mut sys::rmw_client_t, Callback, *const c_void);

    "loaned messages":
    fn rmw_borrow_loaned_message(Publisher, Message, *mut *mut c_void);
    fn rmw_return_loaned_message_from_publisher(Publisher, *mut c_void);
    fn rmw_publish_loaned_message(Publisher, *mut c_void, ForPublisher);
    fn rmw_take_loaned_message(Subscription, *mut *mut c_void, *mut bool, ForSubscription);
    fn rmw_take_loaned_message_with_info(
        Subscription, *mut *mut c_void, *mut bool, Info, ForSubscription
    );
    fn rmw_return_loaned_message_from_subscription(Subscription, *mut c_void);

    "content filters":
    fn rmw_subscription_set_content_filter(*mut sys::rmw_subscription_t, *const Filter);
    fn rmw_subscription_get_content_filter(Subscription, Allocator, *mut Filter);

    "network flow endpoints":
    fn rmw_publisher_get_network_flow_endpoints(Publisher, Allocator, Flows);
    fn rmw_subscription_get_network_flow_endpoints(Subscription, Allocator, Flows);

    "preallocation":
    fn rmw_init_publisher_allocation(Message, Bounds, ForPublisher);
    fn rmw_fini_publisher_allocation(ForPublisher);
    fn rmw_init_subscription_allocation(Message, Bounds, ForSubscription);
    fn rmw_fini_subscription_allocation(ForSubscription);

    "taking several messages at once":
    fn rmw_take_sequence(
        Subscription, usize, *mut sys::rmw_message_sequence_t,
        *mut sys::rmw_message_info_sequence_t, *mut usize, ForSubscription
    );

    "waiting for an acknowledgement, which reiny does not have":
    fn rmw_publisher_wait_for_all_acked(Publisher, sys::rmw_time_t);

    "manual liveliness":
    fn rmw_publisher_assert_liveliness(Publisher);

    "setting a log level; its lines go to standard error from `info` on":
    fn rmw_set_log_severity(sys::rmw_log_severity_t);
}
