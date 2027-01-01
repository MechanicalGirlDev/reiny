//! Exported functions of later parts: the graph is empty, the rest is unsupported. ROS looks up
//! every one of them at its start, and a missing one leaves an error text behind.

use std::ffi::{c_char, c_void};

use super::ffi::{Fail, IDENTIFIER, data, present, put};
use super::sys::{self, rmw_node_t, rmw_ret_t};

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

#[unsafe(no_mangle)]
extern "C" fn rmw_event_type_is_supported(_event: sys::rmw_event_type_t) -> bool {
    false
}

// The results of the graph functions arrive empty and are left so.
macro_rules! empty {
    ($(fn $name:ident($($before:ident: $ty:ty),*; $($result:ident: $result_ty:ty),+);)+) => {
        exports! {$(
            fn $name(node: *const rmw_node_t, $($before: $ty,)* $($result: $result_ty),+) -> rmw_ret_t {
                // SAFETY: null or a live node.
                unsafe { data(node)? };
                $(present($before, stringify!($before))?;)*
                $(present($result, stringify!($result))?;)+
                Ok(())
            }
        )+}
    };
}

type Allocator = *mut sys::rcutils_allocator_t;
type Names = *mut sys::rcutils_string_array_t;
type NamesAndTypes = *mut sys::rmw_names_and_types_t;

empty! {
    fn rmw_get_node_names(; names: Names, namespaces: Names);
    fn rmw_get_node_names_with_enclaves(; names: Names, namespaces: Names, enclaves: Names);
    fn rmw_get_service_names_and_types(allocator: Allocator; services: NamesAndTypes);
    fn rmw_get_service_names_and_types_by_node(
        allocator: Allocator, name: *const c_char, namespace: *const c_char; services: NamesAndTypes
    );
    fn rmw_get_client_names_and_types_by_node(
        allocator: Allocator, name: *const c_char, namespace: *const c_char; services: NamesAndTypes
    );
}

exports! {
    fn rmw_get_topic_names_and_types(
        node: *const rmw_node_t,
        allocator: Allocator,
        _no_demangle: bool,
        topics: NamesAndTypes,
    ) -> rmw_ret_t {
        // SAFETY: null or a live node.
        unsafe { data(node)? };
        present(allocator, "allocator")?;
        present(topics, "topics")
    }

    fn rmw_get_publisher_names_and_types_by_node(
        node: *const rmw_node_t,
        allocator: Allocator,
        name: *const c_char,
        namespace: *const c_char,
        _no_demangle: bool,
        topics: NamesAndTypes,
    ) -> rmw_ret_t {
        // SAFETY: null or a live node.
        unsafe { data(node)? };
        present(allocator, "allocator")?;
        present(name, "node name")?;
        present(namespace, "node namespace")?;
        present(topics, "topics")
    }

    fn rmw_get_subscriber_names_and_types_by_node(
        node: *const rmw_node_t,
        allocator: Allocator,
        name: *const c_char,
        namespace: *const c_char,
        _no_demangle: bool,
        topics: NamesAndTypes,
    ) -> rmw_ret_t {
        // SAFETY: null or a live node.
        unsafe { data(node)? };
        present(allocator, "allocator")?;
        present(name, "node name")?;
        present(namespace, "node namespace")?;
        present(topics, "topics")
    }

    fn rmw_get_publishers_info_by_topic(
        node: *const rmw_node_t,
        allocator: Allocator,
        topic: *const c_char,
        _no_mangle: bool,
        infos: *mut sys::rmw_topic_endpoint_info_array_t,
    ) -> rmw_ret_t {
        // SAFETY: null or a live node.
        unsafe { data(node)? };
        present(allocator, "allocator")?;
        present(topic, "topic name")?;
        present(infos, "publishers")
    }

    fn rmw_get_subscriptions_info_by_topic(
        node: *const rmw_node_t,
        allocator: Allocator,
        topic: *const c_char,
        _no_mangle: bool,
        infos: *mut sys::rmw_topic_endpoint_info_array_t,
    ) -> rmw_ret_t {
        // SAFETY: null or a live node.
        unsafe { data(node)? };
        present(allocator, "allocator")?;
        present(topic, "topic name")?;
        present(infos, "subscriptions")
    }

    fn rmw_publisher_count_matched_subscriptions(
        publisher: *const sys::rmw_publisher_t,
        count: *mut usize,
    ) -> rmw_ret_t {
        // SAFETY: null or a live publisher, and null or writable.
        unsafe {
            data(publisher)?;
            put(count, "count", 0)
        }
    }

    fn rmw_subscription_count_matched_publishers(
        subscription: *const sys::rmw_subscription_t,
        count: *mut usize,
    ) -> rmw_ret_t {
        // SAFETY: null or a live subscription, and null or writable.
        unsafe {
            data(subscription)?;
            put(count, "count", 0)
        }
    }
}

macro_rules! count_nothing {
    ($($name:ident),+) => {
        exports! {$(
            fn $name(node: *const rmw_node_t, name: *const c_char, count: *mut usize) -> rmw_ret_t {
                present(name, "name")?;
                // SAFETY: null or a live node, and null or writable.
                unsafe {
                    data(node)?;
                    put(count, "count", 0)
                }
            }
        )+}
    };
}

count_nothing!(
    rmw_count_publishers,
    rmw_count_subscribers,
    rmw_count_clients,
    rmw_count_services
);

macro_rules! unsupported {
    ($($what:literal: $(fn $name:ident($($ty:ty),*);)+)+) => {$($(
        const _: unsafe extern "C" fn($($ty),*) -> rmw_ret_t = sys::$name;
        #[unsafe(no_mangle)]
        extern "C" fn $name($(_: $ty),*) -> rmw_ret_t {
            super::ffi::run(stringify!($name), || Err(Fail::unsupported($what)))
        }
    )+)+};
}

type Publisher = *const sys::rmw_publisher_t;
type Subscription = *const sys::rmw_subscription_t;
type Client = *const sys::rmw_client_t;
type Message = *const sys::rosidl_message_type_support_t;
type Bounds = *const sys::rosidl_runtime_c__Sequence__bound;
type ForPublisher = *mut sys::rmw_publisher_allocation_t;
type ForSubscription = *mut sys::rmw_subscription_allocation_t;
type Serialized = sys::rmw_serialized_message_t;
type Info = *mut sys::rmw_message_info_t;
type Qos = sys::rmw_qos_profile_t;
type Filter = sys::rmw_subscription_content_filter_options_t;
type Flows = *mut sys::rmw_network_flow_endpoint_array_t;
type Callback = sys::rmw_event_callback_t;
type Dynamic = *mut sys::rosidl_dynamic_typesupport_dynamic_data_t;

unsupported! {
    "service calls yet":
    fn rmw_destroy_client(*mut rmw_node_t, *mut sys::rmw_client_t);
    fn rmw_send_request(Client, *const c_void, *mut i64);
    fn rmw_take_response(Client, *mut sys::rmw_service_info_t, *mut c_void, *mut bool);
    fn rmw_send_response(*const sys::rmw_service_t, *mut sys::rmw_request_id_t, *mut c_void);
    fn rmw_client_request_publisher_get_actual_qos(Client, *mut Qos);
    fn rmw_client_response_subscription_get_actual_qos(Client, *mut Qos);
    fn rmw_get_gid_for_client(Client, *mut sys::rmw_gid_t);
    fn rmw_service_server_is_available(*const rmw_node_t, Client, *mut bool);

    "serialized messages yet":
    fn rmw_serialize(*const c_void, Message, *mut Serialized);
    fn rmw_deserialize(*const Serialized, Message, *mut c_void);
    fn rmw_get_serialized_message_size(Message, Bounds, *mut usize);
    fn rmw_publish_serialized_message(Publisher, *const Serialized, ForPublisher);
    fn rmw_take_serialized_message(Subscription, *mut Serialized, *mut bool, ForSubscription);
    fn rmw_take_serialized_message_with_info(
        Subscription, *mut Serialized, *mut bool, Info, ForSubscription
    );

    "events":
    fn rmw_publisher_event_init(*mut sys::rmw_event_t, Publisher, sys::rmw_event_type_t);
    fn rmw_subscription_event_init(*mut sys::rmw_event_t, Subscription, sys::rmw_event_type_t);
    fn rmw_take_event(*const sys::rmw_event_t, *mut c_void, *mut bool);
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

    "dynamic messages":
    fn rmw_take_dynamic_message(Subscription, Dynamic, *mut bool, ForSubscription);
    fn rmw_take_dynamic_message_with_info(Subscription, Dynamic, *mut bool, Info, ForSubscription);
    fn rmw_serialization_support_init(
        *const c_char, Allocator, *mut sys::rosidl_dynamic_typesupport_serialization_support_t
    );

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

    "comparing quality of service yet":
    fn rmw_qos_profile_check_compatible(
        Qos, Qos, *mut sys::rmw_qos_compatibility_type_t, *mut c_char, usize
    );

    "setting a log level; its lines go to standard error from `info` on":
    fn rmw_set_log_severity(sys::rmw_log_severity_t);
}
