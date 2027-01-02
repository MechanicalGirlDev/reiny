// Each complete bindgen struct and every field must have one entry here. `cfg` marks where the
// layout of a distribution differs: this is the list of those differences.
const C: &[Layout] = &[
    layout!(rcutils_allocator_s, rcutils_allocator_t; allocate, deallocate, reallocate, zero_allocate, state),
    layout!(rcutils_error_string_s, rcutils_error_string_t; str_ => str),
    layout!(rcutils_error_state_s, rcutils_error_state_t; message, file, line_number),
    layout!(rcutils_string_array_s, rcutils_string_array_t; size, data, allocator),
    layout!(rcutils_uint8_array_s, rcutils_uint8_array_t; buffer, buffer_length, buffer_capacity, allocator),
    layout!(rosidl_runtime_c__String, rosidl_runtime_c__String; data, size, capacity),
    layout!(rosidl_runtime_c__String__Sequence, rosidl_runtime_c__String__Sequence; data, size, capacity, #[cfg(feature = "lyrical")] is_rosidl_buffer, #[cfg(feature = "lyrical")] owns_rosidl_buffer),
    #[cfg(not(feature = "humble"))]
    layout!(rosidl_type_hash_s, rosidl_type_hash_t; version, value),
    #[cfg(feature = "humble")]
    layout!(rosidl_message_type_support_t, rosidl_message_type_support_t; typesupport_identifier, data, func),
    #[cfg(not(feature = "humble"))]
    layout!(rosidl_message_type_support_t, rosidl_message_type_support_t; typesupport_identifier, data, func, get_type_hash_func, get_type_description_func, get_type_description_sources_func),
    #[cfg(not(feature = "humble"))]
    layout!(rmw_peer_address_s, rmw_peer_address_t; peer_address),
    #[cfg(not(feature = "humble"))]
    layout!(rmw_discovery_options_s, rmw_discovery_options_t; automatic_discovery_range, static_peers, static_peers_count, allocator),
    layout!(rmw_security_options_s, rmw_security_options_t; enforce_security, security_root_path),
    layout!(rmw_init_options_s, rmw_init_options_t; instance_id, implementation_identifier, domain_id, security_options, #[cfg(not(feature = "lyrical"))] localhost_only, #[cfg(not(feature = "humble"))] discovery_options, enclave, allocator, impl_ => impl),
    layout!(rmw_context_s, rmw_context_t; instance_id, implementation_identifier, options, actual_domain_id, impl_ => impl),
    layout!(rmw_subscription_content_filter_options_s, rmw_subscription_content_filter_options_t; filter_expression, expression_parameters),
    layout!(rmw_time_s, rmw_time_t; sec, nsec),
    layout!(rmw_node_s, rmw_node_t; implementation_identifier, data, name, namespace_, context),
    layout!(rmw_publisher_options_s, rmw_publisher_options_t; rmw_specific_publisher_payload, require_unique_network_flow_endpoints),
    layout!(rmw_publisher_s, rmw_publisher_t; implementation_identifier, data, topic_name, options, can_loan_messages),
    layout!(rmw_subscription_options_s, rmw_subscription_options_t; rmw_specific_subscription_payload, ignore_local_publications, require_unique_network_flow_endpoints, content_filter_options, #[cfg(feature = "lyrical")] acceptable_buffer_backends),
    layout!(rmw_subscription_s, rmw_subscription_t; implementation_identifier, data, topic_name, options, can_loan_messages, is_cft_enabled, #[cfg(feature = "lyrical")] is_cft_supported),
    layout!(rmw_service_s, rmw_service_t; implementation_identifier, data, service_name),
    layout!(rmw_client_s, rmw_client_t; implementation_identifier, data, service_name),
    layout!(rmw_guard_condition_s, rmw_guard_condition_t; implementation_identifier, data, context),
    layout!(rmw_publisher_allocation_s, rmw_publisher_allocation_t; implementation_identifier, data),
    layout!(rmw_subscription_allocation_s, rmw_subscription_allocation_t; implementation_identifier, data),
    layout!(rmw_subscriptions_s, rmw_subscriptions_t; subscriber_count, subscribers),
    layout!(rmw_services_s, rmw_services_t; service_count, services),
    layout!(rmw_clients_s, rmw_clients_t; client_count, clients),
    layout!(rmw_events_s, rmw_events_t; event_count, events),
    layout!(rmw_guard_conditions_s, rmw_guard_conditions_t; guard_condition_count, guard_conditions),
    layout!(rmw_wait_set_s, rmw_wait_set_t; implementation_identifier, guard_conditions, data),
    layout!(rmw_request_id_s, rmw_request_id_t; writer_guid, sequence_number),
    layout!(rmw_service_info_s, rmw_service_info_t; source_timestamp, received_timestamp, request_id),
    layout!(rmw_qos_profile_s, rmw_qos_profile_t; history, depth, reliability, durability, deadline, lifespan, liveliness, liveliness_lease_duration, avoid_ros_namespace_conventions),
    layout!(rmw_gid_s, rmw_gid_t; implementation_identifier, data),
    layout!(rmw_message_info_s, rmw_message_info_t; source_timestamp, received_timestamp, publication_sequence_number, reception_sequence_number, publisher_gid, from_intra_process),
    layout!(rmw_event_s, rmw_event_t; implementation_identifier, data, event_type),
    layout!(rmw_network_flow_endpoint_s, rmw_network_flow_endpoint_t; transport_protocol, internet_protocol, transport_port, flow_label, dscp, internet_address),
    layout!(rmw_network_flow_endpoint_array_s, rmw_network_flow_endpoint_array_t; size, network_flow_endpoint, allocator),
    layout!(rmw_names_and_types_s, rmw_names_and_types_t; names, types),
    layout!(rmw_topic_endpoint_info_s, rmw_topic_endpoint_info_t; node_name, node_namespace, topic_type, #[cfg(not(feature = "humble"))] topic_type_hash, endpoint_type, endpoint_gid, qos_profile),
    layout!(rmw_topic_endpoint_info_array_s, rmw_topic_endpoint_info_array_t; size, info_array),
    #[cfg(feature = "lyrical")]
    layout!(rmw_service_endpoint_info_s, rmw_service_endpoint_info_t; node_name, node_namespace, service_type, service_type_hash, endpoint_type, endpoint_count, endpoint_gids, qos_profiles),
    #[cfg(feature = "lyrical")]
    layout!(rmw_service_endpoint_info_array_s, rmw_service_endpoint_info_array_t; size, info_array),
    #[cfg(not(feature = "humble"))]
    layout!(rosidl_service_introspection_info_s, rosidl_service_introspection_info_t; event_type, stamp_sec, stamp_nanosec, client_gid, sequence_number),
    #[cfg(feature = "humble")]
    layout!(rosidl_service_type_support_t, rosidl_service_type_support_t; typesupport_identifier, data, func),
    #[cfg(not(feature = "humble"))]
    layout!(rosidl_service_type_support_t, rosidl_service_type_support_t; typesupport_identifier, data, func, request_typesupport, response_typesupport, event_typesupport, event_message_create_handle_function, event_message_destroy_handle_function, get_type_hash_func, get_type_description_func, get_type_description_sources_func),
    layout!(rosidl_runtime_c__Sequence__bound, rosidl_runtime_c__Sequence__bound; typesupport_identifier, data, func),
    layout!(rmw_message_sequence_s, rmw_message_sequence_t; data, size, capacity, allocator),
    layout!(rmw_message_info_sequence_s, rmw_message_info_sequence_t; data, size, capacity, allocator),
    layout!(rosidl_runtime_c__U16String, rosidl_runtime_c__U16String; data, size, capacity),
    layout!(rosidl_runtime_c__U16String__Sequence, rosidl_runtime_c__U16String__Sequence; data, size, capacity, #[cfg(feature = "lyrical")] is_rosidl_buffer, #[cfg(feature = "lyrical")] owns_rosidl_buffer),
    layout!(rosidl_typesupport_introspection_c__MessageMember_s, rosidl_typesupport_introspection_c__MessageMember; name_, type_id_, string_upper_bound_, members_, #[cfg(not(feature = "humble"))] is_key_, is_array_, array_size_, is_upper_bound_, offset_, default_value_, size_function, get_const_function, get_function, fetch_function, assign_function, resize_function, #[cfg(feature = "lyrical")] is_rosidl_buffer_),
    layout!(rosidl_typesupport_introspection_c__MessageMembers_s, rosidl_typesupport_introspection_c__MessageMembers; message_namespace_, message_name_, member_count_, size_of_, #[cfg(not(feature = "humble"))] has_any_key_member_, members_, init_function, fini_function),
    layout!(rosidl_typesupport_introspection_c__ServiceMembers_s, rosidl_typesupport_introspection_c__ServiceMembers; service_namespace_, service_name_, request_members_, response_members_, #[cfg(not(feature = "humble"))] event_members_),
];
const CPP: &[Layout] = &[
    layout!(rosidl_typesupport_introspection_cpp_MessageMember_s, rosidl_typesupport_introspection_cpp::MessageMember_s; name_, type_id_, string_upper_bound_, members_, #[cfg(not(feature = "humble"))] is_key_, is_array_, array_size_, is_upper_bound_, offset_, default_value_, size_function, get_const_function, get_function, fetch_function, assign_function, resize_function, #[cfg(feature = "lyrical")] is_rosidl_buffer_),
    layout!(rosidl_typesupport_introspection_cpp_MessageMembers_s, rosidl_typesupport_introspection_cpp::MessageMembers_s; message_namespace_, message_name_, member_count_, size_of_, #[cfg(not(feature = "humble"))] has_any_key_member_, members_, init_function, fini_function),
    layout!(rosidl_typesupport_introspection_cpp_ServiceMembers_s, rosidl_typesupport_introspection_cpp::ServiceMembers_s; service_namespace_, service_name_, request_members_, response_members_, #[cfg(not(feature = "humble"))] event_members_),
    #[cfg(feature = "humble")]
    layout!(service_type_support_callbacks_t, service_type_support_callbacks_t; service_namespace_, service_name_, request_members_, response_members_),
];
