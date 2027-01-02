#!/usr/bin/env bash
# Write ../src/$ROS_DISTRO.rs from the installed headers. Run inside a sourced
# ros:<distribution>-ros-base (linux/amd64) with bindgen-cli 0.72.1, libclang 21 and
# rustfmt 1.99 on PATH. The checked-in files were made from these packages:
#
#            rmw     rcutils  rosidl_runtime_c, rosidl_typesupport_introspection_c/cpp
#   humble   6.1.4   5.1.11   3.1.10   (rosidl_typesupport_fastrtps_cpp 2.2.4)
#   jazzy    7.3.4   6.7.7    4.6.10
#   lyrical  7.10.2  7.1.3    5.2.1
set -euo pipefail
cd "$(dirname "$0")"
case "${ROS_DISTRO:-}" in
  humble) title=Humble ;;
  jazzy) title=Jazzy ;;
  lyrical) title=Lyrical ;;
  *) echo "source ROS 2 Humble, Jazzy or Lyrical first" >&2; exit 1 ;;
esac
prefix=/opt/ros/$ROS_DISTRO
# Only the requested ROS declarations and the types they depend on are emitted.
# The unsupported dynamic-message entry points only take opaque pointers.
includes=()
for dir in "$prefix"/include/*; do includes+=(-I "$dir"); done

# The RMW forwarding surface, including signatures for unsupported calls. A distribution
# emits those of them that its headers have.
rmw_exports=(
  'borrow_loaned_message|compare_gids_equal|context_fini|deserialize|serialize|shutdown|wait'
  'count_(clients|publishers|services|subscribers)'
  '(create|destroy)_(client|guard_condition|node|publisher|service|subscription|wait_set)'
  'event_(set_callback|type_is_supported)|feature_supported|qos_profile_check_compatible'
  '(fini|init)_(publisher|subscription)_allocation|init(_options_(init|copy|fini))?'
  'get_(client|publisher|service|subscriber)_names_and_types_by_node'
  'get_gid_for_(client|publisher)|get_node_names(_with_enclaves)?'
  'get_(implementation_identifier|serialization_format|serialized_message_size)'
  'get_(publishers|subscriptions)_info_by_topic|get_(service|topic)_names_and_types'
  'get_(clients|servers)_info_by_service'
  'node_(assert_liveliness|get_graph_guard_condition)|trigger_guard_condition'
  'publish(_loaned_message|_serialized_message)?'
  'publisher_(assert_liveliness|count_matched_subscriptions|event_init|get_actual_qos|get_network_flow_endpoints|wait_for_all_acked)'
  'return_loaned_message_from_(publisher|subscription)|send_(request|response)'
  'serialization_support_init|service_server_is_available|set_log_severity'
  'client_(request_publisher|response_subscription)_get_actual_qos'
  'service_(request_subscription|response_publisher)_get_actual_qos'
  'client_set_on_new_response_callback|service_set_on_new_request_callback|subscription_set_on_new_message_callback'
  'subscription_(count_matched_publishers|event_init|get_actual_qos|[gs]et_content_filter|get_network_flow_endpoints)'
  'take(_dynamic_message(_with_info)?|_event|_loaned_message(_with_info)?|_request|_response|_sequence|_serialized_message(_with_info)?|_with_info)?'
)
allow_rmw=$(IFS='|'; printf 'rmw_(%s)' "${rmw_exports[*]}")

"${BINDGEN:-bindgen}" ros.hpp \
  --rust-target 1.95 --rust-edition 2024 --use-core \
  --no-layout-tests --no-doc-comments --no-derive-copy --no-derive-debug \
  --no-prepend-enum-name --default-macro-constant-type signed --generate types,vars,functions \
  --allowlist-function "$allow_rmw" \
  --allowlist-function 'rmw_(get_zero_initialized_(context|init_options|names_and_types|topic_endpoint_info_array|event)|get_default_(publisher|subscription)_options|names_and_types_(init|fini)|topic_endpoint_info_array_(init_with_size|fini)|event_fini|validate_(full_topic_name|namespace|node_name))' \
  --allowlist-function 'rmw_(discovery_options_(init|copy|fini)|security_options_(copy|fini)|get_zero_initialized_(discovery|security)_options|get_default_security_options)' \
  --allowlist-function 'rcutils_(strdup|get_default_allocator|get_zero_initialized_uint8_array|set_error_state|get_error_(state|string)|reset_error|string_array_(init|fini)|uint8_array_(init|fini|resize))' \
  --allowlist-type 'rosidl_runtime_c__(U16)?String(__Sequence)?|rosidl_typesupport_introspection_(c__|cpp::)(MessageMember|MessageMembers|ServiceMembers)(_s)?|service_type_support_callbacks_t' \
  --allowlist-var 'RMW_(RET_[A-Z0-9_]+|GID_STORAGE_SIZE|[A-Z_]+_VALID(ATION_[A-Z_]+)?)|rosidl_typesupport_introspection_(c__|cpp::)ROS_TYPE_[A-Z0-9_]+' \
  --blocklist-type '(__)?uint_least16_t|__uint16_t|rosidl_dynamic_typesupport_.*|rosidl_runtime_c__type_description__.*' \
  --raw-line "// Generated from the ROS 2 $title headers; do not edit by hand." \
  --raw-line '// Copyright 2014-2023 Open Source Robotics Foundation, Inc.' \
  --raw-line '// Copyright 2015-2016 Laird Shaw' \
  --raw-line '// Copyright 2018-2021 Amazon.com, Inc. or its affiliates. All Rights Reserved.' \
  --raw-line '// Copyright 2020 Ericsson AB' \
  --raw-line '// Copyright 2023 Sony Group Corporation.' \
  --raw-line '// SPDX-License-Identifier: Apache-2.0' \
  --raw-line '// See LICENSE-APACHE for a copy of the Apache License, Version 2.0.' \
  --raw-line 'pub use super::opaque::*;' \
  --raw-line '// C defines this as SIZE_MAX; bindgen 0.72.1 would emit -1 as i32.' \
  --raw-line 'pub const RMW_DEFAULT_DOMAIN_ID: usize = usize::MAX;' \
  -o "../src/$ROS_DISTRO.rs" -- --target=x86_64-unknown-linux-gnu -x c++ -std=c++17 \
  -isystem "$(cc -print-file-name=include)" "${includes[@]}"
