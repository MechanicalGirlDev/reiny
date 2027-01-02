// Public ROS 2 headers consumed by the redistribution allowlist. What only some
// distributions have is included where it exists.
#include <rcutils/allocator.h>
#include <rcutils/error_handling.h>
#include <rcutils/strdup.h>
#include <rcutils/types/string_array.h>
#include <rcutils/types/uint8_array.h>
#if __has_include(<rmw/discovery_options.h>)  // not in Humble
#include <rmw/discovery_options.h>
#include <rmw/dynamic_message_type_support.h>
#endif
#include <rmw/event.h>
#include <rmw/get_network_flow_endpoints.h>
#include <rmw/get_node_info_and_types.h>
#if __has_include(<rmw/get_service_endpoint_info.h>)  // from Lyrical on
#include <rmw/get_service_endpoint_info.h>
#endif
#include <rmw/get_service_names_and_types.h>
#include <rmw/get_topic_endpoint_info.h>
#include <rmw/get_topic_names_and_types.h>
#include <rmw/qos_profiles.h>
#include <rmw/rmw.h>
#include <rmw/features.h>
#include <rmw/security_options.h>
#include <rmw/validate_full_topic_name.h>
#include <rmw/validate_namespace.h>
#include <rmw/validate_node_name.h>
#include <rosidl_runtime_c/string.h>
#include <rosidl_runtime_c/u16string.h>
#include <rosidl_typesupport_introspection_c/field_types.h>
#include <rosidl_typesupport_introspection_c/message_introspection.h>
#include <rosidl_typesupport_introspection_c/service_introspection.h>
#ifdef __cplusplus
#include <rosidl_typesupport_introspection_cpp/field_types.hpp>
#include <rosidl_typesupport_introspection_cpp/message_introspection.hpp>
#include <rosidl_typesupport_introspection_cpp/service_introspection.hpp>
#if !__has_include(<rosidl_runtime_c/type_hash.h>)
// Humble: a service type support does not name those of its two messages, this does.
#include <rosidl_typesupport_fastrtps_cpp/service_type_support.h>
#endif
#endif
