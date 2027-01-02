/* Independently check the C types of every function in RosFunctions. The Rust
 * table checks the same pointers against the generated Rust declarations. */
#define SIG(name, result, ...) \
  typedef result (*name##_expected)(__VA_ARGS__); \
  _Static_assert(__builtin_types_compatible_p(__typeof__(&name), name##_expected), #name)

SIG(rmw_serialize, rmw_ret_t, const void *, const rosidl_message_type_support_t *, rmw_serialized_message_t *);
SIG(rmw_deserialize, rmw_ret_t, const rmw_serialized_message_t *, const rosidl_message_type_support_t *, void *);
SIG(rcutils_get_default_allocator, rcutils_allocator_t, void);
SIG(rcutils_set_error_state, void, const char *, const char *, size_t);
SIG(rcutils_get_error_string, rcutils_error_string_t, void);
SIG(rcutils_reset_error, void, void);
SIG(rcutils_get_zero_initialized_uint8_array, rcutils_uint8_array_t, void);
SIG(rcutils_uint8_array_init, rcutils_ret_t, rcutils_uint8_array_t *, size_t, const rcutils_allocator_t *);
SIG(rcutils_uint8_array_fini, rcutils_ret_t, rcutils_uint8_array_t *);
SIG(rcutils_uint8_array_resize, rcutils_ret_t, rcutils_uint8_array_t *, size_t);
SIG(rcutils_string_array_init, rcutils_ret_t, rcutils_string_array_t *, size_t, const rcutils_allocator_t *);
SIG(rcutils_string_array_fini, rcutils_ret_t, rcutils_string_array_t *);

SIG(rmw_get_zero_initialized_init_options, rmw_init_options_t, void);
#if __has_include(<rmw/discovery_options.h>)  // not in Humble
SIG(rmw_get_zero_initialized_discovery_options, rmw_discovery_options_t, void);
SIG(rmw_discovery_options_init, rmw_ret_t, rmw_discovery_options_t *, size_t, rcutils_allocator_t *);
SIG(rmw_discovery_options_copy, rmw_ret_t, const rmw_discovery_options_t *, rcutils_allocator_t *, rmw_discovery_options_t *);
SIG(rmw_discovery_options_fini, rmw_ret_t, rmw_discovery_options_t *);
#endif
SIG(rmw_get_default_security_options, rmw_security_options_t, void);
SIG(rmw_get_zero_initialized_security_options, rmw_security_options_t, void);
SIG(rmw_security_options_copy, rmw_ret_t, const rmw_security_options_t *, const rcutils_allocator_t *, rmw_security_options_t *);
SIG(rmw_security_options_fini, rmw_ret_t, rmw_security_options_t *, const rcutils_allocator_t *);
SIG(rcutils_strdup, char *, const char *, rcutils_allocator_t);

_Static_assert(RMW_DEFAULT_DOMAIN_ID == SIZE_MAX, "default domain sentinel");
_Static_assert(RMW_RET_UNSUPPORTED == 3, "RMW_RET_UNSUPPORTED");
