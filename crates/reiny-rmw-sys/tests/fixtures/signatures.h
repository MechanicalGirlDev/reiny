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

_Static_assert(RMW_DEFAULT_DOMAIN_ID == SIZE_MAX, "default domain sentinel");
_Static_assert(RMW_RET_UNSUPPORTED == 3, "RMW_RET_UNSUPPORTED");
