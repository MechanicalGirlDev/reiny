#ifndef REINY_H
#define REINY_H
#include <stddef.h>
#include <stdint.h>

#if defined(_WIN32)
#define REINY_API __declspec(dllimport)
#else
#define REINY_API
#endif
#ifdef __cplusplus
extern "C" {
#endif

/* Ergonomic bridge to the UniFFI facade; not UniFFI's generated ABI.
 * Every function returns 0 on success, -1 on error. Errors are UTF-8, NUL
 * terminated, thread-local, and valid until the next call on that thread.
 * reiny_last_error itself does not clear the error.
 *
 * Handles are nonzero, typed, never reused, and owned by the caller.
 * Release each successful output exactly once using reiny_release.
 * Invalid, released, and wrong-type handles are errors, never pointers.
 * Calls may be concurrent. A call retains its object while executing.
 *
 * Input strings are borrowed NUL-terminated UTF-8 for the duration of a call.
 * Optional strings use NULL for absent. Required strings cannot be NULL.
 * Byte inputs are borrowed for the call: NULL is allowed only with size 0.
 * All output pointers must be writable, aligned, and non-NULL.
 * Outputs are only changed on success; receive returns handle 0 on timeout and
 * once a stop was requested; reiny_session_is_shutdown tells them apart
 * (docs/modules.md).
 *
 * Buffers are owned handles. Their data is read-only and NOT NUL terminated.
 * Pointers from buffer_data remain valid until that buffer is released.
 * Do not free them with free/delete or release concurrently with a read.
 * Message getters create independent owned buffer handles.
 * Schema/timestamp has flags are 0 or 1, with value 0 when absent.
 * Panics become errors in unwind builds; panic=abort cannot be caught.
 */
/* Session constructors require an absolute prepared module-bindings JSON path.
 * Port names, exact sources, and policies come from that contract.
 * Register every declared port with its type name and schema before ready. */
typedef uint64_t reiny_handle;
REINY_API const char *reiny_last_error(void);
REINY_API int32_t reiny_release(reiny_handle handle);
REINY_API int32_t reiny_local_bus_new(reiny_handle *out);
REINY_API int32_t reiny_local_bus_connect(reiny_handle bus, const char *id, const char *domain, const char *module_bindings_path, reiny_handle *out);
REINY_API int32_t reiny_session_open(const char *id, const char *domain, const char *zenoh_config, const char *module_bindings_path, reiny_handle *out);
REINY_API int32_t reiny_session_publisher(reiny_handle session, const char *name, const char *type_name, uint64_t schema, reiny_handle *out);
REINY_API int32_t reiny_session_subscriber(reiny_handle session, const char *name, const char *type_name, uint64_t schema, reiny_handle *out);
REINY_API int32_t reiny_session_ready(reiny_handle session);
REINY_API int32_t reiny_session_shutdown(reiny_handle session);
/* *out is 1 once shutdown was requested, else 0: by the deployment, by
 * reiny_session_shutdown, or because a port was released after
 * reiny_session_ready. */
REINY_API int32_t reiny_session_is_shutdown(reiny_handle session, uint8_t *out);
REINY_API int32_t reiny_publisher_send(reiny_handle publisher, const uint8_t *data, size_t size);
REINY_API int32_t reiny_subscription_receive(reiny_handle subscription, uint64_t timeout_ms, reiny_handle *out);
/* What the receive buffer of a subscription has done since it was opened:
 * *received is every live sample that reached it, those dropped later
 * included, and *dropped is the received samples that a full buffer threw away
 * before they could be read. A retained value of `replay: last` is in neither.
 * *dropped of one call is never larger than its *received.
 * Does not wait for a receive in progress, and works after a shutdown. */
REINY_API int32_t reiny_subscription_stats(reiny_handle subscription, uint64_t *received, uint64_t *dropped);
REINY_API int32_t reiny_message_payload(reiny_handle message, reiny_handle *out);
REINY_API int32_t reiny_message_source(reiny_handle message, reiny_handle *out);
REINY_API int32_t reiny_message_source_port(reiny_handle message, reiny_handle *out);
REINY_API int32_t reiny_message_schema(reiny_handle message, uint8_t *has, uint64_t *value);
REINY_API int32_t reiny_message_timestamp(reiny_handle message, uint8_t *has, uint64_t *value);
REINY_API int32_t reiny_buffer_len(reiny_handle buffer, size_t *out);
REINY_API int32_t reiny_buffer_data(reiny_handle buffer, const uint8_t **out);

#ifdef __cplusplus
}
#endif
#endif
