#include "reiny.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define REQUIRE(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s failed: %s\n", #expr, reiny_last_error()); exit(1); \
} } while (0)
#define OK(expr) REQUIRE((expr) == 0)

int main(int argc, char **argv) {
    REQUIRE(argc == 3); /* Absolute sender and receiver fixture paths. */
    reiny_handle bus = 0, a = 0, b = 0, pub = 0, sub = 0, msg = 0;
    reiny_handle payload = 0, source = 0, source_port = 0;
    const uint8_t binary[] = {0, 255, 1, 0, 128};
    const uint8_t *data = NULL;
    size_t size = 0;
    uint8_t has = 0;
    uint64_t schema = 0;
    OK(reiny_local_bus_new(&bus));
    REQUIRE(reiny_session_shutdown(bus) == -1);
    REQUIRE(reiny_local_bus_new(NULL) == -1);
    REQUIRE(reiny_local_bus_connect(bus, NULL, "c-smoke", argv[1], &a) == -1);
    OK(reiny_local_bus_connect(bus, "sender", "c-smoke", argv[1], &a));
    OK(reiny_local_bus_connect(bus, "receiver", "c-smoke", argv[2], &b));
    OK(reiny_session_subscriber(b, "in", "Binary", 42, &sub));
    REQUIRE(reiny_session_publisher(a, "missing", "Binary", 42, &pub) == -1);
    OK(reiny_session_publisher(a, "out", "Binary", 42, &pub));
    OK(reiny_session_ready(a));
    OK(reiny_session_ready(b));
    REQUIRE(reiny_publisher_send(pub, NULL, 1) == -1);
    OK(reiny_publisher_send(pub, binary, sizeof binary));
    OK(reiny_subscription_receive(sub, 1000, &msg));
    REQUIRE(msg != 0);
    OK(reiny_message_schema(msg, &has, &schema));
    REQUIRE(has == 1 && schema == 42);
    OK(reiny_message_payload(msg, &payload));
    OK(reiny_message_source(msg, &source));
    OK(reiny_message_source_port(msg, &source_port));
    OK(reiny_release(msg));
    OK(reiny_buffer_len(payload, &size));
    OK(reiny_buffer_data(payload, &data));
    REQUIRE(size == sizeof binary && memcmp(data, binary, size) == 0);
    OK(reiny_buffer_len(source, &size));
    OK(reiny_buffer_data(source, &data));
    REQUIRE(size == 6 && memcmp(data, "sender", size) == 0);
    OK(reiny_buffer_len(source_port, &size));
    OK(reiny_buffer_data(source_port, &data));
    REQUIRE(size == 3 && memcmp(data, "out", size) == 0);
    OK(reiny_release(payload));
    REQUIRE(reiny_release(payload) == -1);
    REQUIRE(reiny_buffer_len(payload, &size) == -1);
    REQUIRE(strlen(reiny_last_error()) > 0);
    OK(reiny_publisher_send(pub, NULL, 0));
    OK(reiny_subscription_receive(sub, 1000, &msg));
    REQUIRE(msg != 0);
    OK(reiny_message_payload(msg, &payload));
    OK(reiny_buffer_len(payload, &size));
    REQUIRE(size == 0);
    OK(reiny_release(payload));
    OK(reiny_release(msg));
    OK(reiny_subscription_receive(sub, 1, &msg));
    REQUIRE(msg == 0);
    /* A buffer nobody reads keeps the newest 256 samples and counts what it gave up. */
    uint64_t received = 7, dropped = 7;
    OK(reiny_subscription_stats(sub, &received, &dropped));
    REQUIRE(received == 2 && dropped == 0);
    for (int i = 0; i < 300; i++) OK(reiny_publisher_send(pub, binary, sizeof binary));
    const time_t deadline = time(NULL) + 5;
    do {
        REQUIRE(time(NULL) <= deadline);
        OK(reiny_subscription_stats(sub, &received, &dropped));
    } while (received < 302 || dropped < 44);
    REQUIRE(received == 302 && dropped == 44);
    REQUIRE(reiny_subscription_stats(sub, NULL, &dropped) == -1);
    REQUIRE(reiny_subscription_stats(b, &received, &dropped) == -1);
    REQUIRE(received == 302 && dropped == 44);
    OK(reiny_release(source));
    OK(reiny_release(source_port));
    uint8_t stopping = 2;
    OK(reiny_session_is_shutdown(a, &stopping));
    REQUIRE(stopping == 0);
    OK(reiny_session_is_shutdown(b, &stopping));
    REQUIRE(stopping == 0);
    REQUIRE(reiny_session_is_shutdown(a, NULL) == -1);
    stopping = 2;
    REQUIRE(reiny_session_is_shutdown(bus, &stopping) == -1);
    REQUIRE(stopping == 2); /* Outputs change only on success. */
    /* Releasing a port of a ready module requests its shutdown. */
    OK(reiny_release(pub));
    OK(reiny_session_is_shutdown(a, &stopping));
    REQUIRE(stopping == 1);
    OK(reiny_session_is_shutdown(b, &stopping));
    REQUIRE(stopping == 0);
    OK(reiny_release(sub));
    REQUIRE(reiny_subscription_stats(sub, &received, &dropped) == -1);
    OK(reiny_session_shutdown(a));
    OK(reiny_session_shutdown(b));
    OK(reiny_release(a));
    OK(reiny_release(b));
    OK(reiny_release(bus));
    REQUIRE(reiny_release(0) == -1);
    puts("C ABI smoke passed");
    return 0;
}
