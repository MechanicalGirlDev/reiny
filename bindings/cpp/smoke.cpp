#include "reiny.hpp"
#include <chrono>
#include <iostream>
#include <type_traits>

static_assert(!std::is_copy_constructible_v<reiny::Session>);
static_assert(std::is_nothrow_move_constructible_v<reiny::Session>);

int main(int argc, char** argv) {
    if (argc != 3) return 1; // Absolute sender and receiver fixture paths.
    try {
        reiny::LocalBus bus;
        auto sender = bus.connect("sender", "cpp-smoke", argv[1]);
        auto receiver = bus.connect("receiver", "cpp-smoke", argv[2]);
        auto sub = receiver.subscriber("in", "Binary", 42);
        auto pub = sender.publisher("out", "Binary", 42);
        const std::vector<uint8_t> binary = {0, 255, 1, 0, 128};
        sender.ready();
        receiver.ready();
        pub.send(binary);
        auto message = sub.receive(1000);
        if (!message || message->payload().bytes() != binary ||
            message->source() != "sender" || message->source_port() != "out" || message->schema() != 42)
            throw std::runtime_error("message mismatch");
        auto retained = message->payload();
        message.reset();
        auto moved = std::move(retained);
        if (moved.bytes() != binary) throw std::runtime_error("buffer ownership mismatch");
        pub.send({});
        message = sub.receive(1000);
        if (!message || !message->payload().bytes().empty())
            throw std::runtime_error("empty message mismatch");
        if (sub.receive(1)) throw std::runtime_error("expected timeout");
        // A buffer nobody reads keeps the newest 256 samples and counts what it gave up.
        for (int i = 0; i < 300; ++i) pub.send(binary);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (sub.stats().received < 302 || sub.stats().dropped < 44) {
            if (std::chrono::steady_clock::now() > deadline)
                throw std::runtime_error("samples did not arrive");
        }
        const reiny::SubscriberStats stats = sub.stats();
        if (stats.received != 302 || stats.dropped != 44)
            throw std::runtime_error("dropped samples are not counted");
        if (sender.is_shutdown()) throw std::runtime_error("shutdown before it was requested");
        sender.shutdown();
        if (!sender.is_shutdown()) throw std::runtime_error("requested shutdown not reported");
        receiver.shutdown();
        std::cout << "C++ RAII smoke passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
