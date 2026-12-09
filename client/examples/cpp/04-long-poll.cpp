// 04 - Long poll: wait in the server until a message arrives.
//
// receive() with a block time parks the request in the server; it returns as
// soon as a message is added (or empty after the time). The waiting
// connection is busy meanwhile, so the sender uses its own.
#include "example.hpp"

#include <chrono>
#include <thread>

int main(int argc, char **argv) {
    return example::run([&] {
        const auto opts = example::options(argc, argv);
        vstreams::Connection waiter(opts), writer(opts);
        writer.call("DEL", "mbox:example/bob");
        auto box = vstreams::Mailbox::of(waiter, "example/bob", "reader", "c1");
        box.join("$");

        // Nothing there: the call returns empty after 200 ms.
        example::check(box.receive(1, std::chrono::milliseconds(200)).empty(), "an empty mailbox times out");
        std::cout << "timed out after 200 ms with nothing\n";

        using clock = std::chrono::steady_clock;
        clock::time_point sent;
        std::thread t([&] {
            std::this_thread::sleep_for(std::chrono::milliseconds(300));
            sent = clock::now();
            writer.call("XADD", "mbox:example/bob", "*", "mid", "m1", "body", "wake up");
        });
        auto got = box.receive(1, std::chrono::seconds(10));
        auto woke = clock::now();
        t.join();

        example::check(got.size() == 1 && got[0].body() == "wake up", "the waiting reader got the message");
        auto us = std::chrono::duration_cast<std::chrono::microseconds>(woke - sent).count();
        std::cout << "woken by the message " << us << " us after it was sent\n";
        box.ack(got);
        writer.call("DEL", "mbox:example/bob");
    });
}
