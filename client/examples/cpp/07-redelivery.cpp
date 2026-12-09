// 07 - Redelivery: nothing received is lost when a consumer dies.
//
// Messages a consumer received stay in its group's pending list until it
// acknowledges them. Two ways back after a crash:
//   - the same consumer restarts and asks for what it had not acknowledged;
//   - another consumer reclaims what has been pending too long.
#include "example.hpp"

#include <chrono>
#include <thread>

using namespace std::chrono_literals;

int main(int argc, char **argv) {
    return example::run([&] {
        const auto opts = example::options(argc, argv);
        vstreams::Connection c(opts);
        c.call("DEL", "mbox:example/bob");
        for (int i = 1; i <= 4; i++) c.call("XADD", "mbox:example/bob", "*", "mid", i, "body", "task " + std::to_string(i));

        {
            // Worker 1 takes the messages, then its connection is gone
            // without an acknowledgement - as when the process is killed.
            vstreams::Connection doomed(opts);
            auto w1 = vstreams::Mailbox::of(doomed, "example/bob", "workers", "w1");
            w1.join();
            example::check(w1.receive(10).size() == 4, "worker 1 received 4");
            std::cout << "worker 1 received 4 messages and crashed\n";
        }

        // 1. Worker 1 restarts under the same consumer name and resumes.
        //    Meanwhile one of its messages was deleted from the stream
        //    (retention): it comes back as `gone`, to acknowledge only.
        auto first = vstreams::parse_entries(c.call("XRANGE", "mbox:example/bob", "-", "+", "COUNT", 1));
        c.call("XDEL", "mbox:example/bob", first.at(0).id);
        auto w1 = vstreams::Mailbox::of(c, "example/bob", "workers", "w1");
        auto unacked = w1.unacknowledged();
        int gone = 0;
        for (const auto &m : unacked) {
            if (m.gone)
                gone++;
            else
                std::cout << "worker 1, restarted, resumes " << m.mid() << ": " << m.body() << "\n";
        }
        example::check(unacked.size() == 4 && gone == 1, "4 unacknowledged, one of them deleted meanwhile");
        // It finishes two of them (and the gone one), then dies again.
        w1.ack(unacked[0]);
        w1.ack(unacked[1]);
        w1.ack(unacked[2]);
        std::cout << "worker 1 finished two, saw one deleted, and crashed again\n";

        // 2. Worker 2 takes over what has been pending for at least 100 ms.
        auto w2 = vstreams::Mailbox::of(c, "example/bob", "workers", "w2");
        example::check(w2.receive(10).empty(), "nothing new for worker 2");
        std::this_thread::sleep_for(150ms);
        auto taken = w2.reclaim(100ms);
        for (const auto &m : taken) std::cout << "worker 2 reclaimed " << m.mid() << ": " << m.body() << "\n";
        example::check(taken.size() == 1 && taken[0].mid() == "4", "the last one reclaimed");
        w2.ack(taken);
        example::check(w2.pending() == 0, "nothing pending in the end");
        std::cout << "pending in the end: 0\n";

        c.call("DEL", "mbox:example/bob");
    });
}
