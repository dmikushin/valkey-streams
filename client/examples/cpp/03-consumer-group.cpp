// 03 - Read a mailbox through a consumer group and acknowledge.
//
// A consumer group remembers what it has delivered and what was
// acknowledged. Two groups on one mailbox each get every message (fan-out);
// the consumers within one group share the messages.
#include "example.hpp"

int main(int argc, char **argv) {
    return example::run([&] {
        vstreams::Connection c(example::options(argc, argv));
        auto inbox = vstreams::Mailbox::of(c, "example/bob", "reader", "c1");
        auto audit = vstreams::Mailbox::of(c, "example/bob", "audit", "c1");
        c.call("DEL", inbox.key()); // the stream behind the mailbox: mbox:example/bob
        inbox.join();
        audit.join();

        for (int i = 1; i <= 3; i++) c.call("XADD", inbox.key(), "*", "mid", i, "body", "hello " + std::to_string(i));

        auto got = inbox.receive(10);
        for (const auto &m : got) std::cout << "reader got " << m.mid() << ": " << m.body() << "\n";
        std::cout << "pending before ack: " << inbox.pending() << "\n";
        example::check(got.size() == 3 && inbox.pending() == 3, "3 delivered, 3 pending");

        inbox.ack(got);
        std::cout << "pending after ack:  " << inbox.pending() << "\n";
        example::check(inbox.pending() == 0, "acknowledged messages leave the pending list");

        // The other group still has everything to read.
        example::check(audit.receive(10).size() == 3, "the audit group gets all 3 too");
        example::check(inbox.receive(10).empty(), "nothing new for the reader group");
        std::cout << "audit group got the same 3 messages\n";

        c.call("DEL", inbox.key());
    });
}
