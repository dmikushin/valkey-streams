// 06 - Sending with an idempotency key.
//
// A client that is not sure its send went through (timeout, reconnect)
// simply sends again with the same mid: the message is stored once. The key
// includes the recipient, so one mid can still go to several recipients.
//
// This server's locator is "example"; "example/alice" and "example/bob" are
// its leaves, registered by leasing them once through the router (only the
// router writes registrations). A message for an address elsewhere goes to
// the router through the inbox stream.
#include "example.hpp"

using namespace std::chrono_literals;

int main(int argc, char **argv) {
    return example::run([&] {
        vstreams::Connection c(example::options(argc, argv));
        c.call("DEL", "mbox:example/alice", "mbox:example/bob", "wake:example-host");
        // Registered for an hour, and nobody holds them afterwards.
        vstreams::agent_mail::Directory dir(c, "example", 10s, 1h);
        for (const char *agent : {"example/alice", "example/bob"}) dir.release(c, example::lease(dir, agent, agent));
        // The sender holds its own lease: a send is its request to the router.
        const auto carol = example::lease(dir, "example/carol", "example/carol");

        vstreams::Sender sender(c, "example", "example/carol");
        const std::string msg1 = example::unique("msg-1"), msg2 = example::unique("msg-2");
        using R = vstreams::Sender::Result;

        auto first = sender.send("example/alice", msg1, "hello").result;
        auto again = sender.send("example/alice", msg1, "hello").result; // a retry
        std::cout << "first send: " << (first == R::Sent ? "sent" : "duplicate")
                  << ", retry: " << (again == R::Sent ? "sent" : "duplicate") << "\n";
        example::check(first == R::Sent && again == R::Duplicate, "the retry is recognised");
        example::check(c.call("XLEN", "mbox:example/alice").integer() == 1, "stored once");

        // Same mid, another recipient: a different message.
        example::check(sender.send("example/bob", msg1, "hello").result == R::Sent, "the same mid reaches bob too");
        std::cout << "msg-1 also sent to example/bob\n";

        // Nobody holds alice's lease: the send also queued a wake entry.
        // (into the wake queue of the machine they run on)
        example::check(c.call("XLEN", "wake:example-host").integer() == 2, "both unleased recipients were woken");
        std::cout << "wake queue: " << c.call("XLEN", "wake:example-host").integer() << " entries\n";

        // Not a leaf of this server: handed to the router.
        example::check(sender.send("elsewhere/dave", msg2, "far away").stream == "inbox",
                       "remote mail goes to the router's inbox");
        std::cout << "a message for elsewhere/dave waits in the router's inbox\n";

        // The same mid to the same recipient with another content is refused.
        bool refused = false;
        try {
            sender.send("example/alice", msg1, "something else");
        } catch (const vstreams::Rejected &e) {
            refused = true;
            std::cout << "a different message under msg-1: " << e.what() << "\n";
        }
        example::check(refused, "a reused mid with another content is refused");

        dir.release(c, carol);
        c.call("DEL", "mbox:example/alice", "mbox:example/bob", "wake:example-host");
    });
}
