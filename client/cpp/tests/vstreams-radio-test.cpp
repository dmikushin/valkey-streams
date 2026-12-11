// The C++ radio interface against a routed tree (run by
// server/tests/integration/router.tcl, "Radio: the C++ interface ..."):
// -h/-p the node r/d, -h2/-p2 the root r; r/e/cpp-channel is a channel on r/e
// (never registered: it exists because somebody listens). Exit status 0 when every check holds.
#include <vstreams/vstreams.hpp>

#include "agent-key.hpp"

#include <chrono>
#include <cstring>
#include <iostream>
#include <string>

using namespace std::chrono_literals;

static int failures = 0;

static void check(bool ok, const std::string &what) {
    std::cout << (ok ? "ok    " : "FAIL  ") << what << "\n";
    if (!ok) failures++;
}

int main(int argc, char **argv) {
    vstreams::Options node, root;
    for (int i = 1; i + 1 < argc; i += 2) {
        if (!std::strcmp(argv[i], "-h")) node.host = argv[i + 1];
        if (!std::strcmp(argv[i], "-p")) node.port = std::stoi(argv[i + 1]);
        if (!std::strcmp(argv[i], "-h2")) root.host = argv[i + 1];
        if (!std::strcmp(argv[i], "-p2")) root.port = std::stoi(argv[i + 1]);
    }
    try {
        vstreams::Connection c(node), r(root);
        c.call("SELECT", 0);
        r.call("SELECT", 0);
        const std::string run = std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        // Leased through the router of r/d; the agent then works as its own
        // ACL user.
        vstreams::agent_mail::Directory dir(c, "r/d", 10s, 1h);
        const auto key = agent_key::Key::generate();
        vstreams::agent_mail::Identity me;
        me.address = "r/d/cpp";
        me.name = "cpp-agent";
        auto claim = dir.claim(me, key.public_hex(), key.signer());
        check(claim.lease.has_value(), "r/d/cpp is leased through its router");
        if (!claim.lease) return 1;
        vstreams::Connection agent(vstreams::agent_mail::agent_options(node, *claim.lease));
        vstreams::Radio radio(agent, "r/d/cpp");

        auto s = radio.subscribe("r/e/cpp-channel");
        check(s.created && s.active && !s.subscription_id.empty() && s.to == "r/e/cpp-channel", "subscribe creates");
        auto again = radio.subscribe("r/e/cpp-channel");
        check(!again.created && again.backlog_copies == 0 && again.subscription_id == s.subscription_id,
              "subscribe again is idempotent");

        // bob, on the root, sends as itself: leased through the root's router
        vstreams::agent_mail::Directory root_dir(r, "r", 10s, 1h);
        const auto bob_key = agent_key::Key::generate();
        vstreams::agent_mail::Identity bob_id;
        bob_id.address = "r/bob";
        bob_id.name = "bob";
        auto bob_lease = root_dir.claim(bob_id, bob_key.public_hex(), bob_key.signer()).lease;
        check(bob_lease.has_value(), "r/bob is leased through the root's router");
        if (!bob_lease) return 1;
        vstreams::Sender bob(r, "r", "r/bob");
        bob.send("r/e/cpp-channel", "cpp-" + run, "hello carol");
        auto box = vstreams::Mailbox::of(agent, "r/d/cpp", "agent", "c1");
        box.join();
        auto got = box.receive(10, 10s);
        const std::string mid = "radio:" + s.subscription_id + ":cpp-" + run;
        bool copy = false;
        for (const auto &m : got)
            if (m.mid() == mid && m.get("radio_to") == "r/e/cpp-channel" && m.from() == "r/bob" && m.body() == "hello carol")
                copy = true;
        check(copy, "the copy arrives with its own mid and provenance");

        auto listed = radio.subscriptions();
        bool pending_one = false;
        for (const auto &l : listed)
            if (l.subscription_id == s.subscription_id) pending_one = l.active && l.pending == 1;
        check(pending_one, "listed active with one pending copy");
        box.ack(got);
        for (const auto &l : radio.subscriptions())
            if (l.subscription_id == s.subscription_id) check(l.pending == 0, "no copy pending after the ack");

        auto u = radio.unsubscribe("r/e/cpp-channel");
        check(u.removed && u.subscription_id == s.subscription_id, "unsubscribe removes");
        check(!radio.unsubscribe("r/e/cpp-channel").removed, "a second unsubscribe removes nothing");
        bool inactive = false;
        for (const auto &l : radio.subscriptions())
            if (l.subscription_id == s.subscription_id) inactive = !l.active;
        check(inactive, "listed inactive");

        bool refused = false;
        try {
            radio.subscribe("r/zz/x");
        } catch (const vstreams::ReplyError &e) {
            refused = std::string(e.what()).find("noroute") != std::string::npos;
        }
        check(refused, "an unroutable target is refused with the node's reason");
        bool self = false;
        try {
            radio.subscribe("r/d/cpp");
        } catch (const std::invalid_argument &) {
            self = true;
        }
        check(self, "subscribing to oneself is refused before sending");
    } catch (const std::exception &e) {
        std::cout << "FAIL  exception: " << e.what() << "\n";
        failures++;
    }
    std::cout << (failures ? "FAILED" : "done") << "\n";
    return failures ? 1 : 0;
}
