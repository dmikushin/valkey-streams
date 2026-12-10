// Edge cases of vstreams that the examples do not show, each found by the
// review of the interface: run against a throwaway server (it deletes the
// keys it uses). Exit status 0 when every check holds.
#include <vstreams/vstreams.hpp>

#include <chrono>
#include <cstring>
#include <dirent.h>
#include <iostream>
#include <stdexcept>
#include <string>

using namespace std::chrono_literals;

static int failures = 0;

static void check(bool ok, const char *what) {
    std::cout << (ok ? "ok    " : "FAIL  ") << what << "\n";
    if (!ok) failures++;
}

static int open_fds() {
    int n = 0;
    if (DIR *d = opendir("/proc/self/fd")) {
        while (readdir(d)) n++;
        closedir(d);
    }
    return n;
}

int main(int argc, char **argv) {
    vstreams::Options o;
    for (int i = 1; i + 1 < argc; i += 2) {
        if (!std::strcmp(argv[i], "-h")) o.host = argv[i + 1];
        if (!std::strcmp(argv[i], "-p")) o.port = std::stoi(argv[i + 1]);
    }
    try {
        vstreams::Connection c(o);
        const std::string run = std::to_string(std::chrono::system_clock::now().time_since_epoch().count());

        // A send whose XADD fails inside EXEC (the mailbox key holds a
        // string) must not report Sent, and must not leave its dedup key:
        // the retry has to go through once the key is fixed.
        c.call("SET", "sub:self/a", "agent-a");
        c.call("SET", "mbox:self/a", "not-a-stream");
        vstreams::Sender s(c, "self", "self/b");
        bool threw = false;
        try {
            s.send("self/a", "m-" + run, "x");
        } catch (const vstreams::ReplyError &) {
            threw = true;
        }
        check(threw, "a send that was not stored throws");
        c.call("DEL", "mbox:self/a");
        check(s.send("self/a", "m-" + run, "x") == vstreams::Sender::Result::Sent,
              "the retry with the same mid is stored, not refused as a duplicate");
        check(c.call("XLEN", "mbox:self/a").integer() == 1, "exactly one copy");

        // Malformed addresses and mids are refused before anything is sent.
        int refused_addr = 0;
        for (std::string bad : {std::string(""), std::string("/a"), std::string("a/"), std::string("a//b"),
                                std::string("a,b"), std::string("a\0b", 3)}) {
            try {
                s.send(bad, "m-" + run, "x");
            } catch (const std::invalid_argument &) {
                refused_addr++;
            }
        }
        check(refused_addr == 6, "6 malformed recipient addresses are refused");
        bool bad_mid = false;
        try {
            s.send("self/a", std::string("m\0x", 3), "x");
        } catch (const std::invalid_argument &) {
            bad_mid = true;
        }
        check(bad_mid, "a mid with a NUL byte is refused");
        bool bad_box = false;
        try {
            vstreams::Mailbox::of(c, "self//a", "g", "c");
        } catch (const std::invalid_argument &) {
            bad_box = true;
        }
        check(bad_box, "a mailbox of a malformed address is refused");
        check(vstreams::valid_locator("r/site:01/agent:x"), "':' is an ordinary character");

        // Protocol fields cannot be overridden through `extra`.
        bool refused = false;
        try {
            s.send("self/a", "m2-" + run, "x", {{"from", "someone-else"}});
        } catch (const std::invalid_argument &) {
            refused = true;
        }
        check(refused, "extra may not carry a protocol field");
        bool radio_field = false;
        try {
            s.send("self/a", "m3-" + run, "x", {{"radio_to", "someone-else"}});
        } catch (const std::invalid_argument &) {
            radio_field = true;
        }
        check(radio_field, "extra may not carry a radio_* field");

        // A failed AUTH must not leak the connection.
        c.call("ACL", "SETUSER", "selftest-user", "on", ">right", "+@all", "~*");
        vstreams::Options bad = o;
        bad.user = "selftest-user";
        bad.password = "wrong";
        int before = open_fds();
        for (int i = 0; i < 20; i++) try {
                vstreams::Connection x(bad);
            } catch (const vstreams::ReplyError &) {
            }
        check(open_fds() == before, "20 failed AUTHs leave no open descriptor");
        c.call("ACL", "DELUSER", "selftest-user");

        // reclaim follows XAUTOCLAIM's cursor: with min_idle 0 and a small
        // count it still gets everything pending.
        c.call("DEL", "mbox:self/r");
        for (int i = 0; i < 5; i++) c.call("XADD", "mbox:self/r", "*", "mid", i);
        auto a = vstreams::Mailbox::of(c, "self/r", "g", "a");
        a.join();
        check(a.receive(10).size() == 5, "5 received");
        auto b = vstreams::Mailbox::of(c, "self/r", "g", "b");
        check(b.reclaim(0ms, 5).size() == 5, "reclaim with min_idle 0 gets all 5");
        // A pending entry deleted from the stream comes back as gone, and
        // acknowledging it by id clears it.
        auto pend = b.unacknowledged();
        c.call("XDEL", "mbox:self/r", pend.at(0).id);
        auto again = b.unacknowledged();
        check(again.size() == 5 && again.at(0).gone && again.at(0).fields.empty(), "a deleted pending entry is gone");
        b.ack(again);
        check(b.pending() == 0, "acknowledging it, and the rest, empties the pending list");
        bool zero = false;
        try {
            b.receive(0);
        } catch (const std::invalid_argument &) {
            zero = true;
        }
        check(zero, "receive(0) is refused rather than meaning 'no limit'");

        // Presence renews lease and registration together, and notices a
        // lost lease without touching the registration.
        c.call("DEL", "lease:self/p", "sub:self/p");
        auto p = vstreams::Presence::claim(c, "self/p", "agent-p", 2s, 60s);
        check(p.has_value() && c.call("GET", "sub:self/p").str() == "agent-p", "claim takes the lease and registers");
        c.call("PEXPIRE", "sub:self/p", 1000);
        check(p->renew() && c.call("PTTL", "sub:self/p").integer() > 50000, "renew extends the registration too");
        c.call("SET", "lease:self/p", "someone-else", "PX", 10000);
        c.call("PEXPIRE", "sub:self/p", 1000);
        check(!p->renew() && !p->held(), "a lease taken over is reported lost");
        check(c.call("PTTL", "sub:self/p").integer() <= 1000, "and the registration was not renewed by the loser");
        check(vstreams::Presence::claim(c, "self/p", "agent-q", 2s, 60s) == std::nullopt, "a held address cannot be claimed");

        c.call("DEL", "lease:self/d", "sub:self/d", "agent-meta:self/d", "lease-gen:self/d");
        vstreams::agent_mail::Directory directory(c, 2s, 60s);
        vstreams::agent_mail::Identity identity{"self/d", "session-d", "inc-d", "host-d", "/work/d", "D", 42};
        auto first = directory.claim(identity, "token-d1");
        check(first.lease && first.lease->generation == 1, "first directory claim has generation 1");
        auto conflict = directory.claim(identity, "token-d2");
        check(!conflict.lease && conflict.holder && conflict.holder->machine == "host-d" && conflict.holder->pid == 42,
              "conflicting directory claim reports the holder");
        auto listed = directory.list();
        check(listed.size() == 1 && listed[0].identity.address == "self/d" && listed[0].online,
              "directory lists a reachable online agent");
        c.call("SET", "lease:self/d", "stolen", "PX", 10000);
        check(!directory.renew(*first.lease) && !directory.release(*first.lease), "stolen directory lease is fenced");
        c.call("DEL", "lease:self/d");
        auto second = directory.claim(identity, "token-d2");
        check(second.lease && second.lease->generation == 2, "takeover increments the lease generation");
        check(directory.release(*second.lease), "directory release removes its own lease");
        listed = directory.list();
        check(listed.size() == 1 && !listed[0].online, "retained registration remains reachable but stopped");

        c.call("DEL", "sub:self/a", "mbox:self/a", "mbox:self/r", "lease:self/p", "sub:self/p",
               "lease:self/d", "sub:self/d", "agent-meta:self/d", "lease-gen:self/d");
    } catch (const std::exception &e) {
        std::cout << "FAIL  exception: " << e.what() << "\n";
        failures++;
    }
    std::cout << (failures ? "FAILED" : "done") << "\n";
    return failures ? 1 : 0;
}
