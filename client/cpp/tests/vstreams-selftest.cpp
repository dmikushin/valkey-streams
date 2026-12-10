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
        check(s.send("self/a", "m-" + run, "x").result == vstreams::Sender::Result::Sent,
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

        // ---- agent mail: post / receive / ack under a lease, wakes ----
        c.call("DEL", "lease:self/m1", "sub:self/m1", "agent-meta:self/m1", "lease-gen:self/m1", "lease:self/m2",
               "sub:self/m2", "agent-meta:self/m2", "lease-gen:self/m2", "mbox:self/m1", "mbox:self/m2", "wake",
               "wake-outcome");
        vstreams::agent_mail::Mail mail(c, "self");
        auto m1 = directory.claim({"self/m1", "s1", "i1", "host-m", "/w1", "M1", 11}, "tok-m1").lease;
        auto m2 = directory.claim({"self/m2", "s2", "i2", "host-m", "/w2", "M2", 12}, "tok-m2").lease;
        check(m1 && m2, "two agents lease");
        auto waker = mail.wakes("host-m", 0ms); // creates the machine's group
        check(waker.empty(), "no wakes yet");
        const vstreams::agent_mail::Envelope hello{"mm-" + run, "self/m2", "text", R"({"text":"hi"})", "greeting", "t0"};
        auto a1 = mail.post(*m1, hello);
        auto a2 = mail.post(*m1, hello);
        check(a1.seq > 0 && !a1.duplicate && a1.live && !a1.routed, "post is accepted, recipient live");
        check(a2.duplicate && a2.seq == a1.seq, "the same post again is a duplicate with the same seq");
        bool rejected = false;
        try {
            auto other = hello;
            other.payload = R"({"text":"changed"})";
            mail.post(*m1, other);
        } catch (const vstreams::Rejected &) {
            rejected = true;
        }
        check(rejected, "a changed content under the same msg_id is rejected");
        auto got = mail.receive(*m2, 0ms);
        check(got.size() == 1 && got[0].envelope.msg_id == hello.msg_id && got[0].seq == a1.seq &&
                  got[0].from == "self/m1" && got[0].sender.machine == "host-m" && got[0].sender.pid == 11 &&
                  got[0].envelope.summary == "greeting",
              "received with seq, sender and summary");
        check(mail.receive(*m2, 0ms).size() == 1, "an unacknowledged message is received again");
        mail.ack(*m2, {hello.msg_id});
        check(mail.receive(*m2, 0ms).empty(), "nothing after the ack");
        // a bounce the router put into the mailbox is received as such
        c.call("XADD", "mbox:self/m2", "*", "kind", "bounce", "mid", "bounce:self/x,mb-" + run, "to", "self/m2",
               "from", "self", "reason", "unknown", "orig_mid", "mb-" + run, "orig_to", "self/x", "orig_body", "{}");
        auto bounced = mail.receive(*m2, 0ms);
        check(bounced.size() == 1 && bounced[0].envelope.kind == "bounce" && bounced[0].bounce &&
                  bounced[0].bounce->original_msg_id == "mb-" + run && bounced[0].bounce->original_to == "self/x" &&
                  bounced[0].bounce->reason == "unknown" && bounced[0].from == "self",
              "a bounce is received with the message it answers and the reason");
        mail.ack(*m2, {"bounce:self/x,mb-" + run});
        // a control message and its kind
        mail.post(*m1, {"mc-" + run, "self/m2", "control", R"({"type":"x"})", "", "t1"});
        auto ctl = mail.receive(*m2, 0ms);
        check(ctl.size() == 1 && ctl[0].envelope.kind == "control", "a control message keeps its kind");
        // fencing: a lease taken over cannot post, receive or ack
        c.call("SET", "lease:self/m2", "stolen", "PX", 10000);
        bool f1 = false, f2 = false, f3 = false;
        try { mail.receive(*m2, 0ms); } catch (const vstreams::Fenced &) { f1 = true; }
        try { mail.ack(*m2, {"mc-" + run}); } catch (const vstreams::Fenced &) { f2 = true; }
        try { mail.post(*m2, {"mf-" + run, "self/m1", "text", "{}", "", ""}); } catch (const vstreams::Fenced &) { f3 = true; }
        check(f1 && f2 && f3, "a fenced lease cannot receive, ack or post");
        // the new holder inherits the unacknowledged control message
        c.call("DEL", "lease:self/m2");
        auto m2b = directory.claim({"self/m2", "s2b", "i2b", "host-m", "/w2b", "M2", 13}, "tok-m2b").lease;
        auto inherited = mail.receive(*m2b, 0ms);
        check(m2b && inherited.size() == 1 && inherited[0].envelope.msg_id == "mc-" + run,
              "a new holder receives what the previous one did not acknowledge");
        // wakes: mail for a stopped agent of this machine
        directory.release(*m2b);
        auto a3 = mail.post(*m1, {"mw-" + run, "self/m2", "text", "{}", "", ""});
        check(!a3.live, "recipient stopped");
        auto w = mail.wakes("host-m", 1000ms);
        check(w.size() == 1 && w[0].address == "self/m2" && w[0].session_id == "s2b" && w[0].cwd == "/w2b" &&
                  w[0].reason_msg_id == "mw-" + run,
              "the machine gets a wake with session, cwd and reason");
        check(mail.wakes("other-host", 0ms).empty(), "another machine does not");
        mail.wake_ack("host-m", w.at(0).wake_id, true, "started pid 99");
        check(mail.wakes("host-m", 0ms).empty(), "an acknowledged wake is not given again");
        auto outcome = c.call("XRANGE", "wake-outcome", "-", "+");
        check(outcome.size() == 1, "the outcome is recorded");

        c.call("DEL", "lease:self/m1", "sub:self/m1", "agent-meta:self/m1", "lease-gen:self/m1", "lease:self/m2",
               "sub:self/m2", "agent-meta:self/m2", "lease-gen:self/m2", "mbox:self/m1", "mbox:self/m2", "wake",
               "wake-outcome");
        // A command timeout ends a reply that does not come: the blocked read
        // below would wait 3 s, the connection gives up after 300 ms.
        {
            vstreams::Options timed = o;
            timed.command_timeout = std::chrono::milliseconds(300);
            vstreams::Connection t(timed);
            const auto started = std::chrono::steady_clock::now();
            bool timed_out = false;
            try {
                t.call("XREAD", "BLOCK", 3000, "STREAMS", "self:never", "$");
            } catch (const vstreams::ReplyError &) {
            } catch (const vstreams::Error &) {
                timed_out = true;
            }
            const auto took = std::chrono::steady_clock::now() - started;
            check(timed_out && took < std::chrono::seconds(2), "command_timeout ends a reply that does not come");
            check(t.broken(), "a connection whose reply timed out is broken");
        }
        {
            vstreams::Connection sound(o);
            bool shape = false;
            try {
                sound.call("PING").integer(); // a status reply read as an integer
            } catch (const vstreams::ReplyError &) {
            } catch (const vstreams::Error &) {
                shape = true;
            }
            check(shape && !sound.broken(), "an answer of an unexpected shape leaves the connection sound");
        }

        c.call("DEL", "sub:self/a", "mbox:self/a", "mbox:self/r", "lease:self/p", "sub:self/p",
               "lease:self/d", "sub:self/d", "agent-meta:self/d", "lease-gen:self/d");
    } catch (const std::exception &e) {
        std::cout << "FAIL  exception: " << e.what() << "\n";
        failures++;
    }
    std::cout << (failures ? "FAILED" : "done") << "\n";
    return failures ? 1 : 0;
}
