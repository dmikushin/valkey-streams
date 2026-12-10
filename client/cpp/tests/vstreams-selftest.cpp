// Edge cases of vstreams that the examples do not show, each found by the
// review of the interface: run against a throwaway server (it deletes the
// keys it uses). Exit status 0 when every check holds.
#include <vstreams/vstreams.hpp>

#include "agent-key.hpp"

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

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

        // ---- agent-key leases (design "Commissioner"), through the router of "self" ----
        namespace am = vstreams::agent_mail;
        using agent_key::Key;
        c.call("DEL", "lease:self/d", "sub:self/d", "agent-meta:self/d", "lease-gen:self/d", "agent-key:self/d");
        // 30 s: every lease operation is a round trip through the router with
        // fsyncs (appendfsync always), which took up to 1 s each on a loaded
        // test host; 2 s expired leases between two steps.
        am::Directory directory(c, "self", 30s, 60s);
        const Key kd = Key::generate(), other = Key::generate();
        am::Identity identity{"self/d", "session-d", "inc-d", "host-d", "/work/d", "D", 42, std::nullopt};
        auto first = directory.claim(identity, kd.public_hex(), kd.signer());
        check(first.lease && first.lease->generation == 1 && first.lease->token.size() == 64,
              "first claim leases with generation 1 and the client's own token");
        check(first.lease && c.call("GET", "lease:self/d").str() == am::lease_token_hash(first.lease->token) &&
                  c.call("GET", "lease:self/d").str() != first.lease->token,
              "the store holds the token's hash, not the token");
        check(c.call("GET", "agent-key:self/d").str() == kd.public_hex(), "first proven claim binds the key");
        auto conflict = directory.claim(identity, kd.public_hex(), kd.signer());
        check(!conflict.lease && conflict.holder && conflict.holder->machine == "host-d" && conflict.holder->pid == 42 &&
                  conflict.holder->incarnation == "inc-d",
              "conflicting claim reports the holder's machine, pid and incarnation");
        bool listed_online = false; // (the examples leave their own registrations)
        for (const auto &l : directory.list())
            if (l.identity.address == "self/d") listed_online = l.online && l.identity.machine == "host-d";
        check(listed_online, "directory lists a reachable online agent");
        // renew and release need the token only: another Directory, no key
        {
            am::Directory bare(c, "self", 30s, 60s);
            am::Lease copy{"self/d", first.lease->token, 0, 30s};
            check(bare.renew(copy), "renew works by token alone");
            am::Lease wrong{"self/d", std::string(64, '0'), 0, 30s};
            check(!bare.renew(wrong) && !bare.release(wrong), "a wrong token neither renews nor releases");
        }
        check(directory.release(*first.lease), "release by token");
        auto refused_status = [&](const am::Identity &who, const Key &k, const am::Signer &sign,
                                  const std::optional<std::string> &endorsement = std::nullopt) {
            try {
                directory.claim(who, k.public_hex(), sign, endorsement);
            } catch (const am::LeaseRefused &e) {
                std::cout << "      (" << e.status() << ": " << e.what() << ")\n";
                return e.status();
            }
            return 0;
        };
        check(refused_status(identity, other, other.signer()) == 403, "another key is refused for a bound address");
        auto second = directory.claim(identity, kd.public_hex(), kd.signer());
        check(second.lease && second.lease->generation == 2, "the bound key retakes the address after release");
        check(directory.release(*second.lease), "and releases it");
        // a proof over other bytes
        check(refused_status(identity, kd, [&](std::string_view b) { return kd.sign(std::string(b) + "x"); }) == 403,
              "a wrong proof is refused");
        // nonces: single use, 60 s
        {
            auto raw = [&](const char *kind, const vstreams::Fields &f) {
                const std::string req = "raw-" + run + "-" + std::to_string(std::rand());
                vstreams::Reply last = c.call("XREVRANGE", "ctl:self/d", "+", "-", "COUNT", 1);
                std::string from = last.size() ? last[0][0].str() : "0-0";
                vstreams::Args a("XADD", "lease-req", "*", "kind", kind, "mid", "lease-req:" + req, "to", "self/d", "from",
                                 "self/d", "lease_req", req);
                for (const auto &p : f) a.add(p.first).add(p.second);
                c.call(a);
                for (int i = 0; i < 100; i++) {
                    vstreams::Reply r = c.call("XREAD", "BLOCK", 100, "STREAMS", "ctl:self/d", from);
                    if (r.is_nil() || r.size() == 0) continue;
                    for (auto &m : vstreams::parse_entries(r[0][1])) {
                        from = m.id;
                        if (m.get("lease_req") == req) return m;
                    }
                }
                throw std::runtime_error("no lease answer");
            };
            auto claim_fields = [&](const std::string &nonce) {
                return vstreams::Fields{{"lease_token_hash", am::lease_token_hash("raw-token-" + run)},
                                        {"lease_key", kd.public_hex()},
                                        {"lease_nonce", nonce},
                                        {"lease_proof", am::to_hex(kd.sign(am::lease_proof_bytes("self", nonce, identity,
                                                                                                    kd.public_hex())))},
                                        {"lease_session", identity.session_id},
                                        {"lease_incarnation", identity.incarnation},
                                        {"lease_machine", identity.machine},
                                        {"lease_pid", "42"},
                                        {"lease_cwd", identity.cwd},
                                        {"lease_name", identity.name},
                                        {"lease_ttl", "30000"},
                                        {"lease_retention", "60000"}};
            };
            const std::string n1 = raw("lease_challenge", {}).get("lease_nonce");
            const long long nonce_ttl = c.call("PTTL", "lease-nonce:" + n1).integer();
            check(n1.size() == 64 && nonce_ttl > 55000 && nonce_ttl <= 60000, "a challenge issues a 32-byte nonce for 60 s");
            auto ok = raw("lease_claim", claim_fields(n1));
            check(ok.get("lease_status") == "ok" && c.call("EXISTS", "lease-nonce:" + n1).integer() == 0,
                  "a raw claim with the nonce is accepted and consumes it");
            check(ok.get("lease_token").empty() && !ok.find("lease_token"), "the claim's answer carries no token");
            check(raw("lease_release", {{"lease_token", "raw-token-" + run}}).get("lease_status") == "ok",
                  "the raw lease is released by its token");
            auto replay = raw("lease_claim", claim_fields(n1));
            check(replay.get("lease_status") == "refused" && replay.get("lease_code") == "403",
                  "a replayed nonce is refused");
            const std::string n2 = raw("lease_challenge", {}).get("lease_nonce");
            c.call("PEXPIRE", "lease-nonce:" + n2, 1); // as if its 60 s had passed
            std::this_thread::sleep_for(20ms);
            auto expired = raw("lease_claim", claim_fields(n2));
            check(expired.get("lease_status") == "refused" && expired.get("lease_code") == "403",
                  "an expired nonce is refused");
            // a small-order key (here all zero, with an all-zero proof, which
            // crypto_ed25519_check accepts for every message) is never bound
            {
                const std::string n3 = raw("lease_challenge", {}).get("lease_nonce");
                auto f = claim_fields(n3);
                for (auto &p : f) {
                    if (p.first == "lease_key") p.second = std::string(64, '0');
                    if (p.first == "lease_proof") p.second = std::string(128, '0');
                }
                auto zero = raw("lease_claim", f);
                check(zero.get("lease_status") == "refused" && zero.get("lease_code") == "400",
                      "a small-order (all-zero) key is refused");
            }
            // one path: a lease request in the inbox is dead-lettered, not handled
            c.call("XADD", "inbox", "*", "kind", "lease_challenge", "mid", "inbox-lease-" + run, "to", "self/d",
                   "from", "self/d", "lease_req", "inbox-" + run);
            bool dead = false;
            for (int i = 0; i < 100 && !dead; i++) {
                for (vstreams::Reply entry : c.call("XRANGE", "dead", "-", "+"))
                    for (std::size_t k = 0; k + 1 < entry[1].size(); k += 2)
                        dead = dead || (entry[1][k].str() == "mid" && entry[1][k + 1].str() == "inbox-lease-" + run);
                if (!dead) std::this_thread::sleep_for(100ms);
            }
            check(dead, "a lease request in the inbox is dead-lettered, not handled");
        }

        // control characters in a locator: the signed texts are joined with
        // newlines, so "self/a\nb" is no address
        check(!vstreams::valid_locator("self/a\nb") && !vstreams::valid_locator("self/a\x7f") &&
                  !vstreams::valid_locator(std::string("self/a\0b", 8)) && vstreams::valid_locator("self/a:b"),
              "control characters are refused in locators");
        bool newline_refused = false;
        try {
            directory.claim({"self/a\nb", "s", "i", "h", "/", "N", 1, std::nullopt}, kd.public_hex(), kd.signer());
        } catch (const std::invalid_argument &) {
            newline_refused = true;
        }
        check(newline_refused, "a claim for an address with a newline is refused");
        // ---- agent mail: post / receive / ack under a lease, wakes ----
        c.call("DEL", "lease:self/m1", "sub:self/m1", "agent-meta:self/m1", "lease-gen:self/m1", "lease:self/m2",
               "sub:self/m2", "agent-meta:self/m2", "lease-gen:self/m2", "mbox:self/m1", "mbox:self/m2", "wake",
               "wake-outcome");
        vstreams::agent_mail::Mail mail(c, "self");
        const Key k1 = Key::generate(), k2 = Key::generate(), stranger = Key::generate();
        // m1 commissioned m2 (spawned it); m1 itself was started by hand
        auto m1 = directory.claim({"self/m1", "s1", "i1", "host-m", "/w1", "M1", 11, std::nullopt}, k1.public_hex(),
                                  k1.signer()).lease;
        const am::Identity m2_id{"self/m2", "s2", "i2", "host-m", "/w2", "M2", 12, std::string("self/m1")};
        check(refused_status(m2_id, k2, k2.signer()) == 403, "a child's first lease without the endorsement is refused");
        check(refused_status(m2_id, k2, k2.signer(), stranger.endorse("self", "self/m1", "self/m2", k2.public_hex())) == 403,
              "an endorsement by a key that is not the commissioner's is refused");
        auto m2 = directory.claim(m2_id, k2.public_hex(), k2.signer(),
                                  k1.endorse("self", "self/m1", "self/m2", k2.public_hex()))
                      .lease;
        check(m1 && m2, "two agents lease; the child with its commissioner's endorsement");
        auto waker = mail.wakes("host-m", 0ms); // creates the machine's group
        check(waker.empty(), "no wakes yet");
        const vstreams::agent_mail::Envelope hello{"mm-" + run, "self/m2", "text", R"({"text":"hi"})", "greeting", "t0", "", ""};
        auto a1 = mail.post(*m1, hello);
        auto a2 = mail.post(*m1, hello);
        check(a1.seq > 0 && !a1.duplicate && a1.live && !a1.routed, "post is accepted, recipient live");
        check(a2.duplicate && a2.seq == a1.seq, "the same post again is a duplicate with the same seq");
        bool rejected = false;
        try {
            auto changed = hello;
            changed.payload = R"({"text":"changed"})";
            mail.post(*m1, changed);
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
        // a control from the commissioner: decided by the router, kind and
        // type kept, the sender's commissioner carried
        mail.post(*m1, {"mc-" + run, "self/m2", "control", R"({"type":"shutdown_request"})", "", "t1",
                        "shutdown_request", "stop-" + run});
        auto ctl = mail.receive(*m2, 2000ms);
        check(ctl.size() == 1 && ctl[0].envelope.kind == "control" && ctl[0].envelope.control_type == "shutdown_request",
              "a control from the commissioner is delivered with its kind and type");
        bool refused_up = false;
        try {
            mail.post(*m1, {"mu-" + run, "self/m2", "control", "{}", "", "", "idle_notification", ""});
        } catch (const vstreams::Rejected &) {
            refused_up = true;
        }
        check(refused_up, "an up control from an agent without a commissioner is refused");
        // a registration without a bound key (written before keys) has no
        // commissioner for control authority, the listing and wakes
        c.call("SET", "sub:self/k0", "self/k0", "PX", 60000);
        c.call("SET", "agent-meta:self/k0", "sk0\nik0\nhost-m\n30\n/wk0\nK0\nself/m1", "PX", 60000);
        bool keyless = false;
        try {
            mail.post(*m1, {"mk-" + run, "self/k0", "control", "{}", "", "", "shutdown_request", "k0-" + run});
        } catch (const vstreams::Rejected &e) {
            keyless = std::string(e.what()).find("has none") != std::string::npos;
        }
        check(keyless, "a registration without a key reads as commissioner none for control authority");
        bool listed_none = false;
        for (const auto &l : directory.list())
            if (l.identity.address == "self/k0") listed_none = !l.identity.commissioner;
        check(listed_none, "and is listed without a commissioner");
        // fencing: a lease taken over cannot post, receive or ack
        c.call("SET", "lease:self/m2", "stolen", "PX", 10000);
        bool f1 = false, f2 = false, f3 = false;
        try { mail.receive(*m2, 0ms); } catch (const vstreams::Fenced &) { f1 = true; }
        try { mail.ack(*m2, {"mc-" + run}); } catch (const vstreams::Fenced &) { f2 = true; }
        try { mail.post(*m2, {"mf-" + run, "self/m1", "text", "{}", "", "", "", ""}); } catch (const vstreams::Fenced &) { f3 = true; }
        check(f1 && f2 && f3, "a fenced lease cannot receive, ack or post");
        // the new holder inherits the unacknowledged control message
        c.call("DEL", "lease:self/m2");
        auto m2b = directory.claim({"self/m2", "s2b", "i2b", "host-m", "/w2b", "M2", 13, std::nullopt}, k2.public_hex(),
                                   k2.signer()).lease;
        auto inherited = mail.receive(*m2b, 0ms);
        check(m2b && inherited.size() == 1 && inherited[0].envelope.msg_id == "mc-" + run,
              "a new holder receives what the previous one did not acknowledge");
        // wakes: mail for a stopped agent of this machine
        directory.release(*m2b);
        auto a3 = mail.post(*m1, {"mw-" + run, "self/m2", "text", "{}", "", "", "", ""});
        check(!a3.live, "recipient stopped");
        auto w = mail.wakes("host-m", 1000ms);
        check(w.size() == 1 && w[0].address == "self/m2" && w[0].session_id == "s2b" && w[0].cwd == "/w2b" &&
                  w[0].reason_msg_id == "mw-" + run,
              "the machine gets a wake with session, cwd and reason");
        check(mail.wakes("other-host", 0ms).empty(), "another machine does not");
        mail.wake_ack("host-m", w.at(0).wake_id, true, "started pid 99");
        // wakes follow the commissioner chain to its root
        c.call("DEL", "agent-meta:self/r0", "agent-meta:self/c1", "agent-meta:self/g2", "sub:self/r0", "sub:self/c1",
               "sub:self/g2", "lease-gen:self/r0", "lease-gen:self/c1", "lease-gen:self/g2", "mbox:self/g2");
        const Key kr0 = Key::generate(), kc1 = Key::generate(), kg2 = Key::generate();
        auto r0 = directory.claim({"self/r0", "sr0", "ir0", "host-m", "/wr0", "R0", 20, std::nullopt}, kr0.public_hex(),
                                  kr0.signer()).lease;
        auto c1 = directory.claim({"self/c1", "sc1", "ic1", "host-m", "/wc1", "C1", 21, std::string("self/r0")},
                                  kc1.public_hex(), kc1.signer(),
                                  kr0.endorse("self", "self/r0", "self/c1", kc1.public_hex())).lease;
        auto g2 = directory.claim({"self/g2", "sg2", "ig2", "host-m", "/wg2", "G2", 22, std::string("self/c1")},
                                  kg2.public_hex(), kg2.signer(),
                                  kc1.endorse("self", "self/c1", "self/g2", kg2.public_hex())).lease;
        check(r0 && c1 && g2, "a root, its child and its grandchild lease");
        directory.release(*r0);
        directory.release(*c1);
        directory.release(*g2);
        // the bound child keeps its commissioner without a new endorsement
        auto c1b = directory.claim({"self/c1", "sc1", "ic1", "host-m", "/wc1", "C1", 21, std::string("self/r0")},
                                   kc1.public_hex(), kc1.signer()).lease;
        check(c1b.has_value(), "a bound child keeps its commissioner without a new endorsement");
        if (c1b) directory.release(*c1b);
        check(directory.renew(*m1), "the sender renews its lease");
        mail.post(*m1, {"mg-" + run, "self/g2", "text", "{}", "", "", "", ""});
        auto wr = mail.wakes("host-m", 1000ms);
        check(wr.size() == 1 && wr[0].address == "self/r0" && wr[0].session_id == "sr0" && wr[0].reason_msg_id == "mg-" + run,
              "mail to a stopped grandchild wakes the root of its commissioner chain");
        mail.wake_ack("host-m", wr.at(0).wake_id, true, "");
        // a live root is not woken
        auto r0b = directory.claim({"self/r0", "sr0", "ir0", "host-m", "/wr0", "R0", 20, std::nullopt}, kr0.public_hex(),
                                   kr0.signer()).lease;
        directory.renew(*m1);
        mail.post(*m1, {"mg2-" + run, "self/g2", "text", "{}", "", "", "", ""});
        check(mail.wakes("host-m", 300ms).empty(), "a chain whose root is live wakes nobody");
        directory.release(*r0b);
        // a commissioner cycle is refused at lease time: r0 may not name g2
        // (g2 <- c1 <- r0), even with g2's endorsement
        check(refused_status({"self/r0", "sr0", "ir0", "host-m", "/wr0", "R0", 20, std::string("self/g2")}, kr0,
                             kr0.signer(), kg2.endorse("self", "self/g2", "self/r0", kr0.public_hex())) == 422,
              "a commissioner that would close a cycle is refused");
        // a cycle and a commissioner this node does not know wake nobody
        // (registrations rewritten by the operator, as an inconsistent store)
        c.call("SET", "agent-meta:self/c1", "sc1\nic1\nhost-m\n21\n/wc1\nC1\nself/g2");
        directory.renew(*m1);
        mail.post(*m1, {"mg3-" + run, "self/g2", "text", "{}", "", "", "", ""});
        check(mail.wakes("host-m", 300ms).empty(), "a commissioner cycle wakes nobody");
        c.call("SET", "agent-meta:self/c1", "sc1\nic1\nhost-m\n21\n/wc1\nC1\nelsewhere/x");
        directory.renew(*m1);
        mail.post(*m1, {"mg4-" + run, "self/g2", "text", "{}", "", "", "", ""});
        check(mail.wakes("host-m", 300ms).empty(), "an unknown commissioner wakes nobody");
        // self-commission, unregistered and unkeyed commissioners
        const Key ks = Key::generate();
        check(refused_status({"self/sc", "s", "i", "host-m", "/w", "S", 1, std::string("self/sc")}, ks, ks.signer(),
                             ks.endorse("self", "self/sc", "self/sc", ks.public_hex())) == 422,
              "an agent cannot commission itself");
        check(refused_status({"self/u1", "s", "i", "host-m", "/w", "U", 1, std::string("self/nobody")}, ks, ks.signer(),
                             ks.endorse("self", "self/nobody", "self/u1", ks.public_hex())) == 422,
              "an unregistered commissioner is refused");
        check(refused_status({"self/u2", "s", "i", "host-m", "/w", "U", 1, std::string("self/k0")}, ks, ks.signer(),
                             ks.endorse("self", "self/k0", "self/u2", ks.public_hex())) == 422,
              "a commissioner without a bound key is refused");
        // the address registered before keys binds the key of its first proven lease
        const Key k0 = Key::generate();
        auto k0l = directory.claim({"self/k0", "sk0", "ik0", "host-m", "/wk0", "K0", 30, std::nullopt}, k0.public_hex(),
                                   k0.signer()).lease;
        check(k0l && c.call("GET", "agent-key:self/k0").str() == k0.public_hex(),
              "an address registered before keys binds its first proven key");
        if (k0l) directory.release(*k0l);
        bool unknown_wake = false;
        try {
            mail.wake_ack("host-m", w.at(0).wake_id, true, "again");
        } catch (const vstreams::Rejected &) {
            unknown_wake = true;
        }
        check(unknown_wake, "acknowledging a wake twice (or an unknown one) is rejected");
        check(mail.wakes("host-m", 0ms).empty(), "an acknowledged wake is not given again");
        auto outcome = c.call("XRANGE", "wake-outcome", "-", "+");
        check(outcome.size() == 2, "the outcomes are recorded");

        // ---- the router is the only writer: an agent's ACL user ----
        // (design "Commissioner", "ACL"): read-only on the lease keys.
        c.call("ACL", "SETUSER", "agent-selftest", "reset", "on", ">agent-pw", "~mbox:*", "~dedup:*", "~inbox", "~wake",
               "~wake-outcome", "%W~lease-req", "%R~ctl:*", "%R~radio-on:*", "%R~radio-mine:*", "%R~lease:*", "%R~lease-gen:*",
               "%R~sub:*", "%R~agent-meta:*", "%R~agent-key:*", "%R~lease-nonce:*", "+@all", "-@dangerous",
               "-@admin");
        {
            vstreams::Options as_agent = o;
            as_agent.user = "agent-selftest";
            as_agent.password = "agent-pw";
            vstreams::Connection ac(as_agent);
            int denied = 0;
            for (const char *k : {"lease:self/acl", "sub:self/acl", "agent-meta:self/acl", "agent-key:self/acl",
                                  "lease-gen:self/acl"}) {
                vstreams::Reply r = ac.command("SET", k, "forged");
                if (r.is_error() && r.str().find("NOPERM") != std::string::npos) denied++;
            }
            check(denied == 5 && c.call("EXISTS", "lease:self/acl").integer() == 0,
                  "the agent ACL user cannot write lease, registration or key directly");
            am::Directory agent_dir(ac, "self", 30s, 60s);
            const Key ka = Key::generate();
            auto la = agent_dir.claim({"self/acl", "sa", "ia", "host-a", "/wa", "A", 7, std::nullopt}, ka.public_hex(),
                                      ka.signer()).lease;
            check(la && c.call("GET", "lease:self/acl").str() == am::lease_token_hash(la->token),
                  "but it leases through the router");
            int unreadable = 0;
            for (vstreams::Args a : {vstreams::Args("XRANGE", "lease-req", "-", "+"),
                                     vstreams::Args("XREAD", "STREAMS", "lease-req", "0"),
                                     vstreams::Args("XREADGROUP", "GROUP", "router", "peer", "STREAMS", "lease-req", ">")}) {
                vstreams::Reply r = ac.command(a);
                if (r.is_error() && r.str().find("NOPERM") != std::string::npos) unreadable++;
            }
            check(unreadable == 3, "the agent user can write lease-req but not XRANGE, XREAD or XREADGROUP it");
            // A peer of the node with the same rights: every value it can read
            // under lease:self/acl and ctl:self/acl, tried as the token.
            {
                vstreams::Connection peer_c(as_agent);
                am::Directory peer(peer_c, "self", 30s, 60s);
                std::vector<std::string> seen{peer_c.call("GET", "lease:self/acl").str()};
                bool token_seen = seen[0] == la->token;
                for (vstreams::Reply entry : peer_c.call("XRANGE", "ctl:self/acl", "-", "+"))
                    for (vstreams::Reply v : entry[1]) {
                        seen.push_back(v.str());
                        token_seen = token_seen || v.str().find(la->token) != std::string::npos;
                    }
                check(!token_seen && seen.size() > 1, "no token can be read from lease:* or ctl:*");
                bool took = false;
                for (const auto &guess : seen) {
                    am::Lease stolen{"self/acl", guess, 0, 30s};
                    took = took || peer.renew(stolen) || peer.release(stolen);
                }
                check(!took && c.call("GET", "lease:self/acl").str() == am::lease_token_hash(la->token),
                      "another agent of the node can neither renew nor release a lease it does not hold");
            }
            am::Mail agent_mail(ac, "self");
            check(la && agent_mail.receive(*la, 0ms).empty() && agent_dir.renew(*la) && agent_dir.release(*la),
                  "and receives, renews and releases under that lease");
        }
        c.call("ACL", "DELUSER", "agent-selftest");

        c.call("DEL", "lease:self/m1", "sub:self/m1", "agent-meta:self/m1", "lease-gen:self/m1", "lease:self/m2",
               "sub:self/m2", "agent-meta:self/m2", "lease-gen:self/m2", "mbox:self/m1", "mbox:self/m2", "wake",
               "wake-outcome", "ctl:self/m1");
        c.call("DEL", "agent-meta:self/r0", "agent-meta:self/c1", "agent-meta:self/g2", "sub:self/r0", "sub:self/c1",
               "sub:self/g2", "lease-gen:self/r0", "lease-gen:self/c1", "lease-gen:self/g2", "mbox:self/g2");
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

        c.call("DEL", "sub:self/a", "mbox:self/a", "mbox:self/r", "lease:self/d", "sub:self/d", "agent-meta:self/d",
               "lease-gen:self/d", "agent-key:self/d");
    } catch (const std::exception &e) {
        std::cout << "FAIL  exception: " << e.what() << "\n";
        failures++;
    }
    std::cout << (failures ? "FAILED" : "done") << "\n";
    return failures ? 1 : 0;
}
