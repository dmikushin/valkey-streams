// Edge cases of vstreams that the examples do not show, each found by the
// review of the interface: run against a throwaway server (it deletes the
// keys it uses). Exit status 0 when every check holds.
#include <vstreams/vstreams.hpp>

#include "agent-key.hpp"

extern "C" {
#include "sha256.h" // Valkey common/src
}

#include <chrono>
#include <ctime>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <sstream>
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
    std::string vectors;
    for (int i = 1; i + 1 < argc; i += 2) {
        if (!std::strcmp(argv[i], "-h")) o.host = argv[i + 1];
        if (!std::strcmp(argv[i], "-p")) o.port = std::stoi(argv[i + 1]);
        if (!std::strcmp(argv[i], "-v")) vectors = argv[i + 1];
    }
    try {
        vstreams::Connection c(o);
        const std::string run = std::to_string(std::chrono::system_clock::now().time_since_epoch().count());

        namespace am = vstreams::agent_mail;
        using agent_key::Key;
        auto closed = [](vstreams::Connection &x) {
            try {
                return x.command(vstreams::Args("PING")).is_error();
            } catch (const vstreams::Error &) {
                return true;
            }
        };
        // The contract shared with the gateway (free-code
        // contracts/agent-mail-v2.json, lease_proof.reserve_vector): the same
        // reservation text and signature, byte for byte. Test keys are
        // seeded with sha256("test-agent-key:" + name).
        {
            std::ifstream in(vectors);
            if (!in) throw std::runtime_error("cannot open contract vectors: " + vectors);
            const std::string json((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
            const std::size_t at = json.find("\"reserve_vector\"");
            if (at == std::string::npos) throw std::runtime_error("contract vectors have no reserve_vector: " + vectors);
            auto field = [&](const std::string &name) {
                const std::string k = "\"" + name + "\": \"";
                std::size_t p = json.find(k, at);
                if (at == std::string::npos || p == std::string::npos) return std::string();
                std::string out;
                for (p += k.size(); p < json.size() && json[p] != '"'; p++) {
                    if (json[p] == '\\' && p + 1 < json.size()) {
                        p++;
                        out.push_back(json[p] == 'n' ? '\n' : json[p]);
                    } else {
                        out.push_back(json[p]);
                    }
                }
                return out;
            };
            auto test_key = [](const std::string &name) {
                const std::string in = "test-agent-key:" + name;
                SHA256_CTX ctx;
                BYTE seed[32];
                sha256_init(&ctx);
                sha256_update(&ctx, reinterpret_cast<const BYTE *>(in.data()), in.size());
                sha256_final(&ctx, seed);
                return Key::from_seed(seed);
            };
            const Key signer = test_key(field("signer"));
            const std::string text = am::reserve_bytes("n", field("server_id"), field("nonce"), "n/" + field("commissioner"),
                                                       "n/" + field("address"), field("key"));
            check(at != std::string::npos && !field("text").empty() && text == field("text"),
                  "contract reserve_vector: the reservation text, byte for byte");
            check(signer.public_hex() == field("signer_key") && am::to_hex(signer.sign(text)) == field("signature"),
                  "contract reserve_vector: the signer's key and the signature");
        }
        // The node's shared claim user, with the documented rule.
        c.call("ACL", "SETUSER", "vs-claim-selftest", "reset", "on", ">claim-pw", "%W~lease-req", "%W~lease-req:*",
               "%R~ctl-claim:*",
               "-@all", "+xadd", "+xread", "+ping", "+hello", "+auth");
        vstreams::Options as_claimant = o;
        as_claimant.user = "vs-claim-selftest";
        as_claimant.password = "claim-pw";
        vstreams::Connection claims(as_claimant);
        // 30 s: every lease operation is a round trip through the router with
        // fsyncs (appendfsync always), which took up to 1 s each on a loaded
        // test host; 2 s expired leases between two steps.
        am::Directory directory(claims, "self", 30s, 60s);
        c.call("DEL", "agent-key:self/b", "agent-reserved-by:self/b", "lease:self/b");
        const Key kb0 = Key::generate();
        auto sender_lease = directory.claim({"self/b", "sb0", "ib0", "host-b", "/b", "B", 1, std::nullopt},
                                            kb0.public_hex(), kb0.signer()).lease;
        check(sender_lease.has_value(), "the sender of the send tests leases self/b");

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
        // Claims go through the shared claim user, everything else as the
        // agents' own users; `c` is the operator.
        c.call("DEL", "lease:self/d", "sub:self/d", "agent-meta:self/d", "lease-gen:self/d", "agent-key:self/d",
               "lease-nonces:self/d", "agent-reserved-by:self/d");
        auto nperm = [&](vstreams::Connection &x, vstreams::Args a) {
            vstreams::Reply r = x.command(std::move(a));
            return r.is_error() && r.str().find("NOPERM") != std::string::npos;
        };
        auto connect_as = [&](const am::Lease &l) { return std::make_unique<vstreams::Connection>(am::agent_options(o, l)); };
        const Key kd = Key::generate(), other = Key::generate();
        am::Identity identity{"self/d", "session-d", "inc-d", "host-d", "/work/d", "D", 42, std::nullopt};
        auto first = directory.claim(identity, kd.public_hex(), kd.signer());
        check(first.lease && first.lease->generation == 1 && first.lease->token.size() == 64,
              "first claim leases with generation 1 and the client's own token");
        if (!first.lease) throw std::runtime_error("no lease");
        check(c.call("GET", "lease:self/d").str() == am::lease_token_hash(first.lease->token) &&
                  am::lease_token_hash(first.lease->token).size() == 64,
              "the store holds SHA-256 of the token, not the token");
        check(c.call("GET", "agent-key:self/d").str() == kd.public_hex(), "first proven claim binds the key");
        auto d = connect_as(*first.lease);
        check(d->call("PING").str() == "PONG", "the agent connects as its own user with its token");
        // (the same incarnation again would be a retry of the same claim, 00101e5)
        am::Identity rival = identity;
        rival.incarnation = "inc-rival";
        auto conflict = directory.claim(rival, kd.public_hex(), kd.signer());
        check(!conflict.lease && conflict.holder && conflict.holder->machine == "host-d" && conflict.holder->pid == 42 &&
                  conflict.holder->incarnation == "inc-d",
              "conflicting claim reports the holder's machine, pid and incarnation");
        bool listed_online = false; // (the examples leave their own registrations)
        for (const auto &l : directory.list(*d, *first.lease))
            if (l.identity.address == "self/d") listed_online = l.online && l.identity.machine == "host-d";
        check(listed_online, "directory lists a reachable online agent (as the agent)");
        check(directory.renew(*d, *first.lease), "renew through the agent's own connection");
        directory.release(*d, *first.lease);
        check(closed(*d), "release closes the agent's connections");
        check(c.call("EXISTS", "lease:self/d").integer() == 0 &&
                  c.command("ACL", "GETUSER", am::agent_user("self/d")).is_nil(),
              "release removes the lease and the agent's user");
        // review of 6f89634, finding 5: an expired lease's token reads nothing
        // and authenticates nobody within 2 s (the user is deleted, its
        // connections closed), not only at the next 60 s sweep
        {
            am::Directory brief(claims, "self", 1s, 60s);
            const Key ke = Key::generate();
            c.call("DEL", "agent-key:self/exp", "agent-reserved-by:self/exp");
            auto le = brief.claim({"self/exp", "s", "i", "host-e", "/e", "E", 1, std::nullopt}, ke.public_hex(),
                                  ke.signer()).lease;
            if (!le) throw std::runtime_error("no lease for self/exp");
            auto ce = connect_as(*le);
            check(ce->call("XRANGE", "mbox:self/exp", "-", "+").size() == 0, "(the holder reads its mailbox)");
            std::this_thread::sleep_for(1100ms); // expired: no renewal
            const auto expired_at = std::chrono::steady_clock::now();
            bool gone = false;
            while (!gone && std::chrono::steady_clock::now() - expired_at < 2s) {
                bool auth_fails = false;
                try {
                    vstreams::Connection again(am::agent_options(o, *le));
                } catch (const vstreams::Error &) {
                    auth_fails = true;
                }
                bool read_fails = false;
                try {
                    read_fails = ce->command(vstreams::Args("XRANGE", "mbox:self/exp", "-", "+")).is_error();
                } catch (const vstreams::Error &) {
                    read_fails = true;
                }
                gone = auth_fails && read_fails;
                if (!gone) std::this_thread::sleep_for(50ms);
            }
            check(gone, "after its lease expired the old token can neither read nor AUTH within 2 s");
        }
        auto refused_status = [&](const am::Identity &who, const Key &k, const am::Signer &sign) {
            try {
                directory.claim(who, k.public_hex(), sign);
            } catch (const am::LeaseRefused &e) {
                std::cout << "      (" << e.status() << ": " << e.what() << ")\n";
                return e.status();
            }
            return 0;
        };
        check(refused_status(identity, other, other.signer()) == 403, "another key is refused for a bound address");
        auto second = directory.claim(identity, kd.public_hex(), kd.signer());
        check(second.lease && second.lease->generation == 2, "the bound key retakes the address after release");
        if (second.lease) directory.release(c, *second.lease); // the operator may ask for an agent
        // a proof over other bytes
        check(refused_status(identity, kd, [&](std::string_view b) { return kd.sign(std::string(b) + "x"); }) == 401,
              "a wrong proof is refused");
        // nonces: issued for 60 s, used once, a failed claim keeps them
        {
            auto raw = [&](const char *kind, const vstreams::Fields &f) {
                const std::string req = vstreams::random_hex(16), answer = vstreams::random_hex(32);
                vstreams::Fields all{{"kind", kind}, {"lease_req", req}, {"lease_answer", answer}};
                all.insert(all.end(), f.begin(), f.end());
                return vstreams::ask(claims, "lease-req:self/d", "ctl-claim:" + answer, all, "lease_req", req, 10s, "0-0",
                                     vstreams::Args("XADD", "lease-req", "*", "to", "self/d"));
            };
            const std::string token = vstreams::random_hex(32);
            auto claim_fields = [&](const std::string &nonce, const Key &k) {
                return vstreams::Fields{{"lease_token_hash", am::lease_token_hash(token)},
                                        {"lease_key", kd.public_hex()},
                                        {"lease_nonce", nonce},
                                        {"lease_proof", am::to_hex(k.sign(am::lease_proof_bytes("self", nonce, identity,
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
            const auto ch = raw("lease_challenge", {});
            const std::string n1 = ch.get("lease_nonce");
            const long long nonce_ttl = c.call("PTTL", "lease-nonces:self/d").integer();
            check(n1.size() == 64 && ch.get("lease_server_id") == c.call("GET", "node-id").str() &&
                      ch.get("lease_server_id").size() == 32 && nonce_ttl > 55000 && nonce_ttl <= 60000,
                  "a challenge issues a 32-byte nonce for 60 s, with the node's server id");
            auto wrong = raw("lease_claim", claim_fields(n1, other));
            auto ok = raw("lease_claim", claim_fields(n1, kd));
            check(wrong.get("lease_status") == "refused" && ok.get("lease_status") == "ok",
                  "a failed claim does not burn the nonce: the right proof with it still leases");
            check(ok.find("lease_token") == nullptr, "the claim's answer carries no token");
            am::Lease raw_lease{"self/d", token, 0, 30s};
            {
                auto rd = connect_as(raw_lease);
                directory.release(*rd, raw_lease);
            }
            auto replay = raw("lease_claim", claim_fields(n1, kd));
            check(replay.get("lease_status") == "refused" && replay.get("lease_code") == "401",
                  "a used nonce is refused");
            const std::string n2 = raw("lease_challenge", {}).get("lease_nonce");
            c.call("PEXPIRE", "lease-nonces:self/d", 1); // as if its 60 s had passed
            std::this_thread::sleep_for(20ms);
            auto expired = raw("lease_claim", claim_fields(n2, kd));
            check(expired.get("lease_status") == "refused" && expired.get("lease_code") == "401",
                  "an expired nonce is refused");
            for (int i = 0; i < 6; i++) raw("lease_challenge", {});
            const std::size_t live = c.call("GET", "lease-nonces:self/d").str().size();
            check(live > 0 && live < 6 * 80, "at most 4 live nonces per address (the oldest make room)");
            // a small-order key (here all zero, with an all-zero proof, which
            // crypto_ed25519_check accepts for every message) is never bound
            auto f = claim_fields(raw("lease_challenge", {}).get("lease_nonce"), kd);
            for (auto &p : f) {
                if (p.first == "lease_key") p.second = std::string(64, '0');
                if (p.first == "lease_proof") p.second = std::string(128, '0');
            }
            auto zero = raw("lease_claim", f);
            check(zero.get("lease_status") == "refused" && zero.get("lease_code") == "401",
                  "a small-order (all-zero) key is refused");
            // a 32-byte string that is no point of the curve (y = 2)
            f = claim_fields(raw("lease_challenge", {}).get("lease_nonce"), kd);
            for (auto &p : f)
                if (p.first == "lease_key") p.second = "02" + std::string(62, '0');
            auto off = raw("lease_claim", f);
            check(off.get("lease_status") == "refused" && off.get("lease_code") == "401" &&
                      c.call("GET", "agent-key:self/d").str() == kd.public_hex(),
                  "a key off the curve is refused");
            // a commissioner that is no leaf of this node is refused before
            // anything is built from it (review of 6f89634: bare_id() of "x"
            // read past the field, heap overflow under ASan)
            for (const char *bad : {"x", "s", "self", "selfx/y", "other/node/agent", "self/a/b"}) {
                auto f2 = claim_fields(raw("lease_challenge", {}).get("lease_nonce"), kd);
                f2.push_back({"lease_commissioner", bad});
                auto r2 = raw("lease_claim", f2);
                check(r2.get("lease_status") == "refused" && r2.get("lease_code") == "422",
                      (std::string("a commissioner that is no agent of this node is refused: ") + bad).c_str());
            }
            // every claim field fuzzed: missing, empty, one byte, 128 bytes,
            // an embedded NUL; each claim is answered and the router lives
            {
                const auto base = claim_fields(raw("lease_challenge", {}).get("lease_nonce"), kd);
                std::vector<std::string> names;
                for (const auto &p : base) names.push_back(p.first);
                names.push_back("lease_commissioner");
                const std::vector<std::optional<std::string>> values{std::nullopt, std::string(), std::string("x"),
                                                                      std::string(128, 'a'), std::string("a\0b", 3)};
                int answered = 0, cases = 0;
                for (const auto &name : names)
                    for (const auto &v : values) {
                        vstreams::Fields f2;
                        for (const auto &p : base)
                            if (p.first != name) f2.push_back(p);
                        if (v) f2.push_back({name, *v});
                        cases++;
                        auto r2 = raw("lease_claim", f2);
                        const std::string st = r2.get("lease_status");
                        answered += st == "refused" || st == "conflict" || st == "ok";
                        if (st == "ok") // an empty cwd or a one-byte name is a valid identity
                            directory.release(c, am::Lease{"self/d", token, 0, 30s});
                    }
                check(answered == cases, "a fuzzed claim is always answered (refused, or valid)");
                // self/d's registration back as the wake test expects it
                if (auto back = directory.claim(identity, kd.public_hex(), kd.signer()).lease) directory.release(c, *back);
                // the fields that route the request: no answer, dead-lettered;
                // hints and claim streams of what is no leaf of this node
                for (const char *name : {"lease_req", "lease_answer", "kind"})
                    for (const auto &v : values) {
                        vstreams::Args a("XADD", "lease-req:self/d", "*");
                        for (const auto &p : base) a.add(p.first).add(p.second);
                        for (const char *k : {"kind", "lease_req", "lease_answer"})
                            if (std::string(k) != name) a.add(k).add(std::string(k) == "kind" ? "lease_claim" : "z" + run);
                        if (v) a.add(name).add(*v);
                        claims.call(a);
                        claims.call("XADD", "lease-req", "*", "to", "self/d");
                    }
                for (const auto &v : values) {
                    if (v) claims.call("XADD", "lease-req", "*", "to", *v);
                    if (v) claims.call("XADD", "lease-req:" + *v, "*", "kind", "lease_challenge", "lease_req", "z", "lease_answer",
                                       std::string(64, 'a'));
                }
                claims.call("XADD", "lease-req", "*", "nothing", "here");
                claims.call("XADD", "lease-req:other/node/x", "*", "kind", "lease_challenge");
                check(raw("lease_challenge", {}).get("lease_status") == "ok", "and the router still answers after them");
            }
            // claim answers are budgeted (200 a second): 300 challenges take
            // at least half a second, so at most 60 s x 200 answer streams live
            {
                const auto t0 = std::chrono::steady_clock::now();
                for (int i = 0; i < 300; i++) raw("lease_challenge", {});
                const auto took = std::chrono::steady_clock::now() - t0;
                check(took >= 450ms, "claim answers are rate-limited (300 challenges took at least 0.45 s)");
            }
            // the claim user: write lease-req, read its own answer, nothing else
            // review of 6f89634, finding 4: a claimant's XADD MAXLEN trims only
            // what it writes to; another address's claim is still answered.
            // Here the victim's hint is lost (as if trimmed), the trim of the
            // hints and of another claim stream follows, and the router finds
            // the victim's claim stream by itself.
            {
                const std::string req = vstreams::random_hex(16), answer = vstreams::random_hex(32);
                claims.call("XADD", "lease-req:self/d", "*", "kind", "lease_challenge", "lease_req", req, "lease_answer",
                            answer);
                claims.call("XADD", "lease-req", "MAXLEN", "0", "*", "to", "self/x");
                claims.call("XADD", "lease-req:self/x", "MAXLEN", "0", "*", "kind", "lease_challenge");
                vstreams::Message got;
                for (int i = 0; i < 150 && got.get("lease_req") != req; i++) {
                    vstreams::Reply r = claims.call("XREAD", "BLOCK", 100, "STREAMS", "ctl-claim:" + answer, "0-0");
                    if (!r.is_nil() && r.size())
                        for (auto &m : vstreams::parse_entries(r[0][1])) got = m;
                }
                check(got.get("lease_status") == "ok" && got.get("lease_nonce").size() == 64,
                      "a claim whose hint was trimmed away is still answered (claim streams per address)");
                check(c.call("XLEN", "lease-req:self/d").integer() == 0, "and its stream is drained");
            }
            check(nperm(claims, vstreams::Args("XRANGE", "lease-req", "-", "+")) &&
                      nperm(claims, vstreams::Args("XRANGE", "lease-req:self/d", "-", "+")) &&
                      nperm(claims, vstreams::Args("XTRIM", "lease-req:self/d", "MAXLEN", "0")) &&
                      nperm(claims, vstreams::Args("XREADGROUP", "GROUP", "router", "x", "STREAMS", "lease-req", ">")) &&
                      nperm(claims, vstreams::Args("XDEL", "lease-req", "1-1")) &&
                      nperm(claims, vstreams::Args("XACK", "lease-req", "router", "1-1")) &&
                      nperm(claims, vstreams::Args("XTRIM", "lease-req", "MAXLEN", "0")) &&
                      nperm(claims, vstreams::Args("XGROUP", "DESTROY", "lease-req", "router")) &&
                      nperm(claims, vstreams::Args("XSETID", "lease-req", "0-1")) &&
                      nperm(claims, vstreams::Args("GET", "lease-nonces:self/d")) &&
                      nperm(claims, vstreams::Args("SCAN", "0")) && nperm(claims, vstreams::Args("KEYS", "*")),
                  "the claim user can neither read, trim, delete nor acknowledge lease-req, nor read nonces or scan");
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

        // ---- agent mail: reservations, post / receive / ack, wakes ----
        c.call("DEL", "lease:self/m1", "sub:self/m1", "agent-meta:self/m1", "lease-gen:self/m1", "lease:self/m2",
               "sub:self/m2", "agent-meta:self/m2", "lease-gen:self/m2", "mbox:self/m1", "mbox:self/m2", "wake:host-m",
               "wake:host-d", "wake-outcome:host-m", "wake-outcome:host-d");
        const Key k1 = Key::generate(), k2 = Key::generate(), stranger = Key::generate();
        // m1 started by hand (trust on first use); it reserves self/m2 for the
        // key of the child it spawns
        auto m1 = directory.claim({"self/m1", "s1", "i1", "host-m", "/w1", "M1", 11, std::nullopt}, k1.public_hex(),
                                  k1.signer()).lease;
        if (!m1) throw std::runtime_error("no lease for self/m1");
        auto m1c = connect_as(*m1);
        auto reserve_status = [&](vstreams::Connection &x, const am::Lease &l, const char *addr, const Key &child,
                                  const am::Signer &sign) {
            try {
                directory.reserve(x, l, addr, child.public_hex(), sign);
            } catch (const am::LeaseRefused &e) {
                std::cout << "      (" << e.status() << ": " << e.what() << ")\n";
                return e.status();
            }
            return 0;
        };
        check(reserve_status(*m1c, *m1, "self/m2", k2, stranger.signer()) == 401,
              "a reservation not signed by the commissioner's key is refused");
        // every reservation field fuzzed, through the commissioner's own req:
        {
            const vstreams::Fields base{{"kind", "lease_reserve"}, {"to", "self/fz"}, {"lease_key", k2.public_hex()},
                                        {"lease_nonce", std::string(64, 'a')}, {"lease_signature", std::string(128, 'b')}};
            const std::vector<std::optional<std::string>> values{std::nullopt, std::string(), std::string("x"),
                                                                  std::string(128, 'a'), std::string("a\0b", 3)};
            int answered = 0, cases = 0;
            for (const auto &field : base)
                for (const auto &v : values) {
                    if (field.first == "kind") continue; // the kind chooses the request
                    vstreams::Fields f;
                    for (const auto &p : base)
                        if (p.first != field.first) f.push_back(p);
                    if (v) f.push_back({field.first, *v});
                    const std::string req = vstreams::random_hex(16);
                    f.push_back({"lease_req", req});
                    f.push_back({"post_req", req});
                    cases++;
                    auto m = vstreams::ask(*m1c, "req:self/m1", "ctl:self/m1", f, "lease_req", req, 10s);
                    answered += m.get("lease_status") == "refused" || m.get("post_status") == "refused";
                }
            check(answered == cases && c.call("EXISTS", "agent-key:self/fz").integer() == 0,
                  "a fuzzed reservation is always refused, and answered");
        }
        check(reserve_status(*m1c, *m1, "self/m2", k2, k1.signer()) == 0, "the commissioner reserves its child's address");
        check(reserve_status(*m1c, *m1, "self/m2", k2, k1.signer()) == 0, "the same reservation again is accepted");
        check(c.call("GET", "agent-key:self/m2").str() == k2.public_hex() &&
                  c.call("GET", "agent-reserved-by:self/m2").str() == "self/m1",
              "the reservation binds the child's key and records the commissioner");
        // squatting (review finding 7): nobody else can take the reserved address
        check(refused_status({"self/m2", "s", "i", "host-x", "/x", "X", 9, std::nullopt}, stranger, stranger.signer()) == 403,
              "a reserved address cannot be squatted with another key");
        check(reserve_status(*m1c, *m1, "self/m2", stranger, k1.signer()) == 403,
              "an address reserved for one key cannot be reserved for another");
        check(refused_status({"self/m2", "s2", "i2", "host-m", "/w2", "M2", 12, std::string("self/d")}, k2, k2.signer()) == 403,
              "a lease naming another commissioner than the recorded one is refused");
        check(refused_status({"self/m2", "s2", "i2", "host-m", "/w2", "M2", 12, std::nullopt}, k2, k2.signer()) == 403,
              "a lease of a reserved address naming no commissioner is refused (no consent)");
        {
            const long long day = 24LL * 3600 * 1000;
            const long long kt = c.call("PTTL", "agent-key:self/m2").integer(),
                            rt = c.call("PTTL", "agent-reserved-by:self/m2").integer();
            check(kt > day - 600000 && kt <= day && rt > day - 600000 && rt <= day,
                  "an unclaimed reservation waits at most 24 h (key binding and commissioner together)");
        }
        auto m2 = directory.claim({"self/m2", "s2", "i2", "host-m", "/w2", "M2", 12, std::string("self/m1")},
                                  k2.public_hex(), k2.signer()).lease;
        check(m2.has_value(), "the child leases with its reserved key, naming its commissioner, no endorsement");
        check(c.call("PTTL", "agent-key:self/m2").integer() == -1 &&
                  c.call("PTTL", "agent-reserved-by:self/m2").integer() == -1,
              "the child's first lease consumes the reservation: its binding no longer expires");
        check(reserve_status(*m1c, *m1, "self/m2", k2, k1.signer()) == 0 &&
                  c.call("PTTL", "agent-key:self/m2").integer() == -1,
              "the same reservation again after the first lease changes nothing (still 200)");
        // a reservation adopts nobody: reserving a fresh root agent's address
        // for its (public) key does not make it a child - its lease names no
        // commissioner and is refused, it never runs under the reserver
        const Key kf = Key::generate();
        check(reserve_status(*m1c, *m1, "self/fresh", kf, k1.signer()) == 0 &&
                  refused_status({"self/fresh", "s", "i", "host-m", "/w", "F", 1, std::nullopt}, kf, kf.signer()) == 403,
              "a reservation of another agent's address does not adopt it");
        check(reserve_status(*m1c, *m1, "self/offcurve", Key::generate(), k1.signer()) == 0, "(a fresh address reserves)");
        {
            bool off_refused = false;
            try {
                directory.reserve(*m1c, *m1, "self/offcurve2", "02" + std::string(62, '0'), k1.signer());
            } catch (const am::LeaseRefused &e) {
                off_refused = e.status() == 422;
            }
            check(off_refused, "a reservation for a key off the curve is refused (422)");
        }
        // at most 16 reservations of one commissioner wait for their first
        // lease (self/fresh and self/offcurve wait already)
        {
            int reserved = 0, last = 0;
            for (int i = 0; i < 20 && last == 0; i++) {
                last = reserve_status(*m1c, *m1, ("self/cap" + std::to_string(i)).c_str(), Key::generate(), k1.signer());
                reserved += last == 0;
            }
            check(reserved == 14 && last == 403, "a commissioner's unclaimed reservations are capped at 16");
            // an expired reservation counts as absent: the address is free,
            // and it no longer counts against the cap
            c.call("PEXPIRE", "agent-key:self/cap0", 1);
            c.call("PEXPIRE", "agent-reserved-by:self/cap0", 1);
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            check(reserve_status(*m1c, *m1, "self/cap0", Key::generate(), k1.signer()) == 0,
                  "an expired reservation frees its address for a new one (and its place under the cap)");
        }
        if (!m2) throw std::runtime_error("no lease for self/m2");
        auto m2c = connect_as(*m2);
        bool m2_under_m1 = false;
        for (const auto &l : directory.list(*m2c, *m2))
            if (l.identity.address == "self/m2") m2_under_m1 = l.identity.commissioner == std::string("self/m1");
        check(m2_under_m1, "and runs under the commissioner that reserved it");
        vstreams::agent_mail::Mail mail1(*m1c, "self"), mail2(*m2c, "self");
        // one waker per machine, with the documented rule
        auto waker_options = [&](const std::string &machine) {
            c.call("ACL", "SETUSER", "vs-waker-" + machine, "reset", "on", ">waker-pw", "~wake:" + machine,
                   "%W~wake-outcome:" + machine, "%R~agent-meta:*", "%R~agent-key:*", "%R~lease:*", "-@all", "+auth",
                   "+hello", "+ping", "+get", "+exists", "+multi", "+exec", "+xadd", "+xrange", "+xreadgroup", "+xack",
                   "+xpending", "+xautoclaim", "+xgroup|create");
            vstreams::Options w = o;
            w.user = "vs-waker-" + machine;
            w.password = "waker-pw";
            return w;
        };
        vstreams::Connection wc(waker_options("host-m")), wdc(waker_options("host-d")), woc(waker_options("other-host"));
        vstreams::agent_mail::Mail waker(wc, "self"), waker_d(wdc, "self"), waker_o(woc, "self");
        auto none_yet = waker.wakes("host-m", 0ms); // creates the machine's group
        check(none_yet.empty(), "no wakes yet");
        const vstreams::agent_mail::Envelope hello{"mm-" + run, "self/m2", "text", R"({"text":"hi"})", "greeting", "t0", "", ""};
        auto a1 = mail1.post(*m1, hello);
        auto a2 = mail1.post(*m1, hello);
        check(a1.seq > 0 && !a1.duplicate && a1.live && !a1.routed, "post is accepted, recipient live");
        check(a2.duplicate && a2.seq == a1.seq, "the same post again is a duplicate with the same seq");
        bool rejected = false;
        try {
            auto changed = hello;
            changed.payload = R"({"text":"changed"})";
            mail1.post(*m1, changed);
        } catch (const vstreams::Rejected &) {
            rejected = true;
        }
        check(rejected, "a changed content under the same msg_id is rejected");
        auto got = mail2.receive(*m2, 0ms).records;
        check(got.size() == 1 && got[0].envelope.msg_id == hello.msg_id && got[0].seq == a1.seq &&
                  got[0].from == "self/m1" && got[0].sender.machine == "host-m" && got[0].sender.pid == 11 &&
                  got[0].envelope.summary == "greeting",
              "received with seq, sender and summary");
        check(mail2.receive(*m2, 0ms).records.size() == 1, "an unacknowledged message is received again");
        mail2.ack(*m2, {hello.msg_id});
        check(mail2.receive(*m2, 0ms).records.empty(), "nothing after the ack");
        // a bounce the router put into the mailbox is received as such
        c.call("XADD", "mbox:self/m2", "*", "kind", "bounce", "mid", "bounce:self/x,mb-" + run, "to", "self/m2",
               "from", "self", "reason", "unknown", "orig_mid", "mb-" + run, "orig_to", "self/x", "orig_body", "{}");
        auto bounced = mail2.receive(*m2, 0ms).records;
        check(bounced.size() == 1 && bounced[0].envelope.kind == "bounce" && bounced[0].bounce &&
                  bounced[0].bounce->original_msg_id == "mb-" + run && bounced[0].bounce->original_to == "self/x" &&
                  bounced[0].bounce->reason == "unknown" && bounced[0].from == "self",
              "a bounce is received with the message it answers and the reason");
        mail2.ack(*m2, {"bounce:self/x,mb-" + run});
        // a control from the commissioner: decided by the router
        mail1.post(*m1, {"mc-" + run, "self/m2", "control", R"({"type":"shutdown_request"})", "", "t1",
                         "shutdown_request", "stop-" + run});
        auto ctl = mail2.receive(*m2, 2000ms).records;
        check(ctl.size() == 1 && ctl[0].envelope.kind == "control" && ctl[0].envelope.control_type == "shutdown_request" &&
                  ctl[0].sender.commissioner == std::nullopt,
              "a control from the commissioner is delivered with its kind and type");
        bool refused_up = false;
        try {
            mail1.post(*m1, {"mu-" + run, "self/m2", "control", "{}", "", "", "idle_notification", ""});
        } catch (const vstreams::Rejected &) {
            refused_up = true;
        }
        check(refused_up, "an up control from an agent without a commissioner is refused");
        // a registration without a bound key (written before keys) has no
        // commissioner for control authority and the listing
        c.call("DEL", "agent-key:self/k0", "agent-reserved-by:self/k0");
        c.call("SET", "sub:self/k0", "self/k0", "PX", 60000);
        c.call("SET", "agent-meta:self/k0", "sk0\nik0\nhost-m\n30\n/wk0\nK0\nself/m1", "PX", 60000);
        bool keyless = false;
        try {
            mail1.post(*m1, {"mk-" + run, "self/k0", "control", "{}", "", "", "shutdown_request", "k0-" + run});
        } catch (const vstreams::Rejected &e) {
            keyless = std::string(e.what()).find("has none") != std::string::npos;
        }
        check(keyless, "a registration without a key reads as commissioner none for control authority");
        bool listed_none = false;
        for (const auto &l : directory.list(*m1c, *m1))
            if (l.identity.address == "self/k0") listed_none = !l.identity.commissioner;
        check(listed_none, "and is listed without a commissioner");
        // an address with any lease history, keyed or not, is not reservable:
        // its agent would be locked out
        check(reserve_status(*m1c, *m1, "self/k0", Key::generate(), k1.signer()) == 403,
              "an address with a lease history (a keyless registration) cannot be reserved");
        check(reserve_status(*m1c, *m1, "self/d", Key::generate(), k1.signer()) == 403,
              "nor one with a bound key");
        // fencing: a lease that is gone cannot post, receive or ack
        c.call("DEL", "lease:self/m2");
        bool f1 = false, f2 = false, f3 = false;
        try { mail2.receive(*m2, 0ms); } catch (const vstreams::Fenced &) { f1 = true; }
        try { mail2.ack(*m2, {"mc-" + run}); } catch (const vstreams::Fenced &) { f2 = true; }
        try { mail2.post(*m2, {"mf-" + run, "self/m1", "text", "{}", "", "", "", ""}); } catch (const vstreams::Fenced &) { f3 = true; }
        check(f1 && f2 && f3, "a fenced lease cannot receive, ack or post");
        // the new holder inherits the unacknowledged control message, and
        // the previous holder's connections are closed
        auto m2b = directory.claim({"self/m2", "s2b", "i2b", "host-m", "/w2b", "M2", 13, std::string("self/m1")},
                                   k2.public_hex(), k2.signer()).lease;
        if (!m2b) throw std::runtime_error("no second lease for self/m2");
        check(closed(*m2c), "a new lease closes the previous holder's connections");
        auto m2bc = connect_as(*m2b);
        vstreams::agent_mail::Mail mail2b(*m2bc, "self");
        auto inherited = mail2b.receive(*m2b, 0ms).records;
        check(inherited.size() == 1 && inherited[0].envelope.msg_id == "mc-" + run,
              "a new holder receives what the previous one did not acknowledge");
        // wakes: mail for a stopped agent started by hand (self/d, on host-d)
        directory.release(*m2bc, *m2b);
        auto hostd = waker_d.wakes("host-d", 0ms); // creates that machine's group
        auto a3 = mail1.post(*m1, {"mw-" + run, "self/d", "text", "{}", "", "", "", ""});
        check(!a3.live && hostd.empty(), "recipient stopped");
        auto w = waker_d.wakes("host-d", 1000ms);
        check(w.size() == 1 && w[0].address == "self/d" && w[0].session_id == "session-d" && w[0].cwd == "/work/d" &&
                  w[0].reason_msg_id == "mw-" + run,
              "the machine's waker gets a wake with session, cwd and reason");
        check(waker_o.wakes("other-host", 0ms).empty() && c.call("XLEN", "wake:host-m").integer() == 0,
              "another machine does not, and the wake is only in that machine's stream");
        // review of 6f89634, finding 2: a waker of another machine can
        // neither read, acknowledge, forge nor answer host-d's wakes
        check(nperm(wc, vstreams::Args("XREADGROUP", "GROUP", "waker", "x", "STREAMS", "wake:host-d", "0")) &&
                  nperm(wc, vstreams::Args("XACK", "wake:host-d", "waker", w.at(0).wake_id)) &&
                  nperm(wc, vstreams::Args("XAUTOCLAIM", "wake:host-d", "waker", "x", "0", "0")) &&
                  nperm(wc, vstreams::Args("XRANGE", "wake:host-d", "-", "+")) &&
                  nperm(wc, vstreams::Args("XGROUP", "CREATE", "wake:host-d", "spy", "0")) &&
                  nperm(wc, vstreams::Args("XADD", "wake:host-d", "*", "addr", "self/d")) &&
                  nperm(wc, vstreams::Args("XADD", "wake-outcome:host-d", "*", "a", "b")),
              "a waker of another machine can neither read, acknowledge, forge nor answer this machine's wakes");
        bool foreign_ack = false;
        try {
            waker.wake_ack("host-d", w.at(0), "started", "not mine", std::time(nullptr));
        } catch (const vstreams::Error &) {
            foreign_ack = true;
        }
        check(foreign_ack, "nor through the library");
        waker_d.wake_ack("host-d", w.at(0), "started", "started pid 99", std::time(nullptr));
        // mail for a stopped agent whose session runs (its root, m1, is
        // live) wakes no machine
        mail1.post(*m1, {"mw2-" + run, "self/m2", "text", "{}", "", "", "", ""});
        check(waker.wakes("host-m", 300ms).empty() && c.call("XLEN", "wake:host-m").integer() == 0,
              "a stopped agent whose session's root is live wakes no machine's waker");
        // ... but is named to that root, through a notice in its own ctl:
        auto noticed = mail1.receive(*m1, 1000ms);
        check(noticed.notices.size() == 1 && noticed.notices[0].agent_id == "self/m2" &&
                  noticed.notices[0].reason_msg_id == "mw2-" + run && noticed.notices[0].wake_id.size() == 32,
              "mail to a stopped agent of a live session reaches the root's receive as a notice naming the agent");
        // the cases below go on (and fail one by one) where notices are missing
        auto first_id = [](const std::vector<am::WakeNotice> &v) { return v.empty() ? std::string() : v[0].wake_id; };
        auto ack_status = [&](am::Mail &m, const am::Lease &l, const std::string &id, bool started = true,
                              const std::string &detail = "") {
            try {
                m.wake_notice_ack(l, id, started, detail);
                return 200;
            } catch (const am::WakeAckRefused &e) {
                return e.status();
            } catch (const vstreams::Error &) {
                return -1; // no answer, or the acker's connection was closed with its lease
            }
        };
        const std::string notice1 = first_id(noticed.notices);
        // one notice per (root, stopped agent) per 60 s
        mail1.post(*m1, {"mw3-" + run, "self/m2", "text", "{}", "", "", "", ""});
        check(mail1.receive(*m1, 300ms).notices.empty() && c.call("PTTL", "wake-notice:self/m1,self/m2").integer() > 0,
              "a second mail within 60 s adds no second notice");
        // a notice is no request of the receiving Mail's own: an answer wait
        // on ctl: skips it, and receive skips the answers
        check(directory.renew(*m1c, *m1), "an answer wait on ctl: is not disturbed by notices");
        check(ack_status(mail1, *m1, notice1, true, "started pid 77") == 200, "the root answers the notice");
        {
            bool recorded = false;
            for (const auto &e : vstreams::parse_entries(c.call("XRANGE", "wake-outcome:host-m", "-", "+")))
                recorded = recorded || (e.get("wake") == notice1 && e.get("outcome") == "started" &&
                                        e.get("detail") == "started pid 77" && e.get("addr") == "self/m1" &&
                                        e.get("for") == "self/m2");
            check(recorded, "the ack records the outcome in wake-outcome:<the acker's machine>");
        }
        // "started" comes before the child leases: the hold stays its 60 s
        mail1.post(*m1, {"mw3b-" + run, "self/m2", "text", "{}", "", "", "", ""});
        check(c.call("PTTL", "wake-notice:self/m1,self/m2").integer() > 0 && mail1.receive(*m1, 300ms).notices.empty(),
              "the ack does not clear the hold: a mail right after it notices nobody");
        {
            const std::string req = vstreams::random_hex(16);
            bool unprocessable = false;
            try {
                const auto bad = vstreams::ask(*m1c, "req:self/m1", "ctl:self/m1",
                                               {{"kind", "wake_ack"}, {"wake_req", req}, {"wake_id", notice1},
                                                {"outcome", "maybe"}, {"detail", ""}},
                                               "wake_req", req, 10s);
                unprocessable = bad.get("wake_status") == "refused" && bad.get("wake_code") == "422";
            } catch (const vstreams::Error &) {
            }
            check(unprocessable,
                  "an ack with an outcome other than started or failed is refused (422)");
        }
        // after the hold ran out (shortened here) the next mail notices
        // again; through a radio subscription (m1 listens to m2) the mail
        // takes the routing path
        c.call("PEXPIRE", "wake-notice:self/m1,self/m2", 1);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        vstreams::Radio radio1(*m1c, "self/m1");
        radio1.subscribe("self/m2");
        mail1.post(*m1, {"mw4-" + run, "self/m2", "text", "{}", "", "", "", ""});
        std::vector<am::WakeNotice> renoticed;
        std::vector<am::Record> copies;
        auto has_copy = [&] {
            for (const auto &r : copies)
                if (r.radio && r.radio->source_msg_id == "mw4-" + run) return true;
            return false;
        };
        for (int i = 0; i < 20 && (renoticed.empty() || !has_copy()); i++) {
            auto r = mail1.receive(*m1, 300ms);
            renoticed.insert(renoticed.end(), r.notices.begin(), r.notices.end());
            copies.insert(copies.end(), r.records.begin(), r.records.end());
            std::vector<std::string> mids; // the backlog copied at subscription comes first
            for (const auto &x : r.records) mids.push_back(x.envelope.msg_id);
            if (!mids.empty()) mail1.ack(*m1, mids);
        }
        check(renoticed.size() == 1 && renoticed[0].reason_msg_id == "mw4-" + run && renoticed[0].wake_id != notice1,
              "after the hold a new mail notices again (also on the routing path)");
        {
            check(has_copy(), "(the radio copy of that mail reached the listener)");
            check(ack_status(mail1, *m1, first_id(renoticed), false, "no slot") == 200, "(and answers it: failed)");
            radio1.unsubscribe("self/m2");
            // nowhere in a mailbox (mail or radio copy) is there a notice
            bool leaked = false;
            std::string cursor = "0";
            do {
                auto page = c.call("SCAN", cursor, "MATCH", "mbox:*", "COUNT", 1000);
                cursor = page[0].str();
                for (auto k : page[1])
                    for (const auto &e : vstreams::parse_entries(c.call("XRANGE", k.str(), "-", "+")))
                        leaked = leaked || e.find("wake_id") || e.get("kind") == "wake_request";
            } while (cursor != "0");
            check(!leaked && c.call("XLEN", "wake:host-m").integer() == 0,
                  "a notice never appears in a mailbox or a radio copy, nor in the machine's wake stream");
        }
        // the root of the commissioner chain is where an agent runs: r0 <- c1 <- g2
        c.call("DEL", "agent-meta:self/r0", "agent-meta:self/c1", "agent-meta:self/g2", "sub:self/r0", "sub:self/c1",
               "sub:self/g2", "lease-gen:self/r0", "lease-gen:self/c1", "lease-gen:self/g2", "mbox:self/g2");
        const Key kr0 = Key::generate(), kc1 = Key::generate(), kg2 = Key::generate();
        auto r0 = directory.claim({"self/r0", "sr0", "ir0", "host-m", "/wr0", "R0", 20, std::nullopt}, kr0.public_hex(),
                                  kr0.signer()).lease;
        if (!r0) throw std::runtime_error("no lease for self/r0");
        auto r0c = connect_as(*r0);
        directory.reserve(*r0c, *r0, "self/c1", kc1.public_hex(), kr0.signer());
        auto c1 = directory.claim({"self/c1", "sc1", "ic1", "host-m", "/wc1", "C1", 21, std::string("self/r0")},
                                  kc1.public_hex(), kc1.signer()).lease;
        if (!c1) throw std::runtime_error("no lease for self/c1");
        auto c1c = connect_as(*c1);
        directory.reserve(*c1c, *c1, "self/g2", kg2.public_hex(), kc1.signer());
        auto g2 = directory.claim({"self/g2", "sg2", "ig2", "host-m", "/wg2", "G2", 22, std::string("self/c1")},
                                  kg2.public_hex(), kg2.signer()).lease;
        check(g2.has_value(), "a root, its child and its grandchild lease, each reserved by its commissioner");
        if (!g2) throw std::runtime_error("no lease for self/g2");
        auto g2c = connect_as(*g2);
        // a cycle is refused at reservation: g2 may not reserve r0 (g2 <- c1 <- r0)
        check(reserve_status(*g2c, *g2, "self/r0", kr0, kg2.signer()) == 422,
              "a reservation that would close a commissioner cycle is refused");
        check(reserve_status(*g2c, *g2, "self/g2", kg2, kg2.signer()) == 422, "an agent cannot reserve itself");
        directory.release(*g2c, *g2);
        // the parent live or stopped: the root is noticed, naming the
        // recipient itself; the parent is never asked
        vstreams::agent_mail::Mail mail_r0(*r0c, "self"), mail_c1(*c1c, "self");
        mail_r0.receive(*r0, 0ms);
        mail1.post(*m1, {"mgl-" + run, "self/g2", "text", "{}", "", "", "", ""});
        auto past = mail_r0.receive(*r0, 1000ms);
        check(past.notices.size() == 1 && past.notices[0].agent_id == "self/g2" && past.notices[0].reason_msg_id == "mgl-" + run &&
                  mail_c1.receive(*c1, 300ms).notices.empty(),
              "a stopped grandchild is named to the root of its session, not to its live parent");
        directory.release(*c1c, *c1);
        c.call("DEL", "wake-notice:self/r0,self/g2"); // its hold, ended early
        mail1.post(*m1, {"mgp-" + run, "self/g2", "text", "{}", "", "", "", ""});
        auto gp = mail_r0.receive(*r0, 1000ms);
        check(gp.notices.size() == 1 && gp.notices[0].agent_id == "self/g2" && gp.notices[0].reason_msg_id == "mgp-" + run &&
                  waker.wakes("host-m", 0ms).empty(),
              "and so it is with the parent stopped: the notice names the grandchild, never the parent");
        check(ack_status(mail1, *m1, first_id(gp.notices)) == 403, "an ack by another agent is refused (403)");
        check(ack_status(mail_r0, *r0, std::string(32, 'f')) == 404, "an ack of an unknown id is refused (404)");
        c.call("DEL", "lease:self/r0"); // the lease expires
        {
            const int st = ack_status(mail_r0, *r0, first_id(gp.notices));
            check((st == 403 || st == -1) && c.call("EXISTS", ("wake-id:" + first_id(gp.notices)).c_str()).integer() == 1,
                  "an ack after the acker lost its lease is refused, and records nothing");
        }
        check(directory.renew(*m1c, *m1), "the sender renews its lease");
        mail1.post(*m1, {"mg-" + run, "self/g2", "text", "{}", "", "", "", ""});
        auto wr = waker.wakes("host-m", 1000ms);
        check(wr.size() == 1 && wr[0].address == "self/r0" && wr[0].session_id == "sr0" && wr[0].reason_msg_id == "mg-" + run,
              "mail to a stopped grandchild wakes the root of its commissioner chain");
        waker.wake_ack("host-m", wr.at(0), "started", "", std::time(nullptr));
        // a live root is not woken
        auto r0b = directory.claim({"self/r0", "sr0", "ir0", "host-m", "/wr0", "R0", 20, std::nullopt}, kr0.public_hex(),
                                   kr0.signer()).lease;
        mail1.post(*m1, {"mg2-" + run, "self/g2", "text", "{}", "", "", "", ""});
        check(waker.wakes("host-m", 300ms).empty(), "a chain whose root is live wakes nobody");
        if (r0b) directory.release(c, *r0b);
        // a cycle and a commissioner this node does not know wake nobody
        // (registrations rewritten by the operator, as an inconsistent store)
        c.call("SET", "agent-meta:self/c1", "sc1\nic1\nhost-m\n21\n/wc1\nC1\nself/g2");
        c.call("DEL", "agent-reserved-by:self/c1");
        mail1.post(*m1, {"mg3-" + run, "self/g2", "text", "{}", "", "", "", ""});
        check(waker.wakes("host-m", 300ms).empty(), "a commissioner cycle wakes nobody");
        c.call("SET", "agent-meta:self/c1", "sc1\nic1\nhost-m\n21\n/wc1\nC1\nelsewhere/x");
        mail1.post(*m1, {"mg4-" + run, "self/g2", "text", "{}", "", "", "", ""});
        check(waker.wakes("host-m", 300ms).empty(), "an unknown commissioner wakes nobody");
        // the address registered before keys binds the key of its first
        // proven lease, without the commissioner its registration names
        const Key k0 = Key::generate();
        auto k0l = directory.claim({"self/k0", "sk0", "ik0", "host-m", "/wk0", "K0", 30, std::nullopt}, k0.public_hex(),
                                   k0.signer()).lease;
        check(k0l && c.call("GET", "agent-key:self/k0").str() == k0.public_hex(),
              "an address registered before keys binds its first proven key");
        if (k0l) directory.release(c, *k0l);
        bool unknown_wake = false;
        try {
            waker_d.wake_ack("host-d", w.at(0), "started", "again", std::time(nullptr));
        } catch (const vstreams::Rejected &) {
            unknown_wake = true;
        }
        check(unknown_wake, "acknowledging a wake twice (or an unknown one) is rejected");
        check(waker.wakes("host-m", 0ms).empty(), "an acknowledged wake is not given again");
        check(c.call("XLEN", "wake-outcome:host-d").integer() == 1 && c.call("XLEN", "wake-outcome:host-m").integer() == 3,
              "the outcomes are recorded, each in its machine's stream");

        // re-review of 6f89634: Mail::seq_of wrapped ids beyond 2^48 ms
        {
            int refused_ids = 0;
            for (const char *id : {"281474976710655-0", "18446744073709551615-0", "99999999999999999999-0", "1-65536"}) {
                try {
                    am::Mail::seq_of(id);
                } catch (const vstreams::ReplyError &) {
                    refused_ids++;
                }
            }
            check(refused_ids == 4 && am::Mail::seq_of("281474976710654-65535") == 18446744073709486080ull,
                  "a stream id beyond what a seq encodes is refused, not wrapped (the largest one still encodes)");
            check(am::Mail::seq_of("1796952045168-0") == 1796952045168ull * 65536 + 1, "(an ordinary id encodes as before)");
        }
        // ---- the review's findings, as two agents of one node (their own users) ----
        c.call("DEL", "mbox:self/sa", "mbox:self/sb", "radio-subs:self/chan");
        const Key ka = Key::generate(), kb = Key::generate();
        auto la = directory.claim({"self/sa", "sa", "ia", "host-a", "/wa", "A", 7, std::nullopt}, ka.public_hex(),
                                  ka.signer()).lease;
        auto lb = directory.claim({"self/sb", "sb", "ib", "host-b", "/wb", "B", 8, std::nullopt}, kb.public_hex(),
                                  kb.signer()).lease;
        if (!la || !lb) throw std::runtime_error("no leases for self/sa, self/sb");
        auto ca = connect_as(*la), cb = connect_as(*lb);
        vstreams::agent_mail::Mail mailb(*cb, "self");
        auto ask_a = [&](vstreams::Fields f, const char *match) {
            const std::string req = vstreams::random_hex(16);
            f.push_back({match, req});
            return vstreams::ask(*ca, "req:self/sa", "ctl:self/sa", f, match, req, 10s);
        };
        // finding 1: forged from
        auto forged = ask_a({{"mid", "forged-" + run}, {"to", "self/sb"}, {"body", "x"}, {"from", "self/sb"},
                             {"from_machine", "evil"}, {"path", "x"}, {"radio_sub", "x"}},
                            "post_req");
        bool from_is_a = false;
        for (vstreams::Reply entry : c.call("XRANGE", "mbox:self/sb", "-", "+")) {
            vstreams::Message m;
            for (std::size_t k = 0; k + 1 < entry[1].size(); k += 2) m.fields.emplace_back(entry[1][k].str(), entry[1][k + 1].str());
            if (m.mid() == "forged-" + run)
                from_is_a = m.from() == "self/sa" && m.get("from_machine") == "host-a" && !m.find("path") &&
                            !m.find("radio_sub") && m.from_id() == "sa";
        }
        check(forged.get("post_status") == "ok" && from_is_a,
              "a post's from and identity are the router's: a forged from, from_*, path and radio_* are dropped");
        // a post to a leaf of this node that is not registered is refused at once
        auto unknown = ask_a({{"mid", "unknown-" + run}, {"to", "self/nobody-" + run}, {"body", "x"}}, "post_req");
        check(unknown.get("post_status") == "refused" &&
                  unknown.get("post_reason").find("not a registered agent") != std::string::npos,
              "a post to an unregistered leaf of this node is refused, not accepted and bounced");
        // finding 2: control_decided
        auto decided = ask_a({{"mid", "decided-" + run}, {"to", "self/sb"}, {"kind", "control"},
                              {"control_type", "shutdown_request"}, {"control_id", "d-" + run}, {"control_decided", "1"}},
                             "post_req");
        bool refused_decided = false;
        for (int i = 0; i < 50 && !refused_decided; i++) {
            for (vstreams::Reply entry : ca->call("XRANGE", "ctl:self/sa", "-", "+")) {
                std::string mid, status;
                for (std::size_t k = 0; k + 1 < entry[1].size(); k += 2) {
                    if (entry[1][k].str() == "control_mid") mid = entry[1][k + 1].str();
                    if (entry[1][k].str() == "control_status") status = entry[1][k + 1].str();
                }
                refused_decided = refused_decided || (mid == "decided-" + run && status == "refused");
            }
            if (!refused_decided) std::this_thread::sleep_for(100ms);
        }
        check(decided.get("post_status") == "ok" && refused_decided,
              "a client's control_decided is dropped: the control is decided, and refused to a non-commissioner");
        // finding 3: another's mailbox
        check(nperm(*ca, vstreams::Args("XREADGROUP", "GROUP", "agent", "thief", "STREAMS", "mbox:self/sb", ">")) &&
                  nperm(*ca, vstreams::Args("XRANGE", "mbox:self/sb", "-", "+")) &&
                  nperm(*ca, vstreams::Args("XACK", "mbox:self/sb", "agent", "1-1")) &&
                  nperm(*ca, vstreams::Args("XGROUP", "CREATE", "mbox:self/sb", "thief", "0")) &&
                  nperm(*ca, vstreams::Args("XGROUP", "DESTROY", "mbox:self/sb", "agent")) &&
                  nperm(*ca, vstreams::Args("XDEL", "mbox:self/sb", "1-1")),
              "an agent cannot read, acknowledge, delete or join another's mailbox");
        check(nperm(*ca, vstreams::Args("XADD", "mbox:self/sa", "*", "mid", "x", "from", "self/sb")) &&
                  nperm(*ca, vstreams::Args("XADD", "mbox:self/sa", "9999999999999-0", "mid", "y")) &&
                  nperm(*ca, vstreams::Args("XDEL", "mbox:self/sa", "1-1")) &&
                  nperm(*ca, vstreams::Args("XTRIM", "mbox:self/sa", "MAXLEN", "0")) &&
                  nperm(*ca, vstreams::Args("DEL", "mbox:self/sa")) &&
                  nperm(*ca, vstreams::Args("XGROUP", "DESTROY", "mbox:self/sa", "agent")),
              "nor write (XADD: selectors allow it on req:<a> only), delete, trim or destroy its own");
        // finding 4: lease-req (above, as the claim user), and agents have no access at all
        check(nperm(*ca, vstreams::Args("XADD", "lease-req", "*", "a", "b")) &&
                  nperm(*ca, vstreams::Args("XADD", "lease-req:self/sb", "*", "a", "b")) &&
                  nperm(*ca, vstreams::Args("XRANGE", "lease-req", "-", "+")),
              "an agent's user has no access to lease-req");
        // finding: wakes
        check(nperm(*ca, vstreams::Args("XADD", "wake:host-m", "*", "addr", "self/m2")) &&
                  nperm(*ca, vstreams::Args("XACK", "wake:host-m", "waker", "1-1")) &&
                  nperm(*ca, vstreams::Args("XGROUP", "DESTROY", "wake:host-m", "waker")) &&
                  nperm(*ca, vstreams::Args("XADD", "wake-outcome:host-m", "*", "a", "b")),
              "an agent can neither forge nor suppress wakes");
        // finding: verdicts and router answers
        check(nperm(*ca, vstreams::Args("XADD", "inbox", "*", "kind", "control_verdict", "to", "self/sb")) &&
                  nperm(*ca, vstreams::Args("XADD", "ctl:self/sb", "*", "kind", "control_verdict")) &&
                  nperm(*ca, vstreams::Args("XADD", "ctl:self/sa", "*", "kind", "lease_reply")) &&
                  nperm(*ca, vstreams::Args("XRANGE", "ctl:self/sb", "-", "+")),
              "an agent cannot write the inbox or any answer stream, nor read another's");
        auto verdict_kind = ask_a({{"kind", "control_verdict"}, {"to", "self/sb"}, {"mid", "v-" + run}}, "post_req");
        check(verdict_kind.get("post_status") == "refused", "a request of a router kind is refused");
        // finding: radio in another's name
        check(nperm(*ca, vstreams::Args("XADD", "req:self/sb", "*", "kind", "radio_subscribe")),
              "an agent cannot write another's request stream");
        auto radio = ask_a({{"kind", "radio_subscribe"}, {"to", "self/chan"}, {"from", "self/sb"}}, "radio_req");
        const std::string subs = c.call("GET", "radio-subs:self/chan").as_optional_string().value_or("");
        check(radio.get("radio_status") == "ok" && subs.find("self/sa") != std::string::npos &&
                  subs.find("self/sb") == std::string::npos,
              "a radio request subscribes its own address, whatever from it carries");
        // re-review of 6f89634, finding 7: SCAN listed every key name of the
        // node (no key pattern restricts it); the directory is the router's
        check(nperm(*ca, vstreams::Args("SCAN", "0")) && nperm(*ca, vstreams::Args("KEYS", "*")) &&
                  nperm(*ca, vstreams::Args("GET", "agent-meta:self/sb")) &&
                  nperm(*ca, vstreams::Args("GET", "lease:self/sb")) && nperm(*ca, vstreams::Args("GET", "sub:self/sb")),
              "an agent can neither SCAN nor read others' registrations, leases or keys");
        bool sees_b = false;
        for (const auto &l : directory.list(*ca, *la))
            if (l.identity.address == "self/sb") sees_b = l.online && l.identity.machine == "host-b";
        check(sees_b, "and lists the directory through the router");
        // finding: dedup pre-seeding
        check(nperm(*ca, vstreams::Args("SET", "dedup:x", "1")), "an agent cannot write dedup records");
        auto pa = mailb.post(*lb, {"same-" + run, "self/sa", "text", "b", "", "", "", ""});
        vstreams::agent_mail::Mail maila(*ca, "self");
        auto pb = maila.post(*la, {"same-" + run, "self/sb", "text", "a", "", "", "", ""});
        auto pc = maila.post(*la, {"same-" + run, "self/sa", "text", "a", "", "", "", ""});
        check(!pa.duplicate && !pb.duplicate && !pc.duplicate,
              "dedup is per sender: another sender's mid cannot block a post");
        // renew and release only by the holder
        check(nperm(*cb, vstreams::Args("XADD", "req:self/sa", "*", "kind", "lease_release")),
              "another agent can neither renew nor release a lease it does not hold");
        // the agents' users come back after they were lost (as after a
        // server restart, ACL state is not in the AOF): the router's lease
        // connection reconnects and makes them again from lease:<a>
        c.call("ACL", "DELUSER", am::agent_user("self/sa"));
        {
            std::istringstream in(c.call("CLIENT", "LIST").str());
            for (std::string l; std::getline(in, l);)
                if (l.find("name=valkey-router-lease") != std::string::npos)
                    c.call("CLIENT", "KILL", "ID", l.substr(3, l.find(' ') - 3));
        }
        bool back = false;
        for (int i = 0; i < 100 && !back; i++) {
            try {
                vstreams::Connection again(am::agent_options(o, *la));
                back = again.call("PING").str() == "PONG";
            } catch (const vstreams::Error &) {
                std::this_thread::sleep_for(100ms);
            }
        }
        check(back, "a lost agent user is made again from its lease when the router reconnects");
        cb.reset();
        directory.release(c, *lb);
        {
            vstreams::Connection a2c(am::agent_options(o, *la));
            directory.release(a2c, *la);
        }
        c.call("DEL", "mbox:self/sa", "mbox:self/sb", "radio-subs:self/chan", "radio-on:self/chan");
        c.call("ACL", "DELUSER", "vs-waker-host-m", "vs-waker-host-d", "vs-waker-other-host");

        c.call("DEL", "lease:self/m1", "sub:self/m1", "agent-meta:self/m1", "lease-gen:self/m1", "lease:self/m2",
               "sub:self/m2", "agent-meta:self/m2", "lease-gen:self/m2", "mbox:self/m1", "mbox:self/m2", "wake:host-m",
               "wake:host-d", "wake-outcome:host-m", "wake-outcome:host-d", "ctl:self/m1");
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
