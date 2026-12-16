// Lease and post between two agents of a running node, with the vstreams
// agent-mail protocol (the layer free-code's ValKeyTransport speaks):
// connect as the node's shared claim user, lease sender and receiver through
// the router (Ed25519 keys, proven claims), post one text message from the
// sender's own ACL user to the receiver's mailbox, read and acknowledge it,
// and release both addresses.
//
// usage: valkey-mail-smoke HOST PORT NODE CLAIM_USER CLAIM_PASS_FILE MACHINE
#include <vstreams/vstreams.hpp>

#include "agent-key.hpp"

#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>

using namespace std::chrono_literals;

static void check(bool ok, const std::string &what) {
    std::cout << (ok ? "ok    " : "FAIL  ") << what << "\n";
    if (!ok) throw std::runtime_error("check failed: " + what);
}

int main(int argc, char **argv) {
    try {
        if (argc != 7)
            throw std::runtime_error("usage: valkey-mail-smoke HOST PORT NODE CLAIM_USER CLAIM_PASS_FILE MACHINE");
        vstreams::Options base;
        base.host = argv[1];
        base.port = std::stoi(argv[2]);
        const std::string node = argv[3], claim_user = argv[4], machine = argv[6];
        std::ifstream pass_file(argv[5]);
        std::string password;
        if (!std::getline(pass_file, password) || password.empty())
            throw std::runtime_error(std::string("cannot read the claim password from ") + argv[5]);
        base.user = claim_user;
        base.password = password;

        namespace am = vstreams::agent_mail;
        vstreams::Connection claims(base);
        check(claims.call("PING").str() == "PONG", "claim user " + claim_user + " answers PING");

        am::Directory dir(claims, node, 10s, 1h);
        auto lease = [&](const std::string &id) {
            const auto key = agent_key::Key::from_name(id);
            am::Identity identity;
            identity.address = node + "/" + id;
            identity.session_id = "smoke-" + id;
            identity.incarnation = "1";
            identity.machine = machine;
            identity.cwd = "/tmp";
            identity.name = "smoke " + id;
            identity.pid = ::getpid();
            const auto claim = dir.claim(identity, key.public_hex(), key.signer());
            check(claim.lease.has_value(), "leased " + identity.address);
            return *claim.lease;
        };
        const auto sender_lease = lease("smoke-sender");
        const auto receiver_lease = lease("smoke-receiver");

        vstreams::Connection sender_conn(am::agent_options(base, sender_lease));
        vstreams::Connection receiver_conn(am::agent_options(base, receiver_lease));
        am::Mail sender_mail(sender_conn, node);
        am::Mail receiver_mail(receiver_conn, node);

        const auto now = std::chrono::system_clock::now().time_since_epoch().count();
        am::Envelope envelope;
        envelope.msg_id = "smoke-" + std::to_string(now);
        envelope.to = receiver_lease.address;
        envelope.kind = "text";
        envelope.payload = "{\"kind\":\"text\",\"text\":\"hello from " + sender_lease.address + "\"}";
        envelope.summary = "smoke";
        envelope.sent_at = "2026-12-16T00:00:00Z";
        const auto accepted = sender_mail.post(sender_lease, envelope);
        check(accepted.seq > 0 || accepted.duplicate, "posted " + envelope.msg_id + " to " + envelope.to);

        bool got = false;
        std::string body;
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (!got && std::chrono::steady_clock::now() < deadline) {
            const auto received = receiver_mail.receive(receiver_lease, 1s);
            for (const auto &record : received.records) {
                if (record.envelope.msg_id == envelope.msg_id) {
                    body = record.envelope.payload;
                    got = true;
                }
            }
        }
        check(got, "receiver read " + envelope.msg_id + " from its mailbox");
        check(body == envelope.payload, "the body arrived unchanged");
        receiver_mail.ack(receiver_lease, {envelope.msg_id});
        std::cout << "ok    acknowledged " << envelope.msg_id << "\n";

        dir.release(sender_conn, sender_lease);
        dir.release(receiver_conn, receiver_lease);
        std::cout << "ok    released both leases\n";
        return 0;
    } catch (const std::exception &e) {
        std::cerr << "error: " << e.what() << "\n";
        return 1;
    }
}
