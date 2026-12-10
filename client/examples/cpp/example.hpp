// Shared by the examples: command-line options and a check that stops an
// example with a message when something is not as expected (so each example
// is also a test: it exits 0 only if everything it shows actually happened).
#pragma once

#include <vstreams/vstreams.hpp>

#include "agent-key.hpp"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>

namespace example {

// -h host  -p port  -s unix-socket  -a password  [--user name]
inline vstreams::Options options(int argc, char **argv) {
    vstreams::Options o;
    for (int i = 1; i + 1 < argc; i += 2) {
        std::string a = argv[i], v = argv[i + 1];
        if (a == "-h") o.host = v;
        else if (a == "-p") o.port = std::stoi(v);
        else if (a == "-s") o.unix_socket = v;
        else if (a == "-a") o.password = v;
        else if (a == "--user") o.user = v;
        else throw std::invalid_argument("unknown option " + a);
    }
    return o;
}

// A message id that is new on every run: an idempotency key outlives the
// run that set it (one hour), so a rerun with fixed ids would be a duplicate.
inline std::string unique(const std::string &name) {
    static const auto run = std::chrono::system_clock::now().time_since_epoch().count();
    return name + "-" + std::to_string(run);
}

inline void check(bool ok, const std::string &what) {
    if (!ok) throw std::runtime_error("check failed: " + what);
}

// Leases `address` (a leaf of the node `dir` serves) through the node's
// router, proving the agent key of `address` (the same on every run, so a
// rerun can take the address its first run bound to that key).
inline vstreams::agent_mail::Lease lease(vstreams::agent_mail::Directory &dir, const std::string &address,
                                         const std::string &name) {
    const auto key = agent_key::Key::from_name(address);
    vstreams::agent_mail::Identity id;
    id.address = address;
    id.name = name;
    id.session_id = unique("session");
    id.incarnation = "1";
    id.machine = "example-host";
    auto claim = dir.claim(id, key.public_hex(), key.signer());
    check(claim.lease.has_value(), address + " is leased");
    return *claim.lease;
}

// Runs an example's body, reporting any exception; exit status 0 on success.
template <class F>
int run(F &&body) {
    try {
        body();
        std::cout << "done\n";
        return 0;
    } catch (const std::exception &e) {
        std::cerr << "error: " << e.what() << "\n";
        return 1;
    }
}

} // namespace example
