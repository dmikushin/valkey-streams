// 05 - Leases: exclusive ownership that expires on its own.
//
// Only one owner at a time; only the owner can renew or release it; and if
// the owner dies, the lease runs out and someone else can take it.
#include "example.hpp"

#include <chrono>
#include <thread>

using namespace std::chrono_literals;

int main(int argc, char **argv) {
    return example::run([&] {
        vstreams::Connection c(example::options(argc, argv));
        // Any exclusive role can be leased; an agent's address is leased only
        // through its node's router (agent_mail::Directory, example 08).
        const std::string key = "lock:example/report-writer";
        c.call("DEL", key);

        {
            auto mine = vstreams::Lease::acquire(c, key, "agent-1", 10s);
            example::check(mine.has_value(), "the first owner gets the lease");
            std::cout << "agent-1 holds " << key << "\n";

            auto theirs = vstreams::Lease::acquire(c, key, "agent-2", 10s);
            example::check(!theirs, "a second owner is refused");
            std::cout << "agent-2 is refused while agent-1 holds it\n";

            example::check(mine->renew(), "the owner renews");
            std::cout << "agent-1 renewed, " << c.call("PTTL", key).integer() << " ms left\n";
        } // the destructor releases it (DELIFEQ: only if it is still ours)
        example::check(c.call("EXISTS", key).integer() == 0, "released at the end of the scope");
        std::cout << "released when the Lease went out of scope\n";

        // An owner that stops renewing loses the lease when it expires.
        auto shortlived = vstreams::Lease::acquire(c, key, "agent-1", 200ms);
        std::this_thread::sleep_for(400ms);
        auto next = vstreams::Lease::acquire(c, key, "agent-2", 10s);
        example::check(next.has_value(), "an expired lease can be taken");
        example::check(!shortlived->renew(), "the old owner can no longer renew");
        std::cout << "agent-1's lease expired; agent-2 took it; agent-1's renew fails\n";
    });
}
