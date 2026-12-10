// 08 - Agents on demand: everything together.
//
// Three parties on one server ("example"):
//   user       - sends requests to example/echo and waits for the answers
//   supervisor - watches the wake queue and starts the echo agent when mail
//                arrives for it while nobody holds its lease
//   echo agent - leases example/echo through the node's router with its
//                agent key (agent_mail::Directory: the lease and the
//                registration, renewed together as it works), answers every
//                request, and acknowledges it only after the answer is sent
// Nothing is running for example/echo when the user sends: the mail waits
// in the mailbox, the wake entry brings the agent up, the agent drains it.
#include "example.hpp"

#include <chrono>
#include <exception>
#include <thread>

using namespace std::chrono_literals;

static void echo_agent(const vstreams::Options &opts, int requests) {
    vstreams::Connection c(opts);
    // Lease 10 s (a dead agent frees the address soon; each renewal is a round
    // trip through the router), registration 1 h.
    vstreams::agent_mail::Directory dir(c, "example", 10s, 1h);
    const auto lease = example::lease(dir, "example/echo", "echo-agent-1");
    vstreams::Sender reply(c, "example", "example/echo", "echo-agent-1");
    auto box = vstreams::Mailbox::of(c, "example/echo", "agent", "a1");
    box.join();
    int answered = 0;
    while (answered < requests) {
        // Renew well within the TTL: wait at most 1 s for mail per round.
        example::check(dir.renew(lease), "the agent still holds its address");
        for (const auto &m : box.receive(10, 1s)) {
            reply.send(m.from(), "re:" + m.mid(), "echo: " + m.body());
            box.ack(m); // after the answer is stored: a crash in between means a redelivery, not a loss
            answered++;
        }
    }
    example::check(c.call("EXISTS", "lease:example/echo").integer() == 1, "the lease is held until the end");
    example::check(dir.release(lease), "the agent gives the address up");
    example::check(c.call("EXISTS", "lease:example/echo").integer() == 0, "released");
    std::cout << "[echo] answered " << answered << " requests, released the address\n";
}

int main(int argc, char **argv) {
    return example::run([&] {
        const auto opts = example::options(argc, argv);
        vstreams::Connection user(opts), supervisor_conn(opts);
        user.call("DEL", "mbox:example/echo", "mbox:example/user", "wake");
        // Both addresses registered (leased once through the router); the
        // user holds its own, nobody holds example/echo.
        vstreams::agent_mail::Directory dir(user, "example", 60s, 1h);
        example::check(dir.release(example::lease(dir, "example/echo", "echo-agent-1")), "echo registered");
        const auto user_lease = example::lease(dir, "example/user", "the-user");

        auto wakes = vstreams::Mailbox::wake_queue(supervisor_conn, "supervisor", "s1");
        wakes.join("$");
        auto answers = vstreams::Mailbox::of(user, "example/user", "user", "u1");
        answers.join();

        const int requests = 3;
        vstreams::Sender send(user, "example", "example/user");
        for (int i = 1; i <= requests; i++) send.send("example/echo", example::unique("req-" + std::to_string(i)), "ping " + std::to_string(i));
        std::cout << "[user] sent " << requests << " requests to example/echo (no agent running)\n";

        // The supervisor: one wake entry is enough to start the agent.
        std::thread agent;
        std::exception_ptr agent_error; // a failure in the agent thread, rethrown after join
        struct JoinAtExit {
            std::thread &t;
            ~JoinAtExit() {
                if (t.joinable()) t.join();
            }
        } join_at_exit{agent};
        bool started = false;
        while (!started) {
            for (const auto &w : wakes.receive(10, 5s)) {
                if (w.get("addr") == "example/echo" && !started) {
                    std::cout << "[supervisor] mail for example/echo, nobody holds it: starting the agent\n";
                    agent = std::thread([&] {
                        try {
                            echo_agent(opts, requests);
                        } catch (...) {
                            agent_error = std::current_exception();
                        }
                    });
                    started = true;
                }
                wakes.ack(w);
            }
            example::check(started, "a wake entry arrived");
        }

        int got = 0;
        while (got < requests) {
            auto ms = answers.receive(10, 10s);
            if (ms.empty()) { // no answer for 10 s: report the agent's failure, if that is why
                agent.join();
                if (agent_error) std::rethrow_exception(agent_error);
                example::check(false, "an answer arrived within 10 s");
            }
            for (const auto &m : ms) {
                std::cout << "[user] " << m.mid() << " from " << m.from() << " (" << m.from_id() << "): " << m.body() << "\n";
                example::check(m.body().rfind("echo: ping", 0) == 0, "the answer echoes the request");
                example::check(m.from_id() == "echo-agent-1", "the answer carries the agent's id");
                answers.ack(m);
                got++;
            }
        }
        agent.join();
        if (agent_error) std::rethrow_exception(agent_error);

        dir.release(user_lease);
        user.call("DEL", "mbox:example/echo", "mbox:example/user", "wake");
    });
}
