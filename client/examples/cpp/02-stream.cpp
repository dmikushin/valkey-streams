// 02 - A stream: append entries, read them back, trim.
//
// A stream is an append-only log of entries; each has an id ("<ms>-<seq>",
// increasing) and field/value pairs. Mailboxes are streams.
#include "example.hpp"

int main(int argc, char **argv) {
    return example::run([&] {
        vstreams::Connection c(example::options(argc, argv));
        const std::string log = "example:log";
        c.call("DEL", log);

        for (int i = 1; i <= 3; i++) {
            // "*": the server picks the next id.
            auto id = c.call("XADD", log, "*", "event", "step", "n", i).str();
            std::cout << "appended " << id << "\n";
        }
        std::cout << "XLEN -> " << c.call("XLEN", log).integer() << "\n";

        // XRANGE - +: every entry, oldest first.
        for (const auto &e : vstreams::parse_entries(c.call("XRANGE", log, "-", "+")))
            std::cout << e.id << "  event=" << e.get("event") << " n=" << e.get("n") << "\n";

        // Keep only the newest entry (retention by count; MINID trims by age).
        c.call("XTRIM", log, "MAXLEN", 1);
        auto left = vstreams::parse_entries(c.call("XRANGE", log, "-", "+"));
        example::check(left.size() == 1 && left[0].get("n") == "3", "XTRIM kept the newest entry");
        std::cout << "after XTRIM MAXLEN 1: " << left.size() << " entry, n=" << left[0].get("n") << "\n";

        c.call("DEL", log);
    });
}
