// 01 - Connect, send commands, read replies.
//
// call() returns the reply and throws vstreams::ReplyError when the server
// answers with an error; command() would return the error reply instead.
#include "example.hpp"

int main(int argc, char **argv) {
    return example::run([&] {
        vstreams::Connection c(example::options(argc, argv));

        std::cout << "PING -> " << c.call("PING").str() << "\n";

        // Arguments may be strings, string views or numbers.
        c.call("SET", "example:greeting", "hello", "PX", 60000);
        std::cout << "GET  -> " << c.call("GET", "example:greeting").str() << "\n";
        std::cout << "PTTL -> " << c.call("PTTL", "example:greeting").integer() << " ms\n";

        // A missing key is a nil reply.
        auto missing = c.call("GET", "example:nothing").as_optional_string();
        std::cout << "GET of a missing key -> " << (missing ? *missing : "(nil)") << "\n";
        example::check(!missing, "a missing key reads as nil");

        // call() turns an error reply into an exception ...
        try {
            c.call("NOSUCHCOMMAND");
            example::check(false, "an unknown command is refused");
        } catch (const vstreams::ReplyError &e) {
            std::cout << "call(NOSUCHCOMMAND) threw: " << e.what() << "\n";
        }
        // ... command() hands it back as a reply, to look at.
        vstreams::Reply r = c.command("GET");
        example::check(r.is_error(), "GET without a key is an error reply");
        std::cout << "command(GET) returned an error reply: " << r.str() << "\n";

        c.call("DEL", "example:greeting");
    });
}
