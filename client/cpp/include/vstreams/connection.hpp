// vstreams: a small C++17 interface to a valkey-streams server, on libvalkey.
//
// connection.hpp - the general layer: Options, Connection, Reply, Pipeline,
// and optimistic transactions (WATCH ... MULTI ... EXEC with retry).
// mailbox.hpp builds the mailbox protocol of design-docs/hierarchical-routing.md
// on top of it; lease.hpp the leases.
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

struct valkeyContext;
struct valkeyReply;

namespace vstreams {

// The connection failed or broke (network, protocol). The Connection is not
// usable afterwards; create a new one.
class Error : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// The server answered a command with an error reply (Connection::call and the
// helpers built on it). Connection::command returns such replies instead.
class ReplyError : public Error {
  public:
    using Error::Error;
};

// A precondition of the request no longer holds - e.g. the lease it was made
// under has been taken over or has expired. Nothing was done.
class Fenced : public Error {
  public:
    using Error::Error;
};

// A request refused for good: repeating it cannot succeed (e.g. a mid that
// was already used for another message).
class Rejected : public ReplyError {
  public:
    using ReplyError::ReplyError;
};
// A blocking read was ended by the connection's interrupt fd (interruptOn)
// before its reply arrived. The reply to the command already sent is still
// coming on the wire, so the connection cannot be reused: discard it.
class Interrupted : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// Where and how to connect. A unix socket, when set, wins over host/port.
struct Options {
    std::string host = "127.0.0.1";
    int port = 6379;
    std::string unix_socket;
    std::string user;     // ACL user; empty: AUTH <password> as the default user
    std::string password; // empty: no AUTH
    std::chrono::milliseconds connect_timeout{5000};
    // Longest wait for one reply; 0: no limit. A reply that does not come in
    // time (server stopped, network gone) throws Error and the Connection is
    // unusable, like any broken connection. It must exceed the BLOCK time of
    // every blocking read made on the connection.
    std::chrono::milliseconds command_timeout{0};
};

// A reply, or an element of one. Cheap to copy: all copies share the reply
// tree that libvalkey allocated, which is freed with the last of them.
class Reply {
  public:
    enum class Type { String, Array, Integer, Nil, Status, Error, Double, Bool, Map, Set, Push, BigNum, Verb, Attr };

    Type type() const;
    bool is_nil() const { return type() == Type::Nil; }
    bool is_error() const { return type() == Type::Error; }
    bool is_array() const { return type() == Type::Array || type() == Type::Map || type() == Type::Set; }

    // Text of a string, status, error, verbatim, double or big number reply.
    std::string str() const { return std::string(view()); }
    // The same without a copy; valid only as long as this Reply (or another
    // copy of it, or of the reply it is an element of) exists.
    std::string_view view() const;
    // Value of an integer (or bool) reply.
    long long integer() const;
    // Elements of an array, map (flattened key, value, ...) or set reply.
    std::size_t size() const;
    Reply operator[](std::size_t i) const;

    // The text, or nothing for a nil reply; throws on any other type.
    std::optional<std::string> as_optional_string() const;

    class iterator {
      public:
        iterator(const Reply *parent, std::size_t i) : parent_(parent), i_(i) {}
        Reply operator*() const { return (*parent_)[i_]; }
        iterator &operator++() {
            ++i_;
            return *this;
        }
        bool operator!=(const iterator &o) const { return i_ != o.i_; }

      private:
        const Reply *parent_;
        std::size_t i_;
    };
    iterator begin() const { return iterator(this, 0); }
    iterator end() const { return iterator(this, size()); }

  private:
    friend class Connection;
    Reply(std::shared_ptr<valkeyReply> root, const valkeyReply *r) : root_(std::move(root)), r_(r) {}
    static Reply adopt(valkeyReply *r);

    std::shared_ptr<valkeyReply> root_;
    const valkeyReply *r_;
};

// The arguments of one command, each kept as bytes. Strings and string views
// are copied as they are (binary-safe), numbers are formatted in decimal.
class Args {
  public:
    Args() = default;
    template <class... A>
    explicit Args(const A &...a) {
        (add(a), ...);
    }
    Args &add(std::string_view s) {
        items_.emplace_back(s);
        return *this;
    }
    Args &add(const char *s) { return add(std::string_view(s)); }
    Args &add(const std::string &s) { return add(std::string_view(s)); }
    template <class N, std::enable_if_t<std::is_arithmetic_v<N>, int> = 0>
    Args &add(N n) {
        items_.push_back(std::to_string(n));
        return *this;
    }
    // Every element of a container of strings, in order.
    template <class C, class = decltype(std::begin(std::declval<const C &>()))>
    Args &add_all(const C &c) {
        for (const auto &s : c) add(s);
        return *this;
    }
    const std::vector<std::string> &items() const { return items_; }

  private:
    std::vector<std::string> items_;
};

class Pipeline;
class Tx;

// One connection. Not thread-safe: use one Connection per thread. A blocking
// read (XREADGROUP ... BLOCK) occupies the connection until it returns, so a
// program that waits for messages and sends at the same time needs two.
// Lease, Mailbox and Sender keep a reference to the Connection they were made
// with: it must outlive them (and not be moved into while they use it).
class Connection {
  public:
    explicit Connection(const Options &options);
    ~Connection();
    Connection(Connection &&other) noexcept;
    Connection &operator=(Connection &&other) noexcept;
    Connection(const Connection &) = delete;
    Connection &operator=(const Connection &) = delete;

    // Sends one command and returns its reply, which may be an error reply.
    // Throws Error when the connection breaks.
    Reply command(const Args &args);
    template <class... A>
    Reply command(const A &...a) {
        return command(Args(a...));
    }

    // Like command, but throws ReplyError for an error reply.
    Reply call(const Args &args);
    template <class... A>
    Reply call(const A &...a) {
        return call(Args(a...));
    }

    // Several commands in one round trip.
    Pipeline pipeline();

    // An optimistic transaction. WATCHes `keys`, then calls `body`, which may
    // read with tx.call(...) (executed at once) and queues writes with
    // tx.queue(...). If body returns true, the queued commands run in one
    // MULTI/EXEC; if a watched key changed meanwhile, EXEC is refused and the
    // whole thing, body included, is run again. Returns the replies of the
    // queued commands, or nothing when body returned false (nothing written).
    //
    // A command the server refuses when it is queued (unknown command, out
    // of memory) aborts the transaction: nothing runs and ReplyError is
    // thrown. A command that fails when EXEC runs it (e.g. a key of the wrong
    // type) does not undo the others: its reply is an error reply in the
    // returned vector, and the caller decides what that means.
    std::optional<std::vector<Reply>> transaction(const std::vector<std::string> &keys,
                                                  const std::function<bool(Tx &)> &body);
    std::optional<std::vector<Reply>> transaction(std::initializer_list<std::string_view> keys,
                                                  const std::function<bool(Tx &)> &body) {
        return transaction(std::vector<std::string>(keys.begin(), keys.end()), body);
    }

    // Whether the connection itself failed (I/O error, closed, or a reply
    // that did not come within command_timeout) and must be replaced. An
    // Error thrown while the connection is still sound came from the reply
    // (an answer of a shape the caller did not expect).
    bool broken() const;

    // The underlying libvalkey context, for anything not covered here.
    valkeyContext *raw() { return ctx_; }
    // While `fd` (an eventfd the caller writes to cancel) is readable, a
    // blocking reply wait ends at once with Interrupted instead of waiting
    // for the server; -1 turns it off. A connection whose read was
    // interrupted must be discarded, not reused (see Interrupted).
    void interruptOn(int fd) { interrupt_ = fd; }

  private:
    friend class Pipeline;
    void append(const Args &args);
    Reply read_reply();
    [[noreturn]] void fail(const char *what);

    valkeyContext *ctx_ = nullptr;
    int interrupt_ = -1;
};

// Commands queued and sent together; run() returns their replies in order.
class Pipeline {
  public:
    template <class... A>
    Pipeline &add(const A &...a) {
        queued_.emplace_back(a...);
        return *this;
    }
    Pipeline &add(Args args) {
        queued_.push_back(std::move(args));
        return *this;
    }
    std::size_t size() const { return queued_.size(); }
    std::vector<Reply> run();

  private:
    friend class Connection;
    explicit Pipeline(Connection &c) : conn_(c) {}
    Connection &conn_;
    std::vector<Args> queued_;
};

// The handle a transaction body gets.
class Tx {
  public:
    // Runs a command now, inside the WATCH (to read what the decision
    // depends on). Throws ReplyError for an error reply.
    template <class... A>
    Reply call(const A &...a) {
        return conn_.call(a...);
    }
    // Queues a command for the MULTI/EXEC.
    template <class... A>
    Tx &queue(const A &...a) {
        queued_.emplace_back(a...);
        return *this;
    }
    Tx &queue(Args args) {
        queued_.push_back(std::move(args));
        return *this;
    }

  private:
    friend class Connection;
    explicit Tx(Connection &c) : conn_(c) {}
    Connection &conn_;
    std::vector<Args> queued_;
};

} // namespace vstreams
