#include "vstreams/connection.hpp"

#include <valkey/valkey.h>

#include <cerrno>
#include <chrono>
#include <poll.h>
#include <string>
#include <utility>

namespace vstreams {

// ---- Reply ----

Reply Reply::adopt(valkeyReply *r) {
    std::shared_ptr<valkeyReply> root(r, [](valkeyReply *p) { freeReplyObject(p); });
    return Reply(root, r);
}

Reply::Type Reply::type() const {
    switch (r_->type) {
    case VALKEY_REPLY_STRING: return Type::String;
    case VALKEY_REPLY_ARRAY: return Type::Array;
    case VALKEY_REPLY_INTEGER: return Type::Integer;
    case VALKEY_REPLY_NIL: return Type::Nil;
    case VALKEY_REPLY_STATUS: return Type::Status;
    case VALKEY_REPLY_ERROR: return Type::Error;
    case VALKEY_REPLY_DOUBLE: return Type::Double;
    case VALKEY_REPLY_BOOL: return Type::Bool;
    case VALKEY_REPLY_MAP: return Type::Map;
    case VALKEY_REPLY_SET: return Type::Set;
    case VALKEY_REPLY_PUSH: return Type::Push;
    case VALKEY_REPLY_BIGNUM: return Type::BigNum;
    case VALKEY_REPLY_VERB: return Type::Verb;
    default: return Type::Attr;
    }
}

std::string_view Reply::view() const {
    switch (type()) {
    case Type::String:
    case Type::Status:
    case Type::Error:
    case Type::Double:
    case Type::BigNum:
    case Type::Verb: return std::string_view(r_->str, r_->len);
    default: throw Error("reply has no text");
    }
}

long long Reply::integer() const {
    if (type() != Type::Integer && type() != Type::Bool) throw Error("reply is not an integer");
    return r_->integer;
}

std::size_t Reply::size() const {
    switch (type()) {
    case Type::Array:
    case Type::Map:
    case Type::Set:
    case Type::Push: return r_->elements;
    default: return 0;
    }
}

Reply Reply::operator[](std::size_t i) const {
    if (i >= size()) throw Error("reply element index out of range");
    return Reply(root_, r_->element[i]);
}

std::optional<std::string> Reply::as_optional_string() const {
    if (is_nil()) return std::nullopt;
    return str();
}

// ---- Connection ----

Connection::Connection(const Options &o) {
    struct timeval tv;
    tv.tv_sec = static_cast<long>(o.connect_timeout.count() / 1000);
    tv.tv_usec = static_cast<long>((o.connect_timeout.count() % 1000) * 1000);
    struct timeval command;
    command.tv_sec = static_cast<long>(o.command_timeout.count() / 1000);
    command.tv_usec = static_cast<long>((o.command_timeout.count() % 1000) * 1000);
    valkeyOptions options = {};
    if (o.unix_socket.empty())
        VALKEY_OPTIONS_SET_TCP(&options, o.host.c_str(), o.port);
    else
        VALKEY_OPTIONS_SET_UNIX(&options, o.unix_socket.c_str());
    options.connect_timeout = &tv;
    if (o.command_timeout.count() > 0) options.command_timeout = &command;
    ctx_ = valkeyConnectWithOptions(&options);
    if (!ctx_) throw Error("cannot allocate a connection");
    if (ctx_->err) {
        std::string msg = std::string("connect: ") + ctx_->errstr;
        valkeyFree(ctx_);
        ctx_ = nullptr;
        throw Error(msg);
    }
    if (!o.password.empty()) {
        // A constructor that throws never runs the destructor: free the
        // context here if AUTH fails.
        try {
            if (o.user.empty())
                call("AUTH", o.password);
            else
                call("AUTH", o.user, o.password);
        } catch (...) {
            valkeyFree(ctx_);
            ctx_ = nullptr;
            throw;
        }
    }
}

bool Connection::broken() const {
    return !ctx_ || ctx_->err != 0;
}

Connection::~Connection() {
    if (ctx_) valkeyFree(ctx_);
}

Connection::Connection(Connection &&other) noexcept : ctx_(std::exchange(other.ctx_, nullptr)) {}

Connection &Connection::operator=(Connection &&other) noexcept {
    if (this != &other) {
        if (ctx_) valkeyFree(ctx_);
        ctx_ = std::exchange(other.ctx_, nullptr);
    }
    return *this;
}

void Connection::fail(const char *what) {
    throw Error(std::string(what) + ": " + (ctx_ && ctx_->err ? ctx_->errstr : "connection closed"));
}

void Connection::append(const Args &args) {
    if (!ctx_) throw Error("connection was moved from");
    const auto &items = args.items();
    if (items.empty()) throw Error("empty command");
    std::vector<const char *> argv;
    std::vector<size_t> argvlen;
    argv.reserve(items.size());
    argvlen.reserve(items.size());
    for (const auto &s : items) {
        argv.push_back(s.data());
        argvlen.push_back(s.size());
    }
    if (valkeyAppendCommandArgv(ctx_, static_cast<int>(argv.size()), argv.data(), argvlen.data()) != VALKEY_OK)
        fail("send");
}

Reply Connection::read_reply() {
    void *r = nullptr;
    if (interrupt_ < 0) {
        if (valkeyGetReply(ctx_, &r) != VALKEY_OK || !r) fail("receive");
        return Reply::adopt(static_cast<valkeyReply *>(r));
    }
    // Interruptible wait: flush what is queued, take a reply already parsed,
    // then poll the socket and the interrupt fd together. The command timeout
    // a blocking socket carries as SO_RCVTIMEO is kept as our deadline.
    const auto start = std::chrono::steady_clock::now();
    auto remaining = [&]() -> int {
        if (!ctx_->command_timeout) return -1;
        const auto limit = std::chrono::seconds(ctx_->command_timeout->tv_sec) +
                           std::chrono::microseconds(ctx_->command_timeout->tv_usec);
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(limit - (std::chrono::steady_clock::now() - start)).count();
        return left > 0 ? static_cast<int>(left) : 0;
    };
    int done = 0;
    while (!done)
        if (valkeyBufferWrite(ctx_, &done) != VALKEY_OK) fail("send");
    if (valkeyGetReplyFromReader(ctx_, &r) != VALKEY_OK) fail("receive");
    while (!r) {
        struct pollfd fds[2] = {{ctx_->fd, POLLIN, 0}, {interrupt_, POLLIN, 0}};
        const int ready = ::poll(fds, 2, remaining());
        if (ready < 0) {
            if (errno == EINTR) continue;
            fail("poll");
        }
        if (ready == 0) {
            // The reply did not come within the command timeout: the
            // connection is no longer sound (as a timed-out socket read).
            valkeyFree(ctx_);
            ctx_ = nullptr;
            throw Error("receive: reply did not arrive within the command timeout");
        }
        if (fds[1].revents) throw Interrupted("ended by the stop fd");
        if (fds[0].revents) {
            if (valkeyBufferRead(ctx_) != VALKEY_OK) fail("receive");
            if (valkeyGetReplyFromReader(ctx_, &r) != VALKEY_OK) fail("receive");
        }
    }
    return Reply::adopt(static_cast<valkeyReply *>(r));
}

Reply Connection::command(const Args &args) {
    append(args);
    return read_reply();
}

Reply Connection::call(const Args &args) {
    Reply r = command(args);
    if (r.is_error()) throw ReplyError(r.str());
    return r;
}

Pipeline Connection::pipeline() {
    return Pipeline(*this);
}

std::vector<Reply> Pipeline::run() {
    for (const auto &a : queued_) conn_.append(a);
    std::vector<Reply> replies;
    replies.reserve(queued_.size());
    for (std::size_t i = 0; i < queued_.size(); i++) replies.push_back(conn_.read_reply());
    queued_.clear();
    return replies;
}

std::optional<std::vector<Reply>> Connection::transaction(const std::vector<std::string> &keys,
                                                          const std::function<bool(Tx &)> &body) {
    for (;;) {
        Args watch("WATCH");
        for (const auto &k : keys) watch.add(k);
        if (keys.size()) call(watch);
        Tx tx(*this);
        bool commit;
        try {
            commit = body(tx);
        } catch (...) {
            // Leave no WATCH behind on a connection that is still usable.
            if (keys.size()) try {
                    command("UNWATCH");
                } catch (const Error &) {
                }
            throw;
        }
        if (!commit) {
            if (keys.size()) call("UNWATCH");
            return std::nullopt;
        }
        Pipeline p = pipeline();
        p.add("MULTI");
        for (auto &a : tx.queued_) p.add(std::move(a));
        p.add("EXEC");
        std::vector<Reply> r = p.run();
        Reply exec = r.back();
        if (exec.is_nil()) continue; // a watched key changed: decide again
        if (exec.is_error()) throw ReplyError(exec.str());
        std::vector<Reply> results;
        for (Reply x : exec) results.push_back(x);
        return results;
    }
}

} // namespace vstreams
