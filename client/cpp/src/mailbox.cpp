#include "vstreams/mailbox.hpp"

#include <cstdint>
#include <cstring>
#include <cstdio>
#include <stdexcept>


namespace vstreams {

namespace {

std::string join_key(std::string_view prefix, std::string_view kind, std::string_view rest = {}) {
    std::string k(prefix);
    k += kind;
    k += rest;
    return k;
}

} // namespace

bool valid_locator(std::string_view s) {
    for (unsigned char ch : s)
        if (ch < 0x20 || ch == 0x7f) return false; // control characters, NUL included
    return !s.empty() && s.front() != '/' && s.back() != '/' && s.find("//") == std::string_view::npos &&
           s.find(',') == std::string_view::npos && s.find('\0') == std::string_view::npos;
}

static void require_locator(std::string_view s, const char *what) {
    if (!valid_locator(s)) throw std::invalid_argument(std::string(what) + " \"" + std::string(s) + "\" is not a valid locator");
}

// ---- Message ----

const std::string *Message::find(std::string_view name) const {
    for (const auto &[k, v] : fields)
        if (k == name) return &v;
    return nullptr;
}

const std::string &Message::get(std::string_view name) const {
    static const std::string missing;
    const std::string *v = find(name);
    return v ? *v : missing;
}

std::vector<Message> parse_entries(const Reply &entries) {
    std::vector<Message> out;
    for (Reply e : entries) {
        if (e.size() != 2) continue;
        Message m;
        m.id = e[0].str();
        if (e[1].is_nil()) { // deleted while pending: only the id is left
            m.gone = true;
            out.push_back(std::move(m));
            continue;
        }
        Reply kv = e[1];
        for (std::size_t i = 0; i + 1 < kv.size(); i += 2) m.fields.emplace_back(kv[i].str(), kv[i + 1].str());
        out.push_back(std::move(m));
    }
    return out;
}

// ---- requests to the router ----

std::string random_hex(std::size_t bytes) {
    unsigned char b[32];
    if (bytes > sizeof(b)) throw std::invalid_argument("random_hex: at most 32 bytes");
    FILE *f = std::fopen("/dev/urandom", "rb");
    if (!f || std::fread(b, 1, bytes, f) != bytes) {
        if (f) std::fclose(f);
        throw Error("cannot read /dev/urandom");
    }
    std::fclose(f);
    char hex[65];
    for (std::size_t i = 0; i < bytes; i++) std::snprintf(hex + 2 * i, 3, "%02x", b[i]);
    return std::string(hex, 2 * bytes);
}

Message ask(Connection &c, const std::string &requests, const std::string &answers, const Fields &fields,
            std::string_view match, const std::string &value, std::chrono::milliseconds timeout,
            std::string answers_from, std::optional<Args> then) {
    if (answers_from.empty()) { // the answer comes after the last entry already there
        Reply last = c.call("XREVRANGE", answers, "+", "-", "COUNT", 1);
        answers_from = last.size() ? last[0][0].str() : "0-0";
    }
    Args a("XADD", requests, "*");
    for (const auto &[k, v] : fields) a.add(k).add(v);
    c.call(a);
    if (then) c.call(*then);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (;;) {
        auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
        if (left.count() <= 0)
            throw Error("no answer in " + answers + " within " + std::to_string(timeout.count()) + " ms");
        Reply r = c.call("XREAD", "COUNT", 100, "BLOCK", left.count(), "STREAMS", answers, answers_from);
        if (r.is_nil() || r.size() == 0) continue;
        for (auto &m : parse_entries(r[0][1])) {
            answers_from = m.id;
            if (m.get(match) == value) return m;
        }
    }
}

// ---- Sender ----

Sender::Sender(Connection &c, std::string server, std::string from, std::string prefix,
               std::chrono::milliseconds timeout)
    : conn_(c), server_(std::move(server)), from_(std::move(from)), prefix_(std::move(prefix)), timeout_(timeout) {
    require_locator(server_, "server");
    require_locator(from_, "sender address");
    if (from_.size() <= server_.size() + 1 || from_.compare(0, server_.size(), server_) != 0 ||
        from_[server_.size()] != '/' || from_.find('/', server_.size() + 1) != std::string::npos)
        throw std::invalid_argument("sender " + from_ + " is not a leaf of server " + server_);
}

Sender::Receipt Sender::send(std::string_view to, std::string_view mid, std::string_view body, const Fields &extra,
                             std::string_view kind) {
    require_locator(to, "recipient address");
    if (mid.empty() || mid.find('\0') != std::string_view::npos)
        throw std::invalid_argument("Sender::send: a mid must be non-empty and free of NUL");
    if (!kind.empty() && kind != "text" && kind != "control")
        throw std::invalid_argument("Sender::send: kind is text or control");
    for (const auto &[k, v] : extra)
        if (k != "summary" && k != "sent_at" && k != "control_type" && k != "control_id" && k != "to_id")
            throw std::invalid_argument("Sender::send: \"" + k + "\" is not a field a sender may set");
    const std::string req = random_hex(16);
    Fields f{{"post_req", req}, {"mid", std::string(mid)}, {"to", std::string(to)}, {"body", std::string(body)}};
    if (!kind.empty()) f.push_back({"kind", std::string(kind)});
    for (const auto &p : extra) f.push_back(p);
    const Message m = ask(conn_, join_key(prefix_, "req:", from_), join_key(prefix_, "ctl:", from_), f, "post_req",
                          req, timeout_);
    const std::string &status = m.get("post_status");
    if (status == "fenced") throw Fenced("send from " + from_ + ": " + m.get("post_reason"));
    if (status != "ok" && status != "duplicate")
        throw Rejected("send of " + std::string(mid) + " to " + std::string(to) + " refused: " + m.get("post_reason"));
    Receipt r;
    r.result = status == "ok" ? Result::Sent : Result::Duplicate;
    r.stream = m.get("post_stream");
    r.id = m.get("post_id");
    r.live = m.get("post_live") == "1";
    return r;
}

// ---- Mailbox ----

Mailbox Mailbox::of(Connection &c, std::string_view address, std::string group, std::string consumer,
                    std::string_view prefix) {
    require_locator(address, "mailbox address");
    return Mailbox(c, join_key(prefix, "mbox:", address), std::move(group), std::move(consumer));
}

Mailbox Mailbox::wake_queue(Connection &c, std::string_view machine, std::string consumer, std::string_view prefix) {
    if (machine.empty()) throw std::invalid_argument("a wake queue needs a machine");
    return Mailbox(c, join_key(prefix, "wake:", machine), "waker", std::move(consumer));
}

void Mailbox::join(std::string_view from_id) {
    Reply r = conn_->command("XGROUP", "CREATE", key_, group_, from_id, "MKSTREAM");
    if (r.is_error() && r.view().substr(0, 9) != "BUSYGROUP") throw ReplyError(r.str());
}

std::vector<Message> Mailbox::read_group(std::string_view from, std::size_t count, long long block_ms) {
    Args a("XREADGROUP", "GROUP", group_, consumer_, "COUNT", count);
    if (block_ms > 0) a.add("BLOCK").add(block_ms);
    a.add("STREAMS").add(key_).add(from);
    Reply r = conn_->call(a);
    if (r.is_nil() || r.size() == 0) return {}; // timeout
    return parse_entries(r[0][1]);
}

std::vector<Message> Mailbox::receive(std::size_t count, std::chrono::milliseconds block) {
    // COUNT 0 would mean "no limit" to the server, not "none"
    if (count == 0) throw std::invalid_argument("Mailbox::receive: count must be at least 1");
    return read_group(">", count, block.count());
}

std::vector<Message> Mailbox::unacknowledged(std::size_t count) {
    return read_group("0", count, 0);
}

std::vector<Message> Mailbox::reclaim(std::chrono::milliseconds min_idle, std::size_t count) {
    // Follow XAUTOCLAIM's cursor through the whole pending list: one call
    // only scans `count` entries, and with min_idle 0 a second call starting
    // at 0-0 would find the same ones again.
    std::vector<Message> out;
    std::string cursor = "0-0";
    do {
        Reply r = conn_->call("XAUTOCLAIM", key_, group_, consumer_, min_idle.count(), cursor, "COUNT",
                              count - out.size());
        cursor = r[0].str();
        for (auto &m : parse_entries(r[1]))
            if (!m.gone) out.push_back(std::move(m));
    } while (cursor != "0-0" && out.size() < count);
    return out;
}

void Mailbox::ack(std::string_view id) {
    conn_->call("XACK", key_, group_, id);
}

void Mailbox::ack(const std::vector<Message> &ms) {
    if (ms.empty()) return;
    Args a("XACK", key_, group_);
    for (const auto &m : ms) a.add(m.id);
    conn_->call(a);
}

long long Mailbox::pending() const {
    Reply r = conn_->call("XPENDING", key_, group_);
    return r[0].integer();
}

} // namespace vstreams
