#include "vstreams/mailbox.hpp"

#include <cstdint>
#include <cstring>
#include <cstdio>
#include <sstream>
#include <stdexcept>

// SipHash-2-4 from Valkey's common code (common/src/siphash.c).
extern "C" uint64_t siphash(const uint8_t *in, const size_t inlen, const uint8_t *k);

namespace vstreams {

namespace {

// One hour: the idempotency window only has to cover retries of a send.
constexpr long long kDedupTtlMs = 3600 * 1000;

// prefix "dedup:" + 16 bytes of SipHash-2-4 over to NUL mid, with the keys
// the router and the C reference client (mailbox-probe.c) use: 74.8 instead
// of 122.8 bytes of server memory per key, and the recipient is part of it
// because one mid may go to several recipients.
std::string dedup_key(std::string_view prefix, std::string_view to, std::string_view mid) {
    static const uint8_t k1[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 's', 't', 'r', 'e', 'a', 'm', 's', '-', '1'};
    static const uint8_t k2[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 's', 't', 'r', 'e', 'a', 'm', 's', '-', '2'};
    std::string in;
    in.reserve(to.size() + 1 + mid.size());
    in.append(to);
    in.push_back('\0');
    in.append(mid);
    const auto *p = reinterpret_cast<const uint8_t *>(in.data());
    uint64_t h[2] = {siphash(p, in.size(), k1), siphash(p, in.size(), k2)};
    std::string key(prefix);
    key += "dedup:";
    key.append(reinterpret_cast<const char *>(h), sizeof(h));
    return key;
}

std::string join_key(std::string_view prefix, std::string_view kind, std::string_view rest = {}) {
    std::string k(prefix);
    k += kind;
    k += rest;
    return k;
}

} // namespace

bool valid_locator(std::string_view s) {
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

// ---- Sender ----

Sender::Sender(Connection &c, std::string server, std::string from, std::string from_id, std::string prefix)
    : conn_(c), server_(std::move(server)), from_(std::move(from)), from_id_(std::move(from_id)),
      prefix_(std::move(prefix)) {
    require_locator(server_, "server");
    require_locator(from_, "sender address");
}

bool Sender::is_local(std::string_view to) const {
    return to.size() > server_.size() + 1 && to.compare(0, server_.size(), server_) == 0 && to[server_.size()] == '/' &&
           to.find('/', server_.size() + 1) == std::string_view::npos;
}

// "<ms>-<seq>" -> (ms, seq); "0-0" for a stream that does not exist yet.
static std::pair<unsigned long long, unsigned long long> split_id(const std::string &id) {
    const auto dash = id.find('-');
    return {std::stoull(id.substr(0, dash)), dash == std::string::npos ? 0ull : std::stoull(id.substr(dash + 1))};
}

// The digest of what a send stores, to tell a retry from a different message
// under the same mid: kind, body and the extra fields, each NUL-terminated.
static std::string content_digest(std::string_view kind, std::string_view body, const Fields &extra) {
    static const uint8_t k1[16] = {'v', 's', '-', 'c', 'o', 'n', 't', 'e', 'n', 't', '-', 'k', 'e', 'y', '-', '1'};
    static const uint8_t k2[16] = {'v', 's', '-', 'c', 'o', 'n', 't', 'e', 'n', 't', '-', 'k', 'e', 'y', '-', '2'};
    std::string in;
    auto add = [&](std::string_view v) {
        in.append(v);
        in.push_back('\0');
    };
    add(kind);
    add(body);
    for (const auto &[k, v] : extra) {
        add(k);
        add(v);
    }
    const auto *p = reinterpret_cast<const uint8_t *>(in.data());
    uint64_t h[2] = {siphash(p, in.size(), k1), siphash(p, in.size(), k2)};
    char hex[33];
    std::snprintf(hex, sizeof(hex), "%016llx%016llx", static_cast<unsigned long long>(h[0]),
                  static_cast<unsigned long long>(h[1]));
    return hex;
}

Sender::Receipt Sender::send(std::string_view to, std::string_view mid, std::string_view body, const Fields &extra,
                             std::string_view kind) {
    require_locator(to, "recipient address");
    if (mid.empty() || mid.find('\0') != std::string_view::npos)
        throw std::invalid_argument("Sender::send: a mid must be non-empty and free of NUL");
    if (!kind.empty() && kind != "text" && kind != "control")
        throw std::invalid_argument("Sender::send: kind is text or control");
    for (const auto &[k, v] : extra)
        for (const char *reserved : {"mid", "to", "from", "body", "from_id", "kind", "path", "hops"})
            if (k == reserved || k.rfind("radio_", 0) == 0)
                throw std::invalid_argument("Sender::send: \"" + k + "\" is a protocol field");
    const std::string dedup = dedup_key(prefix_, to, mid);
    const std::string digest = content_digest(kind, body, extra);
    const std::string sub = join_key(prefix_, "sub:", to), lease = join_key(prefix_, "lease:", to);
    const std::string radio_on = join_key(prefix_, "radio-on:", to);
    Receipt receipt;
    std::string previous;
    std::vector<std::string> watched{dedup, sub, lease, radio_on};
    if (!fence_key_.empty()) watched.push_back(fence_key_);
    bool fenced = false;
    auto results = conn_.transaction(watched, [&](Tx &tx) {
        receipt = {};
        if (!fence_key_.empty() && tx.call("GET", fence_key_).as_optional_string() != fence_value_) {
            fenced = true;
            return false;
        }
        if (auto stored = tx.call("GET", dedup).as_optional_string()) {
            previous = *stored;
            return false;
        }
        // A registered leaf of this server is delivered here; anything else
        // goes to the router, which delivers, forwards or bounces it. So does
        // mail for a leaf somebody listens to (radio): the router makes the
        // copies, in the same step as the delivery.
        // A control always goes through the router, which decides on its
        // authority (the commissioner).
        const bool here = kind != "control" && is_local(to) && tx.call("EXISTS", sub).integer() == 1 &&
                          tx.call("EXISTS", radio_on).integer() == 0;
        const bool leased = here && tx.call("EXISTS", lease).integer() == 1;
        receipt.stream = here ? join_key(prefix_, "mbox:", to) : join_key(prefix_, "inbox");
        receipt.live = leased;
        // The entry's id is chosen here, so that the dedup record can name
        // it in the same transaction: after the stream's last id, at this
        // client's clock when that is later. The stream is watched, so a
        // concurrent append makes the transaction run again.
        tx.call("WATCH", receipt.stream);
        std::string last = "0-0";
        Reply r = conn_.command("XINFO", "STREAM", receipt.stream); // an error reply: no stream yet
        if (!r.is_error())
            for (std::size_t i = 0; i + 1 < r.size(); i += 2)
                if (r[i].view() == "last-generated-id") last = r[i + 1].str();
        const auto [last_ms, last_seq] = split_id(last);
        const unsigned long long now = static_cast<unsigned long long>(
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
                .count());
        receipt.id = now > last_ms ? std::to_string(now) + "-0" : std::to_string(last_ms) + "-" + std::to_string(last_seq + 1);
        Args xadd("XADD", receipt.stream, receipt.id, "mid", mid, "to", to, "from", from_, "body", body);
        if (!kind.empty()) xadd.add("kind").add(kind);
        if (!from_id_.empty()) xadd.add("from_id").add(from_id_);
        for (const auto &[k, v] : extra) xadd.add(k).add(v);
        tx.queue("SET", dedup, digest + "\n" + receipt.stream + "\n" + receipt.id + "\n" + (leased ? "1" : "0"), "NX",
                 "PX", kDedupTtlMs);
        tx.queue(std::move(xadd));
        // Nobody holds the address: tell whoever starts agents.
        if (here && !leased) tx.queue("XADD", join_key(prefix_, "wake"), "*", "addr", to, "reason_mid", mid);
        return true;
    });
    if (fenced) throw Fenced("send from " + from_ + ": " + fence_key_ + " no longer holds this sender's value");
    if (!results) {
        // The same mid to the same recipient within the hour: the same
        // message again is a duplicate of the first send, anything else is
        // refused.
        std::istringstream in(previous);
        std::string stored_digest, live;
        std::getline(in, stored_digest);
        std::getline(in, receipt.stream);
        std::getline(in, receipt.id);
        std::getline(in, live);
        if (stored_digest != digest)
            throw Rejected("mid " + std::string(mid) + " was already sent to " + std::string(to) +
                           " with a different content");
        receipt.result = Result::Duplicate;
        receipt.live = live == "1";
        return receipt;
    }
    // EXEC ran SET dedup and XADD; if the XADD failed (e.g. the mailbox key
    // holds a string), the message was not stored but the dedup key was set:
    // remove it, or the retry would be refused as a duplicate for an hour.
    const Reply &stored = (*results)[1];
    if (stored.is_error()) {
        if (!(*results)[0].is_error()) conn_.command("DEL", dedup);
        throw ReplyError("send to " + std::string(to) + " not stored: " + stored.str());
    }
    receipt.result = Result::Sent;
    return receipt;
}

// ---- Mailbox ----

Mailbox Mailbox::of(Connection &c, std::string_view address, std::string group, std::string consumer,
                    std::string_view prefix) {
    require_locator(address, "mailbox address");
    return Mailbox(c, join_key(prefix, "mbox:", address), std::move(group), std::move(consumer));
}

Mailbox Mailbox::wake_queue(Connection &c, std::string group, std::string consumer, std::string_view prefix) {
    return Mailbox(c, join_key(prefix, "wake"), std::move(group), std::move(consumer));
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

// ---- registration and presence ----

std::optional<Presence> Presence::claim(Connection &c, std::string address, std::string agent_id,
                                        std::chrono::milliseconds lease_ttl, std::chrono::milliseconds registration_ttl,
                                        std::string_view prefix) {
    require_locator(address, "address");
    auto lease = Lease::acquire(c, join_key(prefix, "lease:", address), agent_id, lease_ttl);
    if (!lease) return std::nullopt;
    register_address(c, address, agent_id, registration_ttl, prefix);
    return Presence(c, std::move(*lease), std::move(address), std::move(agent_id), registration_ttl,
                    join_key(prefix, "sub:", address));
}

bool Presence::renew() {
    if (!lease_.held()) return false;
    bool ours = false;
    conn_->transaction({lease_.key()}, [&](Tx &tx) {
        ours = tx.call("GET", lease_.key()).as_optional_string() == lease_.token();
        if (!ours) return false;
        tx.queue("SET", lease_.key(), lease_.token(), "PX", lease_.ttl().count());
        tx.queue("SET", sub_key_, agent_id_, "PX", reg_ttl_.count());
        return true;
    });
    if (!ours) lease_.forget();
    return ours;
}

// ---- registration ----

void register_address(Connection &c, std::string_view address, std::string_view agent_id, std::chrono::milliseconds ttl,
                      std::string_view prefix) {
    require_locator(address, "address");
    c.call("SET", join_key(prefix, "sub:", address), agent_id, "PX", ttl.count());
}

} // namespace vstreams
