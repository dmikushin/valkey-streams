#include "vstreams/mailbox.hpp"

#include <cstdint>
#include <cstring>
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

Sender::Result Sender::send(std::string_view to, std::string_view mid, std::string_view body, const Fields &extra) {
    require_locator(to, "recipient address");
    if (mid.empty() || mid.find('\0') != std::string_view::npos)
        throw std::invalid_argument("Sender::send: a mid must be non-empty and free of NUL");
    for (const auto &[k, v] : extra)
        for (const char *reserved : {"mid", "to", "from", "body", "from_id", "kind", "path", "hops"})
            if (k == reserved || k.rfind("radio_", 0) == 0)
                throw std::invalid_argument("Sender::send: \"" + k + "\" is a protocol field");
    const std::string dedup = dedup_key(prefix_, to, mid);
    const std::string sub = join_key(prefix_, "sub:", to), lease = join_key(prefix_, "lease:", to);
    const std::string radio_on = join_key(prefix_, "radio-on:", to);
    bool duplicate = false;
    auto results = conn_.transaction({dedup, sub, lease, radio_on}, [&](Tx &tx) {
        if (!tx.call("GET", dedup).is_nil()) {
            duplicate = true;
            return false;
        }
        // A registered leaf of this server is delivered here; anything else
        // goes to the router, which delivers, forwards or bounces it. So does
        // mail for a leaf somebody listens to (radio): the router makes the
        // copies, in the same step as the delivery.
        const bool here = is_local(to) && tx.call("EXISTS", sub).integer() == 1 &&
                          tx.call("EXISTS", radio_on).integer() == 0;
        const bool leased = here && tx.call("EXISTS", lease).integer() == 1;
        Args xadd("XADD", here ? join_key(prefix_, "mbox:", to) : join_key(prefix_, "inbox"), "*", "mid", mid, "to", to,
                  "from", from_, "body", body);
        if (!from_id_.empty()) xadd.add("from_id").add(from_id_);
        for (const auto &[k, v] : extra) xadd.add(k).add(v);
        tx.queue("SET", dedup, "1", "NX", "PX", kDedupTtlMs);
        tx.queue(std::move(xadd));
        // Nobody holds the address: tell whoever starts agents.
        if (here && !leased) tx.queue("XADD", join_key(prefix_, "wake"), "*", "addr", to);
        return true;
    });
    if (duplicate) return Result::Duplicate;
    // EXEC ran SET dedup and XADD; if the XADD failed (e.g. the mailbox key
    // holds a string), the message was not stored but the dedup key was set:
    // remove it, or the retry would be refused as a duplicate for an hour.
    const Reply &stored = (*results)[1];
    if (stored.is_error()) {
        if (!(*results)[0].is_error()) conn_.command("DEL", dedup);
        throw ReplyError("send to " + std::string(to) + " not stored: " + stored.str());
    }
    return Result::Sent;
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
