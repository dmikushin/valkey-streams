#include "vstreams/radio.hpp"

#include "vstreams/mailbox.hpp"

#include <cstdio>
#include <set>
#include <stdexcept>

namespace vstreams {

namespace {

// The router's record lists: every field as "<len>:<bytes>,".
std::vector<std::string> decode_fields(std::string_view s) {
    std::vector<std::string> out;
    std::size_t pos = 0;
    while (pos < s.size()) {
        std::size_t colon = s.find(':', pos);
        if (colon == std::string_view::npos || colon == pos) throw Error("malformed radio record list");
        std::size_t n = std::stoull(std::string(s.substr(pos, colon - pos)));
        if (colon + 1 + n >= s.size() || s[colon + 1 + n] != ',') throw Error("malformed radio record list");
        out.emplace_back(s.substr(colon + 1, n));
        pos = colon + 2 + n;
    }
    return out;
}

// radio-mine:<address>: id, to, created, active, inactive_at, expired.
constexpr std::size_t kMirrorFields = 6;

std::string random_hex() {
    unsigned char b[16];
    FILE *f = std::fopen("/dev/urandom", "rb");
    if (!f || std::fread(b, 1, sizeof(b), f) != sizeof(b)) {
        if (f) std::fclose(f);
        throw Error("cannot read /dev/urandom");
    }
    std::fclose(f);
    char hex[33];
    for (int i = 0; i < 16; i++) std::snprintf(hex + 2 * i, 3, "%02x", b[i]);
    return hex;
}

long long to_ll(const std::string &s) {
    return s.empty() ? 0 : std::stoll(s);
}

bool id_after(const std::string &a, const std::string &b) { // stream id a > b
    auto split = [](const std::string &id) {
        auto dash = id.find('-');
        return std::make_pair(std::stoull(id.substr(0, dash)), dash == std::string::npos ? 0ull : std::stoull(id.substr(dash + 1)));
    };
    return split(a) > split(b);
}

} // namespace

Radio::Radio(Connection &c, std::string address, std::string prefix, std::chrono::milliseconds timeout)
    : conn_(&c), address_(std::move(address)), prefix_(std::move(prefix)), timeout_(timeout) {
    if (!valid_locator(address_)) throw std::invalid_argument("Radio: \"" + address_ + "\" is not a valid locator");
}

Message Radio::request(const char *kind, std::string_view to) {
    if (!valid_locator(to)) throw std::invalid_argument("Radio: \"" + std::string(to) + "\" is not a valid locator");
    if (to == address_) throw std::invalid_argument("Radio: an agent cannot subscribe to itself");
    const std::string ctl = prefix_ + "ctl:" + address_, req = random_hex();
    // Read the answer from after the last entry already there.
    Reply last = conn_->call("XREVRANGE", ctl, "+", "-", "COUNT", 1);
    std::string from_id = last.size() ? last[0][0].str() : "0-0";
    conn_->call("XADD", prefix_ + "inbox", "*", "kind", kind, "mid", "radio-req:" + req, "to", to, "from", address_,
                "radio_req", req);
    const auto deadline = std::chrono::steady_clock::now() + timeout_;
    for (;;) {
        auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
        if (left.count() <= 0)
            throw Error("radio: no answer from the node of " + std::string(to) + " within " +
                        std::to_string(timeout_.count()) + " ms");
        Reply r = conn_->call("XREAD", "COUNT", 100, "BLOCK", left.count(), "STREAMS", ctl, from_id);
        if (r.is_nil() || r.size() == 0) continue;
        for (const auto &m : parse_entries(r[0][1])) {
            from_id = m.id;
            if (m.get("radio_req") != req) continue;
            if (m.get("radio_status") != "ok") throw ReplyError("radio: " + m.get("radio_error"));
            return m;
        }
    }
}

Subscription Radio::subscribe(std::string_view to) {
    const Message m = request("radio_subscribe", to);
    Subscription s;
    s.subscription_id = m.get("radio_sub");
    s.to = m.get("radio_to");
    s.created_at = to_ll(m.get("radio_created_at"));
    s.active = m.get("radio_active") == "1";
    s.created = m.get("radio_created") == "1";
    s.backlog_copies = to_ll(m.get("radio_backlog"));
    for (const auto &listed : subscriptions())
        if (listed.subscription_id == s.subscription_id) {
            s.pending = listed.pending;
            s.expired = listed.expired;
        }
    return s;
}

Unsubscribed Radio::unsubscribe(std::string_view to) {
    const Message m = request("radio_unsubscribe", to);
    Unsubscribed u;
    if (!m.get("radio_sub").empty()) u.subscription_id = m.get("radio_sub");
    u.to = m.get("radio_to");
    u.removed = m.get("radio_removed") == "1";
    return u;
}

std::vector<Subscription> Radio::subscriptions() {
    const std::string mbox = prefix_ + "mbox:" + address_;
    Pipeline p = conn_->pipeline();
    p.add("GET", prefix_ + "radio-mine:" + address_);
    p.add("XRANGE", mbox, "-", "+");
    p.add("XINFO", "GROUPS", mbox);
    p.add("XPENDING", mbox, "agent", "-", "+", 1000000);
    std::vector<Reply> r = p.run();
    std::vector<Subscription> out;
    if (r[0].is_nil()) return out;
    std::vector<std::string> f = decode_fields(r[0].view());
    if (f.size() % kMirrorFields) throw Error("malformed radio-mine record list");
    // Copies the group `agent` has not acknowledged: pending in it, or after
    // its last-delivered id; all of them if there is no such group.
    std::optional<std::string> last_delivered;
    if (r[2].is_array())
        for (Reply g : r[2]) {
            std::optional<std::string> name, ld;
            for (std::size_t i = 0; i + 1 < g.size(); i += 2) {
                if (g[i].view() == "name") name = g[i + 1].str();
                if (g[i].view() == "last-delivered-id") ld = g[i + 1].str();
            }
            if (name == "agent") last_delivered = ld;
        }
    std::set<std::string> pel;
    if (r[3].is_array())
        for (Reply e : r[3]) pel.insert(e[0].str());
    std::vector<Message> mailbox = r[1].is_array() ? parse_entries(r[1]) : std::vector<Message>{};
    for (std::size_t i = 0; i < f.size(); i += kMirrorFields) {
        Subscription s;
        s.subscription_id = f[i];
        s.to = f[i + 1];
        s.created_at = to_ll(f[i + 2]);
        s.active = f[i + 3] == "1";
        s.expired = to_ll(f[i + 5]);
        for (const auto &m : mailbox)
            if (m.get("radio_sub") == s.subscription_id &&
                (!last_delivered || id_after(m.id, *last_delivered) || pel.count(m.id)))
                s.pending++;
        out.push_back(std::move(s));
    }
    return out;
}

} // namespace vstreams
