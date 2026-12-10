// vstreams: the mailbox protocol of design-docs/hierarchical-routing.md.
//
// Every agent has an address, a locator such as "r/site/alice": the last part
// names the agent, the rest the server it lives on ("r/site"). Its messages
// are entries of the stream mbox:<address> on that server; each reader of a
// mailbox is a consumer group, so two groups on one mailbox both get every
// message (fan-out), while the consumers of one group share them.
//
//   Sender  - sends with an idempotency key: a message is stored once even if
//             the send is repeated; a message for an address on another
//             server goes to the router through the local inbox.
//   Mailbox - reads a mailbox (or the wake queue) through a consumer group,
//             acknowledges, and takes over what a crashed consumer left.
//   Presence - what an agent holds while it serves an address: the lease of
//             the address and its registration (sub:<address>), renewed
//             together in one transaction.
//   register_address - registration alone (sub:<address>, with a TTL): mail
//             for an unregistered address is refused and bounced.
//
// All of them keep a reference to their Connection, which must outlive them.
//
// Addresses and server locators are segments separated by '/': no segment is
// empty (no leading, trailing or double '/'), and ',' and the NUL byte are
// reserved (',' separates router ids in a message's path; NUL separates the
// recipient from the mid in the idempotency key). ':' is an ordinary
// character. Every function here that takes an address or a locator throws
// std::invalid_argument for one that breaks these rules, before anything is
// sent; a message id (mid) must be non-empty and free of NUL.
#pragma once

#include "vstreams/connection.hpp"
#include "vstreams/lease.hpp"

#include <chrono>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace vstreams {

// One stream entry: its id and its fields, in order.
struct Message {
    std::string id;
    std::vector<std::pair<std::string, std::string>> fields;
    // The entry was delivered but has since been deleted from the stream
    // (trimmed by retention, XDEL): it has no fields, and only its id is
    // left in the pending list - acknowledge it to clear it.
    bool gone = false;

    // The value of a field, or nullptr if the message has no such field.
    const std::string *find(std::string_view name) const;
    // The value of a field, or "" if it is missing.
    const std::string &get(std::string_view name) const;

    const std::string &mid() const { return get("mid"); }
    const std::string &from() const { return get("from"); }
    const std::string &to() const { return get("to"); }
    const std::string &body() const { return get("body"); }
    // The stable agent ids of sender and recipient, if the sender set them.
    const std::string &from_id() const { return get("from_id"); }
    const std::string &to_id() const { return get("to_id"); }
    // A bounce: the router could not deliver a message we sent; reason,
    // orig_mid, orig_to and orig_body say which and why.
    bool is_bounce() const { return get("kind") == "bounce"; }
};

using Fields = std::vector<std::pair<std::string, std::string>>;

// Whether `s` is a well-formed address or server locator (see above).
bool valid_locator(std::string_view s);

class Sender {
  public:
    enum class Result { Sent, Duplicate };

    // `server` is the locator of the server this connection goes to, `from`
    // the sender's own address (where bounces come back), `from_id` its
    // stable agent id (sent as from_id when not empty; a bounce carries it
    // back as to_id). `prefix` is the common key prefix of the deployment,
    // normally empty.
    Sender(Connection &c, std::string server, std::string from, std::string from_id = "", std::string prefix = "");

    // What a send did: Sent, or Duplicate when this mid already went to this
    // recipient with the same content within the hour (nothing stored
    // again); the stream it was appended to (mbox:<to>, or the router's
    // inbox for anything not delivered here) and its entry id; whether the
    // recipient held its lease (a local recipient only).
    struct Receipt {
        Result result = Result::Sent;
        std::string stream, id;
        bool live = false;
    };

    // Sends `body` to `to` as message `mid` (unique per sender: retrying a
    // send with the same mid and content stores it at most once within an
    // hour; the same mid with another content is refused with Rejected).
    // `kind` is empty or "text" for text and "control" for a control
    // message, which the radio never copies. Extra fields travel with the
    // message, e.g. {"to_id", <recipient's agent id>}; the protocol's own
    // fields (mid, to, from, body, from_id, kind, path, hops, and every
    // radio_* field) are not allowed there. Throws ReplyError if the server
    // could not store the message (then nothing was stored and the send may
    // be retried with the same mid).
    Receipt send(std::string_view to, std::string_view mid, std::string_view body, const Fields &extra = {},
                 std::string_view kind = {});

    // Whether `to` is delivered by this server itself (a leaf of it), rather
    // than through the router.
    bool is_local(std::string_view to) const;

    // Every later send checks, in its own transaction, that `key` still holds
    // `value` (e.g. the sender's lease its token), and throws Fenced without
    // storing anything if it does not.
    void require(std::string key, std::string value) {
        fence_key_ = std::move(key);
        fence_value_ = std::move(value);
    }

  private:
    Connection &conn_;
    std::string server_, from_, from_id_, prefix_;
    std::string fence_key_, fence_value_;
};

class Mailbox {
  public:
    // The mailbox of `address`, read as consumer `consumer` of group `group`.
    static Mailbox of(Connection &c, std::string_view address, std::string group, std::string consumer,
                      std::string_view prefix = "");
    // The server's wake queue: one entry {addr: <address>} each time mail
    // arrives for an address nobody holds the lease of.
    static Mailbox wake_queue(Connection &c, std::string group, std::string consumer, std::string_view prefix = "");

    // Creates the group if it does not exist yet, starting at `from_id`
    // ("0": everything already in the mailbox, "$": only what comes next).
    void join(std::string_view from_id = "0");

    // Up to `count` (at least 1) messages nobody in the group has seen yet.
    // With block > 0 it waits that long for the first one (long poll); empty
    // on timeout.
    std::vector<Message> receive(std::size_t count = 10, std::chrono::milliseconds block = std::chrono::milliseconds(0));

    // Messages this consumer received earlier but has not acknowledged, e.g.
    // after it restarted; entries deleted meanwhile come back as `gone`.
    std::vector<Message> unacknowledged(std::size_t count = 100);

    // Takes over up to `count` messages that any consumer of the group
    // received and left unacknowledged for at least `min_idle` - the
    // redelivery after a crash. Pending entries whose message was deleted
    // meanwhile are dropped from the pending list by the server.
    std::vector<Message> reclaim(std::chrono::milliseconds min_idle, std::size_t count = 100);

    // Marks messages processed: they leave the group's pending list.
    void ack(const Message &m) { ack(m.id); }
    void ack(std::string_view id);
    void ack(const std::vector<Message> &ms);

    // How many messages of the group are delivered but not acknowledged.
    long long pending() const;

    const std::string &key() const { return key_; }

  private:
    Mailbox(Connection &c, std::string key, std::string group, std::string consumer)
        : conn_(&c), key_(std::move(key)), group_(std::move(group)), consumer_(std::move(consumer)) {}
    std::vector<Message> read_group(std::string_view from, std::size_t count, long long block_ms);

    Connection *conn_;
    std::string key_, group_, consumer_;
};

// Makes `address` (a leaf of this server) known to its server for `ttl`:
// mail for an unregistered address is refused and bounced. An agent that
// serves the address renews it together with its lease: see Presence.
void register_address(Connection &c, std::string_view address, std::string_view agent_id, std::chrono::milliseconds ttl,
                      std::string_view prefix = "");

// An agent's hold on its address: the lease lease:<address> (exclusive, with
// a short TTL, so a dead agent's address frees itself) and the registration
// sub:<address> (with the long retention TTL), renewed in one transaction as
// the design requires - never a live lease with an expired registration.
class Presence {
  public:
    // Takes the lease and registers; nothing if another agent holds it.
    static std::optional<Presence> claim(Connection &c, std::string address, std::string agent_id,
                                         std::chrono::milliseconds lease_ttl, std::chrono::milliseconds registration_ttl,
                                         std::string_view prefix = "");

    // Extends both. False if the lease is no longer ours (then neither was
    // touched, and held() is false).
    bool renew();
    // Gives the lease up (the registration stays until its TTL). Also done
    // by the destructor.
    void release() { lease_.release(); }
    bool held() const { return lease_.held(); }
    const std::string &address() const { return address_; }

  private:
    Presence(Connection &c, Lease lease, std::string address, std::string agent_id, std::chrono::milliseconds reg_ttl,
             std::string sub_key)
        : conn_(&c), lease_(std::move(lease)), address_(std::move(address)), agent_id_(std::move(agent_id)),
          reg_ttl_(reg_ttl), sub_key_(std::move(sub_key)) {}

    Connection *conn_;
    Lease lease_;
    std::string address_, agent_id_;
    std::chrono::milliseconds reg_ttl_;
    std::string sub_key_;
};

// The stream entries of a reply to XRANGE / XREADGROUP / XAUTOCLAIM.
std::vector<Message> parse_entries(const Reply &entries);

} // namespace vstreams
