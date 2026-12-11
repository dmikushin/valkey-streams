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
// An address is registered (sub:<address>) and leased (lease:<address>) only
// by its node's router, on a proven agent-key lease: see
// vstreams::agent_mail::Directory.
//
// All of them keep a reference to their Connection, which must outlive them.
//
// Addresses and server locators are segments separated by '/': no segment is
// empty (no leading, trailing or double '/'), ',' is reserved (it separates
// router ids in a message's path), and so is every control character
// (below 0x20 and 0x7f: NUL separates the recipient from the mid in the
// idempotency key, and the signed lease texts are joined with newlines). ':' is an ordinary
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

// Puts `fields` into the stream `requests` and waits up to `timeout` for the
// entry of `answers` whose field `match` equals `value`, reading `answers`
// after `answers_from` ("" for its current end, "0-0" for a stream made for
// this one answer). Error if none came in time (the request may still be
// handled). `then`, if given, is sent right after the request (a hint).
Message ask(Connection &c, const std::string &requests, const std::string &answers, const Fields &fields,
            std::string_view match, const std::string &value, std::chrono::milliseconds timeout,
            std::string answers_from = "", std::optional<Args> then = std::nullopt);

// A random id: `bytes` random bytes as lowercase hex (at most 32).
std::string random_hex(std::size_t bytes);

class Sender {
  public:
    enum class Result { Sent, Duplicate };

    // `server` is the locator of the server this connection goes to, `from`
    // the sender's own address, a leaf of it that holds a lease: a send is
    // a request to the server's router through req:<from>, which only the
    // agent's own ACL user can write; the router sets from, from_id and the
    // sender's identity fields itself. `prefix` is the common key prefix of
    // the deployment, normally empty.
    Sender(Connection &c, std::string server, std::string from, std::string prefix = "",
           std::chrono::milliseconds timeout = std::chrono::seconds(10));

    // What a send did: Sent, or Duplicate when this sender already sent this
    // mid to this recipient with the same content within the hour (nothing
    // stored again); the stream it was appended to (mbox:<to>, or the
    // router's inbox for anything not delivered here) and its entry id;
    // whether the recipient held its lease (a local recipient only).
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
    // message: only summary, sent_at, control_type, control_id and to_id
    // (std::invalid_argument for any other). Fenced if the sender's lease is
    // gone; Error if the router did not answer within the timeout (then the
    // send may be retried with the same mid).
    Receipt send(std::string_view to, std::string_view mid, std::string_view body, const Fields &extra = {},
                 std::string_view kind = {});

  private:
    Connection &conn_;
    std::string server_, from_, prefix_;
    std::chrono::milliseconds timeout_;
};

class Mailbox {
  public:
    // The mailbox of `address`, read as consumer `consumer` of group `group`.
    static Mailbox of(Connection &c, std::string_view address, std::string group, std::string consumer,
                      std::string_view prefix = "");
    // The wake queue of machine `machine`, wake:<machine>, read through the
    // group `waker`: one entry {addr: <agent to start>, for: <recipient>,
    // reason_mid} each time mail arrives for an address nobody holds the
    // lease of; the router writes it into the stream of the machine whose
    // agent it wakes (design-docs/hierarchical-routing.md, section 12).
    static Mailbox wake_queue(Connection &c, std::string_view machine, std::string consumer,
                              std::string_view prefix = "");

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

// The stream entries of a reply to XRANGE / XREADGROUP / XAUTOCLAIM.
std::vector<Message> parse_entries(const Reply &entries);

} // namespace vstreams
