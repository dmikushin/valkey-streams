// vstreams: the radio - copies of another agent's incoming text mail.
//
// An agent subscribes to a target address; every text message delivered to
// the target is then copied into the subscriber's own mailbox, as a message
// of its own (mid radio:<subscription>:<source mid>) that carries its
// provenance (radio_sub, radio_src, radio_to = the original recipient) and
// the original sender in `from`. Control messages, bounces and copies are
// never copied. Subscribing also copies the target's backlog: its text the
// agent-mail reader group `agent` has not acknowledged, atomically with the
// creation of the subscription. Unsubscribing stops new copies only.
//
// Subscriptions live on the target's node and are changed by requests the
// router carries there and answers (design-docs/hierarchical-routing.md,
// "Radio"); a router must run on every node involved. A Radio keeps a
// reference to its Connection, which must outlive it.
#pragma once

#include "vstreams/connection.hpp"
#include "vstreams/mailbox.hpp"

#include <chrono>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace vstreams {

struct Subscription {
    std::string subscription_id, to;
    long long created_at = 0; // ms since the epoch
    bool active = false;
    // Copies in the subscriber's mailbox the group `agent` has not
    // acknowledged, and copies that expired unacknowledged.
    long long pending = 0, expired = 0;
    // Only in subscribe's answer: whether this call created (or reactivated)
    // the subscription, and how many backlog copies it made.
    bool created = false;
    long long backlog_copies = 0;
};

struct Unsubscribed {
    std::optional<std::string> subscription_id;
    std::string to;
    bool removed = false;
};

class Radio {
  public:
    // `address` is the subscriber's own address on the node `c` is connected
    // to, which holds a lease: `c` is its own connection (agent_mail::
    // agent_options), and its requests go through req:<address>. `timeout`
    // bounds the wait for the answer of the target's node.
    Radio(Connection &c, std::string address, std::string prefix = "",
          std::chrono::milliseconds timeout = std::chrono::seconds(10));

    // Idempotent: subscribing again to an active subscription changes
    // nothing (created false, no backlog). Throws ReplyError if the target's
    // node refused (e.g. no route), Error if no answer came in time (the
    // request may still be carried out; repeating it is safe).
    Subscription subscribe(std::string_view to);
    Unsubscribed unsubscribe(std::string_view to);
    // The subscriber's subscriptions, active and inactive (until retired).
    std::vector<Subscription> subscriptions();

  private:
    Message request(const char *kind, std::string_view to);

    Connection *conn_;
    std::string address_, prefix_;
    std::chrono::milliseconds timeout_;
};

} // namespace vstreams
