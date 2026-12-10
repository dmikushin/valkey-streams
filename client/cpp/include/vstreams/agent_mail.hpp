// Agent-mail directory protocol: generation-fenced leases and presence listing.
#pragma once

#include "vstreams/connection.hpp"
#include "vstreams/mailbox.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace vstreams::agent_mail {

struct Identity {
  std::string address, session_id, incarnation, machine, cwd, name;
  std::int64_t pid = 0;
  // The address of the agent that manages this agent's lifetime (its
  // spawner); none for an agent started by hand. It is the only authority
  // for controls and the route of wakes (design-docs/hierarchical-
  // routing.md, "Commissioner").
  std::optional<std::string> commissioner;
};
struct Holder {
  std::string machine, incarnation;
  std::int64_t pid = 0;
};
struct Lease {
  std::string address, token;
  std::uint64_t generation = 0;
  std::chrono::milliseconds ttl{0};
};
struct Listing {
  Identity identity;
  bool online = false;
};
struct Claim {
  std::optional<Lease> lease;
  std::optional<Holder> holder;
};

// Signs `bytes` with the agent's Ed25519 secret key and returns the 64-byte
// signature (raw bytes, not hex). The secret key never reaches the server.
using Signer = std::function<std::string(std::string_view bytes)>;

// A lease request the node refused for good. `status` is the gateway's HTTP
// status for the same refusal: 403 (wrong key, bad proof or endorsement,
// missing endorsement, used or expired nonce, a token that does not hold the
// lease), 422 (commissioner unregistered, without a bound key, self, or a
// cycle), 400 (a malformed request).
class LeaseRefused : public Rejected {
public:
  LeaseRefused(int status, const std::string &what) : Rejected(what), status_(status) {}
  int status() const { return status_; }

private:
  int status_;
};

// The bytes an agent signs to prove its key at lease time, and the bytes a
// commissioner signs to endorse a child's key (design-docs/hierarchical-
// routing.md, "Commissioner"). Agents are named there by their bare id: the
// address without "<node>/". `address` and `commissioner` must be leaves of
// `node`; keys are 64 lowercase hex digits.
std::string lease_proof_bytes(std::string_view node, std::string_view nonce, const Identity &identity,
                              std::string_view public_key_hex);
std::string commission_bytes(std::string_view node, std::string_view commissioner, std::string_view address,
                             std::string_view public_key_hex);
// Lowercase hex of raw bytes (signatures and keys travel as hex).
std::string to_hex(std::string_view bytes);
// H(T), what the store holds for the lease token T (lease:<address>): the
// first 32 bytes of SHA-512 over "dario-lease-token-v1\n" + T, as 64
// lowercase hex digits. T itself never reaches the store (design
// "Commissioner"); fences compare lease:<address> with H(T).
std::string lease_token_hash(std::string_view token);

// Leases of the agents of node `node`. Every write is the node's router's:
// each operation is a request into the node's stream lease-req, answered in
// ctl:<address> within `timeout` (Error otherwise; the request may still be
// handled, and a claim that was granted then simply expires).
class Directory {
public:
  Directory(Connection &connection, std::string node, std::chrono::milliseconds lease_ttl,
            std::chrono::milliseconds retention, std::string prefix = "",
            std::chrono::milliseconds timeout = std::chrono::seconds(10));

  // Leases identity.address (a leaf of the node) with the Ed25519 key
  // `public_key_hex`, proving it with `sign` over a nonce from the router.
  // The first proven lease of an address binds its key; from then on only
  // that key leases it. Naming a commissioner needs its `endorsement_hex`
  // (its signature over commission_bytes), unless the address keeps the
  // commissioner it already has under its bound key. A live holder is a
  // conflict (Claim::holder); a refusal throws LeaseRefused. The token in
  // the Lease (32 random bytes, hex) is made here and known only to this
  // client: the router gets and stores its hash. Renew and release need
  // only the token; they travel in lease-req, which other agents cannot read.
  Claim claim(const Identity &identity, std::string_view public_key_hex, const Signer &sign,
              const std::optional<std::string> &endorsement_hex = std::nullopt);
  bool renew(const Lease &lease);
  bool release(const Lease &lease);
  // Registered (reachable) and leased (online) agents. A registration
  // without a bound key lists no commissioner (it was never endorsed).
  std::vector<Listing> list();

private:
  Connection *connection_;
  std::string node_;
  std::chrono::milliseconds lease_ttl_, retention_, timeout_;
  std::string prefix_;
  std::string key(std::string_view kind, std::string_view address) const;
  Message request(std::string_view kind, const std::string &address, const Fields &fields);
};

// A message as the agent-mail transport sends it. `kind` is "text" or
// "control" (the radio copies only text); `payload` is the opaque body (the
// transport's JSON), `summary` and `sent_at` travel unchanged.
struct Envelope {
  std::string msg_id, to, kind, payload, summary, sent_at;
  // For a control: its type (shutdown_request, permission_request, ...) and
  // the id it is correlated by (requestId / request_id), from the payload.
  std::string control_type, control_id;
};

// Where a radio copy came from.
struct Provenance {
  std::string subscription_id, source_msg_id, original_to;
};

// A message of ours that a node could not deliver (design-docs/hierarchical-
// routing.md, "Bounces"): the router answers it with a bounce into the
// sender's mailbox, a record of kind "bounce" from the refusing node, with no
// payload of its own.
struct Bounce {
  std::string original_msg_id, original_to, reason;
};

// One received message. `seq` orders the messages of one address (from the
// mailbox entry id); the sender's identity fields are informational only.
// `envelope.kind` is "text", "control" or "bounce" (then `bounce` is set).
struct Record {
  Envelope envelope;
  std::uint64_t seq = 0;
  std::string stream_id, from;
  Identity sender; // from_* fields of the entry
  std::optional<Provenance> radio;
  std::optional<Bounce> bounce;
};

// The answer to a post. `seq` is the id of the entry the post made on this
// node: the recipient's mailbox when it lives here, otherwise the router's
// inbox (the recipient's own sequence is assigned on its node). `live`: a
// local recipient held its lease; `routed`: handed to the router.
struct Accepted {
  std::uint64_t seq = 0;
  bool live = false, routed = false;
  bool duplicate = false;
};

// A wake: mail arrived for an address nobody holds, and the agent registered
// under it runs on the machine that asked.
struct WakeRequest {
  std::string wake_id, address, session_id, cwd, reason_msg_id;
};

// The mail of agents that hold a Directory lease. Every operation is fenced
// on the lease: a lease that was taken over or expired gives Fenced, and
// nothing was done. Addresses are locators on the node `node` this
// connection reaches.
class Mail {
public:
  Mail(Connection &connection, std::string node, std::string prefix = "",
       std::chrono::milliseconds control_timeout = std::chrono::seconds(10));

  // Idempotent on (to, msg_id) with the content: the same message again is
  // `duplicate` with the first answer; another content under the same id is
  // Rejected. A control is accepted only by the commissioned agent's node,
  // which checks the commissioner and the request/response correlation:
  // post waits up to `control_timeout` for that verdict (Rejected with the
  // node's reason; Error if no verdict came in time - the control may still
  // be accepted, and posting it again is safe).
  Accepted post(const Lease &sender, const Envelope &envelope);
  // The lease's unacknowledged messages, oldest first: those already
  // delivered and not acknowledged (e.g. before a crash or by a previous
  // holder), else up to `wait` for new ones.
  std::vector<Record> receive(const Lease &lease, std::chrono::milliseconds wait,
                              std::size_t count = 100);
  // Acknowledges delivered messages by msg_id; unknown ids are ignored.
  void ack(const Lease &lease, const std::vector<std::string> &msg_ids);

  // Wakes for agents registered on `machine`, through that machine's own
  // consumer group on this node's wake stream (created at the first call,
  // from then on). Mail for an agent with a commissioner wakes the first
  // agent up its commissioner chain that has none - the one a waker can
  // start; a chain through an address this node does not know, or a cycle,
  // wakes nobody. Wakes whose target runs on another machine, holds its
  // lease, or was already named in the batch are acknowledged and dropped.
  std::vector<WakeRequest> wakes(std::string_view machine,
                                 std::chrono::milliseconds wait);
  // Records the outcome in the 7-day wake-outcome stream and acknowledges
  // the wake, in one transaction. Rejected for a wake id this machine was
  // not given (or acknowledged already).
  void wake_ack(std::string_view machine, std::string_view wake_id,
                bool started, std::string_view detail);

  // A stream entry id as the transport's positive sequence number.
  static std::uint64_t seq_of(const std::string &stream_id);

private:
  Connection *connection_;
  std::string node_, prefix_;
  std::chrono::milliseconds control_timeout_;
  std::string key(std::string_view kind, std::string_view address) const;
  void fence(const Lease &lease);
  void await_verdict(const std::string &sender, const std::string &msg_id, const std::string &since_id);
};

} // namespace vstreams::agent_mail
