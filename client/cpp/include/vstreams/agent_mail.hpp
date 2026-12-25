// Agent-mail directory protocol: generation-fenced leases and presence listing.
#pragma once

#include "vstreams/connection.hpp"
#include "vstreams/mailbox.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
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
// status for the same refusal: 401 (bad proof or reservation signature,
// unknown, used or expired nonce, a weak key at lease time), 403 (an address
// bound or reserved for another key or commissioner, a commissioner other
// than the recorded one, an expired lease), 422 (commissioner unregistered
// or keyless, self, a cycle, a weak key to reserve), 400 (a malformed
// request).
class LeaseRefused : public Rejected {
public:
  LeaseRefused(int status, const std::string &what) : Rejected(what), status_(status) {}
  int status() const { return status_; }

private:
  int status_;
};

// The bytes an agent signs to prove its key at lease time, and the bytes a
// commissioner signs to reserve a child's address for the child's key
// (design-docs/hierarchical-routing.md, "Commissioner"; the same as the
// gateway's). Agents are named there by their bare id: the address without
// "<node>/". Addresses must be leaves of `node`; keys are 64 lowercase hex
// digits; `server_id` and `nonce` come from the router's challenge.
//   lease:   "dario-agent-lease-v1\n{nonce}\n{address}\n{session_id}\n
//             {incarnation}\n{commissioner or empty}\n{key}"
//   reserve: "dario-agent-reserve-v1\n{server_id}\n{nonce}\n{commissioner}\n
//             {address}\n{key}"
std::string lease_proof_bytes(std::string_view node, std::string_view nonce, const Identity &identity,
                              std::string_view public_key_hex);
std::string reserve_bytes(std::string_view node, std::string_view server_id, std::string_view nonce,
                          std::string_view commissioner, std::string_view address, std::string_view public_key_hex);
// Lowercase hex of raw bytes (signatures and keys travel as hex).
std::string to_hex(std::string_view bytes);
// SHA-256 of the lease token T as 64 lowercase hex digits: what the store
// holds in lease:<address>, and the password hash of the agent's ACL user
// (T is its password). Fences compare lease:<address> with it.
std::string lease_token_hash(std::string_view token);
// The ACL user of a leased agent: "vs-agent:<hex prefix>:<hex address>".
std::string agent_user(std::string_view address, std::string_view prefix = "");
// `base` with the agent's user and its lease token as the password: how an
// agent connects once it holds `lease`.
Options agent_options(Options base, const Lease &lease, std::string_view prefix = "");

// Leases of the agents of node `node`. Every write is the node's router's.
// A claim goes through `claims`, a connection as the node's shared claim
// user (or the operator): into lease-req, answered in a fresh
// ctl-claim:<random>. Everything a leased agent asks goes through its own
// connection (agent_options) into req:<address>, answered in ctl:<address>.
// Answers come within `timeout` (Error otherwise; the request may still be
// handled).
class Directory {
public:
  Directory(Connection &claims, std::string node, std::chrono::milliseconds lease_ttl,
            std::chrono::milliseconds retention, std::string prefix = "",
            std::chrono::milliseconds timeout = std::chrono::seconds(10));

  // Leases identity.address (a leaf of the node) with the Ed25519 key
  // `public_key_hex`, proving it with `sign` over a nonce from the router.
  // An address reserved by a commissioner is leased only with the reserved
  // key, and runs under that commissioner; an address nobody reserved binds
  // the key of its first proven lease (an agent started by hand), and from
  // then on only that key leases it. identity.commissioner must name the
  // recorded one exactly (none for an agent nobody reserved): it is signed in
  // the proof, the agent's consent. A live holder is a
  // conflict (Claim::holder); a refusal throws LeaseRefused. The token in
  // the Lease (32 random bytes, hex) is made here and known only to this
  // client: it is the password of the agent's ACL user.
  Claim claim(const Identity &identity, std::string_view public_key_hex, const Signer &sign);
  // Through the agent's own connection. renew: false if the lease is gone.
  bool renew(Connection &agent, const Lease &lease);
  // The router deletes the agent's user, which closes `agent` (and every
  // other connection of that user): it is unusable afterwards.
  void release(Connection &agent, const Lease &lease);
  // The commissioner (holding `commissioner`, connected as it) reserves
  // `address`, a leaf of this node nobody has bound, for the child's key
  // `public_key_hex`, signing with its own key (`commissioner_sign`).
  // Idempotent; LeaseRefused otherwise.
  void reserve(Connection &agent, const Lease &commissioner, std::string_view address,
               std::string_view public_key_hex, const Signer &commissioner_sign);
  // Registered (reachable) and leased (online) agents of the node, as a
  // request of the leased agent `lease` through its own connection `agent`
  // (the router reads the directory; agents cannot SCAN). A registration
  // without a bound key lists no commissioner.
  std::vector<Listing> list(Connection &agent, const Lease &lease);

private:
  Connection *claims_;
  std::string node_;
  std::chrono::milliseconds lease_ttl_, retention_, timeout_;
  std::string prefix_;
  std::string key(std::string_view kind, std::string_view address) const;
  Message claim_request(std::string_view kind, const std::string &address, const Fields &fields);
  Message agent_request(Connection &agent, std::string_view kind, const std::string &address, const Fields &fields);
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

// A wake notice for the lease holder, the root agent of a session: `agent_id`
// is a stopped agent of that session, at any depth, and mail (`reason_msg_id`;
// empty for the sweep's periodic re-wake) waits on it. The holder's process
// hosts it and starts it; the agents between the two are never asked. Not mail: from ctl:<holder>, never from a mailbox. Held 60 s once
// written: no second notice for the same agent meanwhile, acknowledged or
// not. Answer it with Mail::wake_notice_ack within those 60 s.
struct WakeNotice {
  std::string wake_id, agent_id, reason_msg_id;
};

// What receive returns: the mail, and next to it the wake notices.
struct Received {
  std::vector<Record> records;
  std::vector<WakeNotice> notices;
};

// A wake_notice_ack the node refused: `status` 403 (not issued to the
// acker, or the acker's lease is gone), 404 (unknown or older than 60 s),
// 422 (an outcome other than started or failed), 400 (malformed).
class WakeAckRefused : public Rejected {
public:
  WakeAckRefused(int status, const std::string &what) : Rejected(what), status_(status) {}
  int status() const { return status_; }

private:
  int status_;
};

// A wake: mail arrived for an address nobody holds, and the agent registered
// under it runs on the machine that asked.
struct WakeRequest {
  std::string wake_id, wake_token, address, recipient, session_id, cwd, reason_msg_id, attempt;
};

// The mail of agents that hold a Directory lease, through the agent's own
// connection (agent_options): post goes through the router (req:<address>),
// receive and ack read the agent's own mailbox. Every operation is fenced
// on the lease: a lease that was taken over or expired gives Fenced, and
// nothing was done. Addresses are locators on the node `node` this
// connection reaches. wakes and wake_ack are the per-machine waker's, on a
// connection as its waker user.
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
  // holder), else up to `wait` for new ones - and, separately, the wake
  // notices the router put into ctl:<address> since the last call (at the
  // first call of this Mail for the address: those of the last 60 s, the
  // ones that can still be acknowledged). The wait ends at the first mail
  // or notice. Notices are read by a cursor of this object, never through
  // the mailbox's group and without disturbing the answers in ctl:.
  Received receive(const Lease &lease, std::chrono::milliseconds wait, std::size_t count = 100);
  // Answers a wake notice given to `lease`: the router records the outcome
  // in wake-outcome:<this agent's machine>. The hold stays until its 60 s
  // run out either way ("started" comes before the agent leases).
  // WakeAckRefused if the router refuses (see there); Error if no answer
  // came in time.
  void wake_notice_ack(const Lease &lease, std::string_view wake_id, bool started, std::string_view detail);
  // Acknowledges delivered messages by msg_id; unknown ids are ignored.
  void ack(const Lease &lease, const std::vector<std::string> &msg_ids);

  // Wakes for agents registered on `machine`, from that machine's own stream
  // wake:<machine> (group `waker`), on a connection as that machine's waker
  // user. The router decides when the mail arrives: a recipient whose
  // session runs (the root of its commissioner chain, the first agent
  // without a commissioner, holds its lease) is named to that root in a
  // WakeNotice instead; otherwise the root, the one a waker can start, comes
  // here; a chain through an address this node does not know, or a cycle,
  // wakes nobody. Wakes whose
  // target has since moved to another machine, holds its lease, or was
  // already named in the batch are acknowledged and dropped.
  std::vector<WakeRequest> wakes(std::string_view machine,
                                 std::chrono::milliseconds wait);
  // Records the exact handed wake and its bounded outcome in
  // wake-outcome:<machine>, then acknowledges it in one transaction. Rejected
  // for a wake this machine was not given (or acknowledged already).
  void wake_ack(std::string_view machine, const WakeRequest &wake,
                std::string_view outcome, std::string_view detail,
                std::int64_t at);

  // A stream entry id as the transport's positive sequence number.
  static std::uint64_t seq_of(const std::string &stream_id);

private:
  Connection *connection_;
  std::string node_, prefix_;
  std::chrono::milliseconds control_timeout_;
  // Per address: the id in ctl:<address> after which notices are new.
  std::map<std::string, std::string> notice_from_;
  std::vector<WakeNotice> read_notices(const std::string &address, const Reply &entries);
  std::string key(std::string_view kind, std::string_view address) const;
  void fence(const Lease &lease);
  void await_verdict(const std::string &sender, const std::string &msg_id, const std::string &since_id);
};

} // namespace vstreams::agent_mail
