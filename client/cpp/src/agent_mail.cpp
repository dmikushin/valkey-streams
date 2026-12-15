#include "vstreams/agent_mail.hpp"

#include "vstreams/mailbox.hpp"


#include <cstdio>
#include <set>
#include <sstream>
#include <stdexcept>
#include <utility>

extern "C" {
#include "sha256.h" // Valkey common/src, C
}

namespace vstreams::agent_mail {
namespace {

Identity decode(std::string address, const std::string &encoded) {
  Identity identity;
  identity.address = std::move(address);
  std::istringstream input(encoded);
  // Six lines, or seven since commissioners: the seventh names the
  // commissioner (empty: none). A registration written before has six.
  std::vector<std::string> lines;
  for (std::string line; std::getline(input, line);)
    lines.push_back(line);
  if (!encoded.empty() && encoded.back() == '\n')
    lines.push_back("");
  if (lines.size() != 6 && lines.size() != 7)
    throw ReplyError("malformed agent-mail registration for " +
                     identity.address);
  identity.session_id = lines[0];
  identity.incarnation = lines[1];
  identity.machine = lines[2];
  const std::string &pid = lines[3];
  identity.cwd = lines[4];
  identity.name = lines[5];
  if (lines.size() == 7 && !lines[6].empty())
    identity.commissioner = lines[6];
  try {
    std::size_t used = 0;
    identity.pid = std::stoll(pid, &used);
    if (used != pid.size())
      throw std::invalid_argument("trailing");
  } catch (const std::exception &) {
    throw ReplyError("malformed pid in agent-mail registration for " +
                     identity.address);
  }
  return identity;
}


// The registration of `address` as authority and wakes may read it: a
// registration without a bound key (agent-key:) has no commissioner - its
// commissioner was never endorsed (fail closed, design "Commissioner").
std::optional<Identity> registration(Connection &c, const std::string &prefix, const std::string &address) {
  Pipeline p = c.pipeline();
  p.add("GET", prefix + "agent-meta:" + address);
  p.add("EXISTS", prefix + "agent-key:" + address);
  std::vector<Reply> r = p.run();
  for (const Reply &x : r)
    if (x.is_error())
      throw ReplyError(x.str());
  std::optional<std::string> encoded = r[0].as_optional_string();
  if (!encoded)
    return std::nullopt;
  Identity identity = decode(address, *encoded);
  if (r[1].integer() != 1)
    identity.commissioner.reset();
  return identity;
}

// The agent id of a leaf of `node`: the address without "<node>/".
std::string_view bare_id(std::string_view node, std::string_view address, const char *what) {
  if (!valid_locator(address) || address.size() <= node.size() + 1 ||
      address.compare(0, node.size(), node) != 0 || address[node.size()] != '/' ||
      address.find('/', node.size() + 1) != std::string_view::npos)
    throw std::invalid_argument(std::string(what) + " \"" + std::string(address) + "\" is not an agent of node " +
                                std::string(node));
  return address.substr(node.size() + 1);
}

std::uint64_t to_u64(const std::string &s, const char *what) {
  try {
    std::size_t used = 0;
    std::uint64_t v = std::stoull(s, &used);
    if (used == s.size())
      return v;
  } catch (const std::exception &) {
  }
  throw ReplyError(std::string("malformed ") + what + " in a lease answer: \"" + s + "\"");
}

} // namespace

std::string lease_token_hash(std::string_view token) {
  SHA256_CTX ctx;
  BYTE h[SHA256_BLOCK_SIZE];
  sha256_init(&ctx);
  sha256_update(&ctx, reinterpret_cast<const BYTE *>(token.data()), token.size());
  sha256_final(&ctx, h);
  return to_hex(std::string_view(reinterpret_cast<const char *>(h), sizeof(h)));
}

std::string agent_user(std::string_view address, std::string_view prefix) {
  return "vs-agent:" + to_hex(prefix) + ":" + to_hex(address);
}

Options agent_options(Options base, const Lease &lease, std::string_view prefix) {
  base.user = agent_user(lease.address, prefix);
  base.password = lease.token;
  return base;
}

std::string to_hex(std::string_view bytes) {
  static const char digits[] = "0123456789abcdef";
  std::string out;
  out.reserve(bytes.size() * 2);
  for (unsigned char ch : bytes) {
    out.push_back(digits[ch >> 4]);
    out.push_back(digits[ch & 15]);
  }
  return out;
}

std::string lease_proof_bytes(std::string_view node, std::string_view nonce, const Identity &identity,
                              std::string_view public_key_hex) {
  std::string out = "dario-agent-lease-v1\n";
  out.append(nonce).append("\n");
  out.append(bare_id(node, identity.address, "address")).append("\n");
  out.append(identity.session_id).append("\n");
  out.append(identity.incarnation).append("\n");
  if (identity.commissioner)
    out.append(bare_id(node, *identity.commissioner, "commissioner"));
  out.append("\n").append(public_key_hex);
  return out;
}

std::string reserve_bytes(std::string_view node, std::string_view server_id, std::string_view nonce,
                          std::string_view commissioner, std::string_view address, std::string_view public_key_hex) {
  std::string out = "dario-agent-reserve-v1\n";
  out.append(server_id).append("\n");
  out.append(nonce).append("\n");
  out.append(bare_id(node, commissioner, "commissioner")).append("\n");
  out.append(bare_id(node, address, "address")).append("\n");
  out.append(public_key_hex);
  return out;
}

Directory::Directory(Connection &claims, std::string node, std::chrono::milliseconds lease_ttl,
                     std::chrono::milliseconds retention, std::string prefix, std::chrono::milliseconds timeout)
    : claims_(&claims), node_(std::move(node)), lease_ttl_(lease_ttl), retention_(retention), timeout_(timeout),
      prefix_(std::move(prefix)) {
  if (!valid_locator(node_))
    throw std::invalid_argument("agent-mail node \"" + node_ + "\" is not a valid locator");
  if (lease_ttl_.count() <= 0 || retention_.count() <= 0 || timeout_.count() <= 0)
    throw std::invalid_argument("agent-mail lease, retention and timeout must be positive");
}

std::string Directory::key(std::string_view kind, std::string_view address) const {
  return prefix_ + std::string(kind) + std::string(address);
}

// A claim's request (design "Commissioner"): into the address's own claim
// stream lease-req:<address>, which claimants can write but not read, plus a
// hint (`to`) into lease-req that tells the router about it; answered in
// ctl-claim:<answer>, a stream made for this one answer.
Message Directory::claim_request(std::string_view kind, const std::string &address, const Fields &fields) {
  const std::string req = random_hex(16), answer = random_hex(32);
  Fields f{{"kind", std::string(kind)}, {"lease_req", req}, {"lease_answer", answer}};
  f.insert(f.end(), fields.begin(), fields.end());
  Args hint("XADD", key("lease-req", ""), "*", "to", address);
  return ask(*claims_, key("lease-req:", address), key("ctl-claim:", answer), f, "lease_req", req, timeout_, "0-0",
             std::move(hint));
}

// A leased agent's request: into req:<address>, through its own connection.
Message Directory::agent_request(Connection &agent, std::string_view kind, const std::string &address,
                                 const Fields &fields) {
  const std::string req = random_hex(16);
  Fields f{{"kind", std::string(kind)}, {"lease_req", req}};
  f.insert(f.end(), fields.begin(), fields.end());
  return ask(agent, key("req:", address), key("ctl:", address), f, "lease_req", req, timeout_);
}

namespace {

[[noreturn]] void refused(const Message &m, const std::string &what) {
  int status = 0;
  try {
    status = std::stoi(m.get("lease_code"));
  } catch (const std::exception &) {
  }
  throw LeaseRefused(status, what + " refused: " + m.get("lease_reason"));
}

} // namespace

Claim Directory::claim(const Identity &identity, std::string_view public_key_hex, const Signer &sign) {
  bare_id(node_, identity.address, "address");
  if (identity.commissioner) {
    if (identity.commissioner->empty() || identity.commissioner->size() > 128)
      throw std::invalid_argument("commissioner must be a nonempty agent address of at most 128 bytes");
    bare_id(node_, *identity.commissioner, "commissioner");
  }
  for (const std::string *field :
       {&identity.session_id, &identity.incarnation, &identity.machine, &identity.cwd, &identity.name})
    if (field->find('\0') != std::string::npos || field->find('\n') != std::string::npos)
      throw std::invalid_argument("agent-mail identity fields must not contain NUL or newline");
  const Message challenge = claim_request("lease_challenge", identity.address, {});
  if (challenge.get("lease_status") != "ok")
    refused(challenge, "lease challenge for " + identity.address);
  const std::string nonce = challenge.get("lease_nonce");
  const std::string signature = sign(lease_proof_bytes(node_, nonce, identity, public_key_hex));
  if (signature.size() != 64)
    throw std::invalid_argument("an Ed25519 signature has 64 bytes");
  // The lease token is ours alone: the router gets its SHA-256, which is
  // also the password hash of our ACL user.
  std::string token = random_hex(32);
  Fields f{{"lease_token_hash", lease_token_hash(token)},
           {"lease_key", std::string(public_key_hex)},
           {"lease_nonce", nonce},
           {"lease_proof", to_hex(signature)},
           {"lease_session", identity.session_id},
           {"lease_incarnation", identity.incarnation},
           {"lease_machine", identity.machine},
           {"lease_pid", std::to_string(identity.pid)},
           {"lease_cwd", identity.cwd},
           {"lease_name", identity.name},
           {"lease_ttl", std::to_string(lease_ttl_.count())},
           {"lease_retention", std::to_string(retention_.count())}};
  if (identity.commissioner)
    f.push_back({"lease_commissioner", *identity.commissioner});
  const Message m = claim_request("lease_claim", identity.address, f);
  const std::string &status = m.get("lease_status");
  Claim claim;
  if (status == "ok") {
    claim.lease = Lease{identity.address, std::move(token), to_u64(m.get("lease_generation"), "generation"),
                        lease_ttl_};
  } else if (status == "conflict") {
    std::int64_t pid = 0;
    try {
      pid = std::stoll(m.get("lease_pid"));
    } catch (const std::exception &) {
    }
    claim.holder = Holder{m.get("lease_machine"), m.get("lease_incarnation"), pid};
  } else {
    refused(m, "lease of " + identity.address);
  }
  return claim;
}

bool Directory::renew(Connection &agent, const Lease &lease) {
  const Message m = agent_request(agent, "lease_renew", lease.address,
                                  {{"lease_ttl", std::to_string(lease.ttl.count())},
                                   {"lease_retention", std::to_string(retention_.count())}});
  if (m.get("lease_status") == "ok")
    return true;
  if (m.get("lease_code") == "403")
    return false; // expired or released
  refused(m, "renewal of " + lease.address);
}

void Directory::release(Connection &agent, const Lease &lease) {
  // The router answers and then deletes the user, which closes this
  // connection: possibly before the answer is read.
  try {
    const Message m = agent_request(agent, "lease_release", lease.address, {});
    if (m.get("lease_status") != "ok")
      refused(m, "release of " + lease.address);
  } catch (const LeaseRefused &) {
    throw;
  } catch (const Error &) {
    if (!agent.broken())
      throw;
  }
}

void Directory::reserve(Connection &agent, const Lease &commissioner, std::string_view address,
                        std::string_view public_key_hex, const Signer &commissioner_sign) {
  bare_id(node_, address, "address");
  const Message challenge = agent_request(agent, "lease_challenge", commissioner.address, {});
  if (challenge.get("lease_status") != "ok")
    refused(challenge, "challenge of " + commissioner.address);
  const std::string nonce = challenge.get("lease_nonce");
  const std::string signature = commissioner_sign(reserve_bytes(
      node_, challenge.get("lease_server_id"), nonce, commissioner.address, address, public_key_hex));
  if (signature.size() != 64)
    throw std::invalid_argument("an Ed25519 signature has 64 bytes");
  const Message m = agent_request(agent, "lease_reserve", commissioner.address,
                                  {{"to", std::string(address)},
                                   {"lease_key", std::string(public_key_hex)},
                                   {"lease_nonce", nonce},
                                   {"lease_signature", to_hex(signature)}});
  if (m.get("lease_status") != "ok")
    refused(m, "reservation of " + std::string(address));
}

std::vector<Listing> Directory::list(Connection &agent, const Lease &lease) {
  const Message m = agent_request(agent, "directory_list", lease.address, {});
  if (m.get("list_status") != "ok")
    refused(m, "directory list for " + lease.address);
  // netstring records of 4 fields: address, agent-meta, keyed, online
  const std::string &enc = m.get("list");
  std::vector<std::string> f;
  for (std::size_t pos = 0; pos < enc.size();) {
    const std::size_t colon = enc.find(':', pos);
    if (colon == std::string::npos)
      throw ReplyError("malformed directory list");
    const std::size_t n = to_u64(enc.substr(pos, colon - pos), "directory list length");
    if (colon + 1 + n >= enc.size() || enc[colon + 1 + n] != ',')
      throw ReplyError("malformed directory list");
    f.push_back(enc.substr(colon + 1, n));
    pos = colon + 2 + n;
  }
  if (f.size() % 4)
    throw ReplyError("malformed directory list");
  std::vector<Listing> listings;
  for (std::size_t i = 0; i < f.size(); i += 4) {
    Identity identity = decode(f[i], f[i + 1]);
    if (f[i + 2] != "1")
      identity.commissioner.reset(); // never endorsed: none (fail closed)
    listings.push_back({std::move(identity), f[i + 3] == "1"});
  }
  return listings;
}

// ---- Mail ----

Mail::Mail(Connection &connection, std::string node, std::string prefix,
           std::chrono::milliseconds control_timeout)
    : connection_(&connection), node_(std::move(node)), prefix_(std::move(prefix)),
      control_timeout_(control_timeout) {
  if (!valid_locator(node_))
    throw std::invalid_argument("agent-mail node \"" + node_ + "\" is not a valid locator");
}

std::string Mail::key(std::string_view kind, std::string_view address) const {
  return prefix_ + std::string(kind) + std::string(address);
}

std::uint64_t Mail::seq_of(const std::string &stream_id) {
  const auto dash = stream_id.find('-');
  std::uint64_t ms = 0, n = 0;
  try {
    ms = std::stoull(stream_id.substr(0, dash));
    n = dash == std::string::npos ? 0 : std::stoull(stream_id.substr(dash + 1));
  } catch (const std::exception &) {
    throw ReplyError("stream id " + stream_id + " is no stream id a seq can encode");
  }
  // ms since the epoch fits in 42 bits for millennia; 16 bits of sequence
  // within one millisecond are far more than one mailbox receives. An id
  // beyond what the 64 bits encode is refused, never wrapped.
  if (n >= 65536)
    throw ReplyError("stream id " + stream_id + " has a sequence beyond 16 bits");
  if (ms > (UINT64_MAX - 65536) / 65536)
    throw ReplyError("stream id " + stream_id + " is beyond the range of a seq");
  return ms * 65536 + n + 1;
}

void Mail::fence(const Lease &lease) {
  if (connection_->call("GET", key("lease:", lease.address)).as_optional_string() != lease_token_hash(lease.token))
    throw Fenced("the lease of " + lease.address + " was taken over or has expired");
}

Accepted Mail::post(const Lease &sender, const Envelope &e) {
  if (e.kind != "text" && e.kind != "control")
    throw std::invalid_argument("agent-mail kind is text or control");
  // The router adds the sender's identity fields from its registration.
  Fields extra{{"summary", e.summary}, {"sent_at", e.sent_at}};
  if (e.kind == "control") {
    if (e.control_type.empty())
      throw std::invalid_argument("an agent-mail control needs its control_type");
    extra.push_back({"control_type", e.control_type});
    extra.push_back({"control_id", e.control_id});
  }
  vstreams::Sender out(*connection_, node_, sender.address, prefix_, control_timeout_);
  const Sender::Receipt r = out.send(e.to, e.msg_id, e.payload, extra, e.kind);
  // A control is accepted only by the commissioned agent's node: wait for
  // its verdict (also for a duplicate: the first post may have timed out).
  if (e.kind == "control")
    await_verdict(sender.address, e.msg_id, r.id);
  Accepted a;
  a.seq = seq_of(r.id);
  a.live = r.live;
  a.routed = r.stream == key("inbox", "");
  a.duplicate = r.result == Sender::Result::Duplicate;
  return a;
}

void Mail::await_verdict(const std::string &sender, const std::string &msg_id, const std::string &since_id) {
  // The verdict is written after the control was accepted into this node's
  // inbox (entry `since_id`): read the control stream from that time on.
  const std::string ctl = key("ctl:", sender);
  std::string from_id = std::to_string(std::stoull(since_id.substr(0, since_id.find('-'))) - 1) + "-0";
  const auto deadline = std::chrono::steady_clock::now() + control_timeout_;
  for (;;) {
    auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
    Args a("XREAD", "COUNT", 100);
    if (left.count() > 0)
      a.add("BLOCK").add(left.count());
    a.add("STREAMS").add(ctl).add(from_id);
    Reply r = connection_->call(a);
    if (!r.is_nil() && r.size() != 0)
      for (const auto &m : parse_entries(r[0][1])) {
        from_id = m.id;
        if (m.get("kind") != "control_verdict" || m.get("control_mid") != msg_id)
          continue;
        if (m.get("control_status") == "accepted")
          return;
        throw Rejected("control " + msg_id + " refused: " + m.get("control_reason"));
      }
    if (left.count() <= 0)
      throw Error("control " + msg_id + ": no verdict from the commissioned agent's node within " +
                  std::to_string(control_timeout_.count()) + " ms");
  }
}

namespace {

Record record_of(const Message &m) {
  Record r;
  r.stream_id = m.id;
  r.seq = Mail::seq_of(m.id);
  r.from = m.from();
  const std::string &kind = m.get("kind");
  r.envelope = {m.mid(),        m.to(),           kind.empty() ? "text" : kind, m.body(), m.get("summary"),
                m.get("sent_at"), m.get("control_type"), m.get("control_id")};
  r.sender.address = m.from();
  r.sender.machine = m.get("from_machine");
  r.sender.session_id = m.get("from_session");
  r.sender.incarnation = m.get("from_incarnation");
  r.sender.name = m.get("from_name");
  if (!m.get("from_commissioner").empty())
    r.sender.commissioner = m.get("from_commissioner");
  try {
    r.sender.pid = m.get("from_pid").empty() ? 0 : std::stoll(m.get("from_pid"));
  } catch (const std::exception &) {
    r.sender.pid = 0;
  }
  if (m.find("radio_sub"))
    r.radio = Provenance{m.get("radio_sub"), m.get("radio_src"), m.get("radio_to")};
  if (kind == "bounce")
    r.bounce = Bounce{m.get("orig_mid"), m.get("orig_to"), m.get("reason")};
  return r;
}

} // namespace

// The wake notices among `entries` of ctl:<address> (an XREAD stream
// reply part), advancing the cursor past them all.
std::vector<WakeNotice> Mail::read_notices(const std::string &address, const Reply &entries) {
  std::vector<WakeNotice> out;
  for (const auto &m : parse_entries(entries)) {
    notice_from_[address] = m.id;
    if (!m.gone && m.get("kind") == "wake_request")
      out.push_back({m.get("wake_id"), m.get("agent_id"), m.get("reason_msg_id")});
  }
  return out;
}

Received Mail::receive(const Lease &lease, std::chrono::milliseconds wait, std::size_t count) {
  fence(lease);
  const std::string ctl = key("ctl:", lease.address), mbox = key("mbox:", lease.address);
  // The notice cursor: notices live 60 s, so a new reader starts 60 s before
  // the last entry of ctl: (the router's clock), not at the stream's start.
  if (!notice_from_.count(lease.address)) {
    Reply last = connection_->call("XREVRANGE", ctl, "+", "-", "COUNT", 1);
    std::string from = "0-0";
    if (last.size()) {
      const std::string id = last[0][0].str();
      const std::uint64_t ms = std::stoull(id.substr(0, id.find('-')));
      from = ms > 60000 ? std::to_string(ms - 60000) + "-0" : "0-0";
    }
    notice_from_[lease.address] = from;
  }
  Received out;
  auto pending_notices = [&] {
    Reply r = connection_->call("XREAD", "COUNT", 1000, "STREAMS", ctl, notice_from_[lease.address]);
    if (!r.is_nil() && r.size() != 0)
      for (auto &n : read_notices(lease.address, r[0][1]))
        out.notices.push_back(std::move(n));
  };
  // One consumer per address: the lease makes it exclusive, and a new holder
  // inherits what the previous one received and did not acknowledge.
  auto box = vstreams::Mailbox::of(*connection_, lease.address, "agent", "holder", prefix_);
  box.join("0");
  std::vector<Message> got;
  for (auto &m : box.unacknowledged(count))
    if (m.gone)
      box.ack(m); // trimmed by retention meanwhile: nothing to deliver
    else
      got.push_back(std::move(m));
  pending_notices();
  if (got.empty()) {
    // The mailbox's last id before the group read: anything after it is new
    // to the group too, so the wait below misses nothing.
    Reply last = connection_->call("XREVRANGE", mbox, "+", "-", "COUNT", 1);
    const std::string mbox_from = last.size() ? last[0][0].str() : "0-0";
    got = box.receive(count, std::chrono::milliseconds(0));
    if (got.empty() && out.notices.empty() && wait.count() > 0) {
      // Wait for mail and notices together: one XREAD BLOCK on both (the
      // agent's ACL reads both in one selector).
      Reply r = connection_->call("XREAD", "COUNT", 1000, "BLOCK", wait.count(), "STREAMS", mbox, ctl, mbox_from,
                                  notice_from_[lease.address]);
      bool mail = false;
      if (!r.is_nil())
        for (Reply s : r) {
          if (s[0].str() == ctl) {
            for (auto &n : read_notices(lease.address, s[1]))
              out.notices.push_back(std::move(n));
          } else if (s[1].size()) {
            mail = true;
          }
        }
      if (mail)
        got = box.receive(count, std::chrono::milliseconds(0));
    }
  }
  // The lease may have been lost while waiting: then the new holder reads
  // these, not us.
  fence(lease);
  for (const auto &m : got)
    out.records.push_back(record_of(m));
  return out;
}

void Mail::wake_notice_ack(const Lease &lease, std::string_view wake_id, bool started, std::string_view detail) {
  const std::string req = random_hex(16);
  const Message m = ask(*connection_, key("req:", lease.address), key("ctl:", lease.address),
                        {{"kind", "wake_ack"},
                         {"wake_req", req},
                         {"wake_id", std::string(wake_id)},
                         {"outcome", started ? "started" : "failed"},
                         {"detail", std::string(detail)}},
                        "wake_req", req, control_timeout_);
  if (m.get("wake_status") == "ok")
    return;
  int status = 0;
  try {
    status = std::stoi(m.get("wake_code"));
  } catch (const std::exception &) {
  }
  throw WakeAckRefused(status, "wake notice " + std::string(wake_id) + " ack refused: " + m.get("wake_reason"));
}

void Mail::ack(const Lease &lease, const std::vector<std::string> &msg_ids) {
  const std::string lease_key = key("lease:", lease.address), mbox = key("mbox:", lease.address);
  const std::string hash = lease_token_hash(lease.token);
  bool ours = true;
  // Only the lease is watched: XACK of an id acknowledged meanwhile is
  // harmless, and the reads below are read-only (a history XREADGROUP would
  // count as a modification of the mailbox and abort the EXEC every time).
  connection_->transaction({lease_key}, [&](Tx &tx) {
    ours = tx.call("GET", lease_key).as_optional_string() == hash;
    if (!ours)
      return false;
    Reply pending = connection_->command("XPENDING", mbox, "agent", "-", "+", 1000000);
    if (!pending.is_array() || pending.size() == 0)
      return false;
    std::set<std::string> ids;
    for (Reply p : pending)
      ids.insert(p[0].str());
    Reply span = tx.call("XRANGE", mbox, *ids.begin(), *ids.rbegin());
    Args xack("XACK", mbox, "agent");
    std::size_t n = 0;
    for (const auto &m : parse_entries(span))
      if (ids.count(m.id))
        for (const auto &id : msg_ids)
          if (m.mid() == id) {
            xack.add(m.id);
            n++;
          }
    if (!n)
      return false;
    tx.queue(std::move(xack));
    return true;
  });
  if (!ours)
    throw Fenced("the lease of " + lease.address + " was taken over or has expired");
}

std::vector<WakeRequest> Mail::wakes(std::string_view machine, std::chrono::milliseconds wait) {
  if (machine.empty())
    throw std::invalid_argument("agent-mail wakes need a machine");
  // wake:<machine>: the router puts a wake there for the agent of this
  // machine it means to start (the root of the recipient's commissioner
  // chain), so only this machine's waker reads it.
  auto wakes = vstreams::Mailbox::wake_queue(*connection_, machine, "waker", prefix_);
  wakes.join("0");
  std::vector<Message> got = wakes.unacknowledged(1000);
  if (got.empty())
    got = wakes.receive(100, wait);
  std::vector<WakeRequest> out;
  std::vector<std::string> seen;
  for (const auto &w : got) {
    // Checked again now: still registered here, on this machine, not leased,
    // and once per address per batch.
    const std::string address = w.get("addr");
    std::optional<Identity> who;
    bool drop = w.gone || address.empty();
    if (!drop)
      who = registration(*connection_, prefix_, address);
    drop = drop || !who || who->machine != machine ||
           connection_->call("EXISTS", key("lease:", address)).integer() == 1;
    for (const auto &a : seen)
      drop = drop || a == address;
    if (drop) {
      wakes.ack(w);
      continue;
    }
    seen.push_back(address);
    const std::string token = w.get("wake_token"), recipient = w.get("for"), reason = w.get("reason_mid"),
                      attempt = w.get("attempt");
    if (token.empty() || recipient.empty() || reason.empty() || attempt.empty())
      throw Error("machine wake " + w.id + " lacks wake_token, for, reason_mid, or attempt");
    out.push_back({w.id, token, address, recipient, who->session_id, who->cwd, reason, attempt});
  }
  return out;
}

void Mail::wake_ack(std::string_view machine, const WakeRequest &wake, std::string_view outcome,
                    std::string_view detail, std::int64_t at) {
  if (outcome != "started" && outcome != "session_busy" && outcome != "invalid_target" && outcome != "launch_failed")
    throw std::invalid_argument("machine wake outcome is started, session_busy, invalid_target, or launch_failed");
  if (detail.size() > 4096)
    throw std::invalid_argument("machine wake detail exceeds 4096 bytes");
  const std::string stream = key("wake:", machine);
  // Only the exact wake this machine was given and has not acknowledged.
  Reply pending = connection_->command("XPENDING", stream, "waker", wake.wake_id, wake.wake_id, 1);
  if (!pending.is_array() || pending.size() == 0)
    throw Rejected("wake " + wake.wake_id + " is not pending for machine " + std::string(machine));
  Pipeline p = connection_->pipeline();
  p.add("MULTI");
  p.add("XADD", key("wake-outcome:", machine), "*", "wake", wake.wake_id, "wake_token", wake.wake_token,
        "addr", wake.address, "for", wake.recipient, "reason_mid", wake.reason_msg_id, "attempt", wake.attempt,
        "outcome", outcome, "detail", detail, "at", std::to_string(at));
  p.add("XACK", stream, "waker", wake.wake_id);
  p.add("EXEC");
  std::vector<Reply> r = p.run();
  if (r.back().is_error())
    throw ReplyError(r.back().str());
  for (Reply x : r.back())
    if (x.is_error())
      throw ReplyError(x.str());
}

} // namespace vstreams::agent_mail
