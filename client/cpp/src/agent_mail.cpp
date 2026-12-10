#include "vstreams/agent_mail.hpp"

#include "vstreams/mailbox.hpp"

#include <monocypher-ed25519.h>

#include <cstdio>
#include <set>
#include <sstream>
#include <stdexcept>
#include <utility>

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

std::string random_hex(std::size_t n) {
  unsigned char b[32];
  if (n > sizeof(b))
    throw std::invalid_argument("random_hex: at most 32 bytes");
  FILE *f = std::fopen("/dev/urandom", "rb");
  if (!f || std::fread(b, 1, n, f) != n) {
    if (f)
      std::fclose(f);
    throw Error("cannot read /dev/urandom");
  }
  std::fclose(f);
  return to_hex(std::string_view(reinterpret_cast<const char *>(b), n));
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
  static constexpr std::string_view domain = "dario-lease-token-v1\n";
  std::string in(domain);
  in.append(token);
  std::uint8_t h[64];
  crypto_sha512(h, reinterpret_cast<const std::uint8_t *>(in.data()), in.size());
  return to_hex(std::string_view(reinterpret_cast<const char *>(h), 32));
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

std::string commission_bytes(std::string_view node, std::string_view commissioner, std::string_view address,
                             std::string_view public_key_hex) {
  std::string out = "dario-agent-commission-v1\n";
  out.append(bare_id(node, commissioner, "commissioner")).append("\n");
  out.append(bare_id(node, address, "address")).append("\n");
  out.append(public_key_hex);
  return out;
}

Directory::Directory(Connection &connection, std::string node, std::chrono::milliseconds lease_ttl,
                     std::chrono::milliseconds retention, std::string prefix, std::chrono::milliseconds timeout)
    : connection_(&connection), node_(std::move(node)), lease_ttl_(lease_ttl), retention_(retention),
      timeout_(timeout), prefix_(std::move(prefix)) {
  if (!valid_locator(node_))
    throw std::invalid_argument("agent-mail node \"" + node_ + "\" is not a valid locator");
  if (lease_ttl_.count() <= 0 || retention_.count() <= 0 || timeout_.count() <= 0)
    throw std::invalid_argument("agent-mail lease, retention and timeout must be positive");
}

std::string Directory::key(std::string_view kind, std::string_view address) const {
  return prefix_ + std::string(kind) + std::string(address);
}

// One request to the router (design "Commissioner"): an entry of kind
// `kind` in the node's inbox, answered by kind lease_reply in ctl:<address>.
Message Directory::request(std::string_view kind, const std::string &address, const Fields &fields) {
  const std::string ctl = key("ctl:", address), req = random_hex(16);
  // The answer comes after the last entry already there.
  Reply last = connection_->call("XREVRANGE", ctl, "+", "-", "COUNT", 1);
  std::string from_id = last.size() ? last[0][0].str() : "0-0";
  // lease-req: agents may write it but not read it (renewals carry the
  // token), design "Commissioner".
  Args a("XADD", key("lease-req", ""), "*", "kind", kind, "mid", "lease-req:" + req, "to", address, "from", address,
         "lease_req", req);
  for (const auto &f : fields)
    a.add(f.first).add(f.second);
  connection_->call(a);
  const auto deadline = std::chrono::steady_clock::now() + timeout_;
  for (;;) {
    auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
    if (left.count() <= 0)
      throw Error("agent-mail " + std::string(kind) + " of " + address + ": no answer from the router within " +
                  std::to_string(timeout_.count()) + " ms");
    Reply r = connection_->call("XREAD", "COUNT", 100, "BLOCK", left.count(), "STREAMS", ctl, from_id);
    if (r.is_nil() || r.size() == 0)
      continue;
    for (auto &m : parse_entries(r[0][1])) {
      from_id = m.id;
      if (m.get("kind") == "lease_reply" && m.get("lease_req") == req)
        return m;
    }
  }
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

Claim Directory::claim(const Identity &identity, std::string_view public_key_hex, const Signer &sign,
                       const std::optional<std::string> &endorsement_hex) {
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
  const Message challenge = request("lease_challenge", identity.address, {});
  if (challenge.get("lease_status") != "ok")
    refused(challenge, "lease challenge for " + identity.address);
  const std::string nonce = challenge.get("lease_nonce");
  const std::string signature = sign(lease_proof_bytes(node_, nonce, identity, public_key_hex));
  if (signature.size() != 64)
    throw std::invalid_argument("an Ed25519 signature has 64 bytes");
  // The lease token is ours alone: the router stores only its hash.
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
  if (endorsement_hex)
    f.push_back({"lease_endorsement", *endorsement_hex});
  const Message m = request("lease_claim", identity.address, f);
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

bool Directory::renew(const Lease &lease) {
  const Message m = request("lease_renew", lease.address,
                            {{"lease_token", lease.token},
                             {"lease_ttl", std::to_string(lease.ttl.count())},
                             {"lease_retention", std::to_string(retention_.count())}});
  if (m.get("lease_status") == "ok")
    return true;
  if (m.get("lease_code") == "403")
    return false; // not held with this token (taken over or expired)
  refused(m, "renewal of " + lease.address);
}

bool Directory::release(const Lease &lease) {
  const Message m = request("lease_release", lease.address, {{"lease_token", lease.token}});
  if (m.get("lease_status") == "ok")
    return true;
  if (m.get("lease_code") == "403")
    return false;
  refused(m, "release of " + lease.address);
}

std::vector<Listing> Directory::list() {
  std::vector<Listing> listings;
  const std::string registration_prefix = key("sub:", "");
  std::string cursor = "0";
  do {
    Reply page = connection_->call("SCAN", cursor, "MATCH", registration_prefix + "*", "COUNT", 100);
    cursor = page[0].str();
    for (Reply item : page[1]) {
      const std::string address = item.str().substr(registration_prefix.size());
      std::optional<Identity> identity = registration(*connection_, prefix_, address);
      if (!identity)
        continue;
      listings.push_back(
          {std::move(*identity), connection_->call("EXISTS", key("lease:", address)).integer() == 1});
    }
  } while (cursor != "0");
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
  const std::uint64_t ms = std::stoull(stream_id.substr(0, dash));
  const std::uint64_t n = dash == std::string::npos ? 0 : std::stoull(stream_id.substr(dash + 1));
  // ms since the epoch fits in 42 bits for millennia; 16 bits of sequence
  // within one millisecond are far more than one mailbox receives.
  if (n >= 65536)
    throw ReplyError("stream id " + stream_id + " has a sequence beyond 16 bits");
  return ms * 65536 + n + 1;
}

void Mail::fence(const Lease &lease) {
  if (connection_->call("GET", key("lease:", lease.address)).as_optional_string() != lease_token_hash(lease.token))
    throw Fenced("the lease of " + lease.address + " was taken over or has expired");
}

Accepted Mail::post(const Lease &sender, const Envelope &e) {
  if (e.kind != "text" && e.kind != "control")
    throw std::invalid_argument("agent-mail kind is text or control");
  // Sender identity travels as information only; nothing depends on it.
  Identity who;
  if (auto registered = registration(*connection_, prefix_, sender.address))
    who = std::move(*registered);
  Fields extra{{"summary", e.summary}, {"sent_at", e.sent_at}, {"from_machine", who.machine},
               {"from_session", who.session_id}, {"from_incarnation", who.incarnation},
               {"from_name", who.name}, {"from_pid", std::to_string(who.pid)}};
  if (who.commissioner)
    extra.push_back({"from_commissioner", *who.commissioner});
  if (e.kind == "control") {
    if (e.control_type.empty())
      throw std::invalid_argument("an agent-mail control needs its control_type");
    extra.push_back({"control_type", e.control_type});
    extra.push_back({"control_id", e.control_id});
  }
  vstreams::Sender out(*connection_, node_, sender.address, "", prefix_);
  out.require(key("lease:", sender.address), lease_token_hash(sender.token));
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

std::vector<Record> Mail::receive(const Lease &lease, std::chrono::milliseconds wait, std::size_t count) {
  fence(lease);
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
  if (got.empty())
    got = box.receive(count, wait);
  // The lease may have been lost while waiting: then the new holder reads
  // these, not us.
  fence(lease);
  std::vector<Record> out;
  for (const auto &m : got)
    out.push_back(record_of(m));
  return out;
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
  const std::string group = "machine:" + std::string(machine);
  auto wakes = vstreams::Mailbox::wake_queue(*connection_, group, "waker", prefix_);
  // From the first call on: wakes before it are not this machine's history
  // (the router's sweep wakes every unleased mailbox with unread mail again).
  wakes.join("$");
  std::vector<Message> got = wakes.unacknowledged(1000);
  if (got.empty())
    got = wakes.receive(100, wait);
  std::vector<WakeRequest> out;
  std::vector<std::string> seen;
  for (const auto &w : got) {
    // The target: up the commissioner chain to the first agent that has none.
    std::string address = w.get("addr");
    bool drop = w.gone || address.empty();
    Identity who;
    std::vector<std::string> chain;
    while (!drop) {
      for (const auto &a : chain)
        drop = drop || a == address; // a cycle wakes nobody
      if (drop)
        break;
      chain.push_back(address);
      // A registration without a bound key has no commissioner.
      auto registered = registration(*connection_, prefix_, address);
      if (!registered) { // a commissioner this node does not know wakes nobody
        drop = true;
        break;
      }
      who = std::move(*registered);
      if (!who.commissioner)
        break;
      address = *who.commissioner;
    }
    drop = drop || who.machine != machine ||
           connection_->call("EXISTS", key("lease:", address)).integer() == 1;
    for (const auto &a : seen)
      drop = drop || a == address;
    if (drop) {
      wakes.ack(w);
      continue;
    }
    seen.push_back(address);
    out.push_back({w.id, address, who.session_id, who.cwd, w.get("reason_mid")});
  }
  return out;
}

void Mail::wake_ack(std::string_view machine, std::string_view wake_id, bool started, std::string_view detail) {
  // Only a wake this machine was given and has not acknowledged.
  Reply pending = connection_->command("XPENDING", key("wake", ""), "machine:" + std::string(machine), wake_id,
                                       wake_id, 1);
  if (!pending.is_array() || pending.size() == 0)
    throw Rejected("wake " + std::string(wake_id) + " is not pending for machine " + std::string(machine));
  Pipeline p = connection_->pipeline();
  p.add("MULTI");
  p.add("XADD", key("wake-outcome", ""), "*", "wake", wake_id, "machine", machine, "outcome",
        started ? "started" : "failed", "detail", detail);
  p.add("XACK", key("wake", ""), "machine:" + std::string(machine), wake_id);
  p.add("EXEC");
  std::vector<Reply> r = p.run();
  if (r.back().is_error())
    throw ReplyError(r.back().str());
  for (Reply x : r.back())
    if (x.is_error())
      throw ReplyError(x.str());
}

} // namespace vstreams::agent_mail
