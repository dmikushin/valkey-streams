#include "vstreams/agent_mail.hpp"

#include "vstreams/mailbox.hpp"

#include <set>
#include <sstream>
#include <stdexcept>
#include <utility>

namespace vstreams::agent_mail {
namespace {

std::string encode(const Identity &identity) {
  for (const std::string *field :
       {&identity.session_id, &identity.incarnation, &identity.machine,
        &identity.cwd, &identity.name})
    if (field->find('\0') != std::string::npos ||
        field->find('\n') != std::string::npos)
      throw std::invalid_argument(
          "agent-mail identity fields must not contain NUL or newline");
  return identity.session_id + "\n" + identity.incarnation + "\n" +
         identity.machine + "\n" + std::to_string(identity.pid) + "\n" +
         identity.cwd + "\n" + identity.name + "\n" +
         identity.commissioner.value_or("");
}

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

} // namespace

Directory::Directory(Connection &connection,
                     std::chrono::milliseconds lease_ttl,
                     std::chrono::milliseconds retention, std::string prefix)
    : connection_(&connection), lease_ttl_(lease_ttl), retention_(retention),
      prefix_(std::move(prefix)) {
  if (lease_ttl_.count() <= 0 || retention_.count() <= 0)
    throw std::invalid_argument(
        "agent-mail lease and retention must be positive");
}

std::string Directory::key(std::string_view kind,
                           std::string_view address) const {
  return prefix_ + std::string(kind) + std::string(address);
}

Claim Directory::claim(const Identity &identity, std::string token) {
  if (!valid_locator(identity.address))
    throw std::invalid_argument("invalid agent-mail address");
  if (token.empty())
    throw std::invalid_argument("empty agent-mail lease token");
  if (identity.commissioner) {
    if (identity.commissioner->empty() || identity.commissioner->size() > 128 ||
        !valid_locator(*identity.commissioner))
      throw std::invalid_argument(
          "commissioner must be a nonempty agent address of at most 128 bytes");
    if (*identity.commissioner == identity.address)
      throw std::invalid_argument("an agent cannot commission itself");
  }
  const std::string lease = key("lease:", identity.address);
  const std::string registration = key("sub:", identity.address);
  const std::string metadata = key("agent-meta:", identity.address);
  const std::string generation = key("lease-gen:", identity.address);
  bool held = false;
  std::uint64_t next_generation = 1;
  std::optional<std::vector<Reply>> replies =
      connection_->transaction({lease, generation}, [&](Tx &tx) {
        held = !tx.call("GET", lease).is_nil();
        if (held)
          return false;
        // The commissioner must be an agent this node knows, and naming it
        // must not close a cycle: up its chain we must not meet ourselves.
        // Every registration read is watched.
        if (identity.commissioner) {
          std::string up = *identity.commissioner;
          for (std::size_t depth = 0;; depth++) {
            const std::string up_meta = key("agent-meta:", up);
            tx.call("WATCH", up_meta);
            std::optional<std::string> encoded =
                tx.call("GET", up_meta).as_optional_string();
            if (!encoded) {
              if (depth == 0)
                throw std::invalid_argument("commissioner " + *identity.commissioner +
                                            " has never registered on this node");
              break; // further up the chain: not ours to judge
            }
            const Identity above = decode(up, *encoded);
            if (!above.commissioner)
              break;
            if (*above.commissioner == identity.address || depth > 1000)
              throw std::invalid_argument("commissioner " + *identity.commissioner + " of " +
                                          identity.address + " would close a commissioner cycle");
            up = *above.commissioner;
          }
        }
        if (std::optional<std::string> previous =
                tx.call("GET", generation).as_optional_string()) {
          try {
            std::size_t used = 0;
            next_generation = std::stoull(*previous, &used) + 1;
            if (used != previous->size())
              throw std::invalid_argument("trailing");
          } catch (const std::exception &) {
            throw ReplyError("malformed agent-mail lease generation for " +
                             identity.address);
          }
        }
        tx.queue("SET", generation, next_generation);
        tx.queue("SET", lease, token, "NX", "PX", lease_ttl_.count());
        tx.queue("SET", registration, identity.address, "PX",
                 retention_.count());
        tx.queue("SET", metadata, encode(identity), "PX", retention_.count());
        return true;
      });
  if (held) {
    Claim claim;
    std::optional<std::string> encoded =
        connection_->call("GET", metadata).as_optional_string();
    if (encoded) {
      Identity owner = decode(identity.address, *encoded);
      claim.holder = Holder{owner.machine, owner.incarnation, owner.pid};
    }
    return claim;
  }
  if (!replies || replies->size() != 4 || (*replies)[0].is_error() ||
      (*replies)[1].is_error() || (*replies)[1].is_nil() ||
      (*replies)[2].is_error() || (*replies)[3].is_error())
    throw ReplyError("agent-mail lease transaction did not commit");
  Claim claim;
  claim.lease =
      Lease{identity.address, std::move(token), next_generation, lease_ttl_};
  return claim;
}

bool Directory::renew(const Lease &lease) {
  const std::string lease_key = key("lease:", lease.address);
  bool ours = false;
  connection_->transaction({lease_key}, [&](Tx &tx) {
    ours = tx.call("GET", lease_key).as_optional_string() == lease.token;
    if (!ours)
      return false;
    tx.queue("SET", lease_key, lease.token, "PX", lease.ttl.count());
    tx.queue("PEXPIRE", key("sub:", lease.address), retention_.count());
    tx.queue("PEXPIRE", key("agent-meta:", lease.address), retention_.count());
    return true;
  });
  return ours;
}

bool Directory::release(const Lease &lease) {
  return connection_->call("DELIFEQ", key("lease:", lease.address), lease.token)
             .integer() != 0;
}

std::vector<Listing> Directory::list() {
  std::vector<Listing> listings;
  const std::string registration_prefix = key("sub:", "");
  std::string cursor = "0";
  do {
    Reply page = connection_->call("SCAN", cursor, "MATCH",
                                   registration_prefix + "*", "COUNT", 100);
    cursor = page[0].str();
    for (Reply item : page[1]) {
      const std::string registration = item.str();
      const std::string address =
          registration.substr(registration_prefix.size());
      std::optional<std::string> encoded =
          connection_->call("GET", key("agent-meta:", address))
              .as_optional_string();
      if (!encoded)
        continue;
      listings.push_back(
          {decode(address, *encoded),
           connection_->call("EXISTS", key("lease:", address)).integer() == 1});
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
  if (connection_->call("GET", key("lease:", lease.address)).as_optional_string() != lease.token)
    throw Fenced("the lease of " + lease.address + " was taken over or has expired");
}

Accepted Mail::post(const Lease &sender, const Envelope &e) {
  if (e.kind != "text" && e.kind != "control")
    throw std::invalid_argument("agent-mail kind is text or control");
  // Sender identity travels as information only; nothing depends on it.
  Identity who;
  if (auto meta = connection_->call("GET", key("agent-meta:", sender.address)).as_optional_string())
    who = decode(sender.address, *meta);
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
  out.require(key("lease:", sender.address), sender.token);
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
  bool ours = true;
  // Only the lease is watched: XACK of an id acknowledged meanwhile is
  // harmless, and the reads below are read-only (a history XREADGROUP would
  // count as a modification of the mailbox and abort the EXEC every time).
  connection_->transaction({lease_key}, [&](Tx &tx) {
    ours = tx.call("GET", lease_key).as_optional_string() == lease.token;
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
      auto meta = connection_->call("GET", key("agent-meta:", address)).as_optional_string();
      if (!meta) { // a commissioner this node does not know wakes nobody
        drop = true;
        break;
      }
      who = decode(address, *meta);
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
