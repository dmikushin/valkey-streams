#include "vstreams/agent_mail.hpp"

#include "vstreams/mailbox.hpp"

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
         identity.cwd + "\n" + identity.name;
}

Identity decode(std::string address, const std::string &encoded) {
  Identity identity;
  identity.address = std::move(address);
  std::istringstream input(encoded);
  std::string pid, extra;
  if (!std::getline(input, identity.session_id) ||
      !std::getline(input, identity.incarnation) ||
      !std::getline(input, identity.machine) || !std::getline(input, pid) ||
      !std::getline(input, identity.cwd) ||
      !std::getline(input, identity.name) || std::getline(input, extra))
    throw ReplyError("malformed agent-mail registration for " +
                     identity.address);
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

} // namespace vstreams::agent_mail
