// Agent-mail directory protocol: generation-fenced leases and presence listing.
#pragma once

#include "vstreams/connection.hpp"

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace vstreams::agent_mail {

struct Identity {
  std::string address, session_id, incarnation, machine, cwd, name;
  std::int64_t pid = 0;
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

class Directory {
public:
  Directory(Connection &connection, std::chrono::milliseconds lease_ttl,
            std::chrono::milliseconds retention, std::string prefix = "");

  Claim claim(const Identity &identity, std::string token);
  bool renew(const Lease &lease);
  bool release(const Lease &lease);
  std::vector<Listing> list();

private:
  Connection *connection_;
  std::chrono::milliseconds lease_ttl_, retention_;
  std::string prefix_;
  std::string key(std::string_view kind, std::string_view address) const;
};

} // namespace vstreams::agent_mail
