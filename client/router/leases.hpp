#pragma once

#include "router.hpp"

#include <chrono>
#include <optional>
#include <set>
#include <string_view>
#include <string>
#include <string_view>

namespace vstreams::router {

class AgentUsers {
 public:
  explicit AgentUsers(Runtime& runtime);
  void rebuild(valkeyContext& connection);
  void sweep_expired(valkeyContext& connection);
  void append_create(valkeyContext& connection, std::string_view address, std::string_view token_hash);
  void append_delete(valkeyContext& connection, std::string_view address);
  void add_request_address(std::string_view address);
  void remove_request_address(std::string_view address);
  const std::set<std::string, std::less<>>& request_addresses() const noexcept;

 private:
  Runtime* runtime_;
  std::set<std::string, std::less<>> request_addresses_;
};

class ClaimStreams {
 public:
  explicit ClaimStreams(Runtime& runtime);
  bool add(valkeyContext& connection, std::string_view address);
  void retire(valkeyContext& connection, std::string_view address);
  void clear() noexcept;
  const std::set<std::string, std::less<>>& addresses() const noexcept;

 private:
  Runtime* runtime_;
  std::set<std::string, std::less<>> addresses_;
};

class LeaseService {
 public:
  explicit LeaseService(Runtime& runtime);
  void operator()();
  int dispatch(valkeyContext& connection, std::string_view stream, const Entry& entry,
               std::optional<std::string_view> owner,
               std::optional<std::string_view> claim_address);

 private:
  Runtime* runtime_;
  AgentUsers users_;
  ClaimStreams claims_;
};

}  // namespace vstreams::router
