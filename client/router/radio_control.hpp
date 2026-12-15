#pragma once

#include "router.hpp"

#include <optional>
#include <string>
#include <string_view>

namespace vstreams::router {

enum class RouteKind;

struct ActiveSubscriptions {
  std::vector<std::vector<std::string>> records;
};

struct ControlDecision {
  bool decided = false;
  std::optional<std::string> refusal;
  std::optional<std::string> correlation_key;
  std::optional<std::string> correlation_value;
  bool new_correlation = false;
};

class RadioControl {
public:
  explicit RadioControl(Runtime &runtime);
  int handle_radio_request(valkeyContext &connection, const Entry &entry);
  bool request_answerable(const Entry &entry) const noexcept;
  std::size_t append_error_reply(valkeyContext &connection, const Entry &entry,
                                 std::string_view reason);
  bool copyable(const Entry &entry) const noexcept;
  bool is_copy(const Entry &entry) const noexcept;
  std::optional<ActiveSubscriptions>
  active_subscriptions(const valkeyReply &reply) const;
  std::size_t append_copy(valkeyContext &connection, const Entry &source,
                          std::string_view source_id,
                          std::span<const std::string> subscription,
                          std::int64_t now_seconds);
  std::optional<std::string> update_mirror(const valkeyReply &current,
                                           const Entry &reply) const;
  void sweep_mailbox_copies(valkeyContext &connection,
                            std::string_view mailbox);
  void sweep_subscription_record(valkeyContext &connection,
                                 std::string_view key);
  ControlDecision decide_control(valkeyContext &connection, const Entry &entry,
                                 RouteKind route);
  std::size_t append_verdict(valkeyContext &connection, const Entry &entry,
                             std::string_view status, std::string_view reason);

private:
  Runtime *runtime_;
};

} // namespace vstreams::router
