#pragma once

#include "router.hpp"

#include <optional>
#include <string>
#include <string_view>

namespace vstreams::router {

enum class WakeKind { none, machine, notice };

namespace wakes_detail {
bool append_inside_delivery(WakeKind kind) noexcept;
bool queue_after_delivery(WakeKind kind, int delivery_result) noexcept;
} // namespace wakes_detail

struct WakeTarget {
  WakeKind kind = WakeKind::none;
  std::string stream;
  std::string target;
  std::string agent;
};

class Wakes {
public:
  explicit Wakes(Runtime &runtime);
  WakeTarget resolve(valkeyContext &connection, std::string_view address);
  std::size_t append(valkeyContext &connection, const WakeTarget &target,
                     std::string_view recipient,
                     std::optional<std::string_view> reason_message);
  int queue_machine_wake(valkeyContext &connection, const WakeTarget &target,
                         std::string_view recipient,
                         std::string_view reason_message,
                         std::int64_t now_seconds);
  int consume_machine_outcomes(valkeyContext &connection,
                               std::int64_t now_seconds);
  int acknowledge_notice(valkeyContext &connection,
                         std::string_view request_stream, const Entry &entry,
                         std::string_view owner);

private:
  Runtime *runtime_;
};

} // namespace vstreams::router
