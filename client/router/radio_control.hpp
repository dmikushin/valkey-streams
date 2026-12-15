#pragma once

#include "router.hpp"

#include <optional>
#include <string>
#include <string_view>

namespace vstreams::router {

enum class RouteKind;

struct ControlDecision {
  bool decided = false;
  std::optional<std::string> refusal;
  std::optional<std::string> correlation_key;
  std::optional<std::string> correlation_value;
  bool new_correlation = false;
};

class RadioControl {
 public:
  explicit RadioControl(Runtime& runtime);
  int handle_radio_request(valkeyContext& connection, const Entry& entry);
  ControlDecision decide_control(valkeyContext& connection, const Entry& entry, RouteKind route);
  std::size_t append_verdict(valkeyContext& connection, const Entry& entry,
                             std::string_view status, std::string_view reason);

 private:
  Runtime* runtime_;
};

}  // namespace vstreams::router
