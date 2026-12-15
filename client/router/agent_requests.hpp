#pragma once

#include "router.hpp"

#include <string_view>

namespace vstreams::router {

class AgentRequests {
 public:
  explicit AgentRequests(Runtime& runtime);
  int dispatch(valkeyContext& connection, std::string_view stream, const Entry& entry,
               std::string_view owner);
  int post(valkeyContext& connection, std::string_view stream, const Entry& entry,
           std::string_view owner);
  int radio(valkeyContext& connection, std::string_view stream, const Entry& entry,
            std::string_view owner);
  int list_directory(valkeyContext& connection, std::string_view stream, const Entry& entry,
                     std::string_view owner);
  int acknowledge_wake_notice(valkeyContext& connection, std::string_view stream,
                              const Entry& entry, std::string_view owner);

 private:
  Runtime* runtime_;
};

}  // namespace vstreams::router
