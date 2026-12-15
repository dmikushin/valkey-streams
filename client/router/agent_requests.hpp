#pragma once

#include "router.hpp"

#include <cstdint>
#include <string_view>

namespace vstreams::router {

std::size_t
append_message_state(Runtime &runtime, valkeyContext &connection,
                     std::string_view msg_id, std::string_view sender,
                     std::string_view recipient, std::string_view mailbox_id,
                     std::int64_t accepted_at, std::string_view source_msg_id,
                     std::string_view source_sender);
std::size_t append_message_mailbox_id(Runtime &runtime,
                                      valkeyContext &connection,
                                      std::string_view msg_id,
                                      std::string_view mailbox_id);

class AgentRequests {
public:
  explicit AgentRequests(Runtime &runtime);
  int dispatch(valkeyContext &connection, std::string_view stream,
               const Entry &entry, std::string_view owner);
  int post(valkeyContext &connection, std::string_view stream,
           const Entry &entry, std::string_view owner);
  int radio(valkeyContext &connection, std::string_view stream,
            const Entry &entry, std::string_view owner);
  int list_directory(valkeyContext &connection, std::string_view stream,
                     const Entry &entry, std::string_view owner);
  int message_status(valkeyContext &connection, std::string_view stream,
                     const Entry &entry, std::string_view owner);
  int acknowledge_messages(valkeyContext &connection, std::string_view stream,
                           const Entry &entry, std::string_view owner);
  int acknowledge_wake_notice(valkeyContext &connection,
                              std::string_view stream, const Entry &entry,
                              std::string_view owner);

private:
  Runtime *runtime_;
};

} // namespace vstreams::router
