#pragma once

#include "router.hpp"

namespace vstreams::router {

int finalize_message(Runtime &runtime, valkeyContext &connection,
                     std::string_view msg_id, std::string_view outcome,
                     std::string_view reason, std::int64_t now_seconds);

class LockKeeper {
public:
  explicit LockKeeper(Runtime &runtime);
  void operator()();

private:
  Runtime *runtime_;
};

class Sweeper {
public:
  explicit Sweeper(Runtime &runtime);
  void operator()();

private:
  Runtime *runtime_;
  void sweep_links(valkeyContext &connection);
  void sweep_mailboxes(valkeyContext &connection);
  void sweep_radio(valkeyContext &connection);
  void sweep_wakes(valkeyContext &connection);
  void sweep_registrations(valkeyContext &connection);
  void sweep_memory(valkeyContext &connection);
};

} // namespace vstreams::router
