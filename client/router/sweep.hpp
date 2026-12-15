#pragma once

#include "router.hpp"

namespace vstreams::router {

class LockKeeper {
 public:
  explicit LockKeeper(Runtime& runtime);
  void operator()();

 private:
  Runtime* runtime_;
};

class Sweeper {
 public:
  explicit Sweeper(Runtime& runtime);
  void operator()();

 private:
  Runtime* runtime_;
  void sweep_links(valkeyContext& connection);
  void sweep_mailboxes(valkeyContext& connection);
  void sweep_radio(valkeyContext& connection);
  void sweep_wakes(valkeyContext& connection);
  void sweep_memory(valkeyContext& connection);
};

}  // namespace vstreams::router
