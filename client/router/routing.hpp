#pragma once

#include "router.hpp"

#include <optional>
#include <string>
#include <string_view>

namespace vstreams::router {

enum class RouteKind { invalid, local, up, down };

struct Route {
  RouteKind kind = RouteKind::invalid;
  std::string child;
};

bool valid_locator(std::string_view locator) noexcept;
Route classify(const Config& config, std::string_view address);
bool path_contains(std::string_view path, std::string_view node) noexcept;

class LinkWorker {
 public:
  LinkWorker(Runtime& runtime, std::string source_stream, Endpoint source, Endpoint destination,
             std::string name);
  void operator()();

 private:
  Runtime* runtime_;
  std::string source_stream_;
  Endpoint source_;
  Endpoint destination_;
  std::string name_;
};

bool dead_letter(Runtime& runtime, valkeyContext& connection, std::string_view stream,
                 const Entry& entry, std::string_view reason);

class InboxWorker {
 public:
  explicit InboxWorker(Runtime& runtime);
  void operator()();

 private:
  Runtime* runtime_;
};

}  // namespace vstreams::router
