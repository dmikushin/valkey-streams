#include "router.hpp"

#include <valkey/valkey.h>

#include <utility>

namespace vstreams::router {

Reply::Reply(valkeyReply* reply) noexcept : reply_(reply) {}
Reply::~Reply() { if (reply_) freeReplyObject(reply_); }
Reply::Reply(Reply&& other) noexcept : reply_(std::exchange(other.reply_, nullptr)) {}
Reply& Reply::operator=(Reply&& other) noexcept {
  if (this != &other) {
    if (reply_) freeReplyObject(reply_);
    reply_ = std::exchange(other.reply_, nullptr);
  }
  return *this;
}
valkeyReply* Reply::get() const noexcept { return reply_; }
valkeyReply* Reply::release() noexcept { return std::exchange(reply_, nullptr); }

Connection::Connection(valkeyContext* context) noexcept : context_(context) {}
Connection::~Connection() { if (context_) valkeyFree(context_); }
Connection::Connection(Connection&& other) noexcept : context_(std::exchange(other.context_, nullptr)) {}
Connection& Connection::operator=(Connection&& other) noexcept {
  if (this != &other) {
    if (context_) valkeyFree(context_);
    context_ = std::exchange(other.context_, nullptr);
  }
  return *this;
}
valkeyContext* Connection::get() const noexcept { return context_; }
valkeyContext* Connection::release() noexcept { return std::exchange(context_, nullptr); }
Connection::operator bool() const noexcept { return context_ != nullptr; }

std::optional<std::string_view> Entry::get(std::string_view name) const noexcept {
  for (const auto& field : fields) if (field.name == name) return field.value;
  return std::nullopt;
}
std::optional<std::string_view> Entry::text(std::string_view name) const noexcept {
  const auto value = get(name);
  if (!value || value->find('\0') != std::string_view::npos) return std::nullopt;
  return value;
}

Runtime::Runtime(Config config) : config_(std::move(config)) {}
Runtime::~Runtime() { stop(); }
void Runtime::stop() noexcept { stopping_.store(true); }
bool Runtime::stopping() const noexcept { return stopping_.load(); }
const Config& Runtime::config() const noexcept { return config_; }
std::string_view Runtime::lock_token() const noexcept { return lock_token_; }
std::string_view Runtime::node_id() const noexcept { return node_id_; }
Connection Runtime::take_lock_connection() noexcept { return std::move(lock_connection_); }
void Runtime::set_lock_state(std::string token, std::string node_id, Connection connection) {
  lock_token_ = std::move(token);
  node_id_ = std::move(node_id);
  lock_connection_ = std::move(connection);
}
std::string Runtime::key(std::string_view kind, std::string_view suffix) const {
  return config_.prefix + std::string(kind) + std::string(suffix);
}

}  // namespace vstreams::router
