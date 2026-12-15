#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

struct valkeyContext;
struct valkeyReply;

namespace vstreams::router {

class IoError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

struct Endpoint {
  std::string host;
  int port = 6379;
  std::optional<std::string> socket;
  std::optional<std::string> user;
  std::optional<std::string> password;
};

struct Config {
  std::string id;
  std::string prefix;
  Endpoint local{.host = "127.0.0.1", .port = 6379, .socket = std::nullopt,
                 .user = std::nullopt, .password = std::nullopt};
  std::optional<Endpoint> upstream;
  std::chrono::milliseconds dedup_ttl{std::chrono::hours(1)};
  int max_hops = 16;
  std::chrono::milliseconds block{1000};
  std::chrono::milliseconds lock_ttl{10000};
  std::int64_t link_max = 20000;
  std::chrono::milliseconds sweep_interval{60000};
  std::chrono::milliseconds retention{std::chrono::hours(24 * 7)};
  std::chrono::milliseconds expire_margin{std::chrono::hours(1)};
  std::chrono::milliseconds alert_age{std::chrono::hours(1)};
  int memory_alert_percent = 80;
  std::chrono::milliseconds radio_tombstone{std::chrono::hours(24 * 30)};
  std::chrono::milliseconds reservation_ttl{std::chrono::hours(24)};
  std::vector<std::string> required_users;
};

class Reply {
 public:
  Reply() = default;
  explicit Reply(valkeyReply* reply) noexcept;
  ~Reply();
  Reply(Reply&& other) noexcept;
  Reply& operator=(Reply&& other) noexcept;
  Reply(const Reply&) = delete;
  Reply& operator=(const Reply&) = delete;
  valkeyReply* get() const noexcept;
  valkeyReply* release() noexcept;

 private:
  valkeyReply* reply_ = nullptr;
};

class Connection {
 public:
  Connection() = default;
  explicit Connection(valkeyContext* context) noexcept;
  ~Connection();
  Connection(Connection&& other) noexcept;
  Connection& operator=(Connection&& other) noexcept;
  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;
  valkeyContext* get() const noexcept;
  valkeyContext* release() noexcept;
  explicit operator bool() const noexcept;

 private:
  valkeyContext* context_ = nullptr;
};

struct Field {
  std::string name;
  std::string value;
};

struct Entry {
  std::string id;
  std::vector<Field> fields;
  bool gone = false;
  std::optional<std::string_view> get(std::string_view name) const noexcept;
  std::optional<std::string_view> text(std::string_view name) const noexcept;
};

class Runtime {
 public:
  explicit Runtime(Config config);
  ~Runtime();
  Runtime(const Runtime&) = delete;
  Runtime& operator=(const Runtime&) = delete;

  int run();
  void stop() noexcept;
  bool stopping() const noexcept;
  const Config& config() const noexcept;
  std::string_view lock_token() const noexcept;
  std::string_view node_id() const noexcept;
  Connection take_lock_connection() noexcept;
  void set_lock_state(std::string token, std::string node_id, Connection connection);
  std::string key(std::string_view kind, std::string_view suffix = {}) const;
  void log(std::string_view message) const;
  Connection connect(const Endpoint& endpoint, std::string_view purpose) const;
  Connection connect_retry(const Endpoint& endpoint, std::string_view purpose) const;

 private:
  Config config_;
  std::string lock_token_;
  std::string node_id_;
  Connection lock_connection_;
  std::atomic_bool stopping_{false};
  std::vector<std::jthread> threads_;
};

Config parse_config(int argc, char** argv);
int router_main(int argc, char** argv);

}  // namespace vstreams::router
