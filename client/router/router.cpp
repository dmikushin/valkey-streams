#include "router.hpp"

#include "crypto.hpp"
#include "leases.hpp"
#include "routing.hpp"
#include "sweep.hpp"

#include <valkey/valkey.h>

#include <array>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

#include <unistd.h>

namespace vstreams::router {
namespace {

constexpr std::size_t kMaximumRequiredUsers = 64;
constexpr std::chrono::milliseconds kConnectTimeout{5000};
constexpr std::chrono::milliseconds kInitialBackoff{100};
constexpr std::chrono::milliseconds kMaximumBackoff{5000};
constexpr std::chrono::milliseconds kLockWait{500};

volatile std::sig_atomic_t signal_stopping = 0;

struct FileCloser {
  void operator()(std::FILE *file) const noexcept { std::fclose(file); }
};

class ParseError : public std::runtime_error {
public:
  using std::runtime_error::runtime_error;
};

class PasswordFileError : public std::runtime_error {
public:
  using std::runtime_error::runtime_error;
};

void usage() {
  std::fputs("usage: valkey-router --id NAME [--socket PATH | --host H --port "
             "P] [--user U] [--pass-file F]\n"
             "         [--upstream-host H --upstream-port P | "
             "--upstream-socket PATH]\n"
             "         [--upstream-user U] [--upstream-pass-file F]\n"
             "         [--prefix P] [--max-hops N] [--dedup-ttl MS] [--block "
             "MS] [--lock-ttl MS]\n"
             "         [--link-max-len N] [--sweep-interval MS] [--retention "
             "MS] [--expire-margin MS]\n"
             "         [--alert-age MS] [--mem-alert-pct N] [--radio-tombstone "
             "MS] [--reservation-ttl MS]\n"
             "         [--claim-user USER] [--waker-user USER ...]\n"
             "NAME is the server's locator (root, root/site, ...). Without an "
             "upstream the server is a\n"
             "root: messages for addresses outside its subtree are "
             "dead-lettered and bounced.\n",
             stderr);
}

std::string read_password_file(const char *path) {
  using File = std::unique_ptr<std::FILE, FileCloser>;
  errno = 0;
  File file(std::fopen(path, "r"));
  if (!file)
    throw PasswordFileError("cannot read " + std::string(path) + ": " +
                            std::strerror(errno));

  char *raw = nullptr;
  std::size_t capacity = 0;
  const ssize_t length = getline(&raw, &capacity, file.get());
  std::unique_ptr<char, decltype(&std::free)> line(raw, &std::free);
  if (length < 0)
    throw PasswordFileError(std::string(path) + " is empty");

  std::string password(line.get(), static_cast<std::size_t>(length));
  const auto newline = password.find_first_of("\r\n");
  if (newline != std::string::npos)
    password.resize(newline);
  return password;
}

long long parse_long_long(const char *value) noexcept {
  return std::atoll(value);
}
int parse_int(const char *value) noexcept { return std::atoi(value); }

std::string random_hex(std::size_t bytes) {
  std::array<unsigned char, 32> random{};
  using File = std::unique_ptr<std::FILE, FileCloser>;
  File file(std::fopen("/dev/urandom", "rb"));
  if (!file || bytes > random.size() ||
      std::fread(random.data(), 1, bytes, file.get()) != bytes) {
    std::fputs("valkey-router: cannot read /dev/urandom\n", stderr);
    std::abort();
  }

  constexpr char digits[] = "0123456789abcdef";
  std::string result(bytes * 2, '0');
  for (std::size_t index = 0; index < bytes; ++index) {
    result[index * 2] = digits[random[index] >> 4];
    result[index * 2 + 1] = digits[random[index] & 0x0f];
  }
  return result;
}

void handle_signal(int) { signal_stopping = 1; }

bool operator_users_present(Runtime &runtime, valkeyContext &connection) {
  for (const auto &user : runtime.config().required_users) {
    Reply reply(static_cast<valkeyReply *>(
        valkeyCommand(&connection, "ACL GETUSER %s", user.c_str())));
    const bool present = reply.get() != nullptr &&
                         reply.get()->type != VALKEY_REPLY_NIL &&
                         reply.get()->type != VALKEY_REPLY_ERROR;
    if (!present) {
      const char *reason =
          reply.get() != nullptr && reply.get()->type == VALKEY_REPLY_ERROR
              ? reply.get()->str
              : "no such user";
      runtime.log("the ACL user " + user + " is missing (" +
                  (reason != nullptr ? reason : "") +
                  "): provision it in the server's aclfile, ACL is not in the "
                  "AOF; refusing to start");
      return false;
    }
  }
  return true;
}

std::optional<std::string> node_identity(Runtime &runtime,
                                         valkeyContext &connection) {
  const std::string identity_key = runtime.key("node-id");
  const std::string fresh = random_hex(16);
  Reply set(static_cast<valkeyReply *>(valkeyCommand(
      &connection, "SET %s %s NX", identity_key.c_str(), fresh.c_str())));
  Reply get(set.get() != nullptr
                ? static_cast<valkeyReply *>(valkeyCommand(
                      &connection, "GET %s", identity_key.c_str()))
                : nullptr);
  bool hexadecimal = get.get() != nullptr &&
                     get.get()->type == VALKEY_REPLY_STRING &&
                     get.get()->str != nullptr && get.get()->len == 32;
  if (hexadecimal) {
    for (std::size_t index = 0; index < get.get()->len; ++index) {
      const char character = get.get()->str[index];
      if (!((character >= '0' && character <= '9') ||
            (character >= 'a' && character <= 'f'))) {
        hexadecimal = false;
        break;
      }
    }
  }
  if (!hexadecimal) {
    const char *value = get.get() != nullptr && get.get()->str != nullptr
                            ? get.get()->str
                            : "unreadable";
    runtime.log("node-id is not 32 lowercase hex digits (" +
                std::string(value) + "): refusing to start");
    return std::nullopt;
  }
  return std::string(get.get()->str, get.get()->len);
}

bool agent_keys_valid(Runtime &runtime, valkeyContext &connection) {
  const std::string pattern = runtime.key("agent-key:*");
  std::string cursor = "0";
  bool valid = true;
  do {
    Reply scan(static_cast<valkeyReply *>(
        valkeyCommand(&connection, "SCAN %s MATCH %s COUNT 1000",
                      cursor.c_str(), pattern.c_str())));
    if (scan.get() == nullptr || scan.get()->type != VALKEY_REPLY_ARRAY ||
        scan.get()->elements != 2 || scan.get()->element[0] == nullptr ||
        scan.get()->element[0]->str == nullptr ||
        scan.get()->element[1] == nullptr ||
        scan.get()->element[1]->type != VALKEY_REPLY_ARRAY) {
      const char *reason = scan.get() != nullptr && scan.get()->str != nullptr
                               ? scan.get()->str
                               : "no reply";
      runtime.log("checking agent keys: " + std::string(reason));
      return false;
    }
    cursor.assign(scan.get()->element[0]->str, scan.get()->element[0]->len);
    const valkeyReply *keys = scan.get()->element[1];
    for (std::size_t index = 0; index < keys->elements; ++index) {
      const valkeyReply *key_reply = keys->element[index];
      const std::string key(key_reply->str, key_reply->len);
      Reply value(static_cast<valkeyReply *>(
          valkeyCommand(&connection, "GET %s", key.c_str())));
      std::optional<PublicKey> public_key;
      if (value.get() != nullptr && value.get()->type == VALKEY_REPLY_STRING &&
          value.get()->str != nullptr) {
        public_key = decode_public_key(
            std::string_view(value.get()->str, value.get()->len));
      }
      if (!public_key || !usable_ed25519_key(*public_key)) {
        const std::string shown =
            value.get() != nullptr &&
                    value.get()->type == VALKEY_REPLY_STRING &&
                    value.get()->str != nullptr
                ? std::string(value.get()->str, value.get()->len)
                : "not a string";
        runtime.log(key + " is not a valid Ed25519 public key (" + shown +
                    "): refusing to start");
        valid = false;
      }
    }
  } while (valid && cursor != "0");
  return valid;
}

void release_lock(Runtime &runtime, std::string_view token) {
  Connection connection =
      runtime.connect(runtime.config().local, "local (unlock)");
  if (!connection)
    return;
  const std::string lock = runtime.key("router-lock");
  Reply reply(static_cast<valkeyReply *>(
      valkeyCommand(connection.get(), "DELIFEQ %s %s", lock.c_str(),
                    std::string(token).c_str())));
}

} // namespace

Reply::Reply(valkeyReply *reply) noexcept : reply_(reply) {}
Reply::~Reply() {
  if (reply_ != nullptr)
    freeReplyObject(reply_);
}
Reply::Reply(Reply &&other) noexcept
    : reply_(std::exchange(other.reply_, nullptr)) {}
Reply &Reply::operator=(Reply &&other) noexcept {
  if (this != &other) {
    if (reply_ != nullptr)
      freeReplyObject(reply_);
    reply_ = std::exchange(other.reply_, nullptr);
  }
  return *this;
}
valkeyReply *Reply::get() const noexcept { return reply_; }
valkeyReply *Reply::release() noexcept {
  return std::exchange(reply_, nullptr);
}

Connection::Connection(valkeyContext *context) noexcept : context_(context) {}
Connection::~Connection() {
  if (context_ != nullptr)
    valkeyFree(context_);
}
Connection::Connection(Connection &&other) noexcept
    : context_(std::exchange(other.context_, nullptr)) {}
Connection &Connection::operator=(Connection &&other) noexcept {
  if (this != &other) {
    if (context_ != nullptr)
      valkeyFree(context_);
    context_ = std::exchange(other.context_, nullptr);
  }
  return *this;
}
valkeyContext *Connection::get() const noexcept { return context_; }
valkeyContext *Connection::release() noexcept {
  return std::exchange(context_, nullptr);
}
Connection::operator bool() const noexcept { return context_ != nullptr; }

std::optional<std::string_view>
Entry::get(std::string_view name) const noexcept {
  for (const auto &field : fields) {
    if (field.name == name)
      return field.value;
  }
  return std::nullopt;
}
std::optional<std::string_view>
Entry::text(std::string_view name) const noexcept {
  const auto value = get(name);
  if (!value || value->find('\0') != std::string_view::npos)
    return std::nullopt;
  return value;
}

Runtime::Runtime(Config config) : config_(std::move(config)) {}
Runtime::~Runtime() { stop(); }
void Runtime::stop() noexcept { stopping_.store(true); }
bool Runtime::stopping() const noexcept {
  return stopping_.load() || signal_stopping != 0;
}
const Config &Runtime::config() const noexcept { return config_; }
std::string_view Runtime::lock_token() const noexcept { return lock_token_; }
std::string_view Runtime::node_id() const noexcept { return node_id_; }
Connection Runtime::take_lock_connection() noexcept {
  return std::move(lock_connection_);
}
void Runtime::set_lock_state(std::string token, std::string node_id,
                             Connection connection) {
  lock_token_ = std::move(token);
  node_id_ = std::move(node_id);
  lock_connection_ = std::move(connection);
}
std::string Runtime::key(std::string_view kind, std::string_view suffix) const {
  std::string result;
  result.reserve(config_.prefix.size() + kind.size() + suffix.size());
  result.append(config_.prefix).append(kind).append(suffix);
  return result;
}
void Runtime::log(std::string_view message) const {
  std::array<char, 32> timestamp{};
  const std::time_t now = std::time(nullptr);
  std::tm broken_down{};
  gmtime_r(&now, &broken_down);
  std::strftime(timestamp.data(), timestamp.size(), "%Y-%m-%d %H:%M:%S",
                &broken_down);
  std::fprintf(stderr, "%s router[%s] %.*s\n", timestamp.data(),
               config_.id.c_str(), static_cast<int>(message.size()),
               message.data());
}
Connection Runtime::connect(const Endpoint &endpoint,
                            std::string_view purpose) const {
  const timeval timeout{static_cast<time_t>(kConnectTimeout.count() / 1000), 0};
  valkeyContext *raw =
      endpoint.socket
          ? valkeyConnectUnixWithTimeout(endpoint.socket->c_str(), timeout)
          : valkeyConnectWithTimeout(endpoint.host.c_str(), endpoint.port,
                                     timeout);
  Connection connection(raw);
  if (raw == nullptr || raw->err != 0) {
    log(std::string(purpose) +
        ": connect failed: " + (raw != nullptr ? raw->errstr : "alloc"));
    return {};
  }
  if (endpoint.password) {
    Reply reply(endpoint.user
                    ? static_cast<valkeyReply *>(valkeyCommand(
                          raw, "AUTH %s %s", endpoint.user->c_str(),
                          endpoint.password->c_str()))
                    : static_cast<valkeyReply *>(valkeyCommand(
                          raw, "AUTH %s", endpoint.password->c_str())));
    const bool authenticated =
        reply.get() != nullptr && reply.get()->type != VALKEY_REPLY_ERROR;
    if (!authenticated) {
      const char *reason = reply.get() != nullptr && reply.get()->str != nullptr
                               ? reply.get()->str
                               : raw->errstr;
      log(std::string(purpose) +
          ": AUTH failed: " + (reason != nullptr ? reason : ""));
      return {};
    }
  }
  return connection;
}
Connection Runtime::connect_retry(const Endpoint &endpoint,
                                  std::string_view purpose) const {
  auto backoff = kInitialBackoff;
  while (!stopping()) {
    Connection connection = connect(endpoint, purpose);
    if (connection)
      return connection;
    std::this_thread::sleep_for(backoff);
    if (backoff < kMaximumBackoff)
      backoff *= 2;
  }
  return {};
}

int Runtime::run() {
  std::array<char, 64> host{"?"};
  gethostname(host.data(), host.size() - 1);
  const std::string lock_token = std::string(host.data()) + ":" +
                                 std::to_string(getpid()) + ":" + config_.id;
  Connection local = connect_retry(config_.local, "local (lock)");
  if (!local)
    return 1;

  const std::string lock = key("router-lock");
  for (int waited = 0;; ++waited) {
    Reply reply(static_cast<valkeyReply *>(valkeyCommand(
        local.get(), "SET %s %s NX PX %lld", lock.c_str(), lock_token.c_str(),
        static_cast<long long>(config_.lock_ttl.count()))));
    if (!reply.get()) {
      log(std::string("local: ") + local.get()->errstr);
      return 1;
    }
    const bool acquired = reply.get()->type == VALKEY_REPLY_STATUS;
    if (reply.get()->type == VALKEY_REPLY_ERROR)
      log("taking router-lock: " +
          std::string(reply.get()->str != nullptr ? reply.get()->str : ""));
    else if (!acquired && waited == 0)
      log("another router holds router-lock; waiting");
    if (acquired)
      break;
    if (stopping())
      return 0;
    std::this_thread::sleep_for(kLockWait);
  }

  const auto identity = node_identity(*this, *local.get());
  if (!identity || !agent_keys_valid(*this, *local.get()) ||
      !operator_users_present(*this, *local.get())) {
    Reply reply(static_cast<valkeyReply *>(valkeyCommand(
        local.get(), "DELIFEQ %s %s", lock.c_str(), lock_token.c_str())));
    return 2;
  }
  const bool upstream = config_.upstream.has_value();
  set_lock_state(lock_token, *identity, std::move(local));
  log("started (" + std::string(upstream ? "with upstream" : "root") +
      "), node id " + std::string(node_id()));

  std::jthread lock_thread(LockKeeper(*this));
  std::jthread sweep_thread(Sweeper(*this));
  std::jthread inbox_thread(InboxWorker(*this));
  std::jthread lease_thread(LeaseService(*this));
  std::optional<std::jthread> uplink_thread;
  std::optional<std::jthread> downlink_thread;
  if (upstream) {
    uplink_thread.emplace(LinkWorker(*this, key("outbox"), config_.local,
                                     *config_.upstream, "uplink"));
    downlink_thread.emplace(LinkWorker(*this, key("down:", config_.id),
                                       *config_.upstream, config_.local,
                                       "downlink"));
  }
  inbox_thread.join();
  lease_thread.join();
  if (upstream) {
    uplink_thread->join();
    downlink_thread->join();
  }
  sweep_thread.join();
  lock_thread.join();
  release_lock(*this, lock_token);
  log("stopped");
  return 0;
}

Config parse_config(int argc, char **argv) {
  Config config;
  Endpoint upstream;
  bool has_upstream = false;
  for (int index = 1; index < argc; ++index) {
    const char *argument = argv[index];
    if (index + 1 >= argc)
      throw ParseError("");
    const char *value = argv[++index];
    if (std::strcmp(argument, "--id") == 0)
      config.id = value;
    else if (std::strcmp(argument, "--host") == 0)
      config.local.host = value;
    else if (std::strcmp(argument, "--port") == 0)
      config.local.port = parse_int(value);
    else if (std::strcmp(argument, "--socket") == 0)
      config.local.socket = value;
    else if (std::strcmp(argument, "--user") == 0)
      config.local.user = value;
    else if (std::strcmp(argument, "--pass-file") == 0)
      config.local.password = read_password_file(value);
    else if (std::strcmp(argument, "--upstream-host") == 0) {
      upstream.host = value;
      has_upstream = true;
    } else if (std::strcmp(argument, "--upstream-port") == 0)
      upstream.port = parse_int(value);
    else if (std::strcmp(argument, "--upstream-socket") == 0) {
      upstream.socket = value;
      has_upstream = true;
    } else if (std::strcmp(argument, "--upstream-user") == 0)
      upstream.user = value;
    else if (std::strcmp(argument, "--upstream-pass-file") == 0)
      upstream.password = read_password_file(value);
    else if (std::strcmp(argument, "--prefix") == 0)
      config.prefix = value;
    else if (std::strcmp(argument, "--max-hops") == 0)
      config.max_hops = parse_int(value);
    else if (std::strcmp(argument, "--dedup-ttl") == 0)
      config.dedup_ttl = std::chrono::milliseconds(parse_long_long(value));
    else if (std::strcmp(argument, "--block") == 0)
      config.block = std::chrono::milliseconds(parse_int(value));
    else if (std::strcmp(argument, "--lock-ttl") == 0)
      config.lock_ttl = std::chrono::milliseconds(parse_long_long(value));
    else if (std::strcmp(argument, "--link-max-len") == 0)
      config.link_max = parse_long_long(value);
    else if (std::strcmp(argument, "--sweep-interval") == 0)
      config.sweep_interval = std::chrono::milliseconds(parse_long_long(value));
    else if (std::strcmp(argument, "--retention") == 0)
      config.retention = std::chrono::milliseconds(parse_long_long(value));
    else if (std::strcmp(argument, "--expire-margin") == 0)
      config.expire_margin = std::chrono::milliseconds(parse_long_long(value));
    else if (std::strcmp(argument, "--alert-age") == 0)
      config.alert_age = std::chrono::milliseconds(parse_long_long(value));
    else if (std::strcmp(argument, "--mem-alert-pct") == 0)
      config.memory_alert_percent = parse_int(value);
    else if (std::strcmp(argument, "--radio-tombstone") == 0)
      config.radio_tombstone =
          std::chrono::milliseconds(parse_long_long(value));
    else if (std::strcmp(argument, "--reservation-ttl") == 0)
      config.reservation_ttl =
          std::chrono::milliseconds(parse_long_long(value));
    else if ((std::strcmp(argument, "--claim-user") == 0 ||
              std::strcmp(argument, "--waker-user") == 0) &&
             config.required_users.size() < kMaximumRequiredUsers)
      config.required_users.emplace_back(value);
    else
      throw ParseError("");
  }
  if (config.id.empty() || !valid_locator(config.id))
    throw ParseError("");
  if (has_upstream)
    config.upstream = std::move(upstream);
  return config;
}

int router_main(int argc, char **argv) {
  try {
    Config config = parse_config(argc, argv);
    Runtime runtime(std::move(config));
    signal_stopping = 0;
    std::signal(SIGTERM, handle_signal);
    std::signal(SIGINT, handle_signal);
    std::signal(SIGPIPE, SIG_IGN);
    return runtime.run();
  } catch (const PasswordFileError &error) {
    std::fprintf(stderr, "%s\n", error.what());
    return 2;
  } catch (const ParseError &error) {
    if (*error.what() != '\0')
      std::fprintf(stderr, "%s\n", error.what());
    usage();
    return 2;
  }
}

} // namespace vstreams::router
