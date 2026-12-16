#include "leases.hpp"

#include "agent_requests.hpp"
#include "crypto.hpp"
#include "routing.hpp"
#include "stream.hpp"

#include <valkey/valkey.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace vstreams::router {
namespace {

using namespace std::chrono_literals;

constexpr std::string_view kAgentUserPrefix = "vs-agent:";
constexpr std::size_t kClaimStreamMax = 16;
constexpr std::size_t kNonceMax = 4;
constexpr std::size_t kReservationMax = 16;
constexpr auto kNonceTtl = 60s;
constexpr auto kExpiredUserSweep = 500ms;
constexpr double kClaimAnswersPerSecond = 200.0;

class RebuildSchedule {
public:
  void reconnect() noexcept {
    completed_at_ = std::chrono::steady_clock::time_point::min();
  }
  bool due(std::chrono::steady_clock::time_point now,
           std::chrono::milliseconds interval) const noexcept {
    return completed_at_ == std::chrono::steady_clock::time_point::min() ||
           now - completed_at_ >= interval;
  }
  void completed(std::chrono::steady_clock::time_point now) noexcept {
    completed_at_ = now;
  }

private:
  std::chrono::steady_clock::time_point completed_at_ =
      std::chrono::steady_clock::time_point::min();
};

class ClaimBudget {
public:
  ClaimBudget() : updated_at_(std::chrono::steady_clock::now()) {}

  void consume() {
    const auto now = std::chrono::steady_clock::now();
    tokens_ += std::chrono::duration<double>(now - updated_at_).count() *
               kClaimAnswersPerSecond;
    tokens_ = std::min(tokens_, kClaimAnswersPerSecond);
    updated_at_ = now;
    if (tokens_ < 1.0) {
      const auto wait = std::chrono::duration<double>((1.0 - tokens_) /
                                                      kClaimAnswersPerSecond);
      std::this_thread::sleep_for(wait + 1ms);
      tokens_ = 1.0;
      updated_at_ = std::chrono::steady_clock::now();
    }
    tokens_ -= 1.0;
  }

private:
  std::chrono::steady_clock::time_point updated_at_;
  double tokens_ = kClaimAnswersPerSecond;
};

struct LeaseAnswer {
  std::string status;
  std::string code;
  std::string reason;
  std::vector<Field> fields;

  void refuse(std::string_view refusal_code, std::string refusal_reason) {
    if (!status.empty())
      return;
    status = "refused";
    code = refusal_code;
    reason = std::move(refusal_reason);
  }
};

Reply command(valkeyContext &connection,
              std::span<const std::string_view> arguments) {
  std::vector<const char *> argv;
  std::vector<std::size_t> lengths;
  argv.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const auto argument : arguments) {
    argv.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  return Reply(static_cast<valkeyReply *>(
      valkeyCommandArgv(&connection, static_cast<int>(argv.size()), argv.data(),
                        lengths.data())));
}

void append(valkeyContext &connection,
            std::span<const std::string_view> arguments) {
  std::vector<const char *> argv;
  std::vector<std::size_t> lengths;
  argv.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const auto argument : arguments) {
    argv.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  valkeyAppendCommandArgv(&connection, static_cast<int>(argv.size()),
                          argv.data(), lengths.data());
}

template <std::size_t N>
Reply command(valkeyContext &connection,
              const std::array<std::string_view, N> &arguments) {
  return command(connection, std::span<const std::string_view>(arguments));
}

template <std::size_t N>
void append(valkeyContext &connection,
            const std::array<std::string_view, N> &arguments) {
  append(connection, std::span<const std::string_view>(arguments));
}

std::string hex(std::string_view bytes) {
  constexpr std::array<char, 16> digits{'0', '1', '2', '3', '4', '5', '6', '7',
                                        '8', '9', 'a', 'b', 'c', 'd', 'e', 'f'};
  std::string result(bytes.size() * 2, '\0');
  for (std::size_t i = 0; i < bytes.size(); ++i) {
    const auto byte = static_cast<unsigned char>(bytes[i]);
    result[2 * i] = digits[byte >> 4];
    result[2 * i + 1] = digits[byte & 0xf];
  }
  return result;
}

std::optional<std::string> unhex(std::string_view text) {
  if (text.empty() || text.size() % 2 != 0)
    return std::nullopt;
  const auto digit = [](char value) -> int {
    if (value >= '0' && value <= '9')
      return value - '0';
    if (value >= 'a' && value <= 'f')
      return value - 'a' + 10;
    return -1;
  };
  std::string result(text.size() / 2, '\0');
  for (std::size_t i = 0; i < result.size(); ++i) {
    const int high = digit(text[2 * i]);
    const int low = digit(text[2 * i + 1]);
    if (high < 0 || low < 0)
      return std::nullopt;
    result[i] = static_cast<char>((high << 4) | low);
  }
  return result;
}

std::string agent_user_head(const Runtime &runtime) {
  return std::string(kAgentUserPrefix) + hex(runtime.config().prefix) + ':';
}

std::string agent_user_name(const Runtime &runtime, std::string_view address) {
  return agent_user_head(runtime) + hex(address);
}

std::optional<std::string> agent_user_address(const Runtime &runtime,
                                              std::string_view user) {
  const std::string head = agent_user_head(runtime);
  if (!user.starts_with(head))
    return std::nullopt;
  return unhex(user.substr(head.size()));
}

std::string exact_pattern(const Runtime &runtime, std::string_view permission,
                          std::string_view kind, std::string_view address) {
  const std::string key = runtime.key(kind, address);
  std::string result(permission);
  result.reserve(permission.size() + key.size() * 2);
  for (const char byte : key) {
    if (std::string_view("*?[]\\").find(byte) != std::string_view::npos)
      result.push_back('\\');
    result.push_back(byte);
  }
  return result;
}

bool reply_is_error(const valkeyReply *reply, std::string_view prefix = {}) {
  if (reply == nullptr || reply->type != VALKEY_REPLY_ERROR)
    return false;
  return prefix.empty() ||
         std::string_view(reply->str, reply->len).starts_with(prefix);
}

std::optional<std::string_view> reply_string(const valkeyReply *reply) {
  if (reply == nullptr || reply->type != VALKEY_REPLY_STRING)
    return std::nullopt;
  return std::string_view(reply->str, reply->len);
}

std::vector<std::string> agent_user_arguments(const Runtime &runtime,
                                              std::string_view address,
                                              std::string_view token_hash) {
  const std::string user = agent_user_name(runtime, address);
  const std::string password = '#' + std::string(token_hash);
  const std::string mailbox = exact_pattern(runtime, "~", "mbox:", address);
  const std::string request = exact_pattern(runtime, "%W~", "req:", address);
  const std::string control = exact_pattern(runtime, "%R~", "ctl:", address);
  const std::string read_mailbox =
      exact_pattern(runtime, "%R~", "mbox:", address);
  const std::string radio =
      exact_pattern(runtime, "%R~", "radio-mine:", address);
  const std::string lease = exact_pattern(runtime, "%R~", "lease:", address);
  const std::string mailbox_selector =
      '(' + mailbox +
      " +xreadgroup +xack +xpending +xautoclaim +xinfo|groups +xinfo|stream "
      "+xrange +xlen "
      "+xgroup|create)";
  const std::string request_selector = '(' + request + " +xadd)";
  const std::string read_selector =
      '(' + control + ' ' + read_mailbox + ' ' + radio + ' ' + lease +
      " +get +exists +watch +xread +xrange +xrevrange +xlen)";
  return {"ACL",
          "SETUSER",
          user,
          "reset",
          "on",
          password,
          "-@all",
          "+auth",
          "+hello",
          "+ping",
          "+multi",
          "+exec",
          "+discard",
          "+unwatch",
          mailbox_selector,
          request_selector,
          read_selector};
}

std::vector<std::string_view> views(const std::vector<std::string> &arguments) {
  std::vector<std::string_view> result;
  result.reserve(arguments.size());
  for (const auto &argument : arguments)
    result.push_back(argument);
  return result;
}

bool valid_token_hash(std::string_view hash) {
  if (hash.size() != 64)
    return false;
  return std::all_of(hash.begin(), hash.end(), [](char value) {
    return (value >= '0' && value <= '9') || (value >= 'a' && value <= 'f');
  });
}

std::optional<std::int64_t> positive_field(const Entry &entry,
                                           std::string_view name) {
  const auto value = entry.text(name);
  if (!value || value->empty())
    return std::nullopt;
  std::int64_t result = 0;
  const auto [end, error] =
      std::from_chars(value->data(), value->data() + value->size(), result);
  if (error != std::errc{} || end != value->data() + value->size() ||
      result <= 0)
    return std::nullopt;
  return result;
}

std::string meta_line(const valkeyReply *reply, std::size_t line) {
  const auto meta = reply_string(reply);
  if (!meta)
    return {};
  std::size_t begin = 0;
  for (std::size_t index = 0; index < line; ++index) {
    const std::size_t newline = meta->find('\n', begin);
    if (newline == std::string_view::npos)
      return {};
    begin = newline + 1;
  }
  const std::size_t end = meta->find('\n', begin);
  return std::string(
      meta->substr(begin, end == std::string_view::npos ? end : end - begin));
}

bool malformed_acl_address(std::string_view address) {
  return address.find_first_of(" ()\"'\\") != std::string_view::npos;
}

std::optional<std::string>
effective_commissioner(Runtime &runtime, valkeyContext &connection,
                       std::string_view address, bool &registered, bool &keyed,
                       std::optional<std::string> *bound_key = nullptr) {
  const std::string meta = runtime.key("agent-meta:", address);
  const std::string key = runtime.key("agent-key:", address);
  append(connection, std::array<std::string_view, 3>{"WATCH", meta, key});
  append(connection, std::array<std::string_view, 2>{"GET", meta});
  append(connection, std::array<std::string_view, 2>{"GET", key});
  std::array<Reply, 3> replies;
  for (auto &reply : replies) {
    valkeyReply *raw = nullptr;
    if (valkeyGetReply(&connection, reinterpret_cast<void **>(&raw)) !=
        VALKEY_OK)
      return std::nullopt;
    reply = Reply(raw);
  }
  const auto meta_value = reply_string(replies[1].get());
  const auto key_value = reply_string(replies[2].get());
  registered = meta_value.has_value();
  keyed = key_value.has_value();
  if (bound_key)
    *bound_key = key_value ? std::optional<std::string>(std::string(*key_value))
                           : std::nullopt;
  if (!registered || !keyed)
    return std::string{};
  const std::string commissioner = meta_line(replies[1].get(), 6);
  return commissioner;
}

enum class CommissionerChain { clear, cycle, unregistered };

std::optional<CommissionerChain>
commissioner_chain(Runtime &runtime, valkeyContext &connection,
                   std::string_view commissioner, std::string_view address) {
  std::string current(commissioner);
  for (std::size_t depth = 0; depth <= 1000; ++depth) {
    bool registered = false;
    bool keyed = false;
    const auto next =
        effective_commissioner(runtime, connection, current, registered, keyed);
    if (!next)
      return std::nullopt;
    if (!registered)
      return CommissionerChain::unregistered;
    if (next->empty())
      return CommissionerChain::clear;
    if (*next == address)
      return CommissionerChain::cycle;
    if (classify(runtime.config(), *next).kind != RouteKind::local)
      return CommissionerChain::clear;
    current = *next;
  }
  return CommissionerChain::cycle;
}

std::optional<Records> nonce_records(const valkeyReply *reply,
                                     std::int64_t now) {
  Records records;
  if (const auto encoded = reply_string(reply)) {
    const auto decoded = decode_records(*encoded, 2);
    if (decoded)
      records = *decoded;
  }
  std::erase_if(records, [now](const std::vector<std::string> &record) {
    if (record.size() != 2)
      return true;
    std::int64_t expiry = 0;
    const auto [end, error] = std::from_chars(
        record[1].data(), record[1].data() + record[1].size(), expiry);
    return error != std::errc{} || end != record[1].data() + record[1].size() ||
           expiry <= now;
  });
  return records;
}

} // namespace

AgentUsers::AgentUsers(Runtime &runtime) : runtime_(&runtime) {}

void AgentUsers::append_create(valkeyContext &connection,
                               std::string_view address,
                               std::string_view token_hash) {
  const std::vector<std::string> arguments =
      agent_user_arguments(*runtime_, address, token_hash);
  append(connection, views(arguments));
}

void AgentUsers::append_delete(valkeyContext &connection,
                               std::string_view address) {
  const std::string user = agent_user_name(*runtime_, address);
  append(connection, std::array<std::string_view, 3>{"ACL", "DELUSER", user});
}

int AgentUsers::rebuild(valkeyContext &connection) {
  std::set<std::string, std::less<>> rebuilt;
  const std::string pattern = runtime_->key("lease:*");
  std::string cursor = "0";
  do {
    Reply scan = command(
        connection, std::array<std::string_view, 6>{"SCAN", cursor, "MATCH",
                                                    pattern, "COUNT", "1000"});
    if (!scan.get())
      return -1;
    if (scan.get()->type != VALKEY_REPLY_ARRAY || scan.get()->elements != 2 ||
        scan.get()->element[0]->type != VALKEY_REPLY_STRING ||
        scan.get()->element[1]->type != VALKEY_REPLY_ARRAY) {
      if (reply_is_error(scan.get()))
        runtime_->log("rebuilding agent users: " +
                      std::string(scan.get()->str, scan.get()->len));
      return 0;
    }
    cursor.assign(scan.get()->element[0]->str, scan.get()->element[0]->len);
    const valkeyReply *keys = scan.get()->element[1];
    for (std::size_t index = 0; index < keys->elements; ++index) {
      const auto key_name = reply_string(keys->element[index]);
      if (!key_name || !key_name->starts_with(runtime_->key("lease:")))
        continue;
      const std::string address(
          key_name->substr(runtime_->key("lease:").size()));
      Reply hash = command(connection,
                           std::array<std::string_view, 2>{"GET", *key_name});
      if (!hash.get())
        return -1;
      const auto value = reply_string(hash.get());
      if (!value || !valid_token_hash(*value))
        continue;
      append_create(connection, address, *value);
      const std::string request = runtime_->key("req:", address);
      append(connection,
             std::array<std::string_view, 6>{"XGROUP", "CREATE", request,
                                             "router", "0", "MKSTREAM"});
      for (int reply_index = 0; reply_index < 2; ++reply_index) {
        valkeyReply *raw = nullptr;
        if (valkeyGetReply(&connection, reinterpret_cast<void **>(&raw)) !=
            VALKEY_OK)
          return -1;
        Reply reply(raw);
        if (reply_is_error(reply.get()) &&
            !reply_is_error(reply.get(), "BUSYGROUP")) {
          runtime_->log("rebuilding the user of " + address + ": " +
                        std::string(reply.get()->str, reply.get()->len));
          if (reply_is_error(reply.get(), "LOADING"))
            return 0;
        }
      }
      rebuilt.insert(address);
    }
  } while (cursor != "0");
  request_addresses_ = std::move(rebuilt);
  return 1;
}

void AgentUsers::sweep_expired(valkeyContext &connection) {
  Reply users =
      command(connection, std::array<std::string_view, 2>{"ACL", "USERS"});
  if (!users.get() || users.get()->type != VALKEY_REPLY_ARRAY)
    return;
  for (std::size_t index = 0; index < users.get()->elements; ++index) {
    const auto user = reply_string(users.get()->element[index]);
    if (!user)
      continue;
    const auto address = agent_user_address(*runtime_, *user);
    if (!address)
      continue;
    const std::string lease = runtime_->key("lease:", *address);
    const std::string request = runtime_->key("req:", *address);
    Reply watched =
        command(connection, std::array<std::string_view, 2>{"WATCH", lease});
    Reply exists =
        watched.get()
            ? command(connection,
                      std::array<std::string_view, 2>{"EXISTS", lease})
            : Reply{};
    const bool gone = exists.get() &&
                      exists.get()->type == VALKEY_REPLY_INTEGER &&
                      exists.get()->integer == 0;
    if (!gone) {
      command(connection, std::array<std::string_view, 1>{"UNWATCH"});
      continue;
    }
    Transaction transaction(connection);
    transaction.append(
        std::array<std::string_view, 3>{"ACL", "DELUSER", *user});
    transaction.append(std::array<std::string_view, 2>{"DEL", request});
    const std::vector<Reply> results = transaction.execute();
    const bool committed = !results.empty() && results.back().get() &&
                           results.back().get()->type == VALKEY_REPLY_ARRAY;
    if (committed) {
      remove_request_address(*address);
      runtime_->log("removed the user of " + *address +
                    ": its lease has expired");
    }
  }
}

void AgentUsers::add_request_address(std::string_view address) {
  request_addresses_.emplace(address);
}

void AgentUsers::remove_request_address(std::string_view address) {
  const auto found = request_addresses_.find(address);
  if (found != request_addresses_.end())
    request_addresses_.erase(found);
}

const std::set<std::string, std::less<>> &
AgentUsers::request_addresses() const noexcept {
  return request_addresses_;
}

ClaimStreams::ClaimStreams(Runtime &runtime) : runtime_(&runtime) {}

bool ClaimStreams::add(valkeyContext &connection, std::string_view address) {
  if (addresses_.contains(address))
    return true;
  const std::string stream = runtime_->key("lease-req:", address);
  const bool local =
      valid_locator(address) &&
      classify(runtime_->config(), address).kind == RouteKind::local;
  Reply result =
      local
          ? command(connection,
                    std::array<std::string_view, 5>{"XGROUP", "CREATE", stream,
                                                    "router", "0"})
          : command(connection, std::array<std::string_view, 2>{"DEL", stream});
  // XGROUP without MKSTREAM deliberately fails for a hint to an absent stream.
  if (!result.get())
    return false;
  if (local && (!reply_is_error(result.get()) ||
                reply_is_error(result.get(), "BUSYGROUP"))) {
    addresses_.emplace(address);
  }
  if (local) {
    command(connection,
            std::array<std::string_view, 4>{"XTRIM", stream, "MAXLEN",
                                            std::to_string(kClaimStreamMax)});
    retire(connection, address);
  }
  return true;
}

void ClaimStreams::retire(valkeyContext &connection, std::string_view address) {
  const std::string stream = runtime_->key("lease-req:", address);
  Reply watched =
      command(connection, std::array<std::string_view, 2>{"WATCH", stream});
  Reply length =
      watched.get()
          ? command(connection, std::array<std::string_view, 2>{"XLEN", stream})
          : Reply{};
  const bool empty = length.get() &&
                     length.get()->type == VALKEY_REPLY_INTEGER &&
                     length.get()->integer == 0;
  if (!empty) {
    command(connection, std::array<std::string_view, 1>{"UNWATCH"});
    return;
  }
  append(connection, std::array<std::string_view, 1>{"MULTI"});
  append(connection, std::array<std::string_view, 2>{"DEL", stream});
  append(connection, std::array<std::string_view, 1>{"EXEC"});
  valkeyReply *raw = nullptr;
  bool committed = false;
  for (int index = 0; index < 3; ++index) {
    if (valkeyGetReply(&connection, reinterpret_cast<void **>(&raw)) !=
        VALKEY_OK)
      break;
    Reply reply(raw);
    raw = nullptr;
    if (index == 2)
      committed = reply.get()->type == VALKEY_REPLY_ARRAY;
  }
  if (committed) {
    const auto found = addresses_.find(address);
    if (found != addresses_.end())
      addresses_.erase(found);
  }
}

void ClaimStreams::clear() noexcept { addresses_.clear(); }

const std::set<std::string, std::less<>> &
ClaimStreams::addresses() const noexcept {
  return addresses_;
}

LeaseService::LeaseService(Runtime &runtime)
    : runtime_(&runtime), users_(runtime), claims_(runtime) {}

int LeaseService::dispatch(valkeyContext &connection, std::string_view stream,
                           const Entry &entry,
                           std::optional<std::string_view> owner,
                           std::optional<std::string_view> claim_address) {
  const auto kind_value = entry.text("kind");
  const auto request_id = entry.text("lease_req");
  const auto answer_id = entry.text("lease_answer");
  const std::string_view address =
      owner ? *owner : claim_address.value_or(std::string_view{});
  const bool shared = !owner.has_value();
  const auto dead_letter = [&](std::string_view reason) {
    return vstreams::router::dead_letter(*runtime_, connection, stream, entry,
                                         reason)
               ? 1
               : -1;
  };
  if (!kind_value || !request_id || request_id->empty() || address.empty())
    return dead_letter("malformed");
  const std::string_view kind = *kind_value;
  if (shared && kind != "lease_challenge" && kind != "lease_claim")
    return dead_letter(
        "lease-req:<address> takes lease_challenge and lease_claim only");
  if (!shared && kind == "lease_claim")
    return dead_letter("a claim goes to lease-req:<address>");
  if (shared && (!answer_id || !valid_token_hash(*answer_id)))
    return dead_letter("lease_answer must be 64 lowercase hex digits");
  if (classify(runtime_->config(), address).kind != RouteKind::local)
    return dead_letter("a lease request is for a leaf of this node");

  const std::string_view operation = kind == "lease_challenge" ? "challenge"
                                     : kind == "lease_claim"   ? "claim"
                                     : kind == "lease_renew"   ? "renew"
                                     : kind == "lease_release" ? "release"
                                                               : "reserve";
  const auto reserve_target = entry.text("to");
  std::string target(address);
  LeaseAnswer answer;
  if (kind == "lease_reserve") {
    if (!reserve_target || classify(runtime_->config(), *reserve_target).kind !=
                               RouteKind::local) {
      answer.refuse("400",
                    "the reserved address must be an agent of this node");
    } else {
      target = *reserve_target;
    }
  }

  const std::string lock = runtime_->key("router-lock");
  const std::string lease = runtime_->key("lease:", address);
  const std::string generation = runtime_->key("lease-gen:", address);
  const std::string subscription = runtime_->key("sub:", address);
  const std::string metadata = runtime_->key("agent-meta:", address);
  const std::string agent_key = runtime_->key("agent-key:", target);
  const std::string nonces = runtime_->key("lease-nonces:", address);
  const std::string reserved = runtime_->key("agent-reserved-by:", target);
  const std::string control = shared ? runtime_->key("ctl-claim:", *answer_id)
                                     : runtime_->key("ctl:", *owner);
  const std::string request_stream = runtime_->key("req:", address);
  const std::string seen = runtime_->key("agent-seen:", address);
  Reply watched =
      command(connection, std::array<std::string_view, 9>{
                              "WATCH", lock, lease, generation, subscription,
                              metadata, agent_key, nonces, reserved});
  if (!watched.get())
    return -1;
  const std::array<std::string_view, 7> read_keys{
      lock, lease, agent_key, nonces, generation, metadata, reserved};
  std::array<Reply, 7> values;
  for (std::size_t index = 0; index < read_keys.size(); ++index) {
    values[index] = command(
        connection, std::array<std::string_view, 2>{"GET", read_keys[index]});
    if (!values[index].get())
      return -1;
  }
  const auto held_lock = reply_string(values[0].get());
  if (!held_lock) {
    command(connection, std::array<std::string_view, 1>{"UNWATCH"});
    std::this_thread::sleep_for(100ms);
    return 0;
  }
  if (*held_lock != runtime_->lock_token()) {
    command(connection, std::array<std::string_view, 1>{"UNWATCH"});
    std::this_thread::sleep_for(1s);
    return -2;
  }
  const bool held = reply_string(values[1].get()).has_value();
  const auto bound_view = reply_string(values[2].get());
  const auto reserved_view = reply_string(values[6].get());
  const std::optional<std::string> bound =
      bound_view ? std::optional<std::string>(std::string(*bound_view))
                 : std::nullopt;
  const std::optional<std::string> reserved_by =
      reserved_view ? std::optional<std::string>(std::string(*reserved_view))
                    : std::nullopt;
  const std::int64_t now = now_milliseconds();
  Records nonce_list = nonce_records(values[3].get(), now).value_or(Records{});
  const auto nonce = entry.text("lease_nonce");
  const auto nonce_position = std::find_if(
      nonce_list.begin(), nonce_list.end(), [&](const auto &record) {
        return nonce && !record.empty() && record[0] == *nonce;
      });
  const bool nonce_ok = nonce_position != nonce_list.end();
  const auto ttl = positive_field(entry, "lease_ttl");
  const auto retention = positive_field(entry, "lease_retention");
  std::uint64_t next_generation = 1;
  if (const auto old_generation = reply_string(values[4].get())) {
    const auto [end, error] = std::from_chars(
        old_generation->data(), old_generation->data() + old_generation->size(),
        next_generation);
    if (error != std::errc{} ||
        end != old_generation->data() + old_generation->size() ||
        next_generation == std::numeric_limits<std::uint64_t>::max()) {
      runtime_->log(generation + " is not a lease generation: keeping " +
                    entry.id + " pending");
      command(connection, std::array<std::string_view, 1>{"UNWATCH"});
      return 0;
    }
    ++next_generation;
  }

  std::string new_nonce;
  std::string metadata_value;
  std::optional<std::string> recorded_commissioner;
  Records reservations;
  bool reservations_changed = false;
  bool same_reservation = false;
  bool lease_reclaimed = false;
  if (kind == "lease_challenge") {
    while (nonce_list.size() >= kNonceMax)
      nonce_list.erase(nonce_list.begin());
    new_nonce = random_hex(32);
    nonce_list.push_back(
        {new_nonce, std::to_string(now + kNonceTtl.count() * 1000)});
    answer.fields.push_back({"lease_nonce", new_nonce});
    answer.fields.push_back(
        {"lease_server_id", std::string(runtime_->node_id())});
  } else if (kind == "lease_renew" || kind == "lease_release") {
    if (kind == "lease_renew" && (!ttl || !retention))
      answer.refuse("400",
                    "lease_ttl and lease_retention must be positive integers");
    else if (!held)
      answer.refuse("403", "the lease of " + std::string(address) +
                               " has expired or was released");
  } else if (kind == "lease_claim") {
    const auto public_key = entry.text("lease_key");
    const auto proof = entry.text("lease_proof");
    const auto token_hash = entry.text("lease_token_hash");
    const auto session = entry.text("lease_session");
    const auto incarnation = entry.text("lease_incarnation");
    const auto machine = entry.text("lease_machine");
    const auto cwd = entry.text("lease_cwd");
    const auto name = entry.text("lease_name");
    const auto pid = entry.text("lease_pid");
    const bool commissioner_present =
        entry.get("lease_commissioner").has_value();
    const auto commissioner = entry.text("lease_commissioner");
    if (commissioner_present) {
      if (!commissioner || commissioner->empty() ||
          commissioner->size() > 128 || !valid_locator(*commissioner))
        answer.refuse("400", "commissioner must be a nonempty agent address of "
                             "at most 128 bytes");
      else if (classify(runtime_->config(), *commissioner).kind !=
               RouteKind::local)
        answer.refuse("422", "commissioner " + std::string(*commissioner) +
                                 " is not an agent of this node");
      else if (*commissioner == address)
        answer.refuse("422", "an agent cannot commission itself");
    }
    const std::array<
        std::pair<std::string_view, std::optional<std::string_view>>, 5>
        required{{{"lease_session", session},
                  {"lease_incarnation", incarnation},
                  {"lease_machine", machine},
                  {"lease_cwd", cwd},
                  {"lease_name", name}}};
    for (const auto &[field, value] : required)
      if (!value || value->find('\n') != std::string_view::npos)
        answer.refuse("400", std::string(field) +
                                 " must be present, without NUL or newline");
    std::int64_t parsed_pid = 0;
    if (!pid || pid->empty()) {
      answer.refuse("400", "lease_pid must be an integer");
    } else {
      const auto [end, error] =
          std::from_chars(pid->data(), pid->data() + pid->size(), parsed_pid);
      if (error != std::errc{} || end != pid->data() + pid->size())
        answer.refuse("400", "lease_pid must be an integer");
    }
    if (malformed_acl_address(address))
      answer.refuse("400", "an agent address cannot contain a space, "
                           "parenthesis, quote or backslash (ACL rules)");
    const auto decoded_key =
        public_key ? decode_public_key(*public_key) : std::nullopt;
    if (!decoded_key)
      answer.refuse("400", "lease_key must be 64 lowercase hex digits");
    else if (!usable_ed25519_key(*decoded_key))
      answer.refuse("401",
                    "lease_key is no point of the curve or of small order");
    if (!token_hash || !valid_token_hash(*token_hash))
      answer.refuse("400", "lease_token_hash must be 64 lowercase hex digits");
    if (!nonce || !valid_token_hash(*nonce))
      answer.refuse("400", "lease_nonce must be 64 lowercase hex digits");
    const auto decoded_proof = proof ? decode_signature(*proof) : std::nullopt;
    if (!decoded_proof)
      answer.refuse("400", "lease_proof must be 128 lowercase hex digits");
    if (!ttl || !retention)
      answer.refuse("400",
                    "lease_ttl and lease_retention must be positive integers");
    if (answer.status.empty()) {
      if (!nonce_ok)
        answer.refuse("401", "unknown, used or expired nonce");
      else if (bound && *bound != *public_key)
        answer.refuse("403", std::string(address) + " is bound to another key");
    }
    if (answer.status.empty()) {
      const auto message =
          lease_proof_message(runtime_->config().id, *nonce, address, *session,
                              *incarnation, commissioner, *public_key);
      if (!message || !verify_ed25519(*decoded_proof, *decoded_key, *message))
        answer.refuse("401", "the proof does not verify against the key");
    }
    if (answer.status.empty()) {
      if (reserved_by) {
        recorded_commissioner = *reserved_by;
      } else if (bound) {
        const std::string old = meta_line(values[5].get(), 6);
        if (!old.empty())
          recorded_commissioner = old;
      }
      if (recorded_commissioner &&
          (!commissioner || *commissioner != *recorded_commissioner))
        answer.refuse("403", std::string(address) + " runs under " +
                                 *recorded_commissioner +
                                 ": its lease must name it as commissioner");
      else if (commissioner && !recorded_commissioner) {
        bool registered = false, keyed = false;
        const auto ignored = effective_commissioner(
            *runtime_, connection, *commissioner, registered, keyed);
        if (!ignored)
          return -1;
        answer.refuse(registered && keyed ? "403" : "422",
                      "the commissioner of " + std::string(address) +
                          " is none: only a reservation records one");
      }
    }
    if (answer.status.empty() && held) {
      // A retry by the same process (session and incarnation, its key proven
      // above) recovers the lease as the gateway's registration retry does:
      // the token is the caller's fresh one, the generation unchanged. A
      // different incarnation is a conflict, with the holder's record.
      const bool retry = meta_line(values[5].get(), 0) == *session &&
                         meta_line(values[5].get(), 1) == *incarnation;
      if (retry) {
        lease_reclaimed = true;
      } else {
        answer.status = "conflict";
        answer.code = "409";
        answer.reason = std::string(address) + " is held";
        answer.fields.push_back(
            {"lease_machine", meta_line(values[5].get(), 2)});
        answer.fields.push_back({"lease_pid", meta_line(values[5].get(), 3)});
        answer.fields.push_back(
            {"lease_incarnation", meta_line(values[5].get(), 1)});
      }
    }
    if (answer.status.empty()) {
      nonce_list.erase(nonce_position);
      answer.fields.push_back(
          {"lease_generation",
           std::to_string(lease_reclaimed ? next_generation - 1
                                          : next_generation)});
      answer.fields.push_back(
          {"lease_bound", (bound || lease_reclaimed) ? "existing" : "new"});
      metadata_value = std::string(*session) + '\n' +
                       std::string(*incarnation) + '\n' +
                       std::string(*machine) + '\n' + std::string(*pid) + '\n' +
                       std::string(*cwd) + '\n' + std::string(*name) + '\n' +
                       recorded_commissioner.value_or("");
    }
  } else if (kind == "lease_reserve") {
    const auto public_key = entry.text("lease_key");
    const auto signature = entry.text("lease_signature");
    if (!held)
      answer.refuse("409", "commissioner holds no live lease; a reservation is "
                           "made by a running commissioner");
    const auto decoded_key =
        public_key ? decode_public_key(*public_key) : std::nullopt;
    if (!decoded_key)
      answer.refuse("400", "lease_key must be 64 lowercase hex digits");
    else if (!usable_ed25519_key(*decoded_key))
      answer.refuse("422",
                    "lease_key is no point of the curve or of small order");
    const auto decoded_signature =
        signature ? decode_signature(*signature) : std::nullopt;
    if (!decoded_signature)
      answer.refuse("400", "lease_signature must be 128 lowercase hex digits");
    if (!nonce || !valid_token_hash(*nonce))
      answer.refuse("400", "lease_nonce must be 64 lowercase hex digits");
    if (malformed_acl_address(target))
      answer.refuse("400", "an agent address cannot contain a space, "
                           "parenthesis, quote or backslash (ACL rules)");
    if (target == address)
      answer.refuse("422", "an agent cannot commission itself");
    std::optional<std::string> owner_key;
    if (answer.status.empty()) {
      bool owner_registered = false, owner_keyed = false;
      const auto owner_commissioner =
          effective_commissioner(*runtime_, connection, address,
                                 owner_registered, owner_keyed, &owner_key);
      if (!owner_commissioner)
        return -1;
      if (!owner_key)
        answer.refuse("422", std::string(address) + " has no bound key");
    }
    if (answer.status.empty()) {
      const auto decoded_owner = decode_public_key(*owner_key);
      const auto message =
          reserve_message(runtime_->node_id(), runtime_->config().id, *nonce,
                          address, target, *public_key);
      if (!decoded_owner || !message ||
          !verify_ed25519(*decoded_signature, *decoded_owner, *message))
        answer.refuse("401",
                      "the reservation does not verify against the key of " +
                          std::string(address));
    }
    if (answer.status.empty() && !nonce_ok)
      answer.refuse("401", "unknown, used or expired nonce");
    if (answer.status.empty()) {
      const auto chain =
          commissioner_chain(*runtime_, connection, address, target);
      if (!chain)
        return -1;
      if (*chain == CommissionerChain::unregistered)
        answer.refuse("422", "commissioner " + std::string(address) +
                                 " has never registered on this node");
      else if (*chain == CommissionerChain::cycle)
        answer.refuse("422", "commissioner " + std::string(address) + " of " +
                                 target + " would close a commissioner cycle");
    }
    same_reservation = bound && *bound == *public_key && reserved_by &&
                       *reserved_by == address;
    if (answer.status.empty() && !same_reservation) {
      const std::array<std::string_view, 6> history_kinds{
          "lease:",      "lease-gen:", "sub:",
          "agent-meta:", "agent-key:", "agent-reserved-by:"};
      std::vector<std::string> history;
      history.reserve(history_kinds.size());
      for (const auto history_kind : history_kinds)
        history.push_back(runtime_->key(history_kind, target));
      std::vector<std::string_view> watch{"WATCH"};
      for (const auto &key : history)
        watch.push_back(key);
      Reply history_watched = command(connection, watch);
      if (!history_watched.get())
        return -1;
      std::vector<std::string_view> exists{"EXISTS"};
      for (const auto &key : history)
        exists.push_back(key);
      Reply count = command(connection, exists);
      if (!count.get())
        return -1;
      if (count.get()->type != VALKEY_REPLY_INTEGER ||
          count.get()->integer != 0)
        answer.refuse("403",
                      target + " has a lease history or another reservation");
    }
    if (answer.status.empty() && !same_reservation) {
      const std::string reservation_key =
          runtime_->key("reservations:", address);
      Reply reservations_watched =
          command(connection,
                  std::array<std::string_view, 2>{"WATCH", reservation_key});
      if (!reservations_watched.get())
        return -1;
      Reply current = command(
          connection, std::array<std::string_view, 2>{"GET", reservation_key});
      if (!current.get())
        return -1;
      if (const auto encoded = reply_string(current.get()))
        reservations = decode_records(*encoded, 1).value_or(Records{});
      for (auto iterator = reservations.begin();
           iterator != reservations.end();) {
        if (iterator->size() != 1) {
          iterator = reservations.erase(iterator);
          continue;
        }
        const std::string generation_key =
            runtime_->key("lease-gen:", iterator->front());
        const std::string reserved_key =
            runtime_->key("agent-reserved-by:", iterator->front());
        Reply generation_exists =
            command(connection,
                    std::array<std::string_view, 2>{"EXISTS", generation_key});
        Reply recorded = command(
            connection, std::array<std::string_view, 2>{"GET", reserved_key});
        if (!generation_exists.get() || !recorded.get())
          return -1;
        const auto recorded_by = reply_string(recorded.get());
        const bool waiting =
            generation_exists.get()->type == VALKEY_REPLY_INTEGER &&
            generation_exists.get()->integer == 0 && recorded_by &&
            *recorded_by == address;
        if (!waiting)
          iterator = reservations.erase(iterator);
        else
          ++iterator;
      }
      if (reservations.size() >= kReservationMax)
        answer.refuse(
            "403",
            std::string(address) +
                " has 16 reservations waiting for their first lease already");
      else
        reservations.push_back({target});
      reservations_changed = true;
    }
    if (answer.status.empty()) {
      nonce_list.erase(nonce_position);
      answer.fields.push_back({"lease_address", target});
      answer.fields.push_back({"lease_commissioner", std::string(address)});
    }
  } else {
    answer.refuse("400", "not a lease request an agent can make");
  }

  if (answer.status.empty()) {
    answer.status = "ok";
    answer.code = "200";
  }
  const bool ok = answer.status == "ok";
  Transaction transaction(connection);
  if (ok && (kind == "lease_challenge" || kind == "lease_claim" ||
             kind == "lease_reserve")) {
    if (nonce_list.empty())
      transaction.append(std::array<std::string_view, 2>{"DEL", nonces});
    else {
      const std::string encoded = encode_records(nonce_list);
      const std::string nonce_ttl = std::to_string(kNonceTtl.count() * 1000);
      transaction.append(std::array<std::string_view, 5>{"SET", nonces, encoded,
                                                         "PX", nonce_ttl});
    }
  }
  if (ok && kind == "lease_claim") {
    const std::string hash(*entry.text("lease_token_hash"));
    const std::string ttl_text = std::to_string(*ttl);
    const std::string retention_text = std::to_string(*retention);
    const std::string generation_text = std::to_string(next_generation);
    const std::string seen_text = std::to_string(now / 1000);
    if (!bound)
      transaction.append(std::array<std::string_view, 3>{
          "SET", agent_key, *entry.text("lease_key")});
    else if (reserved_by) {
      transaction.append(
          std::array<std::string_view, 3>{"SET", agent_key, *bound});
      transaction.append(
          std::array<std::string_view, 3>{"SET", reserved, *reserved_by});
    }
    if (!lease_reclaimed)
      transaction.append(
          std::array<std::string_view, 3>{"SET", generation, generation_text});
    if (lease_reclaimed)
      transaction.append(std::array<std::string_view, 5>{"SET", lease, hash,
                                                         "PX", ttl_text});
    else
      transaction.append(std::array<std::string_view, 6>{"SET", lease, hash,
                                                         "NX", "PX", ttl_text});
    transaction.append(std::array<std::string_view, 5>{
        "SET", subscription, address, "PX", retention_text});
    transaction.append(std::array<std::string_view, 5>{
        "SET", metadata, metadata_value, "PX", retention_text});
    transaction.append(
        std::array<std::string_view, 3>{"SET", seen, seen_text});
    const std::string user = agent_user_name(*runtime_, address);
    transaction.append(std::array<std::string_view, 3>{"ACL", "DELUSER", user});
    const std::vector<std::string> user_arguments =
        agent_user_arguments(*runtime_, address, hash);
    transaction.append(views(user_arguments));
    transaction.append(std::array<std::string_view, 2>{"DEL", request_stream});
    transaction.append(std::array<std::string_view, 6>{
        "XGROUP", "CREATE", request_stream, "router", "0", "MKSTREAM"});
  } else if (ok && kind == "lease_renew") {
    const std::string ttl_text = std::to_string(*ttl);
    const std::string retention_text = std::to_string(*retention);
    const std::string seen_text = std::to_string(now / 1000);
    transaction.append(
        std::array<std::string_view, 3>{"PEXPIRE", lease, ttl_text});
    transaction.append(std::array<std::string_view, 3>{"PEXPIRE", subscription,
                                                       retention_text});
    transaction.append(
        std::array<std::string_view, 3>{"PEXPIRE", metadata, retention_text});
    transaction.append(
        std::array<std::string_view, 3>{"SET", seen, seen_text});
  } else if (ok && kind == "lease_reserve" && !same_reservation) {
    const std::string reservation_ttl =
        std::to_string(runtime_->config().reservation_ttl.count());
    transaction.append(std::array<std::string_view, 5>{
        "SET", agent_key, *entry.text("lease_key"), "PX", reservation_ttl});
    transaction.append(std::array<std::string_view, 5>{"SET", reserved, address,
                                                       "PX", reservation_ttl});
    if (reservations_changed) {
      const std::string reservation_key =
          runtime_->key("reservations:", address);
      const std::string encoded = encode_records(reservations);
      transaction.append(
          std::array<std::string_view, 3>{"SET", reservation_key, encoded});
    }
  }
  std::vector<std::string> reply_arguments{"XADD",
                                           control,
                                           "*",
                                           "kind",
                                           "lease_reply",
                                           "mid",
                                           "lease-rep:" +
                                               std::string(*request_id),
                                           "lease_req",
                                           std::string(*request_id),
                                           "lease_op",
                                           std::string(operation),
                                           "lease_status",
                                           answer.status,
                                           "lease_code",
                                           answer.code,
                                           "lease_reason",
                                           answer.reason};
  for (const auto &field : answer.fields) {
    reply_arguments.push_back(field.name);
    reply_arguments.push_back(field.value);
  }
  std::vector<std::string_view> reply_views;
  reply_views.reserve(reply_arguments.size());
  for (const auto &argument : reply_arguments)
    reply_views.push_back(argument);
  transaction.append(reply_views);
  if (shared) {
    const std::string response_ttl = std::to_string(kNonceTtl.count() * 1000);
    transaction.append(
        std::array<std::string_view, 3>{"PEXPIRE", control, response_ttl});
  }
  transaction.append(
      std::array<std::string_view, 4>{"XACK", stream, "router", entry.id});
  transaction.append(std::array<std::string_view, 3>{"XDEL", stream, entry.id});
  if (ok && kind == "lease_release") {
    transaction.append(std::array<std::string_view, 2>{"DEL", lease});
    transaction.append(std::array<std::string_view, 2>{"DEL", request_stream});
    const std::string user = agent_user_name(*runtime_, address);
    transaction.append(std::array<std::string_view, 3>{"ACL", "DELUSER", user});
  }
  const std::vector<Reply> results = transaction.execute();
  if (results.empty())
    return -1;
  const valkeyReply *execution = results.back().get();
  if (!execution)
    return -1;
  if (execution->type == VALKEY_REPLY_NIL)
    return 0;
  if (execution->type == VALKEY_REPLY_ERROR) {
    runtime_->log("lease " + std::string(operation) + " " + entry.id +
                  " failed: " + std::string(execution->str, execution->len));
    std::this_thread::sleep_for(1s);
    return 0;
  }
  if (execution->type != VALKEY_REPLY_ARRAY)
    return 0;
  for (std::size_t index = 0; index < execution->elements; ++index) {
    const valkeyReply *result = execution->element[index];
    if (result && result->type == VALKEY_REPLY_ERROR &&
        !std::string_view(result->str, result->len).starts_with("BUSYGROUP")) {
      runtime_->log("lease " + std::string(operation) + " " + entry.id +
                    ": command " + std::to_string(index) +
                    " failed: " + std::string(result->str, result->len));
    }
  }
  if (ok && kind == "lease_claim")
    users_.add_request_address(address);
  if (ok && kind == "lease_release")
    users_.remove_request_address(address);
  runtime_->log("lease " + std::string(operation) + " " + std::string(address) +
                (kind == "lease_reserve" ? " -> " + target : "") + ": " +
                answer.status +
                (answer.reason.empty() ? "" : ": " + answer.reason));
  return 1;
}

void LeaseService::operator()() {
  RebuildSchedule rebuild_schedule;
  auto last_user_sweep = std::chrono::steady_clock::time_point::min();
  ClaimBudget claim_budget;
  const std::string hints = runtime_->key("lease-req");
  const std::string claim_prefix = runtime_->key("lease-req:");
  const std::string request_prefix = runtime_->key("req:");
  const std::string claim_pattern = runtime_->key("lease-req:*");
  AgentRequests agent_requests(*runtime_);
  while (!runtime_->stopping()) {
    Connection connection =
        runtime_->connect_retry(runtime_->config().local, "local (lease)");
    if (!connection)
      return;
    command(*connection.get(), std::array<std::string_view, 3>{
                                   "CLIENT", "SETNAME", "valkey-router-lease"});
    ensure_group(*runtime_, *connection.get(), hints);
    claims_.clear(); // Claim discovery state is reset only on reconnect or
                     // NOGROUP.
    rebuild_schedule.reconnect();
    std::string cursor = "0";
    std::string from_id = "0";
    while (!runtime_->stopping() && connection.get()->err == 0) {
      const auto now = std::chrono::steady_clock::now();
      if (rebuild_schedule.due(now, runtime_->config().sweep_interval)) {
        const int rebuilt = users_.rebuild(*connection.get());
        if (rebuilt < 0)
          break;
        if (rebuilt == 0) {
          std::this_thread::sleep_for(500ms);
          continue;
        }
        rebuild_schedule.completed(now);
      }
      if (last_user_sweep == std::chrono::steady_clock::time_point::min() ||
          now - last_user_sweep >= kExpiredUserSweep) {
        users_.sweep_expired(*connection.get());
        last_user_sweep = now;
        if (connection.get()->err != 0)
          break;
      }

      Reply scan =
          command(*connection.get(),
                  std::array<std::string_view, 6>{
                      "SCAN", cursor, "MATCH", claim_pattern, "COUNT", "100"});
      if (!scan.get())
        break;
      if (scan.get()->type == VALKEY_REPLY_ARRAY && scan.get()->elements == 2 &&
          scan.get()->element[0]->type == VALKEY_REPLY_STRING &&
          scan.get()->element[1]->type == VALKEY_REPLY_ARRAY) {
        cursor.assign(scan.get()->element[0]->str, scan.get()->element[0]->len);
        for (std::size_t index = 0; index < scan.get()->element[1]->elements;
             ++index) {
          const valkeyReply *key = scan.get()->element[1]->element[index];
          const std::string_view key_name(key->str, key->len);
          if (std::strlen(key->str) != key->len)
            command(*connection.get(),
                    std::array<std::string_view, 2>{"DEL", key_name});
          else if (key_name.starts_with(claim_prefix))
            claims_.add(*connection.get(),
                        key_name.substr(claim_prefix.size()));
        }
      }

      std::vector<std::string> streams{hints};
      for (const auto &address : claims_.addresses())
        streams.push_back(runtime_->key("lease-req:", address));
      for (const auto &address : users_.request_addresses())
        streams.push_back(runtime_->key("req:", address));
      std::vector<std::string> arguments{
          "XREADGROUP",
          "GROUP",
          "router",
          "router",
          "COUNT",
          "100",
          "BLOCK",
          std::to_string(
              std::min(runtime_->config().block, kExpiredUserSweep).count()),
          "STREAMS"};
      arguments.insert(arguments.end(), streams.begin(), streams.end());
      for (std::size_t index = 0; index < streams.size(); ++index)
        arguments.push_back(from_id);
      std::vector<std::string_view> argument_views;
      argument_views.reserve(arguments.size());
      for (const auto &argument : arguments)
        argument_views.push_back(argument);
      Reply read = command(*connection.get(), argument_views);
      if (!read.get())
        break;
      if (reply_is_error(read.get())) {
        runtime_->log("XREADGROUP lease requests: " +
                      std::string(read.get()->str, read.get()->len));
        std::this_thread::sleep_for(1s);
        ensure_group(*runtime_, *connection.get(), hints);
        claims_.clear();
        cursor = "0";
        from_id = "0";
        rebuild_schedule.reconnect();
        continue;
      }
      std::size_t total = 0;
      std::vector<std::string> drained;
      bool lost = false;
      if (read.get()->type == VALKEY_REPLY_ARRAY) {
        for (std::size_t stream_index = 0;
             stream_index < read.get()->elements && !lost; ++stream_index) {
          const valkeyReply *stream_reply = read.get()->element[stream_index];
          if (stream_reply->type != VALKEY_REPLY_ARRAY ||
              stream_reply->elements != 2 ||
              stream_reply->element[0]->type != VALKEY_REPLY_STRING)
            continue;
          const std::string_view stream_name(stream_reply->element[0]->str,
                                             stream_reply->element[0]->len);
          const bool is_hints = stream_name == hints;
          const bool is_claim =
              !is_hints && stream_name.starts_with(claim_prefix);
          const std::optional<std::string_view> owner =
              is_hints || is_claim
                  ? std::nullopt
                  : std::optional<std::string_view>(
                        stream_name.substr(request_prefix.size()));
          const std::optional<std::string_view> claim_address =
              is_claim ? std::optional<std::string_view>(
                             stream_name.substr(claim_prefix.size()))
                       : std::nullopt;
          std::vector<Entry> entries;
          try {
            entries = StreamCodec::parse_entry_list(*stream_reply->element[1]);
          } catch (const std::exception &exception) {
            runtime_->log("parsing lease requests: " +
                          std::string(exception.what()));
            lost = true;
            break;
          }
          total += entries.size();
          for (const auto &entry : entries) {
            int result = 1;
            if (entry.gone) {
              result = acknowledge_and_delete(*runtime_, *connection.get(),
                                              stream_name, entry.id)
                           ? 1
                           : -1;
            } else if (is_hints) {
              const auto target = entry.text("to");
              result =
                  target && !claims_.add(*connection.get(), *target)
                      ? -1
                      : (acknowledge_and_delete(*runtime_, *connection.get(),
                                                stream_name, entry.id)
                             ? 1
                             : -1);
            } else {
              if (is_claim)
                claim_budget.consume();
              std::chrono::milliseconds pause{1};
              do {
                const auto kind = entry.text("kind");
                const bool lease_kind =
                    kind &&
                    (*kind == "lease_challenge" || *kind == "lease_claim" ||
                     *kind == "lease_renew" || *kind == "lease_release" ||
                     *kind == "lease_reserve");
                result = is_claim || lease_kind
                             ? dispatch(*connection.get(), stream_name, entry,
                                        owner, claim_address)
                             : agent_requests.dispatch(
                                   *connection.get(), stream_name, entry,
                                   owner.value_or(std::string_view{}));
                if (result == 0 && !runtime_->stopping()) {
                  std::this_thread::sleep_for(pause);
                  pause = std::min(pause * 2, 100ms);
                }
              } while (result == 0 && !runtime_->stopping());
            }
            if (result == -2) {
              runtime_->log("router-lock no longer ours; exiting so that only "
                            "one router runs");
              std::_Exit(3);
            }
            if (result == -1) {
              lost = true;
              break;
            }
          }
          if (is_claim && !entries.empty())
            drained.emplace_back(*claim_address);
        }
      }
      if (!lost)
        for (const auto &address : drained)
          claims_.retire(*connection.get(), address);
      if (lost)
        break;
      if (total == 0)
        from_id = from_id == "0" ? ">" : "0";
    }
  }
}

} // namespace vstreams::router
