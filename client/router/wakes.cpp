#include "wakes.hpp"

#include <valkey/valkey.h>

#include <array>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <stdexcept>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

namespace vstreams::router {
namespace {

constexpr std::size_t kMaximumCommissionerDepth = 64;

Reply command(valkeyContext &connection,
              std::initializer_list<std::string_view> arguments) {
  std::vector<const char *> values;
  std::vector<std::size_t> lengths;
  values.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const auto argument : arguments) {
    values.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  return Reply(static_cast<valkeyReply *>(
      valkeyCommandArgv(&connection, static_cast<int>(values.size()),
                        values.data(), lengths.data())));
}

bool append_command(valkeyContext &connection,
                    std::initializer_list<std::string_view> arguments) {
  std::vector<const char *> values;
  std::vector<std::size_t> lengths;
  values.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const auto argument : arguments) {
    values.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  return valkeyAppendCommandArgv(&connection, static_cast<int>(values.size()),
                                 values.data(), lengths.data()) == VALKEY_OK;
}

Reply next_reply(valkeyContext &connection) {
  valkeyReply *reply = nullptr;
  if (valkeyGetReply(&connection, reinterpret_cast<void **>(&reply)) !=
      VALKEY_OK)
    return {};
  return Reply(reply);
}

bool integer_is(const Reply &reply, long long value) {
  const auto *raw = reply.get();
  return raw && raw->type == VALKEY_REPLY_INTEGER && raw->integer == value;
}

std::optional<std::string> reply_string(const Reply &reply) {
  const auto *raw = reply.get();
  if (!raw || raw->type != VALKEY_REPLY_STRING)
    return std::nullopt;
  return std::string(raw->str, raw->len);
}

std::string metadata_line(std::string_view metadata, std::size_t line) {
  std::size_t begin = 0;
  for (std::size_t current = 0; current < line; ++current) {
    begin = metadata.find('\n', begin);
    if (begin == std::string_view::npos)
      return {};
    ++begin;
  }
  const auto end = metadata.find('\n', begin);
  return std::string(metadata.substr(
      begin, end == std::string_view::npos ? end : end - begin));
}

struct Registration {
  bool registered = false;
  std::string machine;
  std::optional<std::string> commissioner;
};

Registration registration(const Reply &metadata, const Reply &keyed) {
  const auto value = reply_string(metadata);
  if (!value)
    return {};
  Registration result;
  result.registered = true;
  result.machine = metadata_line(*value, 2);
  if (!integer_is(keyed, 1))
    return result;
  std::size_t begin = 0;
  for (int line = 0; line < 6; ++line) {
    begin = value->find('\n', begin);
    if (begin == std::string::npos)
      return result;
    ++begin;
  }
  if (begin < value->size())
    result.commissioner = value->substr(begin);
  return result;
}

std::string random_hex() {
  std::array<unsigned char, 16> bytes{};
  std::ifstream random("/dev/urandom", std::ios::binary);
  if (!random.read(reinterpret_cast<char *>(bytes.data()), bytes.size())) {
    std::fputs("valkey-router: cannot read /dev/urandom\n", stderr);
    std::abort();
  }
  constexpr char hex[] = "0123456789abcdef";
  std::string result(32, '0');
  for (std::size_t i = 0; i < bytes.size(); ++i) {
    result[2 * i] = hex[bytes[i] >> 4];
    result[2 * i + 1] = hex[bytes[i] & 0x0f];
  }
  return result;
}

void append_notice_reply(Runtime &runtime, valkeyContext &connection,
                         std::string_view owner, std::string_view request,
                         std::optional<std::string_view> code,
                         std::string_view reason) {
  const auto control = runtime.key("ctl:", owner);
  if (code) {
    append_command(connection, {"XADD", control, "*", "kind", "wake_reply",
                                "wake_req", request, "wake_status", "refused",
                                "wake_code", *code, "wake_reason", reason});
  } else {
    append_command(connection, {"XADD", control, "*", "kind", "wake_reply",
                                "wake_req", request, "wake_status", "ok"});
  }
}

int finish_request(Runtime &runtime, valkeyContext &connection,
                   std::string_view stream, const Entry &entry,
                   std::size_t queued, std::string_view what) {
  append_command(connection, {"XACK", stream, "router", entry.id});
  append_command(connection, {"XDEL", stream, entry.id});
  append_command(connection, {"EXEC"});
  queued += 2;
  bool aborted = false;
  bool failed = false;
  for (std::size_t index = 0; index < queued + 2; ++index) {
    auto reply = next_reply(connection);
    const auto *raw = reply.get();
    if (!raw)
      throw IoError(std::string("lost connection finishing ") +
                    std::string(what));
    if (index > 0 && index <= queued && raw->type == VALKEY_REPLY_ERROR) {
      runtime.log(std::string(what) + " " + entry.id + ": command " +
                  std::to_string(index - 1) + " not queued: " + raw->str);
    }
    if (index == queued + 1) {
      aborted = raw->type == VALKEY_REPLY_NIL;
      failed = raw->type == VALKEY_REPLY_ERROR;
      if (failed)
        runtime.log(std::string(what) + " " + entry.id +
                    " failed: " + raw->str);
      if (raw->type == VALKEY_REPLY_ARRAY) {
        for (std::size_t command_index = 0; command_index < raw->elements;
             ++command_index) {
          const auto *result = raw->element[command_index];
          if (result->type == VALKEY_REPLY_ERROR) {
            runtime.log(std::string(what) + " " + entry.id + ": command " +
                        std::to_string(command_index) +
                        " failed: " + result->str);
          }
        }
      }
    }
  }
  if (failed)
    std::this_thread::sleep_for(std::chrono::seconds(1));
  return aborted || failed ? 0 : 1;
}

} // namespace

Wakes::Wakes(Runtime &runtime) : runtime_(&runtime) {}

WakeTarget Wakes::resolve(valkeyContext &connection, std::string_view address) {
  std::string current(address);
  std::vector<std::string> chain;
  chain.reserve(kMaximumCommissionerDepth);
  std::unordered_set<std::string> seen;

  while (chain.size() < kMaximumCommissionerDepth &&
         seen.insert(current).second) {
    chain.push_back(current);
    const auto metadata_key = runtime_->key("agent-meta:", current);
    const auto agent_key = runtime_->key("agent-key:", current);
    const auto lease_key = runtime_->key("lease:", current);
    auto metadata = command(connection, {"GET", metadata_key});
    if (!metadata.get())
      throw IoError("lost connection resolving wake metadata");
    auto keyed = command(connection, {"EXISTS", agent_key});
    if (!keyed.get())
      throw IoError("lost connection resolving wake key");
    auto leased = command(connection, {"EXISTS", lease_key});
    if (!leased.get())
      throw IoError("lost connection resolving wake lease");

    const auto registered = registration(metadata, keyed);
    if (!registered.registered)
      return {};
    const bool live = integer_is(leased, 1);
    if (live && chain.size() > 1) {
      const auto &child = chain[chain.size() - 2];
      const auto hold =
          runtime_->config().prefix + "wake-notice:" + current + "," + child;
      auto watched = command(connection, {"WATCH", hold});
      if (!watched.get())
        throw IoError("lost connection watching wake hold");
      auto outstanding = command(connection, {"EXISTS", hold});
      if (!outstanding.get())
        throw IoError("lost connection reading wake hold");
      if (integer_is(outstanding, 1))
        return {};
      return {WakeKind::notice, hold, current, child};
    }
    if (registered.commissioner) {
      current = std::move(*registered.commissioner);
      continue;
    }
    if (live || registered.machine.empty())
      return {};
    return {WakeKind::machine,
            runtime_->key("wake:", registered.machine),
            current,
            {}};
  }
  return {};
}

std::size_t Wakes::append(valkeyContext &connection, const WakeTarget &target,
                          std::string_view recipient,
                          std::optional<std::string_view> reason_message) {
  if (target.kind == WakeKind::machine) {
    if (reason_message) {
      append_command(connection,
                     {"XADD", target.stream, "*", "addr", target.target, "for",
                      recipient, "reason_mid", *reason_message});
    } else {
      append_command(connection,
                     {"XADD", target.stream, "*", "addr", target.target, "for",
                      recipient, "reason", "sweep"});
    }
    return 1;
  }
  if (target.kind != WakeKind::notice)
    return 0;

  const auto id = random_hex();
  const auto id_key = runtime_->key("wake-id:", id);
  const auto control = runtime_->key("ctl:", target.target);
  const auto notice = target.target + "\n" + target.agent;
  append_command(connection, {"SET", target.stream, id, "PX", "60000"});
  append_command(connection, {"SET", id_key, notice, "PX", "60000"});
  append_command(connection, {"XADD", control, "*", "kind", "wake_request",
                              "wake_id", id, "agent_id", target.agent,
                              "reason_msg_id", reason_message.value_or("")});
  return 3;
}

int Wakes::acknowledge_notice(valkeyContext &connection,
                              std::string_view request_stream,
                              const Entry &entry, std::string_view owner) {
  const auto request = entry.text("wake_req");
  const auto id = entry.text("wake_id");
  const auto outcome = entry.text("outcome");
  const auto detail_field = entry.text("detail");
  const auto detail = detail_field.value_or("");
  std::optional<std::string_view> refusal;
  std::string_view code = "400";
  if (!request || request->empty()) {
    refusal = "wake_req missing";
  } else if (!id || id->empty() || id->size() > 64) {
    refusal = "wake_id missing";
  } else if (!outcome || (*outcome != "started" && *outcome != "failed")) {
    code = "422";
    refusal = "wake outcome must be started or failed";
  } else if (detail.size() > 4096) {
    refusal = "detail is at most 4096 bytes";
  }
  if (refusal) {
    append_command(connection, {"MULTI"});
    std::size_t queued = 0;
    if (request && !request->empty()) {
      append_notice_reply(*runtime_, connection, owner, *request, code,
                          *refusal);
      ++queued;
    }
    runtime_->log("wake ack " + entry.id + " of " + std::string(owner) +
                  " refused: " + std::string(*refusal));
    return finish_request(*runtime_, connection, request_stream, entry, queued,
                          "wake ack");
  }

  const auto lock = runtime_->key("router-lock");
  const auto lease = runtime_->key("lease:", owner);
  const auto id_key = runtime_->key("wake-id:", *id);
  const auto metadata_key = runtime_->key("agent-meta:", owner);
  append_command(connection, {"WATCH", lock, lease, id_key, metadata_key});
  append_command(connection, {"GET", lock});
  append_command(connection, {"EXISTS", lease});
  append_command(connection, {"GET", id_key});
  append_command(connection, {"GET", metadata_key});
  std::array<Reply, 5> replies;
  for (auto &reply : replies) {
    reply = next_reply(connection);
    if (!reply.get())
      throw IoError("lost connection validating wake acknowledgement");
  }

  const auto lock_value = reply_string(replies[1]);
  const bool unlocked = !lock_value;
  const bool fenced = lock_value && *lock_value != runtime_->lock_token();
  const bool holds_lease = integer_is(replies[2], 1);
  const auto notice = reply_string(replies[3]);
  const auto metadata = reply_string(replies[4]);
  const auto separator = notice ? notice->find('\n') : std::string::npos;
  const auto issued_to = separator == std::string::npos
                             ? std::string_view{}
                             : std::string_view(*notice).substr(0, separator);
  const auto agent = separator == std::string::npos
                         ? std::string_view{}
                         : std::string_view(*notice).substr(separator + 1);
  const auto machine = metadata ? metadata_line(*metadata, 2) : std::string{};

  if (fenced || unlocked) {
    command(connection, {"UNWATCH"});
    std::this_thread::sleep_for(fenced ? std::chrono::milliseconds(1000)
                                       : std::chrono::milliseconds(100));
    return fenced ? -2 : 0;
  }
  if (!holds_lease) {
    code = "403";
    refusal = "the acker's lease has expired or was released";
  } else if (!notice || separator == std::string::npos) {
    code = "404";
    refusal = "no such wake notice (unknown, acknowledged or older than 60 s)";
  } else if (issued_to != owner) {
    code = "403";
    refusal = "this wake notice was not issued to the acker";
  } else if (machine.empty()) {
    code = "403";
    refusal = "the acker has no machine to record the outcome for";
  }

  if (refusal) {
    command(connection, {"UNWATCH"});
    append_command(connection, {"MULTI"});
    append_notice_reply(*runtime_, connection, owner, *request, code, *refusal);
    runtime_->log("wake ack " + entry.id + " of " + std::string(owner) +
                  " refused: " + std::string(*refusal));
    return finish_request(*runtime_, connection, request_stream, entry, 1,
                          "wake ack");
  }

  const auto outcomes = runtime_->key("wake-outcome:", machine);
  append_command(connection, {"MULTI"});
  append_command(connection,
                 {"XADD", outcomes, "*", "wake", *id, "outcome", *outcome,
                  "detail", detail, "addr", owner, "for", agent});
  append_notice_reply(*runtime_, connection, owner, *request, std::nullopt, {});
  return finish_request(*runtime_, connection, request_stream, entry, 2,
                        "wake ack");
}

} // namespace vstreams::router
