#include "wakes.hpp"

#include "stream.hpp"
#include "sweep.hpp"

#include <valkey/valkey.h>

#include <algorithm>
#include <array>
#include <unordered_set>
#include <utility>
#include <vector>

namespace vstreams::router {
namespace {

constexpr std::size_t kMaximumCommissionerDepth = 64;

} // namespace

namespace wakes_detail {
void require_append_success(int result) {
  if (result != VALKEY_OK)
    throw IoError("lost connection appending wake command");
}

bool valid_machine_outcome(std::string_view outcome) noexcept {
  return outcome == "started" || outcome == "session_busy" ||
         outcome == "invalid_target" || outcome == "launch_failed";
}

std::int64_t busy_delay_seconds(std::size_t attempt) noexcept {
  constexpr std::array<std::int64_t, 5> delays = {300, 600, 1200, 2400, 3600};
  const std::size_t index =
      attempt == 0 ? 0 : std::min(attempt - 1, delays.size() - 1);
  return delays[index];
}

bool should_finalize_launch_failed(std::size_t failures) noexcept {
  return failures >= 3;
}

bool budget_exhausted(std::size_t attempts) noexcept { return attempts >= 6; }

bool append_inside_delivery(WakeKind kind) noexcept {
  return kind == WakeKind::notice;
}

bool queue_after_delivery(WakeKind kind, int delivery_result) noexcept {
  return kind == WakeKind::machine && delivery_result == 1;
}

bool is_notice_outcome(const Entry &entry) noexcept {
  const auto kind = entry.text("kind");
  if (kind && *kind == "notice_outcome")
    return true;
  // Notice outcomes written before the discriminant (the C router, and any
  // entry already in the AOF): wake/outcome/detail/addr/for with the notice
  // vocabulary, and none of the machine outcome's fields.
  const auto wake = entry.get("wake");
  const auto recipient = entry.get("for");
  const auto addr = entry.get("addr");
  const auto outcome = entry.text("outcome");
  return wake && recipient && addr && outcome &&
         (*outcome == "started" || *outcome == "failed") &&
         !entry.get("wake_token") && !entry.get("reason_mid") &&
         !entry.get("attempt") && !entry.get("at");
}

bool valid_notice_outcome(const Entry &entry) noexcept {
  const auto wake = entry.text("wake");
  const auto recipient = entry.text("for");
  const auto addr = entry.text("addr");
  const auto outcome = entry.text("outcome");
  const auto detail = entry.get("detail");
  return wake && !wake->empty() && recipient && !recipient->empty() && addr &&
         !addr->empty() && outcome &&
         (*outcome == "started" || *outcome == "failed") &&
         (!detail || detail->size() <= 4096) && !entry.get("wake_token") &&
         !entry.get("reason_mid") && !entry.get("attempt") && !entry.get("at");
}

struct WakeState {
  std::size_t attempts;
  std::size_t launch_failures;
  std::int64_t next_at;
  std::string last_wake;
};

WakeState decode_state(std::optional<std::string> encoded) {
  WakeState state{0, 0, 0, {}};
  if (!encoded)
    return state;
  const auto records = decode_records(*encoded, 4);
  if (!records || records->size() != 1)
    throw IoError("invalid wake-state record");
  try {
    state.attempts = std::stoull((*records)[0][0]);
    state.launch_failures = std::stoull((*records)[0][1]);
    state.next_at = std::stoll((*records)[0][2]);
    state.last_wake = (*records)[0][3];
  } catch (const std::exception &) {
    throw IoError("invalid wake-state numbers");
  }
  return state;
}

std::string encode_state(const WakeState &state) {
  return encode_records(
      {{std::to_string(state.attempts), std::to_string(state.launch_failures),
        std::to_string(state.next_at), state.last_wake}});
}

bool machine_wake_due(const WakeState &state,
                      std::int64_t now_seconds) noexcept {
  return state.attempts < 6 && state.next_at <= now_seconds &&
         state.last_wake.empty();
}

bool abandoned_pending(std::int64_t idle_milliseconds) noexcept {
  return idle_milliseconds >= 300000;
}

bool current_outcome(const WakeState &state, std::string_view token) noexcept {
  return !token.empty() && state.last_wake == token;
}

std::string wake_state_key(Runtime &runtime, std::string_view reason_message,
                           std::string_view recipient) {
  return runtime.key("wake-state:", std::string(reason_message) + ":" +
                                        std::string(recipient));
}
} // namespace wakes_detail

namespace {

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

void append_command(valkeyContext &connection,
                    std::initializer_list<std::string_view> arguments) {
  std::vector<const char *> values;
  std::vector<std::size_t> lengths;
  values.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const auto argument : arguments) {
    values.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  wakes_detail::require_append_success(
      valkeyAppendCommandArgv(&connection, static_cast<int>(values.size()),
                              values.data(), lengths.data()));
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

} // namespace

Wakes::Wakes(Runtime &runtime) : runtime_(&runtime) {}

WakeTarget Wakes::resolve(valkeyContext &connection, std::string_view address) {
  // The commissioner chain says only where `address` runs: its root is the
  // agent of the session whose process hosts it. A live root is told of
  // `address` itself; the agents between them, live or stopped, have no part.
  std::string current(address);
  std::unordered_set<std::string> seen;

  while (seen.size() < kMaximumCommissionerDepth &&
         seen.insert(current).second) {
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
    if (registered.commissioner) {
      current = std::move(*registered.commissioner);
      continue;
    }
    const bool live = integer_is(leased, 1);
    if (live && current != address) {
      const std::string recipient(address);
      const auto hold = runtime_->config().prefix + "wake-notice:" + current +
                        "," + recipient;
      auto watched = command(connection, {"WATCH", hold});
      if (!watched.get())
        throw IoError("lost connection watching wake hold");
      auto outstanding = command(connection, {"EXISTS", hold});
      if (!outstanding.get())
        throw IoError("lost connection reading wake hold");
      if (integer_is(outstanding, 1))
        return {};
      return {WakeKind::notice, hold, current, recipient};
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

int Wakes::queue_machine_wake(valkeyContext &connection,
                              const WakeTarget &target,
                              std::string_view recipient,
                              std::string_view reason_message,
                              std::int64_t now_seconds) {
  if (target.kind != WakeKind::machine)
    return 0;
  const std::string state =
      wakes_detail::wake_state_key(*runtime_, reason_message, recipient);
  const std::string lease = runtime_->key("lease:", recipient);
  append_command(connection, {"WATCH", state, lease});
  append_command(connection, {"GET", state});
  append_command(connection, {"EXISTS", lease});
  std::array<Reply, 3> replies;
  for (Reply &reply : replies) {
    reply = next_reply(connection);
    if (!reply.get())
      throw IoError("lost connection reading machine wake state");
  }
  if (integer_is(replies[2], 1)) {
    command(connection, {"UNWATCH"});
    return 0;
  }
  auto state_value = reply_string(replies[1]);
  wakes_detail::WakeState wake_state =
      wakes_detail::decode_state(std::move(state_value));
  if (wakes_detail::budget_exhausted(wake_state.attempts)) {
    command(connection, {"UNWATCH"});
    const int finalized =
        finalize_message(*runtime_, connection, reason_message, "undeliverable",
                         "session_busy", now_seconds);
    if (finalized < 0)
      throw IoError("lost connection finalizing exhausted wake budget");
    return 0;
  }
  if (!wakes_detail::machine_wake_due(wake_state, now_seconds)) {
    command(connection, {"UNWATCH"});
    return 0;
  }
  const std::size_t attempt = wake_state.attempts + 1;
  const std::string token = random_hex(16);
  wake_state.attempts = attempt;
  wake_state.last_wake = token;
  append_command(connection, {"MULTI"});
  append_command(
      connection,
      {"SET", state, wakes_detail::encode_state(wake_state), "EX", "604800"});
  append_command(connection,
                 {"XADD", target.stream, "*", "addr", target.target, "for",
                  recipient, "reason_mid", reason_message, "attempt",
                  std::to_string(attempt), "wake_token", token});
  append_command(connection, {"EXEC"});
  std::array<Reply, 4> commit;
  for (std::size_t reply_index = 0; reply_index < commit.size();
       ++reply_index) {
    commit[reply_index] = next_reply(connection);
    if (!commit[reply_index].get())
      throw IoError("lost connection queuing machine wake reply " +
                    std::to_string(reply_index));
  }
  const valkeyReply *execution = commit.back().get();
  if (execution->type == VALKEY_REPLY_NIL)
    return 0;
  if (execution->type != VALKEY_REPLY_ARRAY || execution->elements != 2)
    throw IoError("machine wake transaction failed");
  for (std::size_t index = 0; index < execution->elements; ++index)
    if (execution->element[index]->type == VALKEY_REPLY_ERROR)
      throw IoError("machine wake command failed");
  return 1;
}

int Wakes::consume_machine_outcomes(valkeyContext &connection,
                                    std::int64_t now_seconds) {
  int processed = 0;
  std::string wake_cursor = "0";
  do {
    Reply scan = command(connection, {"SCAN", wake_cursor, "MATCH",
                                      runtime_->key("wake:*"), "COUNT", "100"});
    if (!scan.get())
      throw IoError("lost connection listing machine wake streams");
    valkeyReply *raw = scan.get();
    if (raw->type != VALKEY_REPLY_ARRAY || raw->elements != 2 ||
        raw->element[0]->type != VALKEY_REPLY_STRING ||
        raw->element[1]->type != VALKEY_REPLY_ARRAY)
      throw IoError("invalid SCAN reply listing machine wake streams");
    wake_cursor.assign(raw->element[0]->str, raw->element[0]->len);
    for (std::size_t index = 0; index < raw->element[1]->elements; ++index) {
      valkeyReply *key_reply = raw->element[1]->element[index];
      if (!key_reply || key_reply->type != VALKEY_REPLY_STRING)
        continue;
      const std::string stream(key_reply->str, key_reply->len);
      Reply pending = command(connection, {"XPENDING", stream, "waker", "IDLE",
                                           "300000", "-", "+", "100"});
      if (!pending.get() || pending.get()->type != VALKEY_REPLY_ARRAY)
        continue;
      for (std::size_t pending_index = 0;
           pending_index < pending.get()->elements; ++pending_index) {
        valkeyReply *row = pending.get()->element[pending_index];
        if (!row || row->type != VALKEY_REPLY_ARRAY || row->elements < 1 ||
            row->element[0]->type != VALKEY_REPLY_STRING)
          continue;
        const std::string id(row->element[0]->str, row->element[0]->len);
        Reply range = command(connection, {"XRANGE", stream, id, id});
        if (!range.get())
          throw IoError("lost connection reading abandoned machine wake");
        const std::vector<Entry> entries =
            StreamCodec::parse_entry_list(*range.get());
        if (entries.empty())
          continue;
        const Entry &wake = entries.front();
        const auto recipient = wake.text("for");
        const auto reason_mid = wake.text("reason_mid");
        const auto attempt_field = wake.text("attempt");
        if (!recipient || !reason_mid || !attempt_field)
          continue;
        std::size_t attempt = 0;
        try {
          attempt = std::stoull(std::string(*attempt_field));
        } catch (const std::exception &) {
          continue;
        }
        const bool live =
            integer_is(command(connection,
                               {"EXISTS", runtime_->key("lease:", *recipient)}),
                       1);
        if (wakes_detail::budget_exhausted(attempt) && !live) {
          const int finalized =
              finalize_message(*runtime_, connection, *reason_mid,
                               "undeliverable", "session_busy", now_seconds);
          if (finalized < 0)
            throw IoError("lost connection finalizing abandoned wake budget");
        } else {
          const std::string state =
              wakes_detail::wake_state_key(*runtime_, *reason_mid, *recipient);
          wakes_detail::WakeState wake_state = wakes_detail::decode_state(
              reply_string(command(connection, {"GET", state})));
          wake_state.next_at =
              now_seconds + wakes_detail::busy_delay_seconds(attempt);
          wake_state.last_wake.clear();
          append_command(connection, {"MULTI"});
          append_command(connection,
                         {"SET", state, wakes_detail::encode_state(wake_state),
                          "EX", "604800"});
          append_command(connection, {"XACK", stream, "waker", id});
          append_command(connection, {"EXEC"});
          for (int reply_index = 0; reply_index < 4; ++reply_index)
            if (!next_reply(connection).get())
              throw IoError("lost connection charging abandoned machine wake");
        }
        ++processed;
      }
    }
  } while (wake_cursor != "0");

  std::string cursor = "0";
  do {
    Reply scan =
        command(connection, {"SCAN", cursor, "MATCH",
                             runtime_->key("wake-outcome:*"), "COUNT", "100"});
    if (!scan.get())
      throw IoError("lost connection listing machine wake outcomes");
    valkeyReply *scan_reply = scan.get();
    if (scan_reply->type != VALKEY_REPLY_ARRAY || scan_reply->elements != 2 ||
        scan_reply->element[0]->type != VALKEY_REPLY_STRING ||
        scan_reply->element[1]->type != VALKEY_REPLY_ARRAY)
      throw IoError("invalid SCAN reply listing machine wake outcomes");
    cursor.assign(scan_reply->element[0]->str, scan_reply->element[0]->len);
    valkeyReply *streams = scan_reply->element[1];
    for (std::size_t stream_index = 0; stream_index < streams->elements;
         ++stream_index) {
      valkeyReply *stream_reply = streams->element[stream_index];
      if (!stream_reply || stream_reply->type != VALKEY_REPLY_STRING)
        continue;
      const std::string stream(stream_reply->str, stream_reply->len);
      ensure_group(*runtime_, connection, stream);
      Reply read =
          command(connection, {"XREADGROUP", "GROUP", "router", "router",
                               "COUNT", "100", "STREAMS", stream, "0"});
      if (read.get() && StreamCodec::parse_entries(*read.get()).empty())
        read = command(connection, {"XREADGROUP", "GROUP", "router", "router",
                                    "COUNT", "100", "STREAMS", stream, ">"});
      if (!read.get())
        throw IoError("lost connection reading machine wake outcomes");
      const std::vector<Entry> entries =
          StreamCodec::parse_entries(*read.get());
      for (const Entry &entry : entries) {
        if (wakes_detail::is_notice_outcome(entry)) {
          if (!wakes_detail::valid_notice_outcome(entry))
            runtime_->log("wake notice outcome " + entry.id +
                          " refused: notice outcome fields are invalid (422)");
          Reply acked =
              command(connection, {"XACK", stream, "router", entry.id});
          if (!acked.get() || acked.get()->type == VALKEY_REPLY_ERROR)
            throw IoError("lost connection acknowledging wake notice outcome");
          ++processed;
          continue;
        }
        const auto wake_token = entry.text("wake_token");
        const auto recipient = entry.text("for");
        const auto reason_mid = entry.text("reason_mid");
        const auto attempt_field = entry.text("attempt");
        const auto outcome = entry.text("outcome");
        const auto detail = entry.text("detail");
        const auto at = entry.text("at");
        bool malformed = !wake_token || wake_token->empty() || !recipient ||
                         recipient->empty() || !reason_mid ||
                         reason_mid->empty() || !attempt_field || !outcome ||
                         !at ||
                         !wakes_detail::valid_machine_outcome(*outcome) ||
                         (detail && detail->size() > 4096);
        std::size_t attempt = 0;
        std::int64_t outcome_at = 0;
        try {
          attempt =
              attempt_field ? std::stoull(std::string(*attempt_field)) : 0;
          outcome_at = std::stoll(at ? std::string(*at) : std::string{});
        } catch (const std::exception &) {
          malformed = true;
        }
        if (attempt == 0 || attempt > 6)
          malformed = true;
        if (malformed) {
          runtime_->log("machine wake outcome " + entry.id +
                        " refused: wake outcome fields are invalid (422)");
          acknowledge_and_delete(*runtime_, connection, stream, entry.id);
          ++processed;
          continue;
        }
        const std::string state =
            wakes_detail::wake_state_key(*runtime_, *reason_mid, *recipient);
        const std::string lease = runtime_->key("lease:", *recipient);
        append_command(connection, {"WATCH", state, lease});
        append_command(connection, {"GET", state});
        append_command(connection, {"EXISTS", lease});
        std::array<Reply, 3> state_replies;
        for (Reply &reply : state_replies) {
          reply = next_reply(connection);
          if (!reply.get())
            throw IoError("lost connection validating machine wake outcome");
        }
        const bool live = integer_is(state_replies[2], 1);
        wakes_detail::WakeState wake_state =
            wakes_detail::decode_state(reply_string(state_replies[1]));
        if (!wakes_detail::current_outcome(wake_state, *wake_token)) {
          command(connection, {"UNWATCH"});
          acknowledge_and_delete(*runtime_, connection, stream, entry.id);
          ++processed;
          continue;
        }
        bool terminal = *outcome == "invalid_target";
        std::string_view reason = "invalid_target";
        if (*outcome == "launch_failed") {
          ++wake_state.launch_failures;
          terminal = wakes_detail::should_finalize_launch_failed(
              wake_state.launch_failures);
          reason = "launch_failed";
        }
        if (terminal && !live) {
          command(connection, {"UNWATCH"});
          const int finalized =
              finalize_message(*runtime_, connection, *reason_mid,
                               "undeliverable", reason, now_seconds);
          if (finalized < 0)
            throw IoError("lost connection finalizing wake failure");
          if (!acknowledge_and_delete(*runtime_, connection, stream, entry.id))
            throw IoError(
                "lost connection acknowledging terminal wake outcome");
        } else {
          const std::int64_t next_at =
              *outcome == "session_busy"
                  ? outcome_at + wakes_detail::busy_delay_seconds(attempt)
              : (*outcome == "launch_failed" || *outcome == "started")
                  ? outcome_at + 300
                  : 0;
          wake_state.next_at = next_at;
          wake_state.last_wake.clear();
          append_command(connection, {"MULTI"});
          append_command(connection,
                         {"SET", state, wakes_detail::encode_state(wake_state),
                          "EX", "604800"});
          append_command(connection, {"XACK", stream, "router", entry.id});
          append_command(connection, {"XDEL", stream, entry.id});
          append_command(connection, {"EXEC"});
          Reply execution;
          for (int reply_index = 0; reply_index < 5; ++reply_index) {
            execution = next_reply(connection);
            if (!execution.get())
              throw IoError("lost connection committing machine wake outcome");
          }
          if (execution.get()->type == VALKEY_REPLY_NIL)
            continue;
          if (execution.get()->type != VALKEY_REPLY_ARRAY)
            throw IoError("machine wake outcome transaction failed");
        }
        ++processed;
      }
    }
  } while (cursor != "0");
  return processed;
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

  const auto id = random_hex(16);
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
                 {"XADD", outcomes, "*", "kind", "notice_outcome", "wake", *id,
                  "outcome", *outcome, "detail", detail, "addr", owner, "for",
                  agent});
  append_notice_reply(*runtime_, connection, owner, *request, std::nullopt, {});
  return finish_request(*runtime_, connection, request_stream, entry, 2,
                        "wake ack");
}

} // namespace vstreams::router
