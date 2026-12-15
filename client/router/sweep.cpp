#include "sweep.hpp"

#include "routing.hpp"
#include "stream.hpp"
#include "tests/sweep_phase2_test_api.hpp"
#include "tests/sweep_test_api.hpp"
#include "wakes.hpp"

#include <valkey/valkey.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace vstreams::router {

bool should_finalize_mail(bool recipient_leased) noexcept {
  return !recipient_leased;
}

bool should_emit_receipt(bool is_receipt) noexcept { return !is_receipt; }

bool radio_mirror_decodes(std::string_view encoded) {
  const auto records = vstreams::router::decode_records(encoded, 6);
  return records && records->size() == 1;
}

bool sweep_wake_inside_transaction(WakeKind kind) noexcept {
  return kind == WakeKind::notice;
}

bool sweep_queue_machine_after_transaction(
    WakeKind kind, bool transaction_committed) noexcept {
  return kind == WakeKind::machine && transaction_committed;
}

std::string lazy_message_state(const Entry &entry, std::string_view recipient) {
  const auto sender = entry.get("from").value_or(std::string_view{});
  const auto source = entry.get("radio_src").value_or(std::string_view{});
  const auto source_sender =
      entry.get("radio_source_sender").value_or(std::string_view{});
  return vstreams::router::encode_records(Records{
      {std::string(sender), std::string(recipient), entry.id, "pending", "", "",
       std::to_string(StreamCodec::id_milliseconds(entry.id) / 1000),
       std::string(source), std::string(source_sender)}});
}

bool should_archive_keyless(const KeylessArchiveFacts &facts) noexcept {
  return facts.keyless && !facts.leased && facts.stale &&
         !facts.commissions_child && !facts.has_wakes &&
         !facts.has_pending_mail;
}

std::int64_t sweep_atoll(std::string_view text) {
  std::string copy(text);
  return std::atoll(copy.c_str());
}

std::int64_t sweep_retention_cutoff(std::int64_t now,
                                    std::chrono::milliseconds retention) {
  return now - retention.count();
}

const std::array<SweepStep, 7> &sweep_schedule() {
  static const std::array<SweepStep, 7> schedule{
      SweepStep::links,   SweepStep::mailboxes,     SweepStep::wakes,
      SweepStep::radio,   SweepStep::registrations, SweepStep::memory,
      SweepStep::wake_log};
  return schedule;
}

namespace {

using Clock = std::chrono::system_clock;
using Milliseconds = std::chrono::milliseconds;
using ScanCallback = std::function<void(valkeyContext &, std::string_view)>;
using Record = std::vector<std::string>;
using Records = std::vector<Record>;

struct SweepRoundState {
  std::int64_t retention_cutoff = 0;
  int woken = 0;
  bool scans_ok = true;
};

thread_local SweepRoundState *current_round = nullptr;

class CurrentRoundScope {
public:
  explicit CurrentRoundScope(SweepRoundState &round) noexcept {
    current_round = &round;
  }
  ~CurrentRoundScope() { current_round = nullptr; }
  CurrentRoundScope(const CurrentRoundScope &) = delete;
  CurrentRoundScope &operator=(const CurrentRoundScope &) = delete;
};

constexpr std::size_t kRadioSubsFields = 6;
constexpr std::size_t kRadioMineFields = 6;
constexpr std::size_t kRadioActive = 3;
constexpr std::size_t kRadioInactiveAt = 4;
constexpr std::size_t kRadioMineId = 0;
constexpr std::size_t kRadioMineExpired = 5;
constexpr auto kAlertPeriod = std::chrono::minutes(10);

std::int64_t sweep_now_milliseconds() {
  return std::chrono::duration_cast<Milliseconds>(
             Clock::now().time_since_epoch())
      .count();
}

void sleep_stoppable(Runtime &runtime, Milliseconds duration) {
  for (Milliseconds waited{0}; waited < duration && !runtime.stopping();
       waited += Milliseconds{100}) {
    std::this_thread::sleep_for(Milliseconds{100});
  }
}

Reply command(valkeyContext &connection, const char *format) {
  return Reply(static_cast<valkeyReply *>(valkeyCommand(&connection, format)));
}

template <typename... Args>
Reply command(valkeyContext &connection, const char *format, Args &&...args) {
  return Reply(static_cast<valkeyReply *>(
      valkeyCommand(&connection, format, std::forward<Args>(args)...)));
}

bool scan_keys(Runtime &runtime, valkeyContext &connection,
               std::string_view pattern, const ScanCallback &callback) {
  std::string cursor = "0";
  do {
    Reply reply = command(connection, "SCAN %s MATCH %s COUNT 1000",
                          cursor.c_str(), std::string(pattern).c_str());
    valkeyReply *raw = reply.get();
    if (!raw)
      return false;
    if (raw->type != VALKEY_REPLY_ARRAY || raw->elements != 2 ||
        raw->element[0]->type != VALKEY_REPLY_STRING ||
        raw->element[1]->type != VALKEY_REPLY_ARRAY) {
      return true;
    }
    cursor.assign(raw->element[0]->str, raw->element[0]->len);
    for (std::size_t index = 0; index < raw->element[1]->elements; ++index) {
      valkeyReply *key = raw->element[1]->element[index];
      if (key->type == VALKEY_REPLY_STRING)
        callback(connection, {key->str, key->len});
    }
  } while (cursor != "0" && !runtime.stopping());
  return true;
}

void alert(Runtime &runtime, std::int64_t &last, std::string message) {
  const std::int64_t now = sweep_now_milliseconds();
  if (now - last < kAlertPeriod.count())
    return;
  last = now;
  runtime.log("ALERT " + std::move(message));
}

bool decode_records(std::string_view encoded, std::size_t fields,
                    Records &records) {
  std::vector<std::string> values;
  std::size_t position = 0;
  while (position < encoded.size()) {
    const std::size_t start = position;
    std::size_t length = 0;
    while (position < encoded.size() && encoded[position] >= '0' &&
           encoded[position] <= '9') {
      const unsigned digit = static_cast<unsigned>(encoded[position++] - '0');
      if (length > (encoded.size() - digit) / 10)
        return false;
      length = length * 10 + digit;
    }
    if (position == start || position >= encoded.size() ||
        encoded[position] != ':' || length >= encoded.size() - position ||
        encoded.size() - position - 1 < length + 1 ||
        encoded[position + 1 + length] != ',') {
      return false;
    }
    values.emplace_back(encoded.substr(position + 1, length));
    position += length + 2;
  }
  if (values.size() % fields != 0)
    return false;
  Records decoded;
  decoded.reserve(values.size() / fields);
  for (std::size_t offset = 0; offset < values.size(); offset += fields) {
    decoded.emplace_back(
        std::make_move_iterator(values.begin() +
                                static_cast<std::ptrdiff_t>(offset)),
        std::make_move_iterator(values.begin() +
                                static_cast<std::ptrdiff_t>(offset + fields)));
  }
  records = std::move(decoded);
  return true;
}

std::string encode_records(const Records &records) {
  std::string encoded;
  for (const Record &record : records) {
    for (const std::string &value : record) {
      encoded += std::to_string(value.size());
      encoded.push_back(':');
      encoded += value;
      encoded.push_back(',');
    }
  }
  return encoded;
}

std::optional<Entry> oldest_mailbox_entry(valkeyContext &connection,
                                          std::string_view mailbox) {
  Reply oldest = command(connection, "XRANGE %s - + COUNT 1",
                         std::string(mailbox).c_str());
  if (!oldest.get() || oldest.get()->type != VALKEY_REPLY_ARRAY ||
      oldest.get()->elements != 1 ||
      oldest.get()->element[0]->type != VALKEY_REPLY_ARRAY ||
      oldest.get()->element[0]->elements == 0 ||
      oldest.get()->element[0]->element[0]->type != VALKEY_REPLY_STRING)
    return std::nullopt;
  std::vector<Entry> entries = StreamCodec::parse_entry_list(*oldest.get());
  if (entries.size() != 1)
    return std::nullopt;
  return std::move(entries.front());
}

bool mailbox_needs_reader(valkeyContext &connection, std::string_view mailbox) {
  Reply length = command(connection, "XLEN %s", std::string(mailbox).c_str());
  if (!length.get() || length.get()->type != VALKEY_REPLY_INTEGER ||
      length.get()->integer == 0)
    return false;

  Reply groups =
      command(connection, "XINFO GROUPS %s", std::string(mailbox).c_str());
  if (!groups.get() || groups.get()->type != VALKEY_REPLY_ARRAY)
    return false;
  if (groups.get()->elements == 0)
    return true;
  for (std::size_t group_index = 0; group_index < groups.get()->elements;
       ++group_index) {
    valkeyReply *group = groups.get()->element[group_index];
    if (group->type != VALKEY_REPLY_ARRAY)
      continue;
    for (std::size_t index = 0; index + 1 < group->elements; index += 2) {
      valkeyReply *field = group->element[index];
      valkeyReply *value = group->element[index + 1];
      if (field->type != VALKEY_REPLY_STRING)
        continue;
      const std::string_view name(field->str, field->len);
      if (name == "pending" && value->type == VALKEY_REPLY_INTEGER &&
          value->integer > 0)
        return true;
      if (name == "lag" &&
          (value->type == VALKEY_REPLY_NIL ||
           (value->type == VALKEY_REPLY_INTEGER && value->integer > 0))) {
        return true;
      }
    }
  }
  return false;
}

bool get_replies(valkeyContext &connection, std::span<Reply> replies) {
  for (Reply &reply : replies) {
    valkeyReply *raw = nullptr;
    if (valkeyGetReply(&connection, reinterpret_cast<void **>(&raw)) !=
        VALKEY_OK)
      return false;
    reply = Reply(raw);
  }
  return true;
}

std::optional<std::string_view>
group_last_delivered(const valkeyReply &groups) {
  if (groups.type != VALKEY_REPLY_ARRAY)
    return std::nullopt;
  for (std::size_t group_index = 0; group_index < groups.elements;
       ++group_index) {
    valkeyReply *group = groups.element[group_index];
    if (group->type != VALKEY_REPLY_ARRAY)
      continue;
    bool agent = false;
    std::optional<std::string_view> last;
    for (std::size_t index = 0; index + 1 < group->elements; index += 2) {
      valkeyReply *field = group->element[index];
      valkeyReply *value = group->element[index + 1];
      if (field->type != VALKEY_REPLY_STRING)
        continue;
      const std::string_view name(field->str, field->len);
      if (name == "name" && value->type == VALKEY_REPLY_STRING &&
          std::string_view(value->str, value->len) == "agent") {
        agent = true;
      } else if (name == "last-delivered-id" &&
                 value->type == VALKEY_REPLY_STRING) {
        last = std::string_view(value->str, value->len);
      }
    }
    if (agent)
      return last;
  }
  return std::nullopt;
}

bool pending_contains(const valkeyReply &pending, std::string_view id) {
  if (pending.type != VALKEY_REPLY_ARRAY)
    return false;
  for (std::size_t index = 0; index < pending.elements; ++index) {
    valkeyReply *item = pending.element[index];
    if (item->type == VALKEY_REPLY_ARRAY && item->elements > 0 &&
        item->element[0]->type == VALKEY_REPLY_STRING &&
        std::string_view(item->element[0]->str, item->element[0]->len) == id) {
      return true;
    }
  }
  return false;
}

bool append_arguments(valkeyContext &connection,
                      const std::vector<std::string> &arguments) {
  std::vector<const char *> argv;
  std::vector<std::size_t> lengths;
  argv.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const std::string &argument : arguments) {
    argv.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  return valkeyAppendCommandArgv(&connection, static_cast<int>(argv.size()),
                                 argv.data(), lengths.data()) == VALKEY_OK;
}

void append_argv(valkeyContext &connection,
                 const std::vector<std::string> &arguments) {
  std::vector<const char *> argv;
  std::vector<std::size_t> lengths;
  argv.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const std::string &argument : arguments) {
    argv.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  valkeyAppendCommandArgv(&connection, static_cast<int>(argv.size()),
                          argv.data(), lengths.data());
}

std::string json_escape(std::string_view value) {
  constexpr char digits[] = "0123456789abcdef";
  std::string escaped;
  for (const unsigned char byte : value) {
    switch (byte) {
    case '"':
      escaped += "\\\"";
      break;
    case '\\':
      escaped += "\\\\";
      break;
    case '\b':
      escaped += "\\b";
      break;
    case '\f':
      escaped += "\\f";
      break;
    case '\n':
      escaped += "\\n";
      break;
    case '\r':
      escaped += "\\r";
      break;
    case '\t':
      escaped += "\\t";
      break;
    default:
      if (byte < 0x20) {
        escaped += "\\u00";
        escaped.push_back(digits[byte >> 4]);
        escaped.push_back(digits[byte & 0x0f]);
      } else {
        escaped.push_back(static_cast<char>(byte));
      }
    }
  }
  return escaped;
}

void sweep_radio_copies(Runtime &runtime, valkeyContext &connection,
                        std::string_view mailbox) {
  const std::string address(mailbox.substr(runtime.config().prefix.size() + 5));
  const std::string mirror = runtime.key("radio-mine:", address);
  const std::int64_t now = sweep_now_milliseconds();

  for (int attempt = 0; attempt < 5; ++attempt) {
    valkeyAppendCommand(&connection, "WATCH %s %s",
                        std::string(mailbox).c_str(), mirror.c_str());
    valkeyAppendCommand(&connection, "XRANGE %s - +",
                        std::string(mailbox).c_str());
    valkeyAppendCommand(&connection, "XINFO GROUPS %s",
                        std::string(mailbox).c_str());
    valkeyAppendCommand(&connection, "XPENDING %s agent - + %lld",
                        std::string(mailbox).c_str(),
                        std::numeric_limits<long long>::max());
    valkeyAppendCommand(&connection, "GET %s", mirror.c_str());
    std::array<Reply, 5> replies;
    if (!get_replies(connection, replies))
      break;

    valkeyReply *range = replies[1].get();
    if (!range || range->type != VALKEY_REPLY_ARRAY) {
      command(connection, "UNWATCH");
      break;
    }
    std::vector<Entry> entries = StreamCodec::parse_entry_list(*range);
    if (!replies[2].get() || !replies[3].get() || !replies[4].get())
      break;
    const auto last_delivered = group_last_delivered(*replies[2].get());
    Records records;
    const bool have_mirror =
        replies[4].get() && replies[4].get()->type == VALKEY_REPLY_STRING &&
        decode_records({replies[4].get()->str, replies[4].get()->len},
                       kRadioMineFields, records);
    std::vector<std::string> remove{"XDEL", std::string(mailbox)};
    std::vector<std::string> acknowledge{"XACK", std::string(mailbox), "agent"};
    int expired = 0;
    for (const Entry &entry : entries) {
      const auto expires_text = entry.get("radio_expires");
      const auto subscription = entry.get("radio_sub");
      if (!expires_text || !subscription || sweep_atoll(*expires_text) > now)
        continue;
      remove.push_back(entry.id);
      bool unacknowledged =
          !last_delivered ||
          StreamCodec::compare_ids(entry.id, *last_delivered) > 0;
      if (!unacknowledged && pending_contains(*replies[3].get(), entry.id)) {
        unacknowledged = true;
        acknowledge.push_back(entry.id);
      }
      if (unacknowledged && have_mirror) {
        for (Record &record : records) {
          if (record[kRadioMineId] == *subscription) {
            const std::int64_t count = sweep_atoll(record[kRadioMineExpired]);
            record[kRadioMineExpired] = std::to_string(count + 1);
          }
        }
      }
      expired += unacknowledged ? 1 : 0;
    }

    if (remove.size() == 2) {
      command(connection, "UNWATCH");
      break;
    }
    int queued = 1;
    valkeyAppendCommand(&connection, "MULTI");
    append_argv(connection, remove);
    if (acknowledge.size() > 3) {
      append_argv(connection, acknowledge);
      ++queued;
    }
    if (have_mirror) {
      const std::string encoded = encode_records(records);
      valkeyAppendCommand(&connection, "SET %s %b", mirror.c_str(),
                          encoded.data(), encoded.size());
      ++queued;
    }
    valkeyAppendCommand(&connection, "EXEC");
    std::vector<Reply> transaction_replies(
        static_cast<std::size_t>(queued + 2));
    const bool replies_complete = get_replies(connection, transaction_replies);
    const bool aborted =
        replies_complete && transaction_replies.back().get() &&
        transaction_replies.back().get()->type == VALKEY_REPLY_NIL;
    if (!aborted) {
      runtime.log("expired " + std::to_string(remove.size() - 2) +
                  " radio copies in " + std::string(mailbox) + " (" +
                  std::to_string(expired) + " unacknowledged)");
      break;
    }
  }
}

void sweep_radio_records(Runtime &runtime, valkeyContext &connection,
                         std::string_view key, bool subscriptions) {
  const std::size_t fields =
      subscriptions ? kRadioSubsFields : kRadioMineFields;
  const std::int64_t cutoff =
      sweep_now_milliseconds() - runtime.config().radio_tombstone.count();
  const std::string active_key =
      subscriptions
          ? runtime.key("radio-on:",
                        key.substr(runtime.config().prefix.size() + 11))
          : std::string{};
  valkeyAppendCommand(&connection, "WATCH %s", std::string(key).c_str());
  valkeyAppendCommand(&connection, "GET %s", std::string(key).c_str());
  std::array<Reply, 2> replies;
  if (!get_replies(connection, replies))
    return;

  valkeyReply *value = replies[1].get();
  Records records;
  int retired = 0;
  bool any_active = false;
  if (value->type == VALKEY_REPLY_STRING &&
      decode_records({value->str, value->len}, fields, records)) {
    for (auto iterator = records.rbegin(); iterator != records.rend();) {
      if ((*iterator)[kRadioActive] == "1") {
        any_active = true;
        ++iterator;
      } else if (sweep_atoll((*iterator)[kRadioInactiveAt]) <= cutoff) {
        iterator =
            decltype(iterator)(records.erase(std::next(iterator).base()));
        ++retired;
      } else {
        ++iterator;
      }
    }
  }
  if (retired == 0) {
    command(connection, "UNWATCH");
    return;
  }

  const std::string encoded = encode_records(records);
  valkeyAppendCommand(&connection, "MULTI");
  if (records.empty())
    valkeyAppendCommand(&connection, "DEL %s", std::string(key).c_str());
  else
    valkeyAppendCommand(&connection, "SET %s %b", std::string(key).c_str(),
                        encoded.data(), encoded.size());
  if (subscriptions) {
    if (any_active)
      valkeyAppendCommand(&connection, "SET %s 1", active_key.c_str());
    else
      valkeyAppendCommand(&connection, "DEL %s", active_key.c_str());
  }
  valkeyAppendCommand(&connection, "EXEC");
  std::vector<Reply> transaction_replies(subscriptions ? 4 : 3);
  get_replies(connection, transaction_replies);
  runtime.log("retired " + std::to_string(retired) +
              " inactive radio subscription(s) in " + std::string(key));
}

void trim_stream(valkeyContext &connection, std::string_view key,
                 std::int64_t cutoff) {
  command(connection, "XTRIM %s MINID %lld-0", std::string(key).c_str(),
          static_cast<long long>(cutoff));
}

int finalize_message_impl(Runtime &runtime, valkeyContext &connection,
                          std::string_view msg_id, std::string_view outcome,
                          std::string_view reason, std::int64_t now_seconds,
                          bool honor_live_lease,
                          std::string_view delete_stream = {},
                          std::string_view delete_id = {}, int retries = 5);

bool expire_mailbox(Runtime &runtime, valkeyContext &connection,
                    std::string_view mailbox, std::int64_t cutoff) {
  for (;;) {
    Reply expired =
        command(connection, "XRANGE %s - (%lld-0 COUNT 100",
                std::string(mailbox).c_str(), static_cast<long long>(cutoff));
    if (!expired.get())
      return false;
    if (expired.get()->type != VALKEY_REPLY_ARRAY)
      return true;
    std::vector<Entry> entries = StreamCodec::parse_entry_list(*expired.get());
    std::size_t removed = 0;
    for (const Entry &entry : entries) {
      const auto message_id = entry.get("mid");
      if (!message_id)
        continue;
      const int finalized = finalize_message_impl(
          runtime, connection, *message_id, "expired", "retention_expired",
          sweep_now_milliseconds() / 1000, false, mailbox, entry.id);
      if (finalized < 0)
        return false;
      if (finalized == 0) {
        Reply deleted = command(connection, "XDEL %s %s",
                                std::string(mailbox).c_str(), entry.id.c_str());
        if (!deleted.get())
          return false;
      }
      ++removed;
    }
    if (entries.size() < 100 || removed == 0)
      return true;
  }
}

int finalize_message_impl(Runtime &runtime, valkeyContext &connection,
                          std::string_view msg_id, std::string_view outcome,
                          std::string_view reason, std::int64_t now_seconds,
                          bool honor_live_lease, std::string_view delete_stream,
                          std::string_view delete_id, int retries) {
  const std::string state = runtime.key("message-state:", msg_id);
  valkeyAppendCommand(&connection, "WATCH %s", state.c_str());
  valkeyAppendCommand(&connection, "GET %s", state.c_str());
  std::array<Reply, 2> replies;
  if (!get_replies(connection, replies))
    return -1;
  valkeyReply *value = replies[1].get();
  if (!value || value->type == VALKEY_REPLY_NIL) {
    command(connection, "UNWATCH");
    return 0;
  }
  if (value->type != VALKEY_REPLY_STRING) {
    command(connection, "UNWATCH");
    return 0;
  }
  auto decoded = vstreams::router::decode_records(
      std::string_view(value->str, value->len), 9);
  if (!decoded || decoded->size() != 1) {
    command(connection, "UNWATCH");
    return 0;
  }
  std::vector<std::string> &fields = decoded->front();
  constexpr std::size_t sender_field = 0;
  constexpr std::size_t recipient_field = 1;
  constexpr std::size_t outcome_field = 3;
  constexpr std::size_t reason_field = 4;
  constexpr std::size_t final_at_field = 5;
  constexpr std::size_t source_id_field = 7;
  constexpr std::size_t source_sender_field = 8;
  if (fields[outcome_field] != "pending") {
    command(connection, "UNWATCH");
    return 0;
  }

  bool recipient_leased = false;
  if (honor_live_lease) {
    const std::string lease = runtime.key("lease:", fields[recipient_field]);
    valkeyAppendCommand(&connection, "WATCH %s", lease.c_str());
    valkeyAppendCommand(&connection, "EXISTS %s", lease.c_str());
    std::array<Reply, 2> lease_replies;
    if (!get_replies(connection, lease_replies))
      return -1;
    valkeyReply *live = lease_replies[1].get();
    recipient_leased =
        live && live->type == VALKEY_REPLY_INTEGER && live->integer == 1;
  }
  const bool is_receipt = msg_id.starts_with("receipt:");
  if (honor_live_lease && !should_finalize_mail(recipient_leased)) {
    command(connection, "UNWATCH");
    return 0;
  }

  fields[outcome_field] = outcome;
  fields[reason_field] = reason;
  fields[final_at_field] = std::to_string(now_seconds);
  const std::string encoded = vstreams::router::encode_records(*decoded);
  const std::string_view original_id =
      fields[source_id_field].empty() ? msg_id : fields[source_id_field];
  const std::string_view original_sender = fields[source_sender_field].empty()
                                               ? fields[sender_field]
                                               : fields[source_sender_field];
  const std::string mailbox = runtime.key("mbox:", original_sender);
  const std::string receipt_mid = "receipt:" + std::string(msg_id);
  const std::string payload = "{\"kind\":\"system_receipt\",\"msg_id\":\"" +
                              json_escape(original_id) + "\",\"outcome\":\"" +
                              json_escape(outcome) + "\",\"reason\":\"" +
                              json_escape(reason) + "\"}";
  std::vector<std::string> receipt{"XADD",
                                   mailbox,
                                   "*",
                                   "kind",
                                   "system_receipt",
                                   "mid",
                                   receipt_mid,
                                   "from",
                                   "system",
                                   "from_machine",
                                   "gateway",
                                   "from_session_id",
                                   "",
                                   "from_pid",
                                   "0",
                                   "from_incarnation",
                                   "",
                                   "from_name",
                                   "agent_mail",
                                   "to",
                                   std::string(original_sender),
                                   "payload",
                                   payload,
                                   "summary",
                                   "",
                                   "sent_at",
                                   ""};

  if (valkeyAppendCommand(&connection, "MULTI") != VALKEY_OK)
    return -1;
  if (valkeyAppendCommand(&connection, "SET %s %b EX 2592000", state.c_str(),
                          encoded.data(), encoded.size()) != VALKEY_OK)
    return -1;
  if (outcome != "acked" && should_emit_receipt(is_receipt) &&
      !append_arguments(connection, receipt))
    return -1;
  const bool delete_queued = !delete_stream.empty() && !delete_id.empty();
  if (delete_queued &&
      valkeyAppendCommand(&connection, "XDEL %b %b", delete_stream.data(),
                          delete_stream.size(), delete_id.data(),
                          delete_id.size()) != VALKEY_OK)
    return -1;
  if (valkeyAppendCommand(&connection, "EXEC") != VALKEY_OK)
    return -1;
  const bool receipt_queued =
      outcome != "acked" && should_emit_receipt(is_receipt);
  const std::size_t queued = 1 + static_cast<std::size_t>(receipt_queued) +
                             static_cast<std::size_t>(delete_queued);
  std::vector<Reply> transaction(queued + 2);
  if (!get_replies(connection, transaction))
    return -1;
  valkeyReply *executed = transaction.back().get();
  if (!executed)
    return -1;
  if (executed->type == VALKEY_REPLY_NIL) {
    if (retries <= 1)
      return -1;
    return finalize_message_impl(runtime, connection, msg_id, outcome, reason,
                                 now_seconds, honor_live_lease, delete_stream,
                                 delete_id, retries - 1);
  }
  if (executed->type != VALKEY_REPLY_ARRAY)
    return -1;
  return 1;
}

} // namespace

int finalize_message(Runtime &runtime, valkeyContext &connection,
                     std::string_view msg_id, std::string_view outcome,
                     std::string_view reason, std::int64_t now_seconds) {
  return finalize_message_impl(runtime, connection, msg_id, outcome, reason,
                               now_seconds, true, {}, {}, 5);
}

LockKeeper::LockKeeper(Runtime &runtime) : runtime_(&runtime) {}

void LockKeeper::operator()() {
  Connection connection = runtime_->take_lock_connection();
  const std::string lock = runtime_->key("router-lock");
  const std::string token(runtime_->lock_token());
  while (!runtime_->stopping()) {
    sleep_stoppable(*runtime_, runtime_->config().lock_ttl / 3);
    if (runtime_->stopping())
      break;
    Reply reply;
    if (connection) {
      reply =
          command(*connection.get(), "SET %s %s PX %lld IFEQ %s", lock.c_str(),
                  token.c_str(),
                  static_cast<long long>(runtime_->config().lock_ttl.count()),
                  token.c_str());
    }
    if (!reply.get()) {
      connection = Connection{};
      connection =
          runtime_->connect_retry(runtime_->config().local, "local (lock)");
      if (!connection)
        break;
      reply =
          command(*connection.get(), "SET %s %s PX %lld IFEQ %s", lock.c_str(),
                  token.c_str(),
                  static_cast<long long>(runtime_->config().lock_ttl.count()),
                  token.c_str());
      if (!reply.get())
        continue;
    }
    if (reply.get()->type == VALKEY_REPLY_ERROR) {
      runtime_->log("renewing router-lock: " +
                    std::string(reply.get()->str, reply.get()->len));
      continue;
    }
    bool lost = reply.get()->type != VALKEY_REPLY_STATUS;
    reply = Reply{};
    if (lost) {
      reply =
          command(*connection.get(), "SET %s %s NX PX %lld", lock.c_str(),
                  token.c_str(),
                  static_cast<long long>(runtime_->config().lock_ttl.count()));
      if (!reply.get())
        continue;
      if (reply.get()->type == VALKEY_REPLY_ERROR) {
        runtime_->log("re-taking router-lock: " +
                      std::string(reply.get()->str, reply.get()->len));
        continue;
      }
      lost = reply.get()->type != VALKEY_REPLY_STATUS;
    }
    if (lost) {
      runtime_->log("lost router-lock; exiting so that only one router runs");
      std::_Exit(3);
    }
  }
}

Sweeper::Sweeper(Runtime &runtime) : runtime_(&runtime) {}

void Sweeper::sweep_links(valkeyContext &connection) {
  const auto sweep = [this](valkeyContext &current, std::string_view stream) {
    const std::int64_t cutoff =
        sweep_now_milliseconds() -
        (runtime_->config().retention - runtime_->config().expire_margin)
            .count();
    for (;;) {
      Reply expired =
          command(current, "XRANGE %s - (%lld-0 COUNT 100",
                  std::string(stream).c_str(), static_cast<long long>(cutoff));
      if (!expired.get())
        return;
      if (expired.get()->type != VALKEY_REPLY_ARRAY)
        break;
      std::vector<Entry> entries =
          StreamCodec::parse_entry_list(*expired.get());
      for (const Entry &entry : entries) {
        const auto message_id = entry.get("mid");
        if (message_id) {
          const int finalized = finalize_message_impl(
              *runtime_, current, *message_id, "expired", "retention_expired",
              sweep_now_milliseconds() / 1000, false);
          if (finalized < 0)
            return;
        }
        if (!dead_letter(*runtime_, current, stream, entry, "expired"))
          return;
      }
      if (entries.size() < 100)
        break;
    }
    Reply oldest =
        command(current, "XRANGE %s - + COUNT 1", std::string(stream).c_str());
    if (oldest.get() && oldest.get()->type == VALKEY_REPLY_ARRAY &&
        oldest.get()->elements == 1) {
      const valkeyReply *id = oldest.get()->element[0]->element[0];
      const std::int64_t age =
          sweep_now_milliseconds() -
          static_cast<std::int64_t>(
              StreamCodec::id_milliseconds({id->str, id->len}));
      static std::int64_t last_link_alert = 0;
      if (age > runtime_->config().alert_age.count()) {
        alert(*runtime_, last_link_alert,
              std::string(stream) + ": oldest entry is " +
                  std::to_string(age / 1000) + " s old");
      }
    }
  };
  sweep(connection, runtime_->key("outbox"));
  current_round->scans_ok &=
      scan_keys(*runtime_, connection, runtime_->key("down:*"), sweep);
}

void Sweeper::sweep_mailboxes(valkeyContext &connection) {
  Wakes wakes(*runtime_);
  current_round->scans_ok &= scan_keys(
      *runtime_, connection, runtime_->key("sub:*"),
      [&](valkeyContext &current, std::string_view subscription) {
        const std::string address(
            subscription.substr(runtime_->config().prefix.size() + 4));
        const std::string lease = runtime_->key("lease:", address);
        const std::string mailbox = runtime_->key("mbox:", address);
        Reply exists = command(current, "EXISTS %s", lease.c_str());
        const bool leased = exists.get() &&
                            exists.get()->type == VALKEY_REPLY_INTEGER &&
                            exists.get()->integer == 1;
        if (leased || !mailbox_needs_reader(current, mailbox))
          return;
        WakeTarget target;
        try {
          target = wakes.resolve(current, address);
        } catch (const IoError &) {
          return;
        }
        if (target.kind == WakeKind::none) {
          command(current, "UNWATCH");
          return;
        }
        if (sweep_wake_inside_transaction(target.kind)) {
          valkeyAppendCommand(&current, "MULTI");
          const std::size_t count =
              wakes.append(current, target, address, std::nullopt);
          valkeyAppendCommand(&current, "EXEC");
          std::vector<Reply> replies(count + 2);
          if (get_replies(current, replies) && replies.back().get() &&
              replies.back().get()->type == VALKEY_REPLY_ARRAY)
            ++current_round->woken;
          return;
        }
        const auto entry = oldest_mailbox_entry(current, mailbox);
        if (!entry)
          return;
        const auto message_id = entry->get("mid");
        if (!message_id)
          return;
        const std::string state_key =
            runtime_->key("message-state:", *message_id);
        Reply state = command(current, "GET %s", state_key.c_str());
        if (!state.get()) {
          current_round->scans_ok = false;
          return;
        }
        if (state.get()->type == VALKEY_REPLY_NIL) {
          const std::string encoded = lazy_message_state(*entry, address);
          Reply created =
              command(current, "SET %s %b NX EX 604800", state_key.c_str(),
                      encoded.data(), encoded.size());
          if (!created.get()) {
            current_round->scans_ok = false;
            return;
          }
        }
        const int queued =
            wakes.queue_machine_wake(current, target, address, *message_id,
                                     sweep_now_milliseconds() / 1000);
        if (sweep_queue_machine_after_transaction(target.kind, queued > 0))
          ++current_round->woken;
        if (queued < 0)
          current_round->scans_ok = false;
      });

  current_round->retention_cutoff = sweep_retention_cutoff(
      sweep_now_milliseconds(), runtime_->config().retention);
  const std::int64_t cutoff = current_round->retention_cutoff;
  current_round->scans_ok &= scan_keys(
      *runtime_, connection, runtime_->key("mbox:*"),
      [&](valkeyContext &current, std::string_view mailbox) {
        const std::string address(
            mailbox.substr(runtime_->config().prefix.size() + 5));
        const std::string subscription = runtime_->key("sub:", address);
        sweep_radio_copies(*runtime_, current, mailbox);
        if (!expire_mailbox(*runtime_, current, mailbox, cutoff)) {
          current_round->scans_ok = false;
          return;
        }
        Reply exists = command(current, "EXISTS %s", subscription.c_str());
        Reply length =
            command(current, "XLEN %s", std::string(mailbox).c_str());
        if (exists.get() && length.get() &&
            exists.get()->type == VALKEY_REPLY_INTEGER &&
            exists.get()->integer == 0 &&
            length.get()->type == VALKEY_REPLY_INTEGER &&
            length.get()->integer == 0) {
          command(current, "DEL %s", std::string(mailbox).c_str());
          runtime_->log("removed the empty mailbox of unregistered " + address);
        }
      });
  trim_stream(connection, runtime_->key("dead"), cutoff);
}

void Sweeper::sweep_radio(valkeyContext &connection) {
  const std::int64_t cutoff = current_round->retention_cutoff;
  current_round->scans_ok &=
      scan_keys(*runtime_, connection, runtime_->key("ctl:*"),
                [cutoff](valkeyContext &current, std::string_view key) {
                  trim_stream(current, key, cutoff);
                });
  current_round->scans_ok &=
      scan_keys(*runtime_, connection, runtime_->key("radio-subs:*"),
                [this](valkeyContext &current, std::string_view key) {
                  sweep_radio_records(*runtime_, current, key, true);
                });
  current_round->scans_ok &=
      scan_keys(*runtime_, connection, runtime_->key("radio-mine:*"),
                [this](valkeyContext &current, std::string_view key) {
                  sweep_radio_records(*runtime_, current, key, false);
                });
}

void Sweeper::sweep_wakes(valkeyContext &connection) {
  Wakes(*runtime_).consume_machine_outcomes(connection,
                                            sweep_now_milliseconds() / 1000);
  const std::int64_t cutoff = current_round->retention_cutoff;
  const auto trim = [cutoff](valkeyContext &current, std::string_view key) {
    trim_stream(current, key, cutoff);
  };
  current_round->scans_ok &=
      scan_keys(*runtime_, connection, runtime_->key("wake:*"), trim);
  current_round->scans_ok &=
      scan_keys(*runtime_, connection, runtime_->key("wake-outcome:*"), trim);
}

void Sweeper::sweep_registrations(valkeyContext &connection) {
  constexpr std::int64_t archive_age_seconds = 30LL * 24 * 60 * 60;
  const std::int64_t now_seconds = sweep_now_milliseconds() / 1000;
  current_round->scans_ok &= scan_keys(
      *runtime_, connection, runtime_->key("agent-meta:*"),
      [&](valkeyContext &current, std::string_view metadata) {
        const std::string address(
            metadata.substr(runtime_->config().prefix.size() + 11));
        const std::string agent_key = runtime_->key("agent-key:", address);
        const std::string seen_key = runtime_->key("agent-seen:", address);
        const std::string lease = runtime_->key("lease:", address);
        const std::string mailbox = runtime_->key("mbox:", address);
        const std::string reservation =
            runtime_->key("agent-reserved-by:", address);
        const std::string state_pattern = runtime_->key("message-state:*");
        const std::string child_pattern = runtime_->key("agent-meta:*");
        const std::string reservation_pattern =
            runtime_->key("agent-reserved-by:*");
        const std::string wake_pattern = runtime_->key("wake-state:*");

        valkeyAppendCommand(&current, "EXISTS %s", agent_key.c_str());
        valkeyAppendCommand(&current, "EXISTS %s", lease.c_str());
        valkeyAppendCommand(&current, "GET %s", seen_key.c_str());
        valkeyAppendCommand(&current, "EXISTS %s", mailbox.c_str());
        valkeyAppendCommand(&current, "EXISTS %s", reservation.c_str());
        std::array<Reply, 5> replies;
        if (!get_replies(current, replies)) {
          current_round->scans_ok = false;
          return;
        }
        const bool keyless = replies[0].get() &&
                             replies[0].get()->type == VALKEY_REPLY_INTEGER &&
                             replies[0].get()->integer == 0;
        const bool leased = replies[1].get() &&
                            replies[1].get()->type == VALKEY_REPLY_INTEGER &&
                            replies[1].get()->integer != 0;
        const auto seen =
            replies[2].get() && replies[2].get()->type == VALKEY_REPLY_STRING
                ? sweep_atoll(std::string_view(replies[2].get()->str,
                                               replies[2].get()->len))
                : now_seconds;
        bool pending = replies[3].get() &&
                       replies[3].get()->type == VALKEY_REPLY_INTEGER &&
                       replies[3].get()->integer != 0;
        bool reserved = replies[4].get() &&
                        replies[4].get()->type == VALKEY_REPLY_INTEGER &&
                        replies[4].get()->integer != 0;
        scan_keys(*runtime_, current, reservation_pattern,
                  [&](valkeyContext &scan_connection,
                      std::string_view reservation_key) {
                    Reply owner = command(scan_connection, "GET %s",
                                          std::string(reservation_key).c_str());
                    if (owner.get() &&
                        owner.get()->type == VALKEY_REPLY_STRING &&
                        std::string_view(owner.get()->str, owner.get()->len) ==
                            address)
                      reserved = true;
                  });

        bool commissions_child = false;
        scan_keys(
            *runtime_, current, child_pattern,
            [&](valkeyContext &scan_connection, std::string_view child) {
              Reply value = command(scan_connection, "GET %s",
                                    std::string(child).c_str());
              if (!value.get() || value.get()->type != VALKEY_REPLY_STRING)
                return;
              const std::string_view meta(value.get()->str, value.get()->len);
              const std::size_t commissioner = meta.rfind('\n');
              if (commissioner != std::string_view::npos &&
                  meta.substr(commissioner + 1) == address)
                commissions_child = true;
            });
        bool has_wakes = false;
        scan_keys(
            *runtime_, current, wake_pattern,
            [&](valkeyContext &scan_connection, std::string_view wake) {
              Reply value =
                  command(scan_connection, "GET %s", std::string(wake).c_str());
              if (!value.get() || value.get()->type != VALKEY_REPLY_STRING)
                return;
              auto wake_state = vstreams::router::decode_records(
                  std::string_view(value.get()->str, value.get()->len), 4);
              if (!wake_state || wake_state->size() != 1)
                return;
              const std::string_view wake_key = wake;
              const std::string_view message_id =
                  wake_key.substr(runtime_->config().prefix.size() + 11);
              Reply source =
                  command(scan_connection, "GET %s",
                          runtime_->key("message-state:", message_id).c_str());
              if (!source.get() || source.get()->type != VALKEY_REPLY_STRING)
                return;
              auto message_state = vstreams::router::decode_records(
                  std::string_view(source.get()->str, source.get()->len), 9);
              if (message_state && message_state->size() == 1 &&
                  (*message_state)[0][1] == address)
                has_wakes = true;
            });
        scan_keys(
            *runtime_, current, state_pattern,
            [&](valkeyContext &scan_connection, std::string_view state) {
              Reply value = command(scan_connection, "GET %s",
                                    std::string(state).c_str());
              if (!value.get() || value.get()->type != VALKEY_REPLY_STRING)
                return;
              auto message_state = vstreams::router::decode_records(
                  std::string_view(value.get()->str, value.get()->len), 9);
              if (message_state && message_state->size() == 1 &&
                  (*message_state)[0][1] == address &&
                  (*message_state)[0][3] == "pending")
                pending = true;
            });

        KeylessArchiveFacts facts{.keyless = keyless,
                                  .leased = leased || reserved,
                                  .stale =
                                      now_seconds - seen >= archive_age_seconds,
                                  .commissions_child = commissions_child,
                                  .has_wakes = has_wakes,
                                  .has_pending_mail = pending};
        if (!should_archive_keyless(facts))
          return;
        const std::string metadata_key(metadata);
        Reply removed = command(current, "DEL %s %s %s", metadata_key.c_str(),
                                agent_key.c_str(), seen_key.c_str());
        if (!removed.get())
          current_round->scans_ok = false;
        else
          runtime_->log("archived stale keyless registration " + address);
      });
}

void Sweeper::sweep_memory(valkeyContext &connection) {
  Reply reply = command(connection, "INFO memory");
  if (!reply.get() || reply.get()->type != VALKEY_REPLY_STRING)
    return;
  const std::string_view information(reply.get()->str, reply.get()->len);
  const auto read_value = [&](std::string_view name) -> std::int64_t {
    const std::size_t position = information.find(name);
    if (position == std::string_view::npos)
      return 0;
    const std::size_t start = position + name.size();
    const std::size_t end = information.find_first_of("\r\n", start);
    return sweep_atoll(information.substr(start, end - start));
  };
  const std::int64_t used = read_value("used_memory:");
  const std::int64_t maximum = read_value("maxmemory:");
  if (maximum > 0 &&
      used * 100 >= maximum * runtime_->config().memory_alert_percent) {
    static std::int64_t last_memory_alert = 0;
    alert(*runtime_, last_memory_alert,
          "used_memory " + std::to_string(used) + " is " +
              std::to_string(used * 100 / maximum) + "% of maxmemory " +
              std::to_string(maximum));
  }
}

void Sweeper::operator()() {
  Connection connection;
  while (!runtime_->stopping()) {
    sleep_stoppable(*runtime_, runtime_->config().sweep_interval);
    if (runtime_->stopping())
      break;
    if (!connection)
      connection =
          runtime_->connect_retry(runtime_->config().local, "local (sweep)");
    if (!connection)
      break;

    const std::string lock = runtime_->key("router-lock");
    Reply owner = command(*connection.get(), "GET %s", lock.c_str());
    if (!owner.get()) {
      connection = Connection{};
      continue;
    }
    const bool mine = owner.get()->type == VALKEY_REPLY_STRING &&
                      std::string_view(owner.get()->str, owner.get()->len) ==
                          runtime_->lock_token();
    if (!mine)
      continue;
    SweepRoundState round;
    const CurrentRoundScope round_scope(round);
    for (const SweepStep step : sweep_schedule()) {
      switch (step) {
      case SweepStep::links:
        sweep_links(*connection.get());
        break;
      case SweepStep::mailboxes:
        sweep_mailboxes(*connection.get());
        break;
      case SweepStep::wakes:
        sweep_wakes(*connection.get());
        break;
      case SweepStep::radio:
        sweep_radio(*connection.get());
        break;
      case SweepStep::registrations:
        sweep_registrations(*connection.get());
        break;
      case SweepStep::memory:
        sweep_memory(*connection.get());
        break;
      case SweepStep::wake_log:
        if (round.woken != 0)
          runtime_->log("sweep woke " + std::to_string(round.woken) +
                        " unleased mailbox(es)");
        break;
      }
    }
    if (!round.scans_ok || connection.get()->err)
      connection = Connection{};
  }
}

} // namespace vstreams::router
