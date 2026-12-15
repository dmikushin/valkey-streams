#include "radio_control.hpp"

#include "agent_requests.hpp"
#include "routing.hpp"
#include "stream.hpp"

#include <valkey/valkey.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace vstreams::router {

std::int64_t sweep_atoll(std::string_view text);

bool radio_expiry_due(std::string_view expires, std::int64_t now) noexcept {
  return sweep_atoll(expires) <= now;
}

bool radio_tombstone_due(std::string_view inactive_at,
                         std::int64_t cutoff) noexcept {
  return sweep_atoll(inactive_at) <= cutoff;
}

bool radio_sweep_should_log(bool aborted, bool) noexcept { return !aborted; }

void require_radio_append(int status) {
  if (status != VALKEY_OK)
    throw IoError("failed to append a radio/control command");
}

bool radio_reply_fields_valid(const Entry &entry) noexcept {
  return entry.text("from").has_value() && entry.text("radio_req").has_value();
}

std::size_t radio_reply_reads_before_failure(
    std::span<const bool> reply_available) noexcept {
  std::size_t reads = 0;
  for (const bool available : reply_available) {
    ++reads;
    if (!available)
      break;
  }
  return reads;
}

namespace {

constexpr std::size_t kSubscriptionFields = 6;
constexpr std::size_t kMirrorFields = 6;
constexpr std::size_t kCorrelationFields = 4;

enum MirrorField : std::size_t {
  kMirrorId,
  kMirrorTarget,
  kMirrorCreated,
  kMirrorActive,
  kMirrorInactiveAt,
  kMirrorExpired,
};

enum SubscriptionField : std::size_t {
  kSubId,
  kSubSubscriber,
  kSubCreated,
  kSubActive,
  kSubInactiveAt,
  kSubUpto,
};

using Record = std::vector<std::string>;
using Records = std::vector<Record>;

extern "C" std::uint64_t siphash(const std::uint8_t *input, std::size_t length,
                                 const std::uint8_t *key);

std::optional<std::string> field(const Entry &entry, std::string_view name) {
  const auto value = entry.get(name);
  if (!value)
    return std::nullopt;
  return std::string(*value);
}

std::optional<std::string> text_field(const Entry &entry,
                                      std::string_view name) {
  const auto value = entry.text(name);
  if (!value)
    return std::nullopt;
  return std::string(*value);
}

bool is_kind(const Entry &entry, std::string_view kind) {
  const auto value = field(entry, "kind");
  return value && *value == kind;
}

bool is_copy(const Entry &entry) { return entry.get("radio_sub").has_value(); }

bool is_copyable(const Entry &entry) {
  const auto kind = field(entry, "kind");
  return (!kind || *kind == "text") && !is_copy(entry) &&
         text_field(entry, "mid").has_value();
}

bool decode_records(std::string_view encoded, std::size_t fields,
                    Records &records) {
  Records decoded;
  Record record;
  record.reserve(fields);
  std::size_t position = 0;
  while (position < encoded.size()) {
    const std::size_t digits = position;
    std::size_t length = 0;
    while (position < encoded.size() && encoded[position] >= '0' &&
           encoded[position] <= '9') {
      const unsigned digit = static_cast<unsigned>(encoded[position++] - '0');
      if (length > (std::numeric_limits<std::size_t>::max() - digit) / 10)
        return false;
      length = length * 10 + digit;
    }
    if (position == digits || position >= encoded.size() ||
        encoded[position] != ':' || length > encoded.size() - position - 1 ||
        encoded.size() - position - 1 - length < 1 ||
        encoded[position + 1 + length] != ',') {
      return false;
    }
    record.emplace_back(encoded.substr(position + 1, length));
    position += length + 2;
    if (record.size() == fields) {
      decoded.push_back(std::move(record));
      record.clear();
      record.reserve(fields);
    }
  }
  if (!record.empty())
    return false;
  records = std::move(decoded);
  return true;
}

void append(valkeyContext &connection, std::span<const std::string> arguments) {
  std::vector<const char *> values;
  std::vector<std::size_t> lengths;
  values.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const auto &argument : arguments) {
    values.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  require_radio_append(valkeyAppendCommandArgv(&connection,
                                               static_cast<int>(values.size()),
                                               values.data(), lengths.data()));
}

Reply next_reply(valkeyContext &connection) {
  valkeyReply *raw = nullptr;
  if (valkeyGetReply(&connection, reinterpret_cast<void **>(&raw)) != VALKEY_OK)
    return Reply{};
  return Reply(raw);
}

std::string reply_string(const valkeyReply *reply) {
  return reply && reply->str ? std::string(reply->str, reply->len)
                             : std::string{};
}

void queue_copy(Runtime &runtime, valkeyContext &connection,
                const Entry &source, std::string_view source_id,
                std::string_view subscription, std::string_view subscriber,
                std::string_view target) {
  const std::string source_mid = *text_field(source, "mid");
  std::vector<std::string> arguments{"XADD", runtime.key("inbox"), "*"};
  for (const auto &item : source.fields) {
    if (item.name == "mid" || item.name == "to" || item.name == "path" ||
        item.name == "hops" || item.name.starts_with("radio_")) {
      continue;
    }
    arguments.push_back(item.name);
    arguments.push_back(item.value);
  }
  const std::int64_t expires =
      static_cast<std::int64_t>(StreamCodec::id_milliseconds(source_id)) +
      runtime.config().retention.count();
  arguments.insert(
      arguments.end(),
      {"mid", "radio:" + std::string(subscription) + ":" + source_mid, "to",
       std::string(subscriber), "radio_sub", std::string(subscription),
       "radio_src", source_mid, "radio_to", std::string(target),
       "radio_expires", std::to_string(expires)});
  append(connection, arguments);
}

void queue_radio_reply(
    Runtime &runtime, valkeyContext &connection, const Entry &request,
    std::span<const std::pair<std::string, std::string>> result) {
  const auto from_field = text_field(request, "from");
  const auto request_field = text_field(request, "radio_req");
  if (!radio_reply_fields_valid(request))
    throw std::invalid_argument(
        "queue_radio_reply requires text from and radio_req fields");
  const std::string &from = *from_field;
  const std::string &request_id = *request_field;
  std::vector<std::string> arguments{
      "XADD",
      runtime.key("inbox"),
      "*",
      "kind",
      "radio_reply",
      "mid",
      "radio-rep:" + request_id,
      "to",
      from,
      "from",
      runtime.config().id,
      "radio_req",
      request_id,
      "radio_op",
      is_kind(request, "radio_subscribe") ? "subscribe" : "unsubscribe"};
  for (const auto &[name, value] : result) {
    arguments.push_back(name);
    arguments.push_back(value);
  }
  append(connection, arguments);
}

bool control_is_up(std::string_view type) {
  constexpr std::array<std::string_view, 5> up{
      "permission_request", "plan_approval_request", "idle_notification",
      "shutdown_approved", "shutdown_rejected"};
  for (const auto candidate : up)
    if (type == candidate)
      return true;
  return false;
}

std::optional<std::string_view> control_request_type(std::string_view type) {
  if (type == "permission_response")
    return "permission_request";
  if (type == "plan_approval_response")
    return "plan_approval_request";
  if (type == "shutdown_approved" || type == "shutdown_rejected")
    return "shutdown_request";
  if (type == "permission_request" || type == "plan_approval_request" ||
      type == "shutdown_request")
    return type;
  return std::nullopt;
}

std::optional<std::string> meta_commissioner(const valkeyReply *metadata,
                                             const valkeyReply *keyed,
                                             bool &registered) {
  registered = metadata && metadata->type == VALKEY_REPLY_STRING;
  if (!registered || !keyed || keyed->type != VALKEY_REPLY_INTEGER ||
      keyed->integer != 1)
    return std::nullopt;
  std::string_view value(metadata->str, metadata->len);
  std::size_t position = 0;
  for (int line = 0; line < 6; ++line) {
    const auto newline = value.find('\n', position);
    if (newline == std::string_view::npos)
      return std::nullopt;
    position = newline + 1;
  }
  if (position >= value.size())
    return std::nullopt;
  return std::string(value.substr(position));
}

std::string correlation_key(Runtime &runtime, std::string_view commissioned,
                            std::string_view request_type,
                            std::string_view control_id) {
  std::string input;
  input.reserve(commissioned.size() + request_type.size() + control_id.size() +
                2);
  input.append(commissioned);
  input.push_back('\0');
  input.append(request_type);
  input.push_back('\0');
  input.append(control_id);
  constexpr std::array<std::uint8_t, 16> key1{'v', 's', '-', 'c', 'o', 'n',
                                              't', 'r', 'o', 'l', '-', 'k',
                                              'e', 'y', '-', '1'};
  constexpr std::array<std::uint8_t, 16> key2{'v', 's', '-', 'c', 'o', 'n',
                                              't', 'r', 'o', 'l', '-', 'k',
                                              'e', 'y', '-', '2'};
  const auto *bytes = reinterpret_cast<const std::uint8_t *>(input.data());
  const std::uint64_t first = siphash(bytes, input.size(), key1.data());
  const std::uint64_t second = siphash(bytes, input.size(), key2.data());
  std::array<char, 33> hexadecimal{};
  std::snprintf(hexadecimal.data(), hexadecimal.size(), "%016llx%016llx",
                static_cast<unsigned long long>(first),
                static_cast<unsigned long long>(second));
  return runtime.key("ctl-corr:", hexadecimal.data());
}

} // namespace

RadioControl::RadioControl(Runtime &runtime) : runtime_(&runtime) {}

int RadioControl::handle_radio_request(valkeyContext &connection,
                                       const Entry &entry) {
  const bool subscribe = is_kind(entry, "radio_subscribe");
  const std::string target = text_field(entry, "to").value_or("");
  const auto subscriber_value = text_field(entry, "from");
  const std::string subscriber = subscriber_value.value_or("");
  const std::string inbox = runtime_->key("inbox");
  const std::string lock = runtime_->key("router-lock");
  const std::string subscriptions = runtime_->key("radio-subs:", target);
  const std::string active = runtime_->key("radio-on:", target);
  const std::string mailbox = runtime_->key("mbox:", target);

  std::optional<std::string> reason;
  if (!subscriber_value || !valid_locator(subscriber))
    reason = "invalid subscriber";
  else if (subscriber == target)
    reason = "an agent cannot subscribe to itself";

  append(connection,
         std::array<std::string, 4>{"WATCH", subscriptions, mailbox, lock});
  append(connection, std::array<std::string, 2>{"GET", lock});
  append(connection, std::array<std::string, 2>{"GET", subscriptions});
  append(connection, std::array<std::string, 3>{"XINFO", "GROUPS", mailbox});
  append(connection,
         std::array<std::string, 6>{
             "XPENDING", mailbox, "agent", "-", "+",
             std::to_string(std::numeric_limits<long long>::max())});
  append(connection, std::array<std::string, 4>{"XRANGE", mailbox, "-", "+"});
  append(connection, std::array<std::string, 6>{"XREVRANGE", mailbox, "+", "-",
                                                "COUNT", "1"});

  std::array<Reply, 7> replies;
  for (auto &reply : replies) {
    reply = next_reply(connection);
    if (!reply.get())
      throw IoError("radio request reply lost");
  }
  const valkeyReply *watched = replies[0].get();
  const valkeyReply *lock_reply = replies[1].get();
  const valkeyReply *subscriptions_reply = replies[2].get();
  (void)watched;
  const bool fenced = lock_reply->type == VALKEY_REPLY_STRING &&
                      reply_string(lock_reply) != runtime_->lock_token();
  const bool unlocked = lock_reply->type != VALKEY_REPLY_STRING;
  Records records;
  const bool corrupt = subscriptions_reply->type == VALKEY_REPLY_STRING &&
                       !decode_records(reply_string(subscriptions_reply),
                                       kSubscriptionFields, records);
  if (fenced || unlocked || corrupt ||
      subscriptions_reply->type == VALKEY_REPLY_ERROR) {
    if (corrupt)
      runtime_->log(subscriptions + " is not a radio record list: keeping " +
                    entry.id + " pending");
    append(connection, std::array<std::string, 1>{"UNWATCH"});
    (void)next_reply(connection);
    std::this_thread::sleep_for(unlocked ? std::chrono::milliseconds(100)
                                         : std::chrono::milliseconds(1000));
    return fenced ? -2 : 0;
  }

  std::optional<std::string> last_delivered;
  const valkeyReply *groups = replies[3].get();
  if (groups->type == VALKEY_REPLY_ARRAY) {
    for (std::size_t group_index = 0; group_index < groups->elements;
         ++group_index) {
      const valkeyReply *group = groups->element[group_index];
      bool agent = false;
      std::optional<std::string> delivered;
      if (!group || group->type != VALKEY_REPLY_ARRAY)
        continue;
      for (std::size_t index = 0; index + 1 < group->elements; index += 2) {
        const std::string name = reply_string(group->element[index]);
        if (name == "name" &&
            reply_string(group->element[index + 1]) == "agent")
          agent = true;
        if (name == "last-delivered-id")
          delivered = reply_string(group->element[index + 1]);
      }
      if (agent && delivered)
        last_delivered = std::move(delivered);
    }
  }
  const valkeyReply *newest = replies[6].get();
  std::string last_id = "0-0";
  if (newest->type == VALKEY_REPLY_ARRAY && newest->elements &&
      newest->element[0]->elements)
    last_id = reply_string(newest->element[0]->element[0]);

  std::ptrdiff_t found = -1;
  if (!reason) {
    for (std::size_t index = 0; index < records.size(); ++index)
      if (records[index][kSubSubscriber] == subscriber)
        found = static_cast<std::ptrdiff_t>(index);
  }
  bool created = false;
  bool removed = false;
  bool changed = false;
  const std::string now = std::to_string(now_milliseconds());
  std::string upto = "0-0";
  std::vector<Entry> sources;
  if (!reason && subscribe) {
    if (found < 0) {
      records.push_back(Record(kSubscriptionFields));
      found = static_cast<std::ptrdiff_t>(records.size() - 1);
      records[found][kSubId] = random_hex(16);
      records[found][kSubSubscriber] = subscriber;
      records[found][kSubCreated] = now;
      created = changed = true;
    } else if (records[found][kSubActive] != "1") {
      upto = records[found][kSubUpto];
      created = changed = true;
    }
    if (created) {
      records[found][kSubActive] = "1";
      records[found][kSubInactiveAt].clear();
      sources = StreamCodec::parse_entry_list(*replies[5].get());
    }
  } else if (!reason && found >= 0 && records[found][kSubActive] == "1") {
    records[found][kSubActive] = "0";
    records[found][kSubInactiveAt] = now;
    records[found][kSubUpto] = last_id;
    removed = changed = true;
  }
  bool any_active = false;
  for (const auto &record : records)
    if (record[kSubActive] == "1")
      any_active = true;

  const std::int64_t cutoff =
      now_milliseconds() - runtime_->config().retention.count();
  std::vector<bool> take(sources.size(), false);
  int backlog = 0;
  const valkeyReply *pending = replies[4].get();
  for (std::size_t index = 0; index < sources.size(); ++index) {
    const Entry &source = sources[index];
    bool unacknowledged =
        !last_delivered ||
        StreamCodec::compare_ids(source.id, *last_delivered) > 0;
    if (!unacknowledged && pending->type == VALKEY_REPLY_ARRAY) {
      for (std::size_t item = 0; item < pending->elements && !unacknowledged;
           ++item) {
        const valkeyReply *pending_entry = pending->element[item];
        if (pending_entry && pending_entry->type == VALKEY_REPLY_ARRAY &&
            pending_entry->elements &&
            reply_string(pending_entry->element[0]) == source.id)
          unacknowledged = true;
      }
    }
    take[index] = unacknowledged && is_copyable(source) &&
                  static_cast<std::int64_t>(
                      StreamCodec::id_milliseconds(source.id)) > cutoff &&
                  StreamCodec::compare_ids(source.id, upto) > 0;
    backlog += take[index] ? 1 : 0;
  }

  append(connection, std::array<std::string, 1>{"MULTI"});
  std::size_t queued = 0;
  if (changed) {
    append(connection, std::array<std::string, 3>{"SET", subscriptions,
                                                  encode_records(records)});
    if (any_active)
      append(connection, std::array<std::string, 3>{"SET", active, "1"});
    else
      append(connection, std::array<std::string, 2>{"DEL", active});
    queued += 2;
  }
  if (reason) {
    const std::array<std::pair<std::string, std::string>, 3> result{
        std::pair{"radio_to", target},
        std::pair{"radio_status", std::string("error")},
        std::pair{"radio_error", *reason}};
    queue_radio_reply(*runtime_, connection, entry, result);
  } else {
    const Record *record = found >= 0 ? &records[found] : nullptr;
    const std::array<std::pair<std::string, std::string>, 9> result{
        std::pair{"radio_to", target},
        std::pair{"radio_status", std::string("ok")},
        std::pair{"radio_sub", record ? (*record)[kSubId] : std::string{}},
        std::pair{"radio_created_at",
                  record ? (*record)[kSubCreated] : std::string{}},
        std::pair{"radio_active",
                  record ? (*record)[kSubActive] : std::string("0")},
        std::pair{"radio_inactive_at",
                  record ? (*record)[kSubInactiveAt] : std::string{}},
        std::pair{"radio_created",
                  created ? std::string("1") : std::string("0")},
        std::pair{"radio_backlog", std::to_string(backlog)},
        std::pair{"radio_removed",
                  removed ? std::string("1") : std::string("0")}};
    queue_radio_reply(*runtime_, connection, entry, result);
  }
  ++queued;
  if (!reason && found >= 0) {
    for (std::size_t index = 0; index < sources.size(); ++index) {
      if (!take[index])
        continue;
      queue_copy(*runtime_, connection, sources[index], sources[index].id,
                 records[found][kSubId], subscriber, target);
      ++queued;
    }
  }
  append(connection,
         std::array<std::string, 4>{"XACK", inbox, "router", entry.id});
  append(connection, std::array<std::string, 3>{"XDEL", inbox, entry.id});
  append(connection, std::array<std::string, 1>{"EXEC"});
  queued += 2;

  bool io_error = false;
  bool aborted = false;
  bool failed = false;
  for (std::size_t index = 0; index < queued + 2; ++index) {
    Reply reply = next_reply(connection);
    if (!reply.get()) {
      io_error = true;
      break;
    }
    if (index == queued + 1) {
      aborted = reply.get()->type == VALKEY_REPLY_NIL;
      failed = reply.get()->type == VALKEY_REPLY_ERROR;
      if (failed)
        runtime_->log("radio request " + entry.id +
                      " failed: " + reply_string(reply.get()));
      if (reply.get()->type == VALKEY_REPLY_ARRAY) {
        for (std::size_t command = 0; command < reply.get()->elements;
             ++command) {
          const valkeyReply *result = reply.get()->element[command];
          if (result && result->type == VALKEY_REPLY_ERROR)
            runtime_->log("radio request " + entry.id + ": command " +
                          std::to_string(command) +
                          " failed: " + reply_string(result));
        }
      }
    }
  }
  if (io_error)
    throw IoError("radio transaction reply lost");
  if (failed)
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  if (!aborted && !failed) {
    const std::string outcome = reason    ? *reason
                                : created ? "created"
                                : removed ? "removed"
                                          : "unchanged";
    runtime_->log("radio " +
                  std::string(subscribe ? "subscribe " : "unsubscribe ") +
                  (subscriber_value ? subscriber : "-") + " -> " + target +
                  ": " + outcome);
  }
  return aborted || failed ? 0 : 1;
}

bool RadioControl::request_answerable(const Entry &entry) const noexcept {
  const auto from = entry.text("from");
  const auto request = entry.text("radio_req");
  return from && request && valid_locator(*from) && !request->empty();
}

std::size_t RadioControl::append_error_reply(valkeyContext &connection,
                                             const Entry &entry,
                                             std::string_view reason) {
  if (!request_answerable(entry))
    return 0;
  const std::array<std::pair<std::string, std::string>, 3> result{
      std::pair{"radio_to", field(entry, "to").value_or("")},
      std::pair{"radio_status", std::string("error")},
      std::pair{"radio_error", std::string(reason)}};
  queue_radio_reply(*runtime_, connection, entry, result);
  return 1;
}

bool RadioControl::copyable(const Entry &entry) const noexcept {
  const auto kind = entry.get("kind");
  return (!kind || *kind == "text") && !is_copy(entry) &&
         entry.text("mid").has_value();
}

bool RadioControl::is_copy(const Entry &entry) const noexcept {
  return entry.get("radio_sub").has_value();
}

std::optional<ActiveSubscriptions>
RadioControl::active_subscriptions(const valkeyReply &reply) const {
  if (reply.type == VALKEY_REPLY_NIL)
    return ActiveSubscriptions{};
  Records records;
  if (reply.type != VALKEY_REPLY_STRING ||
      !decode_records(reply_string(&reply), kSubscriptionFields, records))
    return std::nullopt;
  std::erase_if(records,
                [](const Record &record) { return record[kSubActive] != "1"; });
  return ActiveSubscriptions{std::move(records)};
}

std::size_t RadioControl::append_copy(valkeyContext &connection,
                                      const Entry &source,
                                      std::string_view source_id,
                                      std::span<const std::string> subscription,
                                      std::int64_t now_seconds) {
  if (subscription.size() != kSubscriptionFields)
    return 0;
  const auto source_mid = text_field(source, "mid");
  const auto sender = text_field(source, "from");
  if (!source_mid || !sender)
    return 0;
  const std::string copy_mid =
      "radio:" + subscription[kSubId] + ":" + *source_mid;
  queue_copy(*runtime_, connection, source, source_id, subscription[kSubId],
             subscription[kSubSubscriber],
             text_field(source, "to").value_or(""));
  return 1 + append_message_state(*runtime_, connection, copy_mid, *sender,
                                  subscription[kSubSubscriber], "", now_seconds,
                                  *source_mid, *sender);
}

std::optional<std::string>
RadioControl::update_mirror(const valkeyReply &current,
                            const Entry &reply) const {
  const auto status = field(reply, "radio_status");
  const auto id = field(reply, "radio_sub");
  if (!status || *status != "ok" || !id || id->empty())
    return std::nullopt;
  Records records;
  if (current.type != VALKEY_REPLY_STRING ||
      !decode_records(reply_string(&current), kMirrorFields, records))
    records.clear();
  auto found = records.end();
  for (auto iterator = records.begin(); iterator != records.end(); ++iterator)
    if ((*iterator)[kMirrorId] == *id)
      found = iterator;
  if (found == records.end()) {
    records.push_back(Record(kMirrorFields));
    found = std::prev(records.end());
    (*found)[kMirrorId] = *id;
    (*found)[kMirrorExpired] = "0";
  }
  (*found)[kMirrorTarget] = field(reply, "radio_to").value_or("");
  (*found)[kMirrorCreated] = field(reply, "radio_created_at").value_or("");
  (*found)[kMirrorActive] = field(reply, "radio_active").value_or("0");
  (*found)[kMirrorInactiveAt] = field(reply, "radio_inactive_at").value_or("");
  return encode_records(records);
}

void RadioControl::sweep_mailbox_copies(valkeyContext &connection,
                                        std::string_view mailbox) {
  const std::string mailbox_key(mailbox);
  const std::string stem = runtime_->key("mbox:");
  if (!mailbox.starts_with(stem))
    return;
  const std::string mirror =
      runtime_->key("radio-mine:", mailbox.substr(stem.size()));
  const std::int64_t now = now_milliseconds();
  for (int attempt = 0; attempt < 5; ++attempt) {
    append(connection,
           std::array<std::string, 3>{"WATCH", mailbox_key, mirror});
    append(connection,
           std::array<std::string, 4>{"XRANGE", mailbox_key, "-", "+"});
    append(connection,
           std::array<std::string, 3>{"XINFO", "GROUPS", mailbox_key});
    append(connection,
           std::array<std::string, 6>{
               "XPENDING", mailbox_key, "agent", "-", "+",
               std::to_string(std::numeric_limits<long long>::max())});
    append(connection, std::array<std::string, 2>{"GET", mirror});
    std::array<Reply, 5> replies;
    bool io_error = false;
    for (auto &response : replies) {
      response = next_reply(connection);
      if (!response.get()) {
        io_error = true;
        break;
      }
    }
    if (io_error)
      throw IoError("radio copy sweep reply lost");
    std::vector<Entry> entries =
        StreamCodec::parse_entry_list(*replies[1].get());
    std::optional<std::string> last_delivered;
    const valkeyReply *groups = replies[2].get();
    if (groups->type == VALKEY_REPLY_ARRAY) {
      for (std::size_t group_index = 0; group_index < groups->elements;
           ++group_index) {
        const valkeyReply *group = groups->element[group_index];
        bool agent = false;
        std::optional<std::string> delivered;
        if (!group || group->type != VALKEY_REPLY_ARRAY)
          continue;
        for (std::size_t index = 0; index + 1 < group->elements; index += 2) {
          const std::string name = reply_string(group->element[index]);
          if (name == "name" &&
              reply_string(group->element[index + 1]) == "agent")
            agent = true;
          if (name == "last-delivered-id")
            delivered = reply_string(group->element[index + 1]);
        }
        if (agent)
          last_delivered = std::move(delivered);
      }
    }
    Records mirror_records;
    const bool have_mirror = replies[4].get()->type == VALKEY_REPLY_STRING &&
                             decode_records(reply_string(replies[4].get()),
                                            kMirrorFields, mirror_records);
    std::vector<std::string> remove{"XDEL", mailbox_key};
    std::vector<std::string> acknowledge{"XACK", mailbox_key, "agent"};
    int expired = 0;
    const valkeyReply *pending = replies[3].get();
    for (const Entry &candidate : entries) {
      const auto expires = field(candidate, "radio_expires");
      const auto subscription = field(candidate, "radio_sub");
      if (!expires || !subscription || !radio_expiry_due(*expires, now))
        continue;
      remove.push_back(candidate.id);
      bool unacknowledged =
          !last_delivered ||
          StreamCodec::compare_ids(candidate.id, *last_delivered) > 0;
      if (!unacknowledged && pending->type == VALKEY_REPLY_ARRAY) {
        for (std::size_t index = 0;
             index < pending->elements && !unacknowledged; ++index) {
          const valkeyReply *item = pending->element[index];
          if (item && item->type == VALKEY_REPLY_ARRAY && item->elements &&
              reply_string(item->element[0]) == candidate.id) {
            unacknowledged = true;
            acknowledge.push_back(candidate.id);
          }
        }
      }
      if (unacknowledged && have_mirror) {
        for (auto &record : mirror_records) {
          if (record[kMirrorId] != *subscription)
            continue;
          record[kMirrorExpired] =
              std::to_string(sweep_atoll(record[kMirrorExpired]) + 1);
        }
      }
      expired += unacknowledged ? 1 : 0;
    }
    bool aborted = false;
    if (remove.size() > 2) {
      append(connection, std::array<std::string, 1>{"MULTI"});
      append(connection, remove);
      std::size_t queued = 1;
      if (acknowledge.size() > 3) {
        append(connection, acknowledge);
        ++queued;
      }
      if (have_mirror) {
        append(connection, std::array<std::string, 3>{
                               "SET", mirror, encode_records(mirror_records)});
        ++queued;
      }
      append(connection, std::array<std::string, 1>{"EXEC"});
      bool transaction_io_error = false;
      for (std::size_t index = 0; index < queued + 2; ++index) {
        Reply response = next_reply(connection);
        if (!response.get()) {
          transaction_io_error = true;
          break;
        }
        if (index == queued + 1)
          aborted = response.get()->type == VALKEY_REPLY_NIL;
      }
      if (radio_sweep_should_log(aborted, transaction_io_error))
        runtime_->log("expired " + std::to_string(remove.size() - 2) +
                      " radio copies in " + mailbox_key + " (" +
                      std::to_string(expired) + " unacknowledged)");
      if (transaction_io_error)
        throw IoError("radio sweep transaction reply lost");
    } else {
      append(connection, std::array<std::string, 1>{"UNWATCH"});
      (void)next_reply(connection);
    }
    if (!aborted)
      return;
  }
}

void RadioControl::sweep_subscription_record(valkeyContext &connection,
                                             std::string_view key) {
  const std::string record_key(key);
  const std::string subscriptions_stem = runtime_->key("radio-subs:");
  const bool subscriptions = key.starts_with(subscriptions_stem);
  const std::size_t active_field =
      subscriptions ? static_cast<std::size_t>(kSubActive)
                    : static_cast<std::size_t>(kMirrorActive);
  const std::size_t inactive_field =
      subscriptions ? static_cast<std::size_t>(kSubInactiveAt)
                    : static_cast<std::size_t>(kMirrorInactiveAt);
  const std::size_t field_count =
      subscriptions ? kSubscriptionFields : kMirrorFields;
  const std::int64_t cutoff =
      now_milliseconds() - runtime_->config().radio_tombstone.count();
  const std::optional<std::string> on =
      subscriptions ? std::optional(runtime_->key(
                          "radio-on:", key.substr(subscriptions_stem.size())))
                    : std::nullopt;
  append(connection, std::array<std::string, 2>{"WATCH", record_key});
  append(connection, std::array<std::string, 2>{"GET", record_key});
  Reply watched = next_reply(connection);
  Reply current = next_reply(connection);
  if (!watched.get() || !current.get())
    throw IoError("radio tombstone sweep reply lost");
  Records records;
  int retired = 0;
  bool any_active = false;
  if (current.get()->type == VALKEY_REPLY_STRING &&
      decode_records(reply_string(current.get()), field_count, records)) {
    for (auto iterator = records.rbegin(); iterator != records.rend();) {
      if ((*iterator)[active_field] == "1") {
        any_active = true;
        ++iterator;
        continue;
      }
      if (radio_tombstone_due((*iterator)[inactive_field], cutoff)) {
        iterator =
            decltype(iterator)(records.erase(std::next(iterator).base()));
        ++retired;
      } else {
        ++iterator;
      }
    }
  }
  if (!retired) {
    append(connection, std::array<std::string, 1>{"UNWATCH"});
    (void)next_reply(connection);
    return;
  }
  append(connection, std::array<std::string, 1>{"MULTI"});
  if (records.empty())
    append(connection, std::array<std::string, 2>{"DEL", record_key});
  else
    append(connection, std::array<std::string, 3>{"SET", record_key,
                                                  encode_records(records)});
  if (on) {
    if (any_active)
      append(connection, std::array<std::string, 3>{"SET", *on, "1"});
    else
      append(connection, std::array<std::string, 2>{"DEL", *on});
  }
  append(connection, std::array<std::string, 1>{"EXEC"});
  const std::size_t replies = on ? 4 : 3;
  for (std::size_t index = 0; index < replies; ++index)
    if (!next_reply(connection).get())
      throw IoError("radio tombstone transaction reply lost");
  runtime_->log("retired " + std::to_string(retired) +
                " inactive radio subscription(s) in " + record_key);
}

ControlDecision RadioControl::decide_control(valkeyContext &connection,
                                             const Entry &entry,
                                             RouteKind route) {
  ControlDecision decision;
  const auto type_value = text_field(entry, "control_type");
  const auto control_id = text_field(entry, "control_id");
  const auto from_value = text_field(entry, "from");
  const auto to_value = text_field(entry, "to");
  const auto mid_value = text_field(entry, "mid");
  if (entry.get("control_decided"))
    return decision;
  if (!type_value || type_value->empty() || !from_value || !to_value ||
      !mid_value) {
    decision.refusal = "a control needs control_type, from, to and mid";
    return decision;
  }
  const std::string &type = *type_value;
  const std::string &from = *from_value;
  const std::string &to = *to_value;
  const std::string &mid = *mid_value;
  const bool up = control_is_up(type);
  if (up && entry.get("path"))
    return decision;
  if (!up && route != RouteKind::local)
    return decision;
  if (up && classify(runtime_->config(), from).kind != RouteKind::local) {
    decision.refusal = "a control starts on its sender's node";
    return decision;
  }
  const std::string &commissioned = up ? from : to;
  const auto request_type = control_request_type(type);
  const std::string metadata = runtime_->key("agent-meta:", commissioned);
  std::optional<std::string> correlation;
  if (request_type) {
    if (!control_id || control_id->empty()) {
      decision.refusal = "a correlated control needs control_id";
      return decision;
    }
    correlation =
        correlation_key(*runtime_, commissioned, *request_type, *control_id);
  }
  const std::string key_binding = runtime_->key("agent-key:", commissioned);
  append(connection, std::array<std::string, 4>{"WATCH", metadata,
                                                correlation.value_or(metadata),
                                                key_binding});
  append(connection, std::array<std::string, 2>{"GET", metadata});
  append(connection,
         std::array<std::string, 2>{"GET", correlation.value_or(metadata)});
  append(connection, std::array<std::string, 2>{"EXISTS", key_binding});
  std::array<Reply, 4> replies;
  for (auto &reply : replies) {
    reply = next_reply(connection);
    if (!reply.get())
      throw IoError("control decision reply lost");
  }
  bool registered = false;
  const auto owner =
      meta_commissioner(replies[1].get(), replies[3].get(), registered);
  if (!registered) {
    decision.refusal = commissioned + " has never registered";
  } else if (up && (!owner || *owner != to)) {
    if (!owner)
      decision.refusal =
          type + " goes to the agent that manages the sender's lifetime; " +
          from + " has none";
    else
      decision.refusal =
          type + " goes to the agent that manages the sender's lifetime, " +
          *owner + ", not " + to;
  } else if (!up && (!owner || *owner != from)) {
    if (!owner)
      decision.refusal =
          type +
          " may come only from the agent that manages the recipient's "
          "lifetime; " +
          to +
          " has none (an agent started by hand is stopped by its human owner)";
    else
      decision.refusal = type +
                         " may come only from the agent that manages the "
                         "recipient's lifetime, " +
                         *owner + ", not " + from;
  } else if (request_type) {
    Records existing_records;
    const valkeyReply *retained = replies[2].get();
    const bool existing = retained->type == VALKEY_REPLY_STRING &&
                          decode_records(reply_string(retained),
                                         kCorrelationFields, existing_records);
    if (type == *request_type) {
      if (existing) {
        decision.refusal = "correlation_conflict: request correlation already "
                           "has an accepted request or response";
      } else {
        decision.correlation_value =
            encode_records(Records{{from, to, mid, ""}});
        decision.new_correlation = true;
      }
    } else if (!existing) {
      decision.refusal = "control response has no retained correlated request";
    } else if (existing_records[0][0] != to || existing_records[0][1] != from) {
      decision.refusal =
          "control response must reverse the request's addresses";
    } else if (!existing_records[0][3].empty()) {
      decision.refusal = "correlation_conflict: request correlation already "
                         "has an accepted response";
    } else {
      existing_records[0][3] = mid;
      decision.correlation_value = encode_records(existing_records);
    }
  }
  if (!decision.refusal) {
    decision.decided = true;
    if (decision.correlation_value)
      decision.correlation_key = std::move(correlation);
  }
  return decision;
}

std::size_t RadioControl::append_verdict(valkeyContext &connection,
                                         const Entry &entry,
                                         std::string_view status,
                                         std::string_view reason) {
  const auto from = text_field(entry, "from");
  const auto mid = text_field(entry, "mid");
  if (!from || !mid || !valid_locator(*from))
    return 0;
  const std::array<std::string, 17> arguments{"XADD",
                                              runtime_->key("inbox"),
                                              "*",
                                              "kind",
                                              "control_verdict",
                                              "mid",
                                              "verdict:" + *mid,
                                              "to",
                                              *from,
                                              "from",
                                              runtime_->config().id,
                                              "control_mid",
                                              *mid,
                                              "control_status",
                                              std::string(status),
                                              "control_reason",
                                              std::string(reason)};
  append(connection, arguments);
  return 1;
}

} // namespace vstreams::router
