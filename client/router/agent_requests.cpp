#include "agent_requests.hpp"

#include "leases.hpp"
#include "routing.hpp"
#include "stream.hpp"
#include "wakes.hpp"

#include <valkey/valkey.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

extern "C" std::uint64_t siphash(const std::uint8_t *, std::size_t,
                                 const std::uint8_t *);

namespace vstreams::router {

std::chrono::milliseconds agent_post_dedup_ttl() noexcept {
  return std::chrono::hours(1);
}

bool agent_post_has_dedup_record(
    const std::optional<std::string_view> &record) noexcept {
  return record.has_value();
}

std::string normalize_message_status_reason(std::string_view outcome,
                                            std::string_view reason) {
  if (outcome == "expired" && reason.empty())
    return "retention_expired";
  return std::string(reason);
}

bool message_status_owned_by(std::optional<std::string_view> sender,
                             std::string_view owner) noexcept {
  return sender && *sender == owner;
}

std::string message_state_accepted_at(std::int64_t accepted_at) {
  return std::to_string(accepted_at);
}

std::string
encode_message_state(std::string_view sender, std::string_view recipient,
                     std::string_view mailbox_id, std::string_view outcome,
                     std::string_view reason, std::string_view final_at,
                     std::string_view accepted_at,
                     std::string_view source_msg_id,
                     std::string_view source_sender) {
  return encode_records(Records{
      {std::string(sender), std::string(recipient), std::string(mailbox_id),
       std::string(outcome), std::string(reason), std::string(final_at),
       std::string(accepted_at), std::string(source_msg_id),
       std::string(source_sender)}});
}

std::optional<std::string> message_state_field(std::string_view encoded,
                                               std::size_t field) {
  const auto records = decode_records(encoded, 9);
  if (!records || records->size() != 1 || field >= records->front().size())
    return std::nullopt;
  return records->front()[field];
}

bool message_state_command_allowed(std::string_view command) noexcept {
  return command == "GET" || command == "SET" || command == "WATCH" ||
         command == "MULTI" || command == "EXEC";
}

std::vector<std::string>
legacy_pending_entry_ids(std::span<const Entry> mailbox,
                         std::span<const std::string> pending_ids,
                         std::span<const std::string> requested_mids) {
  std::vector<std::string> result;
  for (const Entry &entry : mailbox) {
    const auto mid = entry.text("mid");
    if (!mid ||
        std::find(pending_ids.begin(), pending_ids.end(), entry.id) ==
            pending_ids.end() ||
        std::find(requested_mids.begin(), requested_mids.end(), *mid) ==
            requested_mids.end())
      continue;
    result.push_back(entry.id);
  }
  return result;
}

std::optional<std::string>
acknowledge_message_state(std::string_view encoded, std::string_view owner,
                          std::string_view final_at) {
  auto records = decode_records(encoded, 9);
  if (!records || records->size() != 1 || records->front()[1] != owner ||
      records->front()[3] != "pending")
    return std::nullopt;
  auto &state = records->front();
  state[3] = "acked";
  state[4].clear();
  state[5] = final_at;
  return encode_records(*records);
}

namespace {

using Arguments = std::vector<std::string>;
constexpr std::array<std::string_view, 5> kPostFields{
    "summary", "sent_at", "control_type", "control_id", "to_id"};

void append_checked(valkeyContext &connection,
                    std::span<const std::string> arguments) {
  std::vector<const char *> argv;
  std::vector<std::size_t> lengths;
  argv.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const auto &argument : arguments) {
    argv.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  if (valkeyAppendCommandArgv(&connection, static_cast<int>(argv.size()),
                              argv.data(), lengths.data()) != VALKEY_OK)
    throw IoError("agent request command append failed");
}

void append(valkeyContext &connection, std::span<const std::string> arguments) {
  std::vector<const char *> argv;
  std::vector<std::size_t> lengths;
  argv.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const auto &argument : arguments) {
    argv.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  valkeyAppendCommandArgv(&connection, static_cast<int>(argv.size()),
                          argv.data(), lengths.data());
}

Reply command(valkeyContext &connection,
              std::span<const std::string> arguments) {
  std::vector<const char *> argv;
  std::vector<std::size_t> lengths;
  argv.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const auto &argument : arguments) {
    argv.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  return Reply(static_cast<valkeyReply *>(
      valkeyCommandArgv(&connection, static_cast<int>(argv.size()), argv.data(),
                        lengths.data())));
}

Reply next(valkeyContext &connection) {
  valkeyReply *reply = nullptr;
  if (valkeyGetReply(&connection, reinterpret_cast<void **>(&reply)) !=
      VALKEY_OK)
    return {};
  return Reply(reply);
}

bool string_reply(const valkeyReply *reply) {
  return reply && reply->type == VALKEY_REPLY_STRING;
}
bool integer_one(const valkeyReply *reply) {
  return reply && reply->type == VALKEY_REPLY_INTEGER && reply->integer == 1;
}

std::string hex_digest(std::span<const std::uint8_t> input,
                       const std::array<std::uint8_t, 16> &first,
                       const std::array<std::uint8_t, 16> &second) {
  const auto h1 = siphash(input.data(), input.size(), first.data());
  const auto h2 = siphash(input.data(), input.size(), second.data());
  std::array<char, 33> text{};
  std::snprintf(text.data(), text.size(), "%016llx%016llx",
                static_cast<unsigned long long>(h1),
                static_cast<unsigned long long>(h2));
  return text.data();
}

std::string dedup_key(const Runtime &runtime, std::string_view from,
                      std::string_view to, std::string_view mid) {
  static constexpr std::array<std::uint8_t, 16> k1{'v', 's', '-', 'd', 'e', 'd',
                                                   'u', 'p', '-', 'k', 'e', 'y',
                                                   '-', '-', '-', '1'};
  static constexpr std::array<std::uint8_t, 16> k2{'v', 's', '-', 'd', 'e', 'd',
                                                   'u', 'p', '-', 'k', 'e', 'y',
                                                   '-', '-', '-', '2'};
  std::vector<std::uint8_t> input;
  input.reserve(from.size() + to.size() + mid.size() + 2);
  input.insert(input.end(), from.begin(), from.end());
  input.push_back(0);
  input.insert(input.end(), to.begin(), to.end());
  input.push_back(0);
  input.insert(input.end(), mid.begin(), mid.end());
  const auto h1 = siphash(input.data(), input.size(), k1.data());
  const auto h2 = siphash(input.data(), input.size(), k2.data());
  std::string result = runtime.key("dedup:");
  result.append(reinterpret_cast<const char *>(&h1), sizeof(h1));
  result.append(reinterpret_cast<const char *>(&h2), sizeof(h2));
  return result;
}

std::string content_digest(const Entry &entry, std::string_view kind) {
  static constexpr std::array<std::uint8_t, 16> k1{'v', 's', '-', 'c', 'o', 'n',
                                                   't', 'e', 'n', 't', '-', 'k',
                                                   'e', 'y', '-', '1'};
  static constexpr std::array<std::uint8_t, 16> k2{'v', 's', '-', 'c', 'o', 'n',
                                                   't', 'e', 'n', 't', '-', 'k',
                                                   'e', 'y', '-', '2'};
  std::vector<std::uint8_t> input;
  const auto put = [&input](std::string_view value) {
    input.insert(input.end(), value.begin(), value.end());
    input.push_back(0);
  };
  put(kind);
  put(entry.get("body").value_or(std::string_view{}));
  for (const auto field : kPostFields) {
    if (const auto value = entry.get(field)) {
      put(field);
      put(*value);
    }
  }
  return hex_digest(input, k1, k2);
}

std::string bare_id(const Runtime &runtime, std::string_view address) {
  const std::string_view node = runtime.config().id;
  if (!address.starts_with(node) || address.size() <= node.size() + 1 ||
      address[node.size()] != '/' ||
      address.find('/', node.size() + 1) != std::string_view::npos)
    return {};
  return std::string(address.substr(node.size() + 1));
}

std::string meta_line(std::string_view meta, int wanted,
                      std::size_t cap = std::string::npos) {
  std::size_t begin = 0;
  for (int line = 0; line < wanted; ++line) {
    const auto newline = meta.find('\n', begin);
    if (newline == std::string_view::npos)
      return {};
    begin = newline + 1;
  }
  const auto newline = meta.find('\n', begin);
  const auto available =
      (newline == std::string_view::npos ? meta.size() : newline) - begin;
  return std::string(meta.substr(begin, std::min(available, cap)));
}

int push_identity(Runtime &runtime, valkeyContext &connection,
                  std::string_view owner, Arguments &arguments) {
  auto meta =
      command(connection, Arguments{"GET", runtime.key("agent-meta:", owner)});
  if (!meta.get())
    return -1;
  auto keyed = command(connection,
                       Arguments{"EXISTS", runtime.key("agent-key:", owner)});
  if (!keyed.get())
    return -1;
  if (!string_reply(meta.get()))
    return 0;
  const std::string_view value(meta.get()->str, meta.get()->len);
  constexpr std::array<std::pair<std::string_view, int>, 5> fields{
      {{"from_session", 0},
       {"from_incarnation", 1},
       {"from_machine", 2},
       {"from_pid", 3},
       {"from_name", 5}}};
  for (const auto &[name, line] : fields) {
    arguments.emplace_back(name);
    arguments.push_back(meta_line(value, line, 255));
  }
  if (integer_one(keyed.get())) {
    const auto commissioner = meta_line(value, 6);
    if (!commissioner.empty()) {
      arguments.emplace_back("from_commissioner");
      arguments.push_back(commissioner);
    }
  }
  return 0;
}

void append_post_reply(Runtime &runtime, valkeyContext &connection,
                       std::string_view owner, std::string_view request,
                       std::span<const std::string> pairs) {
  Arguments args{
      "XADD",     runtime.key("ctl:", owner), "*", "kind", "post_reply",
      "post_req", std::string(request)};
  args.insert(args.end(), pairs.begin(), pairs.end());
  append(connection, args);
}

int finish_request(Runtime &runtime, valkeyContext &connection,
                   std::string_view stream, const Entry &entry, int queued,
                   std::string_view what) {
  append(connection,
         Arguments{"XACK", std::string(stream), "router", entry.id});
  append(connection, Arguments{"XDEL", std::string(stream), entry.id});
  append(connection, Arguments{"EXEC"});
  queued += 2;
  bool io = false;
  bool aborted = false;
  bool failed = false;
  for (int index = 0; index < queued + 2; ++index) {
    auto reply = next(connection);
    if (!reply.get()) {
      io = true;
      break;
    }
    if (index > 0 && index <= queued &&
        reply.get()->type == VALKEY_REPLY_ERROR) {
      runtime.log(std::string(what) + " " + entry.id + ": command " +
                  std::to_string(index - 1) +
                  " not queued: " + reply.get()->str);
    }
    if (index == queued + 1) {
      aborted = reply.get()->type == VALKEY_REPLY_NIL;
      failed = reply.get()->type == VALKEY_REPLY_ERROR;
      if (failed)
        runtime.log(std::string(what) + " " + entry.id +
                    " failed: " + reply.get()->str);
      if (reply.get()->type == VALKEY_REPLY_ARRAY) {
        for (std::size_t item = 0; item < reply.get()->elements; ++item) {
          const auto *result = reply.get()->element[item];
          if (result->type == VALKEY_REPLY_ERROR)
            runtime.log(std::string(what) + " " + entry.id + ": command " +
                        std::to_string(item) + " failed: " + result->str);
        }
      }
    }
  }
  if (io)
    return -1;
  if (failed)
    std::this_thread::sleep_for(std::chrono::seconds(1));
  return aborted || failed ? 0 : 1;
}

int refuse(Runtime &runtime, valkeyContext &connection, std::string_view stream,
           const Entry &entry, std::string_view owner,
           std::optional<std::string_view> kind, std::string_view status,
           std::string_view reason) {
  const auto request = entry.text("post_req");
  append(connection, Arguments{"MULTI"});
  int queued = 0;
  if (kind && (*kind == "radio_subscribe" || *kind == "radio_unsubscribe")) {
    const auto radio_request =
        entry.text("radio_req").value_or(std::string_view{});
    append(connection, Arguments{"XADD", runtime.key("ctl:", owner), "*",
                                 "kind", "radio_reply", "radio_req",
                                 std::string(radio_request), "radio_status",
                                 "error", "radio_error", std::string(reason)});
    ++queued;
  } else if (request) {
    const std::array<std::string, 4> pairs{"post_status", std::string(status),
                                           "post_reason", std::string(reason)};
    append_post_reply(runtime, connection, owner, *request, pairs);
    ++queued;
  }
  runtime.log("request " + entry.id + " of " + std::string(owner) +
              " refused: " + std::string(reason));
  return finish_request(runtime, connection, stream, entry, queued, "request");
}

std::string
encode_records(const std::vector<std::array<std::string, 4>> &records) {
  std::string encoded;
  for (const auto &record : records) {
    for (const auto &field : record) {
      encoded += std::to_string(field.size());
      encoded.push_back(':');
      encoded += field;
      encoded.push_back(',');
    }
  }
  return encoded;
}

std::optional<std::string> last_generated_id(const valkeyReply *reply) {
  if (!reply ||
      (reply->type != VALKEY_REPLY_ARRAY && reply->type != VALKEY_REPLY_MAP))
    return std::nullopt;
  for (std::size_t index = 0; index + 1 < reply->elements; index += 2) {
    const auto *name = reply->element[index];
    const auto *value = reply->element[index + 1];
    if (name->str &&
        std::string_view(name->str, name->len) == "last-generated-id" &&
        value->str)
      return std::string(value->str, value->len);
  }
  return std::nullopt;
}

std::string next_id(const valkeyReply *info) {
  std::uint64_t last_ms = 0;
  std::uint64_t last_sequence = 0;
  if (const auto id = last_generated_id(info)) {
    const auto dash = id->find('-');
    try {
      last_ms = std::stoull(id->substr(0, dash));
      if (dash != std::string::npos)
        last_sequence = std::stoull(id->substr(dash + 1));
    } catch (...) {
      last_ms = last_sequence = 0;
    }
  }
  const auto now = static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
  if (now > last_ms)
    return std::to_string(now) + "-0";
  return std::to_string(last_ms) + "-" + std::to_string(last_sequence + 1);
}

} // namespace

std::size_t
append_message_state(Runtime &runtime, valkeyContext &connection,
                     std::string_view msg_id, std::string_view sender,
                     std::string_view recipient, std::string_view mailbox_id,
                     std::int64_t accepted_at, std::string_view source_msg_id,
                     std::string_view source_sender) {
  const std::string state = runtime.key("message-state:", msg_id);
  const std::string encoded = encode_message_state(
      sender, recipient, mailbox_id, "pending", "", "",
      message_state_accepted_at(accepted_at), source_msg_id, source_sender);
  append_checked(connection, Arguments{"SET", state, encoded, "EX", "604800"});
  return 1;
}

std::size_t append_message_mailbox_id(Runtime &runtime,
                                      valkeyContext &connection,
                                      std::string_view msg_id,
                                      std::string_view mailbox_id) {
  const std::string key = runtime.key("message-state:", msg_id);
  Reply current = command(connection, Arguments{"GET", key});
  if (!current.get())
    throw IoError("message state mailbox update read failed");
  if (!string_reply(current.get()))
    return 0;
  const auto records = decode_records(
      std::string_view(current.get()->str, current.get()->len), 9);
  if (!records || records->size() != 1)
    return 0;
  Records updated = *records;
  updated.front()[2] = mailbox_id;
  append_checked(connection,
                 Arguments{"SET", key, encode_records(updated), "KEEPTTL"});
  return 1;
}

AgentRequests::AgentRequests(Runtime &runtime) : runtime_(&runtime) {}

int AgentRequests::post(valkeyContext &connection, std::string_view stream,
                        const Entry &entry, std::string_view owner) {
  const auto request = entry.text("post_req");
  const auto mid = entry.text("mid");
  const auto recipient = entry.text("to");
  const auto kind_field = entry.text("kind");
  const auto kind =
      !kind_field || kind_field->empty() ? std::string_view{} : *kind_field;
  if (!request || request->empty())
    return refuse(*runtime_, connection, stream, entry, owner, kind_field,
                  "refused", "post_req missing");
  if (!mid || mid->empty())
    return refuse(*runtime_, connection, stream, entry, owner, kind_field,
                  "refused", "a post needs a mid without NUL");
  if (!recipient || !valid_locator(*recipient))
    return refuse(*runtime_, connection, stream, entry, owner, kind_field,
                  "refused", "invalid recipient address");
  if (!kind.empty() && kind != "text" && kind != "control")
    return refuse(*runtime_, connection, stream, entry, owner, kind_field,
                  "refused", "kind is text or control");

  const auto lock = runtime_->key("router-lock");
  const auto own_lease = runtime_->key("lease:", owner);
  const auto dedup = dedup_key(*runtime_, owner, *recipient, *mid);
  const auto subscription = runtime_->key("sub:", *recipient);
  const auto lease = runtime_->key("lease:", *recipient);
  const auto radio_on = runtime_->key("radio-on:", *recipient);
  const auto mailbox = runtime_->key("mbox:", *recipient);
  const auto inbox = runtime_->key("inbox");
  const bool leaf =
      classify(runtime_->config(), *recipient).kind == RouteKind::local;

  append(connection, Arguments{"WATCH", lock, own_lease, dedup, subscription,
                               lease, radio_on});
  append(connection, Arguments{"GET", lock});
  append(connection, Arguments{"EXISTS", own_lease});
  append(connection, Arguments{"GET", dedup});
  append(connection, Arguments{"EXISTS", subscription});
  append(connection, Arguments{"EXISTS", lease});
  append(connection, Arguments{"EXISTS", radio_on});
  std::array<Reply, 7> replies;
  for (auto &reply : replies) {
    reply = next(connection);
    if (!reply.get())
      return -1;
  }
  const auto *held_lock = replies[1].get();
  const bool unlocked = !string_reply(held_lock);
  const bool fenced = string_reply(held_lock) &&
                      std::string_view(held_lock->str, held_lock->len) !=
                          runtime_->lock_token();
  const bool holds = integer_one(replies[2].get());
  const std::optional<std::string_view> previous_reply =
      string_reply(replies[3].get())
          ? std::optional<std::string_view>(
                std::string_view(replies[3].get()->str, replies[3].get()->len))
          : std::nullopt;
  const bool has_previous = agent_post_has_dedup_record(previous_reply);
  const std::string previous(previous_reply.value_or(std::string_view{}));
  const bool registered = integer_one(replies[4].get());
  const bool channel = integer_one(replies[6].get());
  const bool here = kind != "control" && leaf && registered && !channel;
  const bool leased = here && integer_one(replies[5].get());
  const bool unknown_leaf = leaf && !registered && !channel;

  if (fenced || unlocked) {
    command(connection, Arguments{"UNWATCH"});
    std::this_thread::sleep_for(unlocked ? std::chrono::milliseconds(100)
                                         : std::chrono::seconds(1));
    return fenced ? -2 : 0;
  }
  if (!holds) {
    command(connection, Arguments{"UNWATCH"});
    return refuse(*runtime_, connection, stream, entry, owner, kind_field,
                  "fenced", "the sender's lease has expired or was released");
  }
  if (unknown_leaf) {
    command(connection, Arguments{"UNWATCH"});
    return refuse(*runtime_, connection, stream, entry, owner, kind_field,
                  "refused",
                  "the recipient is not a registered agent of this node");
  }

  const auto digest = content_digest(entry, kind);
  if (has_previous) {
    const auto first = previous.find('\n');
    const auto second =
        first == std::string::npos ? first : previous.find('\n', first + 1);
    const auto third =
        second == std::string::npos ? second : previous.find('\n', second + 1);
    const bool same = first == digest.size() && second != std::string::npos &&
                      third != std::string::npos &&
                      previous.substr(0, first) == digest;
    command(connection, Arguments{"UNWATCH"});
    append(connection, Arguments{"MULTI"});
    if (same) {
      const std::array<std::string, 8> pairs{
          "post_status", "duplicate",
          "post_stream", previous.substr(first + 1, second - first - 1),
          "post_id",     previous.substr(second + 1, third - second - 1),
          "post_live",   previous.substr(third + 1)};
      append_post_reply(*runtime_, connection, owner, *request, pairs);
    } else {
      const std::array<std::string, 4> pairs{
          "post_status", "refused", "post_reason",
          "this mid was already sent to this recipient with a different "
          "content"};
      append_post_reply(*runtime_, connection, owner, *request, pairs);
    }
    return finish_request(*runtime_, connection, stream, entry, 1, "post");
  }

  const auto &target = here ? mailbox : inbox;
  auto watched = command(connection, Arguments{"WATCH", target});
  if (!watched.get())
    return -1;
  auto info = command(connection, Arguments{"XINFO", "STREAM", target});
  if (!info.get())
    return -1;
  if (info.get()->type == VALKEY_REPLY_ERROR && info.get()->str &&
      std::string_view(info.get()->str, info.get()->len).find("WRONGTYPE") !=
          std::string_view::npos) {
    command(connection, Arguments{"UNWATCH"});
    return refuse(*runtime_, connection, stream, entry, owner, kind_field,
                  "refused", "the recipient's stream holds another type");
  }
  const auto id = next_id(info.get());
  const auto owner_id = bare_id(*runtime_, owner);
  Arguments xadd{"XADD",
                 target,
                 id,
                 "mid",
                 std::string(*mid),
                 "to",
                 std::string(*recipient),
                 "from",
                 std::string(owner),
                 "from_id",
                 owner_id.empty() ? std::string(owner) : owner_id,
                 "body",
                 std::string(entry.get("body").value_or(std::string_view{}))};
  if (!kind.empty()) {
    xadd.emplace_back("kind");
    xadd.emplace_back(kind);
  }
  for (const auto field : kPostFields) {
    if (const auto value = entry.get(field)) {
      xadd.emplace_back(field);
      xadd.emplace_back(*value);
    }
  }
  if (push_identity(*runtime_, connection, owner, xadd) < 0)
    return -1;

  WakeTarget wake;
  if (here && !leased)
    wake = Wakes(*runtime_).resolve(connection, *recipient);
  const std::string record =
      digest + "\n" + target + "\n" + id + "\n" + (leased ? "1" : "0");
  append(connection, Arguments{"MULTI"});
  append(connection, Arguments{"SET", dedup, record, "NX", "PX",
                               std::to_string(agent_post_dedup_ttl().count())});
  append(connection, xadd);
  int queued = 2;
  queued += static_cast<int>(append_message_state(
      *runtime_, connection, *mid, owner, *recipient, here ? id : "",
      std::chrono::duration_cast<std::chrono::seconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count(),
      "", ""));
  if (wakes_detail::append_inside_delivery(wake.kind))
    queued += static_cast<int>(
        Wakes(*runtime_).append(connection, wake, *recipient, *mid));
  const std::array<std::string, 8> pairs{
      "post_status", "ok", "post_stream", target,
      "post_id",     id,   "post_live",   leased ? "1" : "0"};
  const bool machine_wake = wake.kind == WakeKind::machine;
  if (!machine_wake) {
    append_post_reply(*runtime_, connection, owner, *request, pairs);
    ++queued;
  }
  const int result =
      finish_request(*runtime_, connection, stream, entry, queued, "post");
  if (wakes_detail::queue_after_delivery(wake.kind, result)) {
    Wakes(*runtime_).queue_machine_wake(
        connection, wake, *recipient, *mid,
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    append(connection, Arguments{"MULTI"});
    append_post_reply(*runtime_, connection, owner, *request, pairs);
    return finish_request(*runtime_, connection, stream, entry, 1,
                          "post reply after wake");
  }
  return result;
}

int AgentRequests::radio(valkeyContext &connection, std::string_view stream,
                         const Entry &entry, std::string_view owner) {
  const auto kind = entry.text("kind");
  const auto recipient = entry.text("to");
  const auto request = entry.text("radio_req");
  if (!recipient || !request || request->empty())
    return refuse(*runtime_, connection, stream, entry, owner, kind, "refused",
                  "malformed radio request");
  const auto lock = runtime_->key("router-lock");
  const auto lease = runtime_->key("lease:", owner);
  append(connection, Arguments{"WATCH", lock, lease});
  append(connection, Arguments{"GET", lock});
  append(connection, Arguments{"EXISTS", lease});
  std::array<Reply, 3> replies;
  for (auto &reply : replies) {
    reply = next(connection);
    if (!reply.get())
      return -1;
  }
  const bool unlocked = !string_reply(replies[1].get());
  const bool fenced =
      string_reply(replies[1].get()) &&
      std::string_view(replies[1].get()->str, replies[1].get()->len) !=
          runtime_->lock_token();
  if (fenced || unlocked) {
    command(connection, Arguments{"UNWATCH"});
    std::this_thread::sleep_for(unlocked ? std::chrono::milliseconds(100)
                                         : std::chrono::seconds(1));
    return fenced ? -2 : 0;
  }
  if (!integer_one(replies[2].get())) {
    command(connection, Arguments{"UNWATCH"});
    return refuse(*runtime_, connection, stream, entry, owner, kind, "fenced",
                  "the subscriber's lease has expired or was released");
  }
  append(connection, Arguments{"MULTI"});
  append(connection,
         Arguments{"XADD", runtime_->key("inbox"), "*", "kind",
                   std::string(*kind), "mid",
                   "radio-req:" + std::string(*request), "to",
                   std::string(*recipient), "from", std::string(owner),
                   "radio_req", std::string(*request)});
  return finish_request(*runtime_, connection, stream, entry, 1,
                        "radio request");
}

int AgentRequests::list_directory(valkeyContext &connection,
                                  std::string_view stream, const Entry &entry,
                                  std::string_view owner) {
  const auto request = entry.text("lease_req");
  if (!request || request->empty())
    return refuse(*runtime_, connection, stream, entry, owner, "directory_list",
                  "refused", "lease_req missing");
  std::vector<std::array<std::string, 4>> records;
  std::string cursor = "0";
  const auto pattern = runtime_->key("sub:*");
  const auto skip = runtime_->config().prefix.size() + 4;
  do {
    auto page = command(connection, Arguments{"SCAN", cursor, "MATCH", pattern,
                                              "COUNT", "1000"});
    if (!page.get())
      return -1;
    if (page.get()->type != VALKEY_REPLY_ARRAY || page.get()->elements != 2) {
      return refuse(*runtime_, connection, stream, entry, owner,
                    "directory_list", "refused",
                    "the directory could not be read");
    }
    cursor.assign(page.get()->element[0]->str, page.get()->element[0]->len);
    const auto *keys = page.get()->element[1];
    for (std::size_t index = 0; index < keys->elements; ++index) {
      const auto *key = keys->element[index];
      if (!key->str || std::strlen(key->str) != key->len || key->len <= skip)
        continue;
      const std::string address(key->str + skip, key->len - skip);
      append(connection,
             Arguments{"GET", runtime_->key("agent-meta:", address)});
      append(connection,
             Arguments{"EXISTS", runtime_->key("agent-key:", address)});
      append(connection, Arguments{"EXISTS", runtime_->key("lease:", address)});
      std::array<Reply, 3> replies;
      for (auto &reply : replies) {
        reply = next(connection);
        if (!reply.get())
          return -1;
      }
      if (string_reply(replies[0].get()) &&
          std::strlen(replies[0].get()->str) == replies[0].get()->len) {
        records.push_back(
            {address, std::string(replies[0].get()->str, replies[0].get()->len),
             integer_one(replies[1].get()) ? "1" : "0",
             integer_one(replies[2].get()) ? "1" : "0"});
      }
    }
  } while (cursor != "0");
  append(connection, Arguments{"MULTI"});
  append(connection,
         Arguments{"XADD", runtime_->key("ctl:", owner), "*", "kind",
                   "list_reply", "lease_req", std::string(*request),
                   "list_status", "ok", "list", encode_records(records)});
  return finish_request(*runtime_, connection, stream, entry, 1,
                        "directory list");
}

int AgentRequests::message_status(valkeyContext &connection,
                                  std::string_view stream, const Entry &entry,
                                  std::string_view owner) {
  const auto request = entry.text("status_req");
  const auto message = entry.text("msg_id");
  const auto append_reply = [&](std::span<const std::string> fields) {
    Arguments reply{"XADD",
                    runtime_->key("ctl:", owner),
                    "*",
                    "kind",
                    "message_status_reply",
                    "status_req",
                    std::string(request.value_or(std::string_view{}))};
    reply.insert(reply.end(), fields.begin(), fields.end());
    append(connection, reply);
  };
  if (!request || request->empty() || !message || message->empty()) {
    append(connection, Arguments{"MULTI"});
    const std::array<std::string, 6> fields{
        "message_status",
        "refused",
        "message_code",
        "400",
        "message_reason",
        "message status requires nonempty status_req and msg_id"};
    append_reply(fields);
    return finish_request(*runtime_, connection, stream, entry, 1,
                          "message status");
  }

  auto state = command(
      connection, Arguments{"GET", runtime_->key("message-state:", *message)});
  if (!state.get())
    return -1;
  std::optional<std::string> sender_value;
  std::string outcome;
  std::string reason;
  if (string_reply(state.get())) {
    const std::string_view encoded(state.get()->str, state.get()->len);
    sender_value = message_state_field(encoded, 0);
    outcome = message_state_field(encoded, 3).value_or("");
    reason = message_state_field(encoded, 4).value_or("");
  }
  const std::optional<std::string_view> sender =
      sender_value ? std::optional<std::string_view>(*sender_value)
                   : std::nullopt;

  append(connection, Arguments{"MULTI"});
  if (!message_status_owned_by(sender, owner)) {
    const std::array<std::string, 6> fields{
        "message_status",
        "refused",
        "message_code",
        "403",
        "message_reason",
        "message status is unknown or belongs to another sender"};
    append_reply(fields);
  } else {
    if (outcome.empty())
      outcome = "pending";
    reason = normalize_message_status_reason(outcome, reason);
    const std::array<std::string, 6> fields{
        "message_status", "ok", "outcome", outcome, "reason", reason};
    append_reply(fields);
  }
  return finish_request(*runtime_, connection, stream, entry, 1,
                        "message status");
}

int AgentRequests::acknowledge_messages(valkeyContext &connection,
                                        std::string_view stream,
                                        const Entry &entry,
                                        std::string_view owner) {
  const auto request = entry.text("ack_req");
  const auto ids = entry.get("ids");
  if (!request || request->empty() || !ids) {
    return refuse(*runtime_, connection, stream, entry, owner, "message_ack",
                  "refused", "message_ack requires ack_req and ids");
  }
  const auto records = decode_records(*ids, 1);
  if (!records) {
    return refuse(*runtime_, connection, stream, entry, owner, "message_ack",
                  "refused", "message_ack ids are malformed");
  }

  struct Ack {
    std::string key;
    std::string state;
    std::string mailbox_id;
  };
  std::vector<Ack> acknowledgements;
  std::vector<std::string> unresolved;
  for (const auto &record : *records) {
    const std::string key = runtime_->key("message-state:", record[0]);
    auto watched = command(connection, Arguments{"WATCH", key});
    if (!watched.get())
      return -1;
    auto current = command(connection, Arguments{"GET", key});
    if (!current.get())
      return -1;
    if (!string_reply(current.get())) {
      unresolved.push_back(record[0]);
      continue;
    }
    const std::string_view encoded(current.get()->str, current.get()->len);
    const auto state = acknowledge_message_state(
        encoded, owner,
        message_state_accepted_at(
            std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count()));
    const auto mailbox_id = message_state_field(encoded, 2);
    if (state && mailbox_id && !mailbox_id->empty())
      acknowledgements.push_back({key, *state, *mailbox_id});
    else
      unresolved.push_back(record[0]);
  }

  const std::string mailbox = runtime_->key("mbox:", owner);
  std::vector<std::string> legacy_ids;
  if (!unresolved.empty()) {
    auto pending = command(
        connection, Arguments{"XPENDING", mailbox, "agent", "-", "+", "10000"});
    if (!pending.get())
      return -1;
    auto entries = command(connection, Arguments{"XRANGE", mailbox, "-", "+"});
    if (!entries.get())
      return -1;
    std::vector<std::string> pending_ids;
    if (pending.get()->type == VALKEY_REPLY_ARRAY) {
      pending_ids.reserve(pending.get()->elements);
      for (std::size_t index = 0; index < pending.get()->elements; ++index) {
        const valkeyReply *row = pending.get()->element[index];
        if (row && row->type == VALKEY_REPLY_ARRAY && row->elements > 0 &&
            string_reply(row->element[0]))
          pending_ids.emplace_back(row->element[0]->str, row->element[0]->len);
      }
    }
    const auto mailbox_entries = StreamCodec::parse_entry_list(*entries.get());
    legacy_ids =
        legacy_pending_entry_ids(mailbox_entries, pending_ids, unresolved);
  }

  append(connection, Arguments{"MULTI"});
  for (const auto &ack : acknowledgements) {
    append(connection, Arguments{"SET", ack.key, ack.state, "EX", "2592000"});
    append(connection, Arguments{"XACK", runtime_->key("mbox:", owner), "agent",
                                 ack.mailbox_id});
    append(connection,
           Arguments{"XDEL", runtime_->key("mbox:", owner), ack.mailbox_id});
  }
  for (const auto &id : legacy_ids) {
    append(connection, Arguments{"XACK", mailbox, "agent", id});
    append(connection, Arguments{"XDEL", mailbox, id});
  }
  append(connection, Arguments{"XADD", runtime_->key("ctl:", owner), "*",
                               "kind", "message_ack_reply", "ack_req",
                               std::string(*request), "ack_status", "ok"});
  return finish_request(*runtime_, connection, stream, entry,
                        acknowledgements.size() * 3 + legacy_ids.size() * 2 + 1,
                        "message ack");
}

int AgentRequests::acknowledge_wake_notice(valkeyContext &connection,
                                           std::string_view stream,
                                           const Entry &entry,
                                           std::string_view owner) {
  return Wakes(*runtime_).acknowledge_notice(connection, stream, entry, owner);
}

int AgentRequests::dispatch(valkeyContext &connection, std::string_view stream,
                            const Entry &entry, std::string_view owner) {
  const auto kind = entry.get("kind");
  if (kind == "lease_challenge" || kind == "lease_renew" ||
      kind == "lease_release" || kind == "lease_reserve")
    return LeaseService(*runtime_).dispatch(connection, stream, entry, owner,
                                            std::nullopt);
  if (!kind || kind == "text" || kind == "control")
    return post(connection, stream, entry, owner);
  if (kind == "radio_subscribe" || kind == "radio_unsubscribe")
    return radio(connection, stream, entry, owner);
  if (kind == "directory_list")
    return list_directory(connection, stream, entry, owner);
  if (kind == "message_status")
    return message_status(connection, stream, entry, owner);
  if (kind == "message_ack")
    return acknowledge_messages(connection, stream, entry, owner);
  if (kind == "wake_ack")
    return acknowledge_wake_notice(connection, stream, entry, owner);
  return refuse(*runtime_, connection, stream, entry, owner, kind, "refused",
                "not a request an agent can make");
}

} // namespace vstreams::router
