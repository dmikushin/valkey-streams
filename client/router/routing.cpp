#include "routing.hpp"

#include "agent_requests.hpp"
#include "radio_control.hpp"
#include "stream.hpp"
#include "wakes.hpp"

#include <valkey/valkey.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

extern "C" std::uint64_t siphash(const std::uint8_t *input, std::size_t length,
                                 const std::uint8_t *key);

namespace vstreams::router {
namespace routing_detail {

int atoi_compatible(std::string_view text) noexcept {
  const std::size_t nul = text.find('\0');
  const std::string terminated(text.substr(0, nul));
  return std::atoi(terminated.c_str());
}

std::string_view c_string_view(std::string_view text) noexcept {
  return text.substr(0, text.find('\0'));
}

std::chrono::milliseconds
next_link_backoff(std::chrono::milliseconds current) noexcept {
  return current < std::chrono::milliseconds(5000) ? current * 2 : current;
}

void require_append_success(int result) {
  if (result != VALKEY_OK)
    throw IoError("lost connection appending router command");
}

int link_io_result(const std::function<int()> &operation) noexcept {
  try {
    return operation();
  } catch (const IoError &) {
    return -1;
  }
}

bool dead_letter_result(const std::function<bool()> &operation) noexcept {
  try {
    return operation();
  } catch (const IoError &) {
    return false;
  }
}

} // namespace routing_detail

namespace {

using Arguments = std::vector<std::string>;
using routing_detail::atoi_compatible;
using routing_detail::c_string_view;

constexpr std::array<std::uint8_t, 16> kForwardKey1 = {
    'v', 'a', 'l', 'k', 'e', 'y', '-', 's',
    't', 'r', 'e', 'a', 'm', 's', '-', '1'};
constexpr std::array<std::uint8_t, 16> kForwardKey2 = {
    'v', 'a', 'l', 'k', 'e', 'y', '-', 's',
    't', 'r', 'e', 'a', 'm', 's', '-', '2'};

bool append(valkeyContext &connection, const Arguments &arguments) {
  std::vector<const char *> values;
  std::vector<std::size_t> lengths;
  values.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const std::string &argument : arguments) {
    values.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  const int result =
      valkeyAppendCommandArgv(&connection, static_cast<int>(values.size()),
                              values.data(), lengths.data());
  routing_detail::require_append_success(result);
  return true;
}

Reply command(valkeyContext &connection, const Arguments &arguments) {
  std::vector<const char *> values;
  std::vector<std::size_t> lengths;
  values.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (const std::string &argument : arguments) {
    values.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  return Reply(static_cast<valkeyReply *>(
      valkeyCommandArgv(&connection, static_cast<int>(values.size()),
                        values.data(), lengths.data())));
}

Reply next_reply(valkeyContext &connection) {
  valkeyReply *reply = nullptr;
  if (valkeyGetReply(&connection, reinterpret_cast<void **>(&reply)) !=
      VALKEY_OK)
    return Reply();
  return Reply(reply);
}

bool is_error(const Reply &reply) {
  return reply.get() && reply.get()->type == VALKEY_REPLY_ERROR;
}

bool is_stream_or_none(const valkeyReply *reply) {
  if (!reply || reply->type != VALKEY_REPLY_STATUS || !reply->str)
    return false;
  const std::string_view type(reply->str, reply->len);
  return type == "stream" || type == "none";
}

Arguments xadd(
    std::string stream, const Entry &entry,
    std::span<const std::pair<std::string_view, std::string_view>> extra = {}) {
  Arguments result{"XADD", std::move(stream), "*"};
  result.reserve(3 + entry.fields.size() * 2 + extra.size() * 2);
  for (const Field &field : entry.fields) {
    bool overridden = false;
    for (const auto &replacement : extra) {
      if (field.name == replacement.first) {
        overridden = true;
        break;
      }
    }
    if (!overridden) {
      result.push_back(field.name);
      result.push_back(field.value);
    }
  }
  for (const auto &replacement : extra) {
    result.emplace_back(replacement.first);
    result.emplace_back(replacement.second);
  }
  return result;
}

std::string forward_key(const Runtime &runtime, const Entry &entry) {
  const std::string_view to = *entry.get("to");
  const std::string_view mid = *entry.get("mid");
  std::string input;
  input.reserve(to.size() + 1 + mid.size());
  input.append(to);
  input.push_back('\0');
  input.append(mid);
  const auto *bytes = reinterpret_cast<const std::uint8_t *>(input.data());
  const std::array<std::uint64_t, 2> digest = {
      siphash(bytes, input.size(), kForwardKey1.data()),
      siphash(bytes, input.size(), kForwardKey2.data())};
  std::string result = runtime.key("fwd:");
  result.append(reinterpret_cast<const char *>(digest.data()), sizeof(digest));
  return result;
}

enum class MessageKind {
  text,
  control,
  bounce,
  radio_subscribe,
  radio_unsubscribe,
  radio_reply,
  control_verdict,
  lease_challenge,
  lease_claim,
  lease_renew,
  lease_release,
  lease_reserve,
};

MessageKind message_kind(const Entry &entry) {
  const std::string_view kind =
      c_string_view(entry.get("kind").value_or("text"));
  if (kind == "text")
    return MessageKind::text;
  if (kind == "bounce")
    return MessageKind::bounce;
  if (kind == "radio_subscribe")
    return MessageKind::radio_subscribe;
  if (kind == "radio_unsubscribe")
    return MessageKind::radio_unsubscribe;
  if (kind == "radio_reply")
    return MessageKind::radio_reply;
  if (kind == "control_verdict")
    return MessageKind::control_verdict;
  if (kind == "lease_challenge")
    return MessageKind::lease_challenge;
  if (kind == "lease_claim")
    return MessageKind::lease_claim;
  if (kind == "lease_renew")
    return MessageKind::lease_renew;
  if (kind == "lease_release")
    return MessageKind::lease_release;
  if (kind == "lease_reserve")
    return MessageKind::lease_reserve;
  return MessageKind::control;
}

bool is_lease_request(MessageKind kind) {
  return kind == MessageKind::lease_challenge ||
         kind == MessageKind::lease_claim || kind == MessageKind::lease_renew ||
         kind == MessageKind::lease_release ||
         kind == MessageKind::lease_reserve;
}

bool append_bounce(Runtime &runtime, valkeyContext &connection,
                   const Entry &entry, std::string_view reason) {
  const MessageKind kind = message_kind(entry);
  RadioControl radio(runtime);
  if (kind == MessageKind::bounce || kind == MessageKind::radio_reply ||
      kind == MessageKind::control_verdict || radio.is_copy(entry) ||
      is_lease_request(kind)) {
    return false;
  }
  if (kind == MessageKind::control && entry.get("control_type") &&
      !entry.get("control_decided")) {
    return radio.append_verdict(connection, entry, "refused", reason) != 0;
  }
  if (kind == MessageKind::radio_subscribe ||
      kind == MessageKind::radio_unsubscribe) {
    if (!radio.request_answerable(entry))
      return false;
    return radio.append_error_reply(connection, entry, reason) != 0;
  }
  const std::optional<std::string_view> from = entry.text("from");
  const std::optional<std::string_view> mid = entry.text("mid");
  const std::optional<std::string_view> to = entry.get("to");
  if (!from || !mid || !to || !valid_locator(*from))
    return false;

  std::string bounce_mid = "bounce:";
  bounce_mid.reserve(7 + to->size() * 2 + 1 + mid->size());
  for (const char byte : *to) {
    if (byte == '\0')
      bounce_mid += "\\0";
    else if (byte == '\\')
      bounce_mid += "\\\\";
    else
      bounce_mid.push_back(byte);
  }
  bounce_mid.push_back(',');
  bounce_mid.append(*mid);

  Arguments arguments{"XADD",
                      runtime.key("inbox"),
                      "*",
                      "kind",
                      "bounce",
                      "mid",
                      std::move(bounce_mid),
                      "to",
                      std::string(*from),
                      "from",
                      runtime.config().id,
                      "reason",
                      std::string(reason),
                      "orig_mid",
                      std::string(*mid),
                      "orig_to",
                      std::string(*to)};
  if (const auto from_id = entry.get("from_id")) {
    arguments.emplace_back("to_id");
    arguments.emplace_back(*from_id);
  }
  if (const auto body = entry.get("body")) {
    arguments.emplace_back("orig_body");
    arguments.emplace_back(*body);
  }
  return append(connection, arguments);
}

bool dead_letter_copy(Runtime &runtime, valkeyContext &connection,
                      const Entry &entry, std::string_view reason) {
  const std::array extra = {
      std::pair<std::string_view, std::string_view>{"reason", reason},
      std::pair<std::string_view, std::string_view>{"at", runtime.config().id}};
  Reply result = command(connection, xadd(runtime.key("dead"), entry, extra));
  const bool ok = result.get() && result.get()->type == VALKEY_REPLY_STRING;
  if (ok)
    runtime.log("dead-lettered a copy of " + entry.id + ": " +
                std::string(reason));
  return ok;
}

bool dead_letter_impl(Runtime &runtime, valkeyContext &connection,
                      std::string_view stream, const Entry &entry,
                      std::string_view reason) {
  const std::array extra = {
      std::pair<std::string_view, std::string_view>{"reason", reason},
      std::pair<std::string_view, std::string_view>{"at", runtime.config().id}};
  if (!append(connection, Arguments{"MULTI"}) ||
      !append(connection, xadd(runtime.key("dead"), entry, extra))) {
    return false;
  }
  std::size_t queued = 1;
  if (append_bounce(runtime, connection, entry, reason))
    ++queued;
  if (!append(connection,
              Arguments{"XACK", std::string(stream), "router", entry.id}) ||
      !append(connection, Arguments{"XDEL", std::string(stream), entry.id}) ||
      !append(connection, Arguments{"EXEC"})) {
    return false;
  }
  queued += 2;
  for (std::size_t index = 0; index < queued + 2; ++index) {
    if (!next_reply(connection).get())
      return false;
  }
  runtime.log("dead-lettered " + entry.id + " (mid " +
              std::string(entry.get("mid").value_or("-")) +
              "): " + std::string(reason));
  return true;
}

int forward(Runtime &runtime, valkeyContext &destination, std::string_view what,
            const Entry &entry) {
  const std::string fwd = forward_key(runtime, entry);
  const std::string inbox = runtime.key("inbox");
  const std::string mid(entry.get("mid").value_or(""));
  const std::string ttl = std::to_string(runtime.config().dedup_ttl.count());

  for (;;) {
    if (!append(destination, Arguments{"WATCH", fwd}) ||
        !append(destination, Arguments{"GET", fwd}) ||
        !append(destination, Arguments{"TYPE", inbox}) ||
        !append(destination, Arguments{"XLEN", inbox})) {
      return -1;
    }
    std::array<Reply, 4> replies;
    for (Reply &reply : replies) {
      reply = next_reply(destination);
      if (!reply.get())
        return -1;
    }
    const bool duplicate = replies[1].get()->type == VALKEY_REPLY_STRING;
    valkeyReply *query_error = nullptr;
    for (Reply &reply : replies) {
      if (reply.get()->type == VALKEY_REPLY_ERROR && !query_error)
        query_error = reply.get();
    }
    const bool inbox_ok = is_stream_or_none(replies[2].get());
    const bool full = replies[3].get()->type == VALKEY_REPLY_INTEGER &&
                      replies[3].get()->integer >= runtime.config().link_max;
    if (query_error) {
      runtime.log(std::string(what) + " refused WATCH/GET/TYPE/XLEN for " +
                  mid + ": " + std::string(query_error->str, query_error->len));
    } else if (!inbox_ok) {
      runtime.log(std::string(what) + " " + inbox +
                  " is not a stream: keeping " + mid + " pending");
    }
    if (query_error || !inbox_ok || (full && !duplicate)) {
      if (!command(destination, Arguments{"UNWATCH"}).get())
        return -1;
      return 0;
    }
    if (duplicate) {
      if (!command(destination, Arguments{"UNWATCH"}).get())
        return -1;
      return 1;
    }

    if (!append(destination, Arguments{"MULTI"}) ||
        !append(destination, Arguments{"SET", fwd, "1", "NX", "PX", ttl}) ||
        !append(destination, xadd(inbox, entry)) ||
        !append(destination, Arguments{"EXEC"})) {
      return -1;
    }
    std::array<Reply, 4> transaction;
    for (Reply &reply : transaction) {
      reply = next_reply(destination);
      if (!reply.get())
        return -1;
    }
    valkeyReply *execution = transaction[3].get();
    if (execution->type == VALKEY_REPLY_NIL)
      continue;
    if (execution->type == VALKEY_REPLY_ERROR) {
      runtime.log(std::string(what) + " refused " + mid + ": " +
                  std::string(execution->str, execution->len));
      return 0;
    }
    const bool xadd_failed = execution->type == VALKEY_REPLY_ARRAY &&
                             execution->elements == 2 &&
                             execution->element[1]->type == VALKEY_REPLY_ERROR;
    const bool set_done =
        xadd_failed && execution->element[0]->type == VALKEY_REPLY_STATUS;
    if (xadd_failed) {
      runtime.log(
          std::string(what) + " XADD of " + mid + " failed: " +
          std::string(execution->element[1]->str, execution->element[1]->len));
    }
    if (set_done && !command(destination, Arguments{"DEL", fwd}).get())
      return -1;
    return xadd_failed ? 0 : 1;
  }
}

bool has_upstream(const Config &config) { return config.upstream.has_value(); }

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

std::string next_stream_id(const valkeyReply *info, std::int64_t now) {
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
  const auto milliseconds = static_cast<std::uint64_t>(now);
  if (milliseconds > last_ms)
    return std::to_string(milliseconds) + "-0";
  return std::to_string(last_ms) + "-" + std::to_string(last_sequence + 1);
}

int route_entry(Runtime &runtime, valkeyContext &connection,
                const Entry &entry) {
  const auto to = entry.text("to");
  const auto raw_to = entry.get("to");
  const auto mid = entry.text("mid");
  const auto path = entry.get("path");
  const auto hops = entry.get("hops");
  std::string reason;
  Route route;
  if (!raw_to || !mid)
    reason = "malformed";
  else if (!to)
    reason = "invalid";
  else if (path && path_contains(*path, runtime.config().id))
    reason = "loop";
  else {
    const int hop_count = hops ? atoi_compatible(*hops) : 0;
    if (hops && hop_count > runtime.config().max_hops)
      reason = "hops";
    else {
      route = classify(runtime.config(), *to);
      if (route.kind == RouteKind::invalid)
        reason = "invalid";
      else if (route.kind == RouteKind::up && !has_upstream(runtime.config()))
        reason = "noroute";
    }
  }

  const MessageKind kind = message_kind(entry);
  const std::string inbox = runtime.key("inbox");
  if (is_lease_request(kind)) {
    return dead_letter_impl(runtime, connection, inbox, entry,
                            "lease requests go to lease-req")
               ? 1
               : -1;
  }

  RadioControl radio(runtime);
  if (reason.empty() &&
      (kind == MessageKind::radio_subscribe ||
       kind == MessageKind::radio_unsubscribe) &&
      !path) {
    const auto from = entry.text("from");
    Route sender_route;
    if (!from || (sender_route = classify(runtime.config(), *from)).kind !=
                     RouteKind::local) {
      reason = "subscriber not on this node";
    } else {
      Reply registered =
          command(connection, Arguments{"EXISTS", runtime.key("sub:", *from)});
      if (!registered.get())
        return -1;
      if (registered.get()->type != VALKEY_REPLY_INTEGER ||
          registered.get()->integer != 1)
        reason = "unregistered subscriber";
    }
  }
  if (reason.empty() && route.kind == RouteKind::local &&
      (kind == MessageKind::radio_subscribe ||
       kind == MessageKind::radio_unsubscribe)) {
    if (radio.request_answerable(entry))
      return radio.handle_radio_request(connection, entry);
    reason = "malformed";
  }

  const std::string dead = runtime.key("dead");
  const std::string outbox = runtime.key("outbox");
  const std::string lock = runtime.key("router-lock");
  const std::string recipient = to ? std::string(*to) : std::string();
  const std::string sub = runtime.key("sub:", recipient);
  const std::string lease = runtime.key("lease:", recipient);
  const std::string mailbox = runtime.key("mbox:", recipient);
  const std::string child_key = runtime.key("child:", route.child);
  const std::string down = runtime.key("down:", route.child);
  const std::string radio_subs = runtime.key("radio-subs:", recipient);
  const std::string radio_mine = runtime.key("radio-mine:", recipient);
  const std::string control = runtime.key("ctl:", recipient);
  const std::string *link =
      route.kind == RouteKind::up     ? &outbox
      : route.kind == RouteKind::down ? &down
      : kind == MessageKind::radio_reply || kind == MessageKind::control_verdict
          ? &control
          : &mailbox;

  if (!append(connection, Arguments{"WATCH", sub, lease, lock, child_key,
                                    radio_subs, radio_mine}) ||
      !append(connection, Arguments{"EXISTS", sub}) ||
      !append(connection, Arguments{"EXISTS", lease}) ||
      !append(connection, Arguments{"GET", lock}) ||
      !append(connection, Arguments{"EXISTS", child_key}) ||
      !append(connection, Arguments{"TYPE", *link}) ||
      !append(connection, Arguments{"TYPE", dead}) ||
      !append(connection, Arguments{"XLEN", *link}) ||
      !append(connection, Arguments{"GET", radio_subs}) ||
      !append(connection, Arguments{"GET", radio_mine}) ||
      !append(connection, Arguments{"XINFO", "STREAM", *link})) {
    return -1;
  }
  std::array<Reply, 11> queries;
  for (Reply &query : queries) {
    query = next_reply(connection);
    if (!query.get())
      return -1;
  }
  bool sane = queries[1].get()->type == VALKEY_REPLY_INTEGER &&
              queries[2].get()->type == VALKEY_REPLY_INTEGER &&
              queries[4].get()->type == VALKEY_REPLY_INTEGER;
  const bool local = sane && queries[1].get()->integer == 1;
  const bool leased = sane && queries[2].get()->integer == 1;
  const bool child_known = sane && queries[4].get()->integer == 1;
  const bool fenced =
      queries[3].get()->type == VALKEY_REPLY_STRING &&
      std::string_view(queries[3].get()->str, queries[3].get()->len) !=
          runtime.lock_token();
  const bool unlocked = queries[3].get()->type != VALKEY_REPLY_STRING;
  const bool link_ok = is_stream_or_none(queries[5].get());
  const bool dead_ok = is_stream_or_none(queries[6].get());
  const bool full = queries[7].get()->type == VALKEY_REPLY_INTEGER &&
                    queries[7].get()->integer >= runtime.config().link_max;
  std::optional<ActiveSubscriptions> subscriptions;
  if (route.kind == RouteKind::local) {
    subscriptions = radio.active_subscriptions(*queries[8].get());
    if (!subscriptions) {
      runtime.log(radio_subs + " is not a radio record list: keeping " +
                  entry.id + " pending");
      sane = false;
    }
  }
  std::optional<std::string> mirror;
  if (route.kind == RouteKind::local && kind == MessageKind::radio_reply)
    mirror = radio.update_mirror(*queries[9].get(), entry);
  if (!sane)
    runtime.log("unexpected reply while routing " + entry.id);
  if (!sane || fenced || unlocked || !dead_ok) {
    command(connection, Arguments{"UNWATCH"});
    if (!dead_ok)
      runtime.log(dead + " is not a stream: cannot route " + entry.id +
                  ", keeping it pending");
    if (!sane || !dead_ok)
      std::this_thread::sleep_for(std::chrono::seconds(1));
    if (unlocked)
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    return fenced ? -2 : 0;
  }

  const std::size_t copies = route.kind == RouteKind::local && reason.empty() &&
                                     radio.copyable(entry) && subscriptions
                                 ? subscriptions->records.size()
                                 : 0;
  if (reason.empty() && route.kind == RouteKind::local && !local &&
      copies == 0 && kind != MessageKind::radio_reply &&
      kind != MessageKind::control_verdict)
    reason = "unknown";

  ControlDecision decision;
  if (reason.empty() && kind == MessageKind::control) {
    decision = radio.decide_control(connection, entry, route.kind);
    if (decision.refusal)
      reason = *decision.refusal;
  }
  if (reason.empty() && route.kind == RouteKind::down && !child_known)
    reason = "noroute";
  if (reason.empty() && !link_ok)
    reason = "wrongtype";
  if (reason.empty() && route.kind != RouteKind::local && full)
    reason = "linkfull";

  const std::string &target = reason.empty() ? *link : dead;
  Arguments write;
  std::string new_path;
  std::string hop_text;
  if (!reason.empty()) {
    const std::array extra = {Field{"reason", reason},
                              Field{"at", runtime.config().id}};
    write = build_xadd(target, entry, extra);
  } else if (route.kind == RouteKind::local) {
    if (decision.decided) {
      const std::array extra = {Field{"control_decided", "1"}};
      write = build_xadd(target, entry, extra);
    } else {
      write = build_xadd(target, entry);
    }
  } else {
    const std::string_view c_path =
        path ? c_string_view(*path) : std::string_view{};
    new_path = !c_path.empty() ? std::string(c_path) + "," + runtime.config().id
                               : runtime.config().id;
    const int hop_count = hops ? atoi_compatible(*hops) : 0;
    hop_text = std::to_string(hop_count + 1);
    std::vector<Field> extra{{"path", new_path}, {"hops", hop_text}};
    if (decision.decided)
      extra.push_back({"control_decided", "1"});
    write = build_xadd(target, entry, extra);
  }

  const auto radio_source = entry.text("radio_src");
  const auto radio_source_sender = entry.text("radio_source_sender");
  const bool local_radio_copy =
      reason.empty() && route.kind == RouteKind::local &&
      radio.is_copy(entry) && radio_source && radio_source_sender && mid && to;
  const std::int64_t routed_now = now_milliseconds();
  std::string mailbox_id;
  if (local_radio_copy) {
    mailbox_id = next_stream_id(queries[10].get(), routed_now);
    write[2] = mailbox_id;
  }

  WakeTarget wake;
  if (reason.empty() && route.kind == RouteKind::local && local && !leased &&
      kind != MessageKind::radio_reply &&
      kind != MessageKind::control_verdict) {
    wake = Wakes(runtime).resolve(connection, recipient);
  }
  if (!append(connection, Arguments{"MULTI"}) || !append(connection, write))
    return -1;
  std::size_t queued = 1;
  if (local_radio_copy) {
    queued += append_message_state(
        runtime, connection, *mid, *radio_source_sender, *to, mailbox_id,
        routed_now / 1000, *radio_source, *radio_source_sender);
  }
  const std::size_t wake_count =
      wakes_detail::append_inside_delivery(wake.kind)
          ? Wakes(runtime).append(connection, wake, recipient, mid)
          : 0;
  queued += wake_count;
  if (reason.empty() && mirror) {
    if (!append(connection, Arguments{"SET", radio_mine, *mirror}))
      return -1;
    ++queued;
  }
  if (reason.empty() && decision.decided) {
    if (decision.correlation_key && decision.correlation_value) {
      Arguments set{"SET", *decision.correlation_key,
                    *decision.correlation_value};
      if (decision.new_correlation) {
        set.emplace_back("PX");
        set.emplace_back(std::to_string(runtime.config().retention.count()));
      } else {
        set.emplace_back("KEEPTTL");
      }
      if (!append(connection, set))
        return -1;
      ++queued;
    }
    queued += radio.append_verdict(connection, entry, "accepted", "");
  }
  if (reason.empty() && copies != 0) {
    const std::int64_t now = now_milliseconds();
    const std::string source_id = std::to_string(now) + "-0";
    for (const std::vector<std::string> &subscription : subscriptions->records)
      queued += radio.append_copy(connection, entry, source_id, subscription,
                                  now / 1000);
  }
  if (!reason.empty() && reason != "malformed" &&
      append_bounce(runtime, connection, entry, reason))
    ++queued;
  if (!append(connection, Arguments{"XACK", inbox, "router", entry.id}) ||
      !append(connection, Arguments{"XDEL", inbox, entry.id}) ||
      !append(connection, Arguments{"EXEC"}))
    return -1;
  queued += 2;

  bool aborted = false;
  bool failed = false;
  bool write_failed = false;
  for (std::size_t index = 0; index < queued + 2; ++index) {
    Reply response = next_reply(connection);
    if (!response.get())
      return -1;
    if (index == queued + 1) {
      valkeyReply *execution = response.get();
      aborted = execution->type == VALKEY_REPLY_NIL;
      failed = execution->type == VALKEY_REPLY_ERROR;
      if (failed)
        runtime.log("routing " + entry.id +
                    " failed: " + std::string(execution->str, execution->len));
      if (execution->type == VALKEY_REPLY_ARRAY && execution->elements > 0 &&
          execution->element[0]->type == VALKEY_REPLY_ERROR) {
        write_failed = true;
        runtime.log("XADD " + target + " for " + entry.id +
                    " failed after the entry was acknowledged: " +
                    std::string(execution->element[0]->str,
                                execution->element[0]->len));
      }
      if (execution->type == VALKEY_REPLY_ARRAY) {
        for (std::size_t wake_index = 1;
             wake_index <= wake_count && wake_index < execution->elements;
             ++wake_index) {
          if (execution->element[wake_index]->type == VALKEY_REPLY_ERROR)
            runtime.log("wake for " + recipient + " failed: " +
                        std::string(execution->element[wake_index]->str,
                                    execution->element[wake_index]->len));
        }
      }
    }
  }
  if (write_failed) {
    if (target == dead ||
        !dead_letter_copy(runtime, connection, entry, "write-failed")) {
      std::fprintf(stderr,
                   "router[%s] LOST ENTRY %s:", runtime.config().id.c_str(),
                   entry.id.c_str());
      for (const Field &field : entry.fields) {
        std::fputc(' ', stderr);
        std::fwrite(field.name.data(), 1, field.name.size(), stderr);
        std::fputc(' ', stderr);
        std::fwrite(field.value.data(), 1, field.value.size(), stderr);
      }
      std::fputc('\n', stderr);
    }
    return 1;
  }
  if (failed)
    std::this_thread::sleep_for(std::chrono::seconds(1));
  if (!reason.empty() && !aborted && !failed)
    runtime.log("dead-lettered " + entry.id + " (mid " +
                std::string(mid.value_or("-")) + "): " + reason);
  if (wakes_detail::queue_after_delivery(wake.kind, aborted || failed ? 0 : 1))
    Wakes(runtime).queue_machine_wake(connection, wake, recipient, *mid,
                                      now_milliseconds() / 1000);
  return aborted || failed ? 0 : 1;
}

} // namespace

bool dead_letter(Runtime &runtime, valkeyContext &connection,
                 std::string_view stream, const Entry &entry,
                 std::string_view reason) {
  return routing_detail::dead_letter_result([&] {
    return dead_letter_impl(runtime, connection, stream, entry, reason);
  });
}

bool valid_locator(std::string_view locator) noexcept {
  if (locator.empty() || locator.front() == '/' || locator.back() == '/' ||
      locator.find(',') != std::string_view::npos ||
      locator.find("//") != std::string_view::npos) {
    return false;
  }
  for (const unsigned char byte : locator) {
    if (byte < 0x20 || byte == 0x7f)
      return false;
  }
  return true;
}

Route classify(const Config &config, std::string_view address) {
  if (!valid_locator(address))
    return {};
  if (address.size() > config.id.size() && address.starts_with(config.id) &&
      address[config.id.size()] == '/') {
    const std::size_t rest = config.id.size() + 1;
    const std::size_t slash = address.find('/', rest);
    if (slash == std::string_view::npos)
      return {RouteKind::local, {}};
    return {RouteKind::down, std::string(address.substr(0, slash))};
  }
  return {RouteKind::up, {}};
}

bool path_contains(std::string_view path, std::string_view node) noexcept {
  path = c_string_view(path);
  node = c_string_view(node);
  while (!path.empty()) {
    const std::size_t comma = path.find(',');
    const std::string_view component = path.substr(0, comma);
    if (component == node)
      return true;
    if (comma == std::string_view::npos)
      break;
    path.remove_prefix(comma + 1);
  }
  return false;
}

LinkWorker::LinkWorker(Runtime &runtime, std::string source_stream,
                       Endpoint source, Endpoint destination, std::string name)
    : runtime_(&runtime), source_stream_(std::move(source_stream)),
      source_(std::move(source)), destination_(std::move(destination)),
      name_(std::move(name)) {}

void LinkWorker::operator()() {
  Connection source;
  Connection destination;
  std::string from_id = "0";
  std::chrono::milliseconds backoff(100);
  while (!runtime_->stopping()) {
    if (!source) {
      source = runtime_->connect_retry(source_, name_);
      if (!source)
        break;
      ensure_group(*runtime_, *source.get(), source_stream_);
      from_id = "0";
    }
    if (!destination) {
      destination = runtime_->connect_retry(destination_, name_);
      if (!destination)
        break;
      runtime_->log(name_ + " connected");
      backoff = std::chrono::milliseconds(100);
    }

    Reply reply = command(
        *source.get(),
        Arguments{"XREADGROUP", "GROUP", "router", "router", "COUNT", "100",
                  "BLOCK", std::to_string(runtime_->config().block.count()),
                  "STREAMS", source_stream_, from_id});
    if (!reply.get()) {
      runtime_->log(name_ + ": " + source.get()->errstr);
      source = Connection();
      continue;
    }
    if (is_error(reply)) {
      runtime_->log("XREADGROUP " + source_stream_ + ": " + reply.get()->str);
      std::this_thread::sleep_for(std::chrono::seconds(1));
      ensure_group(*runtime_, *source.get(), source_stream_);
      from_id = "0";
      continue;
    }
    std::vector<Entry> entries = StreamCodec::parse_entries(*reply.get());
    if (entries.empty())
      from_id = from_id == "0" ? ">" : "0";
    for (const Entry &entry : entries) {
      if (runtime_->stopping())
        break;
      if (entry.gone || !entry.text("mid") || !entry.text("to")) {
        const bool ok = entry.gone
                            ? acknowledge_and_delete(*runtime_, *source.get(),
                                                     source_stream_, entry.id)
                            : dead_letter(*runtime_, *source.get(),
                                          source_stream_, entry, "malformed");
        if (!ok) {
          source = Connection();
          break;
        }
        continue;
      }
      const int result = routing_detail::link_io_result(
          [&] { return forward(*runtime_, *destination.get(), name_, entry); });
      if (result < 0) {
        runtime_->log(name_ + ": " + destination.get()->errstr + "; retrying");
        destination = Connection();
        from_id = "0";
        break;
      }
      if (result == 0) {
        from_id = "0";
        std::this_thread::sleep_for(backoff);
        backoff = routing_detail::next_link_backoff(backoff);
        break;
      }
      backoff = std::chrono::milliseconds(100);
      if (!acknowledge_and_delete(*runtime_, *source.get(), source_stream_,
                                  entry.id)) {
        source = Connection();
        break;
      }
    }
  }
}

InboxWorker::InboxWorker(Runtime &runtime) : runtime_(&runtime) {}

void InboxWorker::operator()() {
  const std::string inbox = runtime_->key("inbox");
  Connection connection;
  std::string from_id = "0";
  while (!runtime_->stopping()) {
    if (!connection) {
      connection = runtime_->connect_retry(runtime_->config().local, "local");
      if (!connection)
        break;
      ensure_group(*runtime_, *connection.get(), inbox);
      from_id = "0";
    }
    Reply reply = command(
        *connection.get(),
        Arguments{"XREADGROUP", "GROUP", "router", "router", "COUNT", "100",
                  "BLOCK", std::to_string(runtime_->config().block.count()),
                  "STREAMS", inbox, from_id});
    if (!reply.get()) {
      runtime_->log("local: " + std::string(connection.get()->errstr));
      connection = Connection();
      continue;
    }
    if (is_error(reply)) {
      runtime_->log("XREADGROUP inbox: " +
                    std::string(reply.get()->str, reply.get()->len));
      std::this_thread::sleep_for(std::chrono::seconds(1));
      ensure_group(*runtime_, *connection.get(), inbox);
      from_id = "0";
      continue;
    }
    std::vector<Entry> entries = StreamCodec::parse_entries(*reply.get());
    if (entries.empty())
      from_id = from_id == "0" ? ">" : "0";
    for (const Entry &entry : entries) {
      if (entry.gone && !acknowledge_and_delete(*runtime_, *connection.get(),
                                                inbox, entry.id)) {
        connection = Connection();
        break;
      }
      if (!entry.gone) {
        int result = 0;
        try {
          while ((result = route_entry(*runtime_, *connection.get(), entry)) ==
                     0 &&
                 !runtime_->stopping()) {
          }
        } catch (const IoError &) {
          result = -1;
        }
        if (result == -2) {
          runtime_->log("router-lock no longer ours; exiting so that only one "
                        "router runs");
          std::_Exit(3);
        }
        if (result == -1) {
          connection = Connection();
          break;
        }
      }
    }
  }
}

} // namespace vstreams::router
