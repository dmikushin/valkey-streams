#include "stream.hpp"

#include <valkey/valkey.h>

#include <array>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <span>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

namespace vstreams::router {
namespace {

std::uint64_t parse_unsigned_prefix(std::string_view value) noexcept {
  std::uint64_t result = 0;
  const char *begin = value.data();
  const char *end = begin;
  while (end != begin + value.size() && *end >= '0' && *end <= '9')
    ++end;
  if (end == begin)
    return 0;
  const auto parsed = std::from_chars(begin, end, result);
  if (parsed.ec == std::errc::result_out_of_range)
    return std::numeric_limits<std::uint64_t>::max();
  return parsed.ec == std::errc{} ? result : 0;
}

std::string_view reply_string(const valkeyReply &reply) noexcept {
  return reply.str == nullptr ? std::string_view{}
                              : std::string_view(reply.str, reply.len);
}

bool c_string_equal(std::string_view left, std::string_view right) noexcept {
  return left.substr(0, left.find('\0')) == right.substr(0, right.find('\0'));
}

} // namespace

std::vector<Entry> StreamCodec::parse_entry_list(const valkeyReply &reply) {
  std::vector<Entry> entries;
  if (reply.type != VALKEY_REPLY_ARRAY)
    return entries;
  entries.reserve(reply.elements);
  for (std::size_t i = 0; i < reply.elements; ++i) {
    const valkeyReply *encoded = reply.element[i];
    if (encoded == nullptr || encoded->type != VALKEY_REPLY_ARRAY ||
        encoded->elements < 2 || encoded->element[0] == nullptr ||
        encoded->element[1] == nullptr) {
      continue;
    }
    Entry entry;
    entry.id.assign(reply_string(*encoded->element[0]));
    const valkeyReply &fields = *encoded->element[1];
    if (fields.type != VALKEY_REPLY_ARRAY) {
      entry.gone = true;
      entries.push_back(std::move(entry));
      continue;
    }
    entry.fields.reserve(fields.elements / 2);
    for (std::size_t field = 0; field + 1 < fields.elements; field += 2) {
      if (fields.element[field] == nullptr ||
          fields.element[field + 1] == nullptr)
        continue;
      entry.fields.push_back(
          {std::string(reply_string(*fields.element[field])),
           std::string(reply_string(*fields.element[field + 1]))});
    }
    entries.push_back(std::move(entry));
  }
  return entries;
}

std::vector<Entry> StreamCodec::parse_entries(const valkeyReply &reply) {
  if (reply.type != VALKEY_REPLY_ARRAY || reply.elements == 0 ||
      reply.element[0] == nullptr)
    return {};
  const valkeyReply &stream = *reply.element[0];
  if (stream.type != VALKEY_REPLY_ARRAY || stream.elements < 2 ||
      stream.element[1] == nullptr)
    return {};
  return parse_entry_list(*stream.element[1]);
}

Arguments build_xadd(std::string_view stream, const Entry &entry,
                     std::span<const Field> extra) {
  Arguments arguments = {"XADD", std::string(stream), "*"};
  for (const Field &field : entry.fields) {
    bool overridden = false;
    for (const Field &replacement : extra) {
      if (c_string_equal(field.name, replacement.name)) {
        overridden = true;
        break;
      }
    }
    if (!overridden) {
      arguments.push_back(field.name);
      arguments.push_back(field.value);
    }
  }
  for (const Field &field : extra) {
    arguments.push_back(field.name);
    arguments.push_back(field.value);
  }
  return arguments;
}

std::optional<Records> decode_records(std::string_view encoded,
                                      std::size_t fields_per_record) {
  if (fields_per_record == 0)
    return std::nullopt;
  Records records;
  std::vector<std::string> record;
  std::size_t position = 0;
  while (position < encoded.size()) {
    const std::size_t digits = position;
    std::size_t length = 0;
    while (position < encoded.size() && encoded[position] >= '0' &&
           encoded[position] <= '9') {
      const unsigned digit = static_cast<unsigned>(encoded[position] - '0');
      if (length > (std::numeric_limits<std::size_t>::max() - digit) / 10)
        return std::nullopt;
      length = length * 10 + digit;
      ++position;
    }
    if (position == digits || position >= encoded.size() ||
        encoded[position] != ':')
      return std::nullopt;
    ++position;
    if (length >= encoded.size() - position ||
        encoded[position + length] != ',')
      return std::nullopt;
    record.emplace_back(encoded.substr(position, length));
    position += length + 1;
    if (record.size() == fields_per_record) {
      records.push_back(std::move(record));
      record.clear();
    }
  }
  if (!record.empty())
    return std::nullopt;
  return records;
}

std::string encode_records(const Records &records) {
  std::string encoded;
  for (const auto &record : records) {
    for (const std::string &value : record) {
      encoded += std::to_string(value.size());
      encoded.push_back(':');
      encoded += value;
      encoded.push_back(',');
    }
  }
  return encoded;
}

std::int64_t now_milliseconds() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::string random_hex(std::size_t bytes) {
  if (bytes > 32)
    std::abort();
  std::array<unsigned char, 32> random{};
  std::FILE *file = std::fopen("/dev/urandom", "rb");
  if (file == nullptr || std::fread(random.data(), 1, bytes, file) != bytes) {
    if (file != nullptr)
      std::fclose(file);
    std::fputs("valkey-router: cannot read /dev/urandom\n", stderr);
    std::abort();
  }
  std::fclose(file);
  constexpr char digits[] = "0123456789abcdef";
  std::string encoded(bytes * 2, '\0');
  for (std::size_t i = 0; i < bytes; ++i) {
    encoded[2 * i] = digits[random[i] >> 4];
    encoded[2 * i + 1] = digits[random[i] & 0x0f];
  }
  return encoded;
}

std::uint64_t StreamCodec::id_milliseconds(std::string_view id) {
  return parse_unsigned_prefix(id);
}

int StreamCodec::compare_ids(std::string_view left,
                             std::string_view right) noexcept {
  const std::uint64_t left_ms = parse_unsigned_prefix(left);
  const std::uint64_t right_ms = parse_unsigned_prefix(right);
  if (left_ms != right_ms)
    return left_ms < right_ms ? -1 : 1;
  const std::size_t left_dash = left.find('-');
  const std::size_t right_dash = right.find('-');
  const std::uint64_t left_sequence =
      left_dash == std::string_view::npos
          ? 0
          : parse_unsigned_prefix(left.substr(left_dash + 1));
  const std::uint64_t right_sequence =
      right_dash == std::string_view::npos
          ? 0
          : parse_unsigned_prefix(right.substr(right_dash + 1));
  return left_sequence < right_sequence   ? -1
         : left_sequence > right_sequence ? 1
                                          : 0;
}

Transaction::Transaction(valkeyContext &connection) : connection_(&connection) {
  if (valkeyAppendCommand(connection_, "MULTI") != VALKEY_OK)
    open_ = false;
}

Transaction::~Transaction() { discard(); }

void Transaction::append(std::span<const std::string_view> arguments) {
  if (!open_ || arguments.empty())
    return;
  std::vector<const char *> values;
  std::vector<std::size_t> lengths;
  values.reserve(arguments.size());
  lengths.reserve(arguments.size());
  for (std::string_view argument : arguments) {
    values.push_back(argument.data());
    lengths.push_back(argument.size());
  }
  if (valkeyAppendCommandArgv(connection_, static_cast<int>(values.size()),
                              values.data(), lengths.data()) == VALKEY_OK)
    ++queued_;
  else
    open_ = false;
}

std::vector<Reply> Transaction::execute() {
  if (!open_ || valkeyAppendCommand(connection_, "EXEC") != VALKEY_OK) {
    open_ = false;
    return {};
  }
  const std::size_t replies = queued_ + 2;
  open_ = false;
  queued_ = 0;
  std::vector<Reply> result;
  result.reserve(replies);
  for (std::size_t i = 0; i < replies; ++i) {
    valkeyReply *reply = nullptr;
    if (valkeyGetReply(connection_, reinterpret_cast<void **>(&reply)) !=
        VALKEY_OK)
      break;
    result.emplace_back(reply);
  }
  return result;
}

void Transaction::discard() noexcept {
  if (!open_)
    return;
  if (valkeyAppendCommand(connection_, "DISCARD") == VALKEY_OK) {
    const std::size_t replies = queued_ + 2;
    for (std::size_t i = 0; i < replies; ++i) {
      valkeyReply *reply = nullptr;
      if (valkeyGetReply(connection_, reinterpret_cast<void **>(&reply)) !=
          VALKEY_OK)
        break;
      Reply cleanup(reply);
    }
  }
  open_ = false;
  queued_ = 0;
}

void ensure_group(Runtime &runtime, valkeyContext &connection,
                  std::string_view stream) {
  const std::array<std::string_view, 6> arguments = {
      "XGROUP", "CREATE", stream, "router", "0", "MKSTREAM"};
  std::array<const char *, 6> values{};
  std::array<std::size_t, 6> lengths{};
  for (std::size_t i = 0; i < arguments.size(); ++i) {
    values[i] = arguments[i].data();
    lengths[i] = arguments[i].size();
  }
  Reply reply(static_cast<valkeyReply *>(
      valkeyCommandArgv(&connection, static_cast<int>(values.size()),
                        values.data(), lengths.data())));
  if (reply.get() == nullptr || reply.get()->type != VALKEY_REPLY_ERROR)
    return;
  const std::string_view error = reply_string(*reply.get());
  if (!error.starts_with("BUSYGROUP"))
    runtime.log("XGROUP CREATE " + std::string(stream) + ": " +
                std::string(error));
}

bool acknowledge_and_delete(Runtime &, valkeyContext &connection,
                            std::string_view stream, std::string_view id) {
  Transaction transaction(connection);
  const std::array<std::string_view, 4> acknowledge = {"XACK", stream, "router",
                                                       id};
  const std::array<std::string_view, 3> remove = {"XDEL", stream, id};
  transaction.append(acknowledge);
  transaction.append(remove);
  return transaction.execute().size() == 4;
}

int finish_request(Runtime &runtime, valkeyContext &connection,
                   std::string_view stream, const Entry &entry,
                   std::size_t queued, std::string_view operation) {
  const auto append = [&connection](
                          std::span<const std::string_view> arguments) {
    std::vector<const char *> values;
    std::vector<std::size_t> lengths;
    values.reserve(arguments.size());
    lengths.reserve(arguments.size());
    for (std::string_view argument : arguments) {
      values.push_back(argument.data());
      lengths.push_back(argument.size());
    }
    return valkeyAppendCommandArgv(&connection, static_cast<int>(values.size()),
                                   values.data(), lengths.data());
  };
  const std::array<std::string_view, 4> acknowledge = {"XACK", stream, "router",
                                                       entry.id};
  const std::array<std::string_view, 3> remove = {"XDEL", stream, entry.id};
  const std::array<std::string_view, 1> execute = {"EXEC"};
  append(acknowledge);
  append(remove);
  append(execute);
  queued += 2;
  bool io_error = false;
  bool aborted = false;
  bool failed = false;
  for (std::size_t i = 0; i < queued + 2; ++i) {
    valkeyReply *raw = nullptr;
    if (valkeyGetReply(&connection, reinterpret_cast<void **>(&raw)) !=
        VALKEY_OK) {
      io_error = true;
      break;
    }
    Reply reply(raw);
    if (i > 0 && i <= queued && raw->type == VALKEY_REPLY_ERROR) {
      runtime.log(std::string(operation) + " " + entry.id + ": command " +
                  std::to_string(i - 1) +
                  " not queued: " + std::string(reply_string(*raw)));
    }
    if (i == queued + 1) {
      aborted = raw->type == VALKEY_REPLY_NIL;
      failed = raw->type == VALKEY_REPLY_ERROR;
      if (failed)
        runtime.log(std::string(operation) + " " + entry.id +
                    " failed: " + std::string(reply_string(*raw)));
      if (raw->type == VALKEY_REPLY_ARRAY) {
        for (std::size_t command = 0; command < raw->elements; ++command) {
          const valkeyReply *result = raw->element[command];
          if (result != nullptr && result->type == VALKEY_REPLY_ERROR) {
            runtime.log(std::string(operation) + " " + entry.id + ": command " +
                        std::to_string(command) +
                        " failed: " + std::string(reply_string(*result)));
          }
        }
      }
    }
  }
  if (io_error)
    return -1;
  if (failed)
    std::this_thread::sleep_for(std::chrono::seconds(1));
  return aborted || failed ? 0 : 1;
}

int refuse_request(Runtime &runtime, valkeyContext &connection,
                   std::string_view stream, const Entry &entry,
                   std::string_view owner, std::string_view kind,
                   std::string_view status, std::string_view reason) {
  const auto append = [&connection](const Arguments &arguments) {
    std::vector<const char *> values;
    std::vector<std::size_t> lengths;
    values.reserve(arguments.size());
    lengths.reserve(arguments.size());
    for (const std::string &argument : arguments) {
      values.push_back(argument.data());
      lengths.push_back(argument.size());
    }
    return valkeyAppendCommandArgv(&connection, static_cast<int>(values.size()),
                                   values.data(), lengths.data());
  };
  append({"MULTI"});
  std::size_t queued = 0;
  if (kind == "radio_subscribe" || kind == "radio_unsubscribe") {
    const std::string request(entry.text("radio_req").value_or(""));
    append({"XADD", runtime.key("ctl:", owner), "*", "kind", "radio_reply",
            "radio_req", request, "radio_status", "error", "radio_error",
            std::string(reason)});
    ++queued;
  } else if (const auto request = entry.text("post_req")) {
    append({"XADD", runtime.key("ctl:", owner), "*", "kind", "post_reply",
            "post_req", std::string(*request), "post_status",
            std::string(status), "post_reason", std::string(reason)});
    ++queued;
  }
  runtime.log("request " + entry.id + " of " + std::string(owner) +
              " refused: " + std::string(reason));
  return finish_request(runtime, connection, stream, entry, queued, "request");
}

} // namespace vstreams::router
