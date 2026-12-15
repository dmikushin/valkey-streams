#pragma once

#include "router.hpp"

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace vstreams::router {

class StreamCodec {
 public:
  static std::vector<Entry> parse_entries(const valkeyReply& reply);
  static std::vector<Entry> parse_entry_list(const valkeyReply& reply);
  static std::uint64_t id_milliseconds(std::string_view id);
  static int compare_ids(std::string_view left, std::string_view right) noexcept;
};

using Arguments = std::vector<std::string>;
using Records = std::vector<std::vector<std::string>>;

Arguments build_xadd(std::string_view stream, const Entry& entry,
                     std::span<const Field> extra = {});
std::optional<Records> decode_records(std::string_view encoded, std::size_t fields_per_record);
std::string encode_records(const Records& records);
std::int64_t now_milliseconds() noexcept;
std::string random_hex(std::size_t bytes);

class Transaction {
 public:
  explicit Transaction(valkeyContext& connection);
  ~Transaction();
  Transaction(const Transaction&) = delete;
  Transaction& operator=(const Transaction&) = delete;

  void append(std::span<const std::string_view> arguments);
  std::vector<Reply> execute();
  void discard() noexcept;

 private:
  valkeyContext* connection_;
  bool open_ = true;
  std::size_t queued_ = 0;
};

void ensure_group(Runtime& runtime, valkeyContext& connection, std::string_view stream);
bool acknowledge_and_delete(Runtime& runtime, valkeyContext& connection, std::string_view stream,
                            std::string_view id);
int finish_request(Runtime& runtime, valkeyContext& connection, std::string_view stream,
                   const Entry& entry, std::size_t queued, std::string_view operation);
int refuse_request(Runtime& runtime, valkeyContext& connection, std::string_view stream,
                   const Entry& entry, std::string_view owner, std::string_view kind,
                   std::string_view status, std::string_view reason);

}  // namespace vstreams::router
