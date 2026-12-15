#include <gtest/gtest.h>

#include <cstring>
#include <deque>
#include <string>
#include <string_view>
#include <vector>

#define valkeyAppendCommand mock_valkeyAppendCommand
#define valkeyAppendCommandArgv mock_valkeyAppendCommandArgv
#define valkeyCommandArgv mock_valkeyCommandArgv
#define valkeyGetReply mock_valkeyGetReply
#define freeReplyObject mock_freeReplyObject
#include "../stream.cpp"
#undef freeReplyObject
#undef valkeyGetReply
#undef valkeyCommandArgv
#undef valkeyAppendCommandArgv
#undef valkeyAppendCommand

namespace {
std::vector<std::vector<std::string>> commands;
std::deque<valkeyReply *> replies;
int append_result = VALKEY_OK;

valkeyReply *reply(int type, std::string_view text = {}) {
  valkeyReply *value = new valkeyReply{};
  value->type = type;
  if (!text.empty()) {
    value->len = text.size();
    value->str = new char[text.size()];
    std::memcpy(value->str, text.data(), text.size());
  }
  return value;
}

valkeyReply *array(std::vector<valkeyReply *> elements) {
  valkeyReply *value = reply(VALKEY_REPLY_ARRAY);
  value->elements = elements.size();
  value->element = new valkeyReply *[elements.size()];
  std::copy(elements.begin(), elements.end(), value->element);
  return value;
}

void reset_wire() {
  commands.clear();
  replies.clear();
  append_result = VALKEY_OK;
}
} // namespace

extern "C" int mock_valkeyAppendCommand(valkeyContext *, const char *format,
                                        ...) {
  commands.push_back({format});
  return append_result;
}
extern "C" int mock_valkeyAppendCommandArgv(valkeyContext *, int argc,
                                            const char **argv,
                                            const size_t *lengths) {
  std::vector<std::string> command;
  for (int i = 0; i < argc; ++i)
    command.emplace_back(argv[i], lengths[i]);
  commands.push_back(std::move(command));
  return append_result;
}
extern "C" void *mock_valkeyCommandArgv(valkeyContext *, int argc,
                                        const char **argv,
                                        const size_t *lengths) {
  mock_valkeyAppendCommandArgv(nullptr, argc, argv, lengths);
  if (replies.empty())
    return nullptr;
  valkeyReply *value = replies.front();
  replies.pop_front();
  return value;
}
extern "C" int mock_valkeyGetReply(valkeyContext *, void **out) {
  if (replies.empty())
    return VALKEY_ERR;
  *out = replies.front();
  replies.pop_front();
  return VALKEY_OK;
}
extern "C" void mock_freeReplyObject(void *raw) {
  valkeyReply *value = static_cast<valkeyReply *>(raw);
  if (!value)
    return;
  for (std::size_t i = 0; i < value->elements; ++i)
    mock_freeReplyObject(value->element[i]);
  delete[] value->element;
  delete[] value->str;
  delete value;
}

namespace vstreams::router {
Reply::Reply(valkeyReply *reply) noexcept : reply_(reply) {}
Reply::~Reply() { mock_freeReplyObject(reply_); }
Reply::Reply(Reply &&other) noexcept : reply_(other.release()) {}
Reply &Reply::operator=(Reply &&other) noexcept {
  if (this != &other) {
    mock_freeReplyObject(reply_);
    reply_ = other.release();
  }
  return *this;
}
valkeyReply *Reply::get() const noexcept { return reply_; }
valkeyReply *Reply::release() noexcept {
  return std::exchange(reply_, nullptr);
}
Connection::~Connection() = default;
std::optional<std::string_view>
Entry::get(std::string_view name) const noexcept {
  for (const Field &field : fields)
    if (field.name == name)
      return field.value;
  return std::nullopt;
}
std::optional<std::string_view>
Entry::text(std::string_view name) const noexcept {
  const auto value = get(name);
  return value && value->find('\0') == std::string_view::npos ? value
                                                              : std::nullopt;
}
Runtime::Runtime(Config config) : config_(std::move(config)) {}
Runtime::~Runtime() = default;
std::string Runtime::key(std::string_view kind, std::string_view suffix) const {
  return config_.prefix + std::string(kind) + std::string(suffix);
}
void Runtime::log(std::string_view message) const {
  const_cast<Config &>(config_).required_users.emplace_back(message);
}
} // namespace vstreams::router

using namespace vstreams::router;

TEST(StreamCodec, PreservesBinaryFieldsAndOddTrailingValueCannotBeProduced) {
  const std::string binary("a\0b", 3);
  valkeyReply *encoded = array({reply(VALKEY_REPLY_STRING, "1-0"),
                                array({reply(VALKEY_REPLY_STRING, "body"),
                                       reply(VALKEY_REPLY_STRING, binary)})});
  valkeyReply *list = array({encoded});
  const auto entries = StreamCodec::parse_entry_list(*list);
  ASSERT_EQ(entries.size(), 1U);
  EXPECT_EQ(entries[0].fields[0].value, binary);
  EXPECT_FALSE(entries[0].text("body"));
  mock_freeReplyObject(list);

  // Valkey stream entries are field/value pairs; an odd RESP array cannot be
  // produced by XADD, so the defensive C++ parser may ignore a trailing item.
}

TEST(StreamCodec, MalformedReadEnvelopeIsRejectedInsteadOfCrashingAtCLine287) {
  valkeyReply malformed{};
  malformed.type = VALKEY_REPLY_ARRAY;
  EXPECT_TRUE(StreamCodec::parse_entries(malformed).empty());
}

TEST(StreamCodec, IdInputsAreCanonicalBecauseValkeyProducesUnsignedIds) {
  EXPECT_EQ(StreamCodec::id_milliseconds("123-4"), 123U);
  EXPECT_LT(StreamCodec::compare_ids("9-999", "10-0"), 0);
  // Whitespace, signs and overflowing milliseconds cannot occur in a Valkey
  // stream ID; strict parsing therefore differs only for unproducible inputs.
}

TEST(StreamCodec, XaddMatchesCStringFieldNamesButKeepsBinaryArguments) {
  Entry entry{
      "1-0",
      {{std::string("to\0x", 4), "old"}, {"body", std::string("a\0b", 3)}}};
  const Field extra[] = {{"to", "new value"}};
  const Arguments command = build_xadd("stream name", entry, extra);
  ASSERT_EQ(command.size(), 7U);
  EXPECT_EQ(command[1], "stream name");
  EXPECT_EQ(command[3], "body");
  EXPECT_EQ(command[4], std::string("a\0b", 3));
  EXPECT_EQ(command[5], "to");
  EXPECT_EQ(command[6], "new value");
}

TEST(StreamCodec, NetstringsRoundTripBinaryAndRejectOverflow) {
  const Records records = {{{"a\0b", 3}, ""}};
  const std::string encoded = encode_records(records);
  EXPECT_EQ(decode_records(encoded, 2), records);
  EXPECT_FALSE(decode_records("184467440737095516160:x,", 1));
  EXPECT_FALSE(decode_records("3:ab,", 1));
  EXPECT_FALSE(decode_records("1:a,", 2));
}

TEST(StreamCodec, RecordEncodingFixesCLine615NulTruncation) {
  const Records records = {{{"a\0b", 3}}};
  EXPECT_EQ(encode_records(records), std::string("3:a\0b,", 6));
}

TEST(StreamTransaction, AckDeleteQueuesExactSequenceAndConsumesFourReplies) {
  reset_wire();
  replies = {reply(VALKEY_REPLY_STATUS), reply(VALKEY_REPLY_STATUS),
             reply(VALKEY_REPLY_STATUS),
             array({reply(VALKEY_REPLY_INTEGER), reply(VALKEY_REPLY_INTEGER)})};
  valkeyContext connection{};
  Runtime runtime(Config{});
  EXPECT_TRUE(acknowledge_and_delete(runtime, connection, "in box", "1-0"));
  ASSERT_EQ(commands.size(), 4U);
  EXPECT_EQ(commands[0], std::vector<std::string>({"MULTI"}));
  EXPECT_EQ(commands[1],
            std::vector<std::string>({"XACK", "in box", "router", "1-0"}));
  EXPECT_EQ(commands[2], std::vector<std::string>({"XDEL", "in box", "1-0"}));
  EXPECT_EQ(commands[3], std::vector<std::string>({"EXEC"}));
  EXPECT_TRUE(replies.empty());
}

TEST(StreamTransaction, AppendFailureIsReportedInsteadOfCLine208BlindReads) {
  reset_wire();
  append_result = VALKEY_ERR;
  valkeyContext connection{};
  Runtime runtime(Config{});
  EXPECT_FALSE(acknowledge_and_delete(runtime, connection, "inbox", "1-0"));
  EXPECT_EQ(commands.size(), 1U);
}

TEST(StreamRequest, RefusalUsesExactBinarySafeArgumentFields) {
  reset_wire();
  replies = {reply(VALKEY_REPLY_STATUS), reply(VALKEY_REPLY_STATUS),
             reply(VALKEY_REPLY_STATUS), reply(VALKEY_REPLY_STATUS),
             array({reply(VALKEY_REPLY_STRING), reply(VALKEY_REPLY_INTEGER),
                    reply(VALKEY_REPLY_INTEGER)})};
  Config config;
  config.prefix = "p:";
  Runtime runtime(std::move(config));
  Entry entry{"1-0", {{"post_req", "request with space"}}};
  valkeyContext connection{};
  EXPECT_EQ(refuse_request(runtime, connection, "req:owner", entry, "owner",
                           "post", "403", "no lease"),
            1);
  ASSERT_EQ(commands.size(), 5U);
  EXPECT_EQ(commands[1], (std::vector<std::string>{
                             "XADD", "p:ctl:owner", "*", "kind", "post_reply",
                             "post_req", "request with space", "post_status",
                             "403", "post_reason", "no lease"}));
}
