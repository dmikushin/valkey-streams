#include "router.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <optional>
#include <string>
#include <string_view>

namespace vstreams::router {

std::chrono::milliseconds agent_post_dedup_ttl() noexcept;
bool agent_post_has_dedup_record(
    const std::optional<std::string_view> &record) noexcept;
std::string normalize_message_status_reason(std::string_view outcome,
                                            std::string_view reason);
bool message_status_owned_by(std::optional<std::string_view> sender,
                             std::string_view owner) noexcept;
std::string message_state_accepted_at(std::int64_t accepted_at);
std::string
encode_message_state(std::string_view sender, std::string_view recipient,
                     std::string_view mailbox_id, std::string_view outcome,
                     std::string_view reason, std::string_view final_at,
                     std::string_view accepted_at,
                     std::string_view source_msg_id,
                     std::string_view source_sender);
std::optional<std::string> message_state_field(std::string_view encoded,
                                               std::size_t field);
bool message_state_command_allowed(std::string_view command) noexcept;
std::optional<std::string> acknowledge_message_state(std::string_view encoded,
                                                     std::string_view owner,
                                                     std::string_view final_at);
std::vector<std::string>
legacy_pending_entry_ids(std::span<const Entry> mailbox,
                         std::span<const std::string> pending_ids,
                         std::span<const std::string> requested_mids);

TEST(AgentRequestsDedupTest, PostWindowStaysOneHour) {
  EXPECT_EQ(agent_post_dedup_ttl(), std::chrono::hours(1));
}

TEST(AgentRequestsDedupTest, EmptyStoredValueStillMeansExistingRecord) {
  EXPECT_FALSE(agent_post_has_dedup_record(std::nullopt));
  EXPECT_TRUE(agent_post_has_dedup_record(std::string_view{}));
  EXPECT_TRUE(agent_post_has_dedup_record(std::string_view{"digest"}));
}

TEST(AgentRequestsStatusTest, StateUsesNineFieldLengthPrefixedRecord) {
  const std::string encoded =
      encode_message_state("root/sender", "root/recipient", "1-0", "pending",
                           "", "", "1797344158", "", "");
  EXPECT_EQ(message_state_field(encoded, 0), "root/sender");
  EXPECT_EQ(message_state_field(encoded, 2), "1-0");
  EXPECT_EQ(message_state_field(encoded, 3), "pending");
  EXPECT_EQ(message_state_field(encoded, 6), "1797344158");
  EXPECT_EQ(message_state_field(encoded, 8), "");
  EXPECT_FALSE(message_state_field(encoded, 9));
}

TEST(AgentRequestsStatusTest, RejectsEveryHashCommandFromStateWire) {
  EXPECT_TRUE(message_state_command_allowed("GET"));
  EXPECT_TRUE(message_state_command_allowed("SET"));
  EXPECT_FALSE(message_state_command_allowed("HSET"));
  EXPECT_FALSE(message_state_command_allowed("HGETALL"));
  EXPECT_FALSE(message_state_command_allowed("HMGET"));
  EXPECT_FALSE(message_state_command_allowed("HINCRBY"));
}

TEST(AgentRequestsAckTest, FindsStatelessMailAndReceiptsOnlyWhenPending) {
  const std::array mailbox{
      Entry{.id = "1-0", .fields = {{"mid", "legacy"}, {"kind", "bounce"}}},
      Entry{
          .id = "2-0",
          .fields = {{"mid", "receipt:original"}, {"kind", "system_receipt"}}},
      Entry{.id = "3-0", .fields = {{"mid", "already-acked"}}}};
  const std::array<std::string, 2> pending{"1-0", "2-0"};
  const std::array<std::string, 3> requested{"legacy", "receipt:original",
                                             "already-acked"};
  EXPECT_EQ(legacy_pending_entry_ids(mailbox, pending, requested),
            (std::vector<std::string>{"1-0", "2-0"}));
}

TEST(AgentRequestsAckTest, FinalizesOnlyOwnedPendingState) {
  const std::string pending = encode_message_state(
      "root/sender", "root/recipient", "1-0", "pending", "", "", "100", "", "");
  const auto acked =
      acknowledge_message_state(pending, "root/recipient", "200");
  ASSERT_TRUE(acked);
  EXPECT_EQ(message_state_field(*acked, 3), "acked");
  EXPECT_EQ(message_state_field(*acked, 4), "");
  EXPECT_EQ(message_state_field(*acked, 5), "200");
  EXPECT_EQ(message_state_field(*acked, 2), "1-0");
  EXPECT_FALSE(acknowledge_message_state(pending, "root/other", "200"));
  const std::string expired =
      encode_message_state("root/sender", "root/recipient", "1-0", "expired",
                           "retention_expired", "190", "100", "", "");
  EXPECT_FALSE(acknowledge_message_state(expired, "root/recipient", "200"));
}

TEST(AgentRequestsStatusTest, StoresAcceptedAtAsDecimalSeconds) {
  EXPECT_EQ(message_state_accepted_at(0), "0");
  EXPECT_EQ(message_state_accepted_at(1797344158), "1797344158");
}

TEST(AgentRequestsStatusTest, HidesUnknownAndForeignMessagesIdentically) {
  EXPECT_FALSE(message_status_owned_by(std::nullopt, "root/sender"));
  EXPECT_FALSE(message_status_owned_by("root/other", "root/sender"));
  EXPECT_TRUE(message_status_owned_by("root/sender", "root/sender"));
}

TEST(AgentRequestsStatusTest, NormalizesLegacyExpiredReason) {
  EXPECT_EQ(normalize_message_status_reason("expired", ""),
            "retention_expired");
  EXPECT_EQ(normalize_message_status_reason("expired", "retention_expired"),
            "retention_expired");
  EXPECT_EQ(normalize_message_status_reason("undeliverable", "invalid_target"),
            "invalid_target");
  EXPECT_EQ(normalize_message_status_reason("acked", ""), "");
}

} // namespace vstreams::router
