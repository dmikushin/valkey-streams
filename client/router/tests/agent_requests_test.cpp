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

TEST(AgentRequestsDedupTest, PostWindowStaysOneHour) {
  EXPECT_EQ(agent_post_dedup_ttl(), std::chrono::hours(1));
}

TEST(AgentRequestsDedupTest, EmptyStoredValueStillMeansExistingRecord) {
  EXPECT_FALSE(agent_post_has_dedup_record(std::nullopt));
  EXPECT_TRUE(agent_post_has_dedup_record(std::string_view{}));
  EXPECT_TRUE(agent_post_has_dedup_record(std::string_view{"digest"}));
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
