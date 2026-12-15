#include <gtest/gtest.h>

#include <chrono>
#include <optional>
#include <string_view>

namespace vstreams::router {

std::chrono::milliseconds agent_post_dedup_ttl() noexcept;
bool agent_post_has_dedup_record(
    const std::optional<std::string_view> &record) noexcept;

TEST(AgentRequestsDedupTest, PostWindowStaysOneHour) {
  EXPECT_EQ(agent_post_dedup_ttl(), std::chrono::hours(1));
}

TEST(AgentRequestsDedupTest, EmptyStoredValueStillMeansExistingRecord) {
  EXPECT_FALSE(agent_post_has_dedup_record(std::nullopt));
  EXPECT_TRUE(agent_post_has_dedup_record(std::string_view{}));
  EXPECT_TRUE(agent_post_has_dedup_record(std::string_view{"digest"}));
}

} // namespace vstreams::router
