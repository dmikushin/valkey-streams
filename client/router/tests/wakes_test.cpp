#include "wakes.hpp"

#include <gtest/gtest.h>
#include <valkey/valkey.h>

namespace vstreams::router {
namespace wakes_detail {
void require_append_success(int result);
bool valid_machine_outcome(std::string_view outcome) noexcept;
std::int64_t busy_delay_seconds(std::size_t attempt) noexcept;
bool should_finalize_launch_failed(std::size_t failures) noexcept;
bool budget_exhausted(std::size_t attempts) noexcept;
} // namespace wakes_detail
namespace {

TEST(RouterWakes, AppendFailureStopsBeforeReplyCounting) {
  EXPECT_NO_THROW(wakes_detail::require_append_success(VALKEY_OK));
  EXPECT_THROW(wakes_detail::require_append_success(VALKEY_ERR), IoError);
}

TEST(RouterWakes, MachineOutcomeVocabularyMatchesGateway) {
  EXPECT_TRUE(wakes_detail::valid_machine_outcome("started"));
  EXPECT_TRUE(wakes_detail::valid_machine_outcome("session_busy"));
  EXPECT_TRUE(wakes_detail::valid_machine_outcome("invalid_target"));
  EXPECT_TRUE(wakes_detail::valid_machine_outcome("launch_failed"));
  EXPECT_FALSE(wakes_detail::valid_machine_outcome("failed"));
  EXPECT_FALSE(wakes_detail::valid_machine_outcome(""));
}

TEST(RouterWakes, BusyBackoffAndBudgetsAreBounded) {
  constexpr std::int64_t delays[] = {300, 600, 1200, 2400, 3600, 3600};
  for (std::size_t attempt = 1; attempt <= 6; ++attempt)
    EXPECT_EQ(wakes_detail::busy_delay_seconds(attempt), delays[attempt - 1]);
  EXPECT_FALSE(wakes_detail::should_finalize_launch_failed(2));
  EXPECT_TRUE(wakes_detail::should_finalize_launch_failed(3));
  EXPECT_FALSE(wakes_detail::budget_exhausted(5));
  EXPECT_TRUE(wakes_detail::budget_exhausted(6));
}

} // namespace
} // namespace vstreams::router
