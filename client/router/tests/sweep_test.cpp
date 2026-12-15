#include "sweep_test_api.hpp"

#include <gtest/gtest.h>

#include <limits>

namespace vstreams::router {

TEST(SweepNumericTest, MatchesAtollInputsUsedByRadioRecords) {
  EXPECT_EQ(sweep_atoll("abc"), 0);
  EXPECT_EQ(sweep_atoll("100abc"), 100);
  EXPECT_EQ(sweep_atoll(" 100"), 100);
  EXPECT_EQ(sweep_atoll("+100"), 100);
  EXPECT_EQ(sweep_atoll("5x"), 5);
  EXPECT_EQ(sweep_atoll("5000000000000junk"), 5000000000000LL);
  EXPECT_EQ(sweep_atoll("999999999999999999999999"),
            std::numeric_limits<long long>::max());
  EXPECT_EQ(sweep_atoll("-999999999999999999999999"),
            std::numeric_limits<long long>::min());
}

TEST(SweepRoundTest, UsesOneCutoffAndLogsWakesAfterMemory) {
  constexpr std::int64_t now = 9000000;
  constexpr auto retention = std::chrono::milliseconds(7000000);
  const std::int64_t cutoff = sweep_retention_cutoff(now, retention);
  EXPECT_EQ(cutoff, 2000000);
  EXPECT_EQ(sweep_retention_cutoff(now, retention), cutoff);

  const auto &schedule = sweep_schedule();
  EXPECT_EQ(schedule, (std::array{SweepStep::links, SweepStep::mailboxes,
                                  SweepStep::wakes, SweepStep::radio,
                                  SweepStep::registrations, SweepStep::memory,
                                  SweepStep::wake_log}));
}

} // namespace vstreams::router
