#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <limits>
#include <string_view>

namespace vstreams::router {

enum class SweepStep { links, mailboxes, wakes, radio, memory, wake_log };
std::int64_t sweep_atoll(std::string_view text);
std::int64_t sweep_retention_cutoff(std::int64_t now,
                                    std::chrono::milliseconds retention);
const std::array<SweepStep, 6> &sweep_schedule();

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
                                  SweepStep::memory, SweepStep::wake_log}));
}

} // namespace vstreams::router
