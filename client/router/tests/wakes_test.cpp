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
bool append_inside_delivery(WakeKind kind) noexcept;
bool queue_after_delivery(WakeKind kind, int delivery_result) noexcept;
bool is_notice_outcome(const Entry &entry) noexcept;
bool valid_notice_outcome(const Entry &entry) noexcept;
struct WakeState {
  std::size_t attempts;
  std::size_t launch_failures;
  std::int64_t next_at;
  std::string last_wake;
};
WakeState decode_state(std::optional<std::string> encoded);
std::string encode_state(const WakeState &state);
bool machine_wake_due(const WakeState &state,
                      std::int64_t now_seconds) noexcept;
bool abandoned_pending(std::int64_t idle_milliseconds) noexcept;
bool current_outcome(const WakeState &state, std::string_view token) noexcept;
std::string wake_state_key(Runtime &runtime, std::string_view reason_message,
                           std::string_view recipient);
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

TEST(RouterWakes, WakeStateUsesOneLengthPrefixedStringRecord) {
  const wakes_detail::WakeState state{6, 2, 12345, "token"};
  const std::string encoded = wakes_detail::encode_state(state);
  const auto decoded = wakes_detail::decode_state(encoded);
  EXPECT_EQ(decoded.attempts, 6u);
  EXPECT_EQ(decoded.launch_failures, 2u);
  EXPECT_EQ(decoded.next_at, 12345);
  EXPECT_EQ(decoded.last_wake, "token");
  EXPECT_EQ(encoded, "1:6,1:2,5:12345,5:token,");
}

TEST(RouterWakes, SameMessageHasIndependentRecipientWakeState) {
  Config config;
  config.prefix = "p:";
  Runtime runtime(std::move(config));
  const std::string first =
      wakes_detail::wake_state_key(runtime, "same-mid", "a");
  const std::string second =
      wakes_detail::wake_state_key(runtime, "same-mid", "b");
  EXPECT_EQ(first, "p:wake-state:same-mid:a");
  EXPECT_EQ(second, "p:wake-state:same-mid:b");
  EXPECT_NE(first, second);
  EXPECT_EQ(first, wakes_detail::wake_state_key(runtime, "same-mid", "a"));
}

TEST(RouterWakes, InFlightTokenBlocksQueueUntilOutcomeOrAbandonment) {
  wakes_detail::WakeState state{1, 0, 0, "current"};
  EXPECT_FALSE(wakes_detail::machine_wake_due(state, 1000));
  EXPECT_FALSE(wakes_detail::abandoned_pending(299999));
  EXPECT_TRUE(wakes_detail::abandoned_pending(300000));
  EXPECT_TRUE(wakes_detail::current_outcome(state, "current"));
  EXPECT_FALSE(wakes_detail::current_outcome(state, "duplicate"));
  state.last_wake.clear();
  state.next_at = 1300;
  EXPECT_FALSE(wakes_detail::machine_wake_due(state, 1299));
  EXPECT_TRUE(wakes_detail::machine_wake_due(state, 1300));
}

TEST(RouterWakes, DuplicateOutcomeCannotMutateClearedStateTwice) {
  wakes_detail::WakeState state{2, 1, 0, "token"};
  ASSERT_TRUE(wakes_detail::current_outcome(state, "token"));
  state.last_wake.clear();
  EXPECT_FALSE(wakes_detail::current_outcome(state, "token"));
  EXPECT_EQ(state.attempts, 2u);
  EXPECT_EQ(state.launch_failures, 1u);
}

TEST(RouterWakes, MachineWakeIsQueuedOnlyAfterCommittedDelivery) {
  EXPECT_TRUE(wakes_detail::append_inside_delivery(WakeKind::notice));
  EXPECT_FALSE(wakes_detail::append_inside_delivery(WakeKind::machine));
  EXPECT_TRUE(wakes_detail::queue_after_delivery(WakeKind::machine, 1));
  EXPECT_FALSE(wakes_detail::queue_after_delivery(WakeKind::machine, 0));
  EXPECT_FALSE(wakes_detail::queue_after_delivery(WakeKind::notice, 1));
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

TEST(RouterWakes, NoticeOutcomeIsDiscriminatedFromMachineOutcome) {
  const Entry notice{.id = "1-0",
                     .fields = {{"kind", "notice_outcome"},
                                {"wake", "w1"},
                                {"outcome", "started"},
                                {"detail", ""},
                                {"addr", "node/a"},
                                {"for", "node/c"}}};
  const Entry legacy{.id = "1-1",
                     .fields = {{"wake", "w1"},
                                {"outcome", "failed"},
                                {"detail", "why"},
                                {"addr", "node/a"},
                                {"for", "node/c"}}};
  const Entry machine{.id = "1-2",
                      .fields = {{"wake", "stream-id"},
                                 {"wake_token", std::string(32, 'a')},
                                 {"addr", "node/a"},
                                 {"for", "node/b"},
                                 {"reason_mid", "m"},
                                 {"attempt", "1"},
                                 {"outcome", "started"},
                                 {"detail", ""},
                                 {"at", "1"}}};
  const Entry malformed_machine{.id = "1-3",
                                .fields = {{"wake", "stream-id"},
                                           {"outcome", "session_busy"},
                                           {"addr", "node/a"},
                                           {"for", "node/b"}}};
  // A machine record cut short still carries machine fields, never notice shape.
  const Entry truncated_machine{.id = "1-4",
                                .fields = {{"wake", "stream-id"},
                                           {"for", "node/b"},
                                           {"reason_mid", "m"},
                                           {"attempt", "1"},
                                           {"outcome", "started"},
                                           {"at", "1"}}};
  const Entry bad_notice{.id = "1-5",
                         .fields = {{"kind", "notice_outcome"},
                                    {"wake", "w1"},
                                    {"outcome", "maybe"},
                                    {"addr", "node/a"},
                                    {"for", "node/c"}}};
  EXPECT_TRUE(wakes_detail::is_notice_outcome(notice));
  EXPECT_TRUE(wakes_detail::valid_notice_outcome(notice));
  EXPECT_TRUE(wakes_detail::is_notice_outcome(legacy));
  EXPECT_TRUE(wakes_detail::valid_notice_outcome(legacy));
  EXPECT_FALSE(wakes_detail::is_notice_outcome(machine));
  EXPECT_FALSE(wakes_detail::valid_notice_outcome(machine));
  EXPECT_FALSE(wakes_detail::is_notice_outcome(malformed_machine));
  EXPECT_FALSE(wakes_detail::is_notice_outcome(truncated_machine));
  EXPECT_TRUE(wakes_detail::is_notice_outcome(bad_notice));
  EXPECT_FALSE(wakes_detail::valid_notice_outcome(bad_notice));
}

} // namespace
} // namespace vstreams::router
