#include "router.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <limits>
#include <span>
#include <string_view>

namespace vstreams::router {

bool radio_expiry_due(std::string_view expires, std::int64_t now) noexcept;
bool radio_tombstone_due(std::string_view inactive_at,
                         std::int64_t cutoff) noexcept;
bool radio_sweep_should_log(bool aborted, bool io_error) noexcept;
void require_radio_append(int status);
bool radio_reply_fields_valid(const Entry &entry) noexcept;
std::size_t radio_reply_reads_before_failure(
    std::span<const bool> reply_available) noexcept;

TEST(RadioControlNumericTest, MalformedExpiryMatchesCAtoll) {
  EXPECT_TRUE(radio_expiry_due("", 1));
  EXPECT_TRUE(radio_expiry_due("malformed", 1));
  EXPECT_TRUE(radio_expiry_due("100junk", 100));
  EXPECT_FALSE(radio_expiry_due("101junk", 100));
}

TEST(RadioControlNumericTest, OverflowingInactiveAtIsRetained) {
  EXPECT_FALSE(radio_tombstone_due("999999999999999999999999", 100));
  EXPECT_TRUE(radio_tombstone_due("malformed", 100));
  EXPECT_TRUE(radio_tombstone_due("100junk", 100));
  EXPECT_FALSE(radio_tombstone_due("101junk", 100));
}

TEST(RadioControlAppendTest, RejectsFailedCommandAppend) {
  EXPECT_NO_THROW(require_radio_append(0));
  EXPECT_THROW(require_radio_append(-1), IoError);
}

TEST(RadioControlReplyTest, RequiresTextReplyIdentityFields) {
  Entry valid{.fields = {{"from", "root/sender"}, {"radio_req", "request"}}};
  Entry missing_from{.fields = {{"radio_req", "request"}}};
  Entry missing_request{.fields = {{"from", "root/sender"}}};
  EXPECT_TRUE(radio_reply_fields_valid(valid));
  EXPECT_FALSE(radio_reply_fields_valid(missing_from));
  EXPECT_FALSE(radio_reply_fields_valid(missing_request));
}

TEST(RadioControlReplyTest, LogsBeforePropagatingIoFailure) {
  EXPECT_TRUE(radio_sweep_should_log(false, true));
  EXPECT_TRUE(radio_sweep_should_log(false, false));
  EXPECT_FALSE(radio_sweep_should_log(true, false));
}

TEST(RadioControlReplyTest, StopsReadingAfterFirstIoFailure) {
  constexpr std::array available{true, true, false, true, true};
  EXPECT_EQ(radio_reply_reads_before_failure(available), 3U);
}

TEST(RadioControlReplyTest, ReadsEveryReplyWhenAvailable) {
  constexpr std::array available{true, true, true, true, true};
  EXPECT_EQ(radio_reply_reads_before_failure(available), available.size());
}

} // namespace vstreams::router
