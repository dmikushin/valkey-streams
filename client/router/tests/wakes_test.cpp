#include "wakes.hpp"

#include <gtest/gtest.h>
#include <valkey/valkey.h>

namespace vstreams::router {
namespace wakes_detail {
void require_append_success(int result);
} // namespace wakes_detail
namespace {

TEST(RouterWakes, AppendFailureStopsBeforeReplyCounting) {
  EXPECT_NO_THROW(wakes_detail::require_append_success(VALKEY_OK));
  EXPECT_THROW(wakes_detail::require_append_success(VALKEY_ERR), IoError);
}

} // namespace
} // namespace vstreams::router
