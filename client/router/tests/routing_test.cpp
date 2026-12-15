#include "routing.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <functional>

namespace vstreams::router {
namespace routing_detail {
int atoi_compatible(std::string_view text) noexcept;
std::string_view c_string_view(std::string_view text) noexcept;
std::chrono::milliseconds
next_link_backoff(std::chrono::milliseconds current) noexcept;
void require_append_success(int result);
int link_io_result(const std::function<int()> &operation) noexcept;
bool dead_letter_result(const std::function<bool()> &operation) noexcept;
} // namespace routing_detail
namespace {

TEST(RouterRouting, LocatorsRejectReservedAndEmptySegments) {
  const std::vector<std::string> invalid{
      "", "/r", "r/", "r//x", "r,x", "r\nx", "r\x7fx", std::string("r\0x", 3)};
  for (const auto &value : invalid)
    EXPECT_FALSE(valid_locator(value)) << value;
  EXPECT_TRUE(valid_locator("r"));
  EXPECT_TRUE(valid_locator("r/site:one/agent"));
}

TEST(RouterRouting, ClassificationRequiresExactNodeComponents) {
  Config root;
  root.id = "r";
  EXPECT_EQ(classify(root, "r/a").kind, RouteKind::local);
  const auto down = classify(root, "r/site/a");
  EXPECT_EQ(down.kind, RouteKind::down);
  EXPECT_EQ(down.child, "r/site");
  EXPECT_EQ(classify(root, "rx/a").kind, RouteKind::up);
  EXPECT_EQ(classify(root, "other/a").kind, RouteKind::up);
  EXPECT_EQ(classify(root, "r//a").kind, RouteKind::invalid);

  Config site;
  site.id = "r/site";
  EXPECT_EQ(classify(site, "r/site/a").kind, RouteKind::local);
  EXPECT_EQ(classify(site, "r/site/deep/a").kind, RouteKind::down);
  EXPECT_EQ(classify(site, "r/other/a").kind, RouteKind::up);
  EXPECT_EQ(classify(site, "r/site2/a").kind, RouteKind::up);
}

TEST(RouterRouting, PathMatchingUsesWholeComponentsAndCStrings) {
  EXPECT_TRUE(path_contains("r/a,r/b,r/c", "r/b"));
  EXPECT_TRUE(path_contains("r/b", "r/b"));
  EXPECT_FALSE(path_contains("r/ab,r/c", "r/a"));
  EXPECT_FALSE(path_contains("r/a2", "r/a"));
  EXPECT_FALSE(path_contains("", "r/a"));
  EXPECT_TRUE(path_contains(std::string_view("r/b\0,r/c", 9), "r/b"));
  EXPECT_FALSE(path_contains(std::string_view("r/a\0,r/b", 9), "r/b"));
}

TEST(RouterRouting, HopParsingMatchesAtoiOnValkeyFields) {
  EXPECT_EQ(routing_detail::atoi_compatible("+20"), 20);
  EXPECT_EQ(routing_detail::atoi_compatible(" 20"), 20);
  EXPECT_EQ(routing_detail::atoi_compatible("20abc"), 20);
  EXPECT_EQ(routing_detail::atoi_compatible(std::string_view("20\0abc", 6)),
            20);
  EXPECT_EQ(routing_detail::atoi_compatible("not-a-number"), 0);
  EXPECT_EQ(routing_detail::atoi_compatible("999999999999999999999"),
            std::atoi("999999999999999999999"));
}

TEST(RouterRouting, CStringsTruncateKindsAndForwardedPathsAtNul) {
  EXPECT_EQ(routing_detail::c_string_view(std::string_view("text\0x", 6)),
            "text");
  EXPECT_EQ(routing_detail::c_string_view(std::string_view("r/a\0,r/b", 9)),
            "r/a");
}

TEST(RouterRouting, LinkBackoffMatchesTheC6400MillisecondCeiling) {
  using namespace std::chrono_literals;
  EXPECT_EQ(routing_detail::next_link_backoff(100ms), 200ms);
  EXPECT_EQ(routing_detail::next_link_backoff(3200ms), 6400ms);
  EXPECT_EQ(routing_detail::next_link_backoff(6400ms), 6400ms);
}

TEST(RouterRouting, AppendFailureStopsBeforeReplyCounting) {
  EXPECT_NO_THROW(routing_detail::require_append_success(0));
  EXPECT_THROW(routing_detail::require_append_success(-1), IoError);
}

TEST(RouterRouting, ForwardAppendFailureBecomesReconnectResult) {
  const int result = routing_detail::link_io_result([]() -> int {
    routing_detail::require_append_success(-1);
    return 1;
  });
  EXPECT_EQ(result, -1);
}

TEST(RouterRouting, DeadLetterAppendFailureReturnsFalse) {
  const bool result = routing_detail::dead_letter_result([]() -> bool {
    routing_detail::require_append_success(-1);
    return true;
  });
  EXPECT_FALSE(result);
}

} // namespace
} // namespace vstreams::router
