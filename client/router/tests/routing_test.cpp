#include "routing.hpp"

#include <gtest/gtest.h>

namespace vstreams::router {
namespace {

TEST(RouterRouting, LocatorsRejectReservedAndEmptySegments) {
  const std::vector<std::string> invalid{"", "/r", "r/", "r//x", "r,x", "r\nx", "r\x7fx",
                                         std::string("r\0x", 3)};
  for (const auto& value : invalid) EXPECT_FALSE(valid_locator(value)) << value;
  EXPECT_TRUE(valid_locator("r"));
  EXPECT_TRUE(valid_locator("r/site:one/agent"));
}

TEST(RouterRouting, ClassificationRequiresExactNodeComponents) {
  Config root; root.id = "r";
  EXPECT_EQ(classify(root, "r/a").kind, RouteKind::local);
  const auto down = classify(root, "r/site/a");
  EXPECT_EQ(down.kind, RouteKind::down);
  EXPECT_EQ(down.child, "r/site");
  EXPECT_EQ(classify(root, "rx/a").kind, RouteKind::up);
  EXPECT_EQ(classify(root, "other/a").kind, RouteKind::up);
  EXPECT_EQ(classify(root, "r//a").kind, RouteKind::invalid);

  Config site; site.id = "r/site";
  EXPECT_EQ(classify(site, "r/site/a").kind, RouteKind::local);
  EXPECT_EQ(classify(site, "r/site/deep/a").kind, RouteKind::down);
  EXPECT_EQ(classify(site, "r/other/a").kind, RouteKind::up);
  EXPECT_EQ(classify(site, "r/site2/a").kind, RouteKind::up);
}

TEST(RouterRouting, PathMatchingUsesWholeComponents) {
  EXPECT_TRUE(path_contains("r/a,r/b,r/c", "r/b"));
  EXPECT_TRUE(path_contains("r/b", "r/b"));
  EXPECT_FALSE(path_contains("r/ab,r/c", "r/a"));
  EXPECT_FALSE(path_contains("r/a2", "r/a"));
  EXPECT_FALSE(path_contains("", "r/a"));
}

}  // namespace
}  // namespace vstreams::router
