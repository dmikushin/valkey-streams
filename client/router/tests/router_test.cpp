#include "leases.hpp"
#include "router.hpp"
#include "routing.hpp"
#include "sweep.hpp"

#include <filesystem>
#include <fstream>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

namespace vstreams::router {
namespace {

int run_router(std::vector<std::string> arguments, std::string *error) {
  std::vector<char *> argv;
  for (auto &argument : arguments)
    argv.push_back(argument.data());
  testing::internal::CaptureStderr();
  const int result = router_main(static_cast<int>(argv.size()), argv.data());
  *error = testing::internal::GetCapturedStderr();
  return result;
}

TEST(RouterConfig, MissingPasswordFileDoesNotPrintUsage) {
  std::string error;
  const int result = run_router(
      {"valkey-router", "--id", "root", "--pass-file", "/definitely/missing"},
      &error);
  EXPECT_EQ(result, 2);
  EXPECT_EQ(error,
            "cannot read /definitely/missing: No such file or directory\n");
}

TEST(RouterConfig, EmptyPasswordFileDoesNotPrintUsage) {
  const auto path =
      std::filesystem::temp_directory_path() / "valkey-router-empty-password";
  std::ofstream(path).close();
  std::string error;
  const int result = run_router(
      {"valkey-router", "--id", "root", "--pass-file", path.string()}, &error);
  std::filesystem::remove(path);
  EXPECT_EQ(result, 2);
  EXPECT_EQ(error, path.string() + " is empty\n");
}

} // namespace
} // namespace vstreams::router
