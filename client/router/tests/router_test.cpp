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

bool valid_locator(std::string_view locator) noexcept {
  return !locator.empty() && locator.front() != '/' && locator.back() != '/' &&
         locator.find("//") == std::string_view::npos &&
         locator.find(',') == std::string_view::npos;
}

LockKeeper::LockKeeper(Runtime &runtime) : runtime_(&runtime) {}
void LockKeeper::operator()() {}
Sweeper::Sweeper(Runtime &runtime) : runtime_(&runtime) {}
void Sweeper::operator()() {}
InboxWorker::InboxWorker(Runtime &runtime) : runtime_(&runtime) {}
void InboxWorker::operator()() {}
AgentUsers::AgentUsers(Runtime &runtime) : runtime_(&runtime) {}
ClaimStreams::ClaimStreams(Runtime &runtime) : runtime_(&runtime) {}
LeaseService::LeaseService(Runtime &runtime)
    : runtime_(&runtime), users_(runtime), claims_(runtime) {}
void LeaseService::operator()() {}
LinkWorker::LinkWorker(Runtime &runtime, std::string source_stream,
                       Endpoint source, Endpoint destination, std::string name)
    : runtime_(&runtime), source_stream_(std::move(source_stream)),
      source_(std::move(source)), destination_(std::move(destination)),
      name_(std::move(name)) {}
void LinkWorker::operator()() {}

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
