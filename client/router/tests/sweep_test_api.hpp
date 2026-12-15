#pragma once

#include <array>
#include <chrono>
#include <cstdint>
#include <string_view>

namespace vstreams::router {

enum class SweepStep {
  links,
  mailboxes,
  wakes,
  radio,
  registrations,
  memory,
  wake_log
};

std::int64_t sweep_atoll(std::string_view text);
std::int64_t sweep_retention_cutoff(std::int64_t now,
                                    std::chrono::milliseconds retention);
const std::array<SweepStep, 7> &sweep_schedule();

} // namespace vstreams::router
