#pragma once

#include <string_view>

namespace vstreams::router {

struct KeylessArchiveFacts {
  bool keyless = false;
  bool leased = false;
  bool stale = false;
  bool commissions_child = false;
  bool has_wakes = false;
  bool has_pending_mail = false;
};

bool should_finalize_mail(bool recipient_leased) noexcept;
bool should_emit_receipt(bool is_receipt) noexcept;
bool should_archive_keyless(const KeylessArchiveFacts &facts) noexcept;
bool phase2_command_allowed(std::string_view command) noexcept;
std::size_t radio_mirror_fields() noexcept;

} // namespace vstreams::router
