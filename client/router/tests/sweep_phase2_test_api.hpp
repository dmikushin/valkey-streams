#pragma once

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

} // namespace vstreams::router
