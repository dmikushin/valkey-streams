#pragma once

#include "../stream.hpp"
#include "../wakes.hpp"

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
bool radio_mirror_decodes(std::string_view encoded);
bool sweep_wake_inside_transaction(WakeKind kind) noexcept;
bool sweep_queue_machine_after_transaction(WakeKind kind,
                                           bool transaction_committed) noexcept;
std::string lazy_message_state(const Entry &entry, std::string_view recipient);

} // namespace vstreams::router
