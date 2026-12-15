#include "sweep_phase2_test_api.hpp"

#include <gtest/gtest.h>

namespace vstreams::router {

TEST(SweepFinalizationTest, LeaseFenceAndReceiptsDoNotRecurse) {
  EXPECT_FALSE(should_finalize_mail(true));
  EXPECT_TRUE(should_finalize_mail(false));
  EXPECT_FALSE(should_emit_receipt(true));
  EXPECT_TRUE(should_emit_receipt(false));
}

TEST(SweepRadioTest, MirrorHasSixFields) {
  EXPECT_TRUE(radio_mirror_decodes("1:a,1:b,1:c,1:1,1:0,1:0,"));
  EXPECT_FALSE(radio_mirror_decodes("1:a,1:b,1:c,1:1,1:0,1:0,1:x,"));
}

TEST(SweepWakeTest, QueuesMachineWakeOnlyAfterCommittedSweepTransaction) {
  EXPECT_TRUE(sweep_wake_inside_transaction(WakeKind::notice));
  EXPECT_FALSE(sweep_wake_inside_transaction(WakeKind::machine));
  EXPECT_FALSE(sweep_queue_machine_after_transaction(WakeKind::notice, true));
  EXPECT_FALSE(sweep_queue_machine_after_transaction(WakeKind::machine, false));
  EXPECT_TRUE(sweep_queue_machine_after_transaction(WakeKind::machine, true));
}

TEST(SweepArchiveTest, KeylessRegistrationRequiresNoOutstandingObligation) {
  KeylessArchiveFacts facts{.keyless = true, .leased = false, .stale = true};
  EXPECT_TRUE(should_archive_keyless(facts));
  facts.commissions_child = true;
  EXPECT_FALSE(should_archive_keyless(facts));
  facts.commissions_child = false;
  facts.has_wakes = true;
  EXPECT_FALSE(should_archive_keyless(facts));
  facts.has_wakes = false;
  facts.has_pending_mail = true;
  EXPECT_FALSE(should_archive_keyless(facts));
}

} // namespace vstreams::router
