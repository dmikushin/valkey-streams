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

TEST(SweepWakeTest, LazilyCreatesNineFieldStateFromMailboxEntry) {
  Entry entry{.id = "1797351048954-2",
              .fields = {{"mid", "legacy"},
                         {"from", "root/sender"},
                         {"radio_src", "source"},
                         {"radio_source_sender", "root/original"}}};
  const auto records =
      decode_records(lazy_message_state(entry, "root/receiver"), 9);
  ASSERT_TRUE(records);
  ASSERT_EQ(records->size(), 1U);
  EXPECT_EQ((*records)[0][0], "root/sender");
  EXPECT_EQ((*records)[0][1], "root/receiver");
  EXPECT_EQ((*records)[0][2], entry.id);
  EXPECT_EQ((*records)[0][3], "pending");
  EXPECT_EQ((*records)[0][6], "1797351048");
  EXPECT_EQ((*records)[0][7], "source");
  EXPECT_EQ((*records)[0][8], "root/original");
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
