#include "sweep_phase2_test_api.hpp"

#include <gtest/gtest.h>

namespace vstreams::router {

TEST(SweepFinalizationTest, LeaseFenceAndReceiptsDoNotRecurse) {
  EXPECT_FALSE(should_finalize_mail(true));
  EXPECT_TRUE(should_finalize_mail(false));
  EXPECT_FALSE(should_emit_receipt(true));
  EXPECT_TRUE(should_emit_receipt(false));
}

TEST(SweepWireTest, RejectsHashCommands) {
  EXPECT_TRUE(phase2_command_allowed("GET"));
  EXPECT_TRUE(phase2_command_allowed("SET"));
  EXPECT_FALSE(phase2_command_allowed("HSET"));
  EXPECT_FALSE(phase2_command_allowed("HGET"));
  EXPECT_FALSE(phase2_command_allowed("HGETALL"));
  EXPECT_FALSE(phase2_command_allowed("HMGET"));
  EXPECT_FALSE(phase2_command_allowed("HINCRBY"));
}

TEST(SweepRadioTest, MirrorHasSixFields) {
  EXPECT_EQ(radio_mirror_fields(), 6U);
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
