#include "crypto.hpp"

#include <array>
#include <string>

#include <gtest/gtest.h>

namespace vstreams::router {
namespace {

TEST(RouterCrypto, ReserveVectorMatchesAndVerifies) {
  const std::string public_key = "30d618e7c0758e458d1b21ac4df9a554a0e356b694cfe5b4b02874375d001f4c";
  const std::string signature_hex =
      "f3fada5747437a2ca092868bafc3edde86104f4b124ed6324222e9adf5dbf435"
      "1e25cce6b849ebe4c39859ce13e57127788f587a45ff82905bb78ced1a635e0f";
  const std::string expected =
      "dario-agent-reserve-v1\n0123456789abcdef0123456789abcdef\n"
      "abababababababababababababababababababababababababababababababab\n"
      "a1111111111111111\na2222222222222222\n" + public_key;
  const auto message = reserve_message("0123456789abcdef0123456789abcdef", "n",
                                       "abababababababababababababababababababababababababababababababab",
                                       "n/a1111111111111111", "n/a2222222222222222", public_key);
  ASSERT_EQ(message, expected);
  const auto key = decode_public_key("264446b8741470d4b364ef1f8d60753d769e2c4e89af4144876328fe0ec093a1");
  const auto signature = decode_signature(signature_hex);
  ASSERT_TRUE(key && signature);
  EXPECT_TRUE(usable_ed25519_key(*key));
  EXPECT_TRUE(verify_ed25519(*signature, *key, *message));
  EXPECT_FALSE(verify_ed25519(*signature, *key, *message + "x"));
}

TEST(RouterCrypto, StrictHexAndCurveChecksRejectWeakKeys) {
  const std::string valid = "30d618e7c0758e458d1b21ac4df9a554a0e356b694cfe5b4b02874375d001f4c";
  EXPECT_FALSE(decode_public_key(valid.substr(1)));
  EXPECT_FALSE(decode_public_key(valid + "0"));
  auto uppercase = valid; uppercase[0] = 'A'; EXPECT_FALSE(decode_public_key(uppercase));
  auto nonhex = valid; nonhex[0] = 'g'; EXPECT_FALSE(decode_public_key(nonhex));
  auto nul = valid; nul[3] = '\0'; EXPECT_FALSE(decode_public_key(nul));
  const std::array<std::string, 7> weak{{
      std::string(64, '0'), "0100000000000000000000000000000000000000000000000000000000000000",
      "26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05",
      "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a",
      "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
      "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
      "eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"}};
  for (const auto& encoded : weak) {
    auto point = decode_public_key(encoded); ASSERT_TRUE(point); EXPECT_FALSE(usable_ed25519_key(*point));
    (*point)[31] ^= 0x80; EXPECT_FALSE(usable_ed25519_key(*point));
  }
  const auto off_curve = decode_public_key("0200000000000000000000000000000000000000000000000000000000000000");
  ASSERT_TRUE(off_curve); EXPECT_FALSE(usable_ed25519_key(*off_curve));
}

TEST(RouterCrypto, SignedTextsAreInjectiveAndOnlyNameLocalLeaves) {
  const std::string key = "30d618e7c0758e458d1b21ac4df9a554a0e356b694cfe5b4b02874375d001f4c";
  EXPECT_EQ(lease_proof_message("n", "nonce", "n/agent", "session", "incarnation", std::nullopt, key),
            "dario-agent-lease-v1\nnonce\nagent\nsession\nincarnation\n\n" + key);
  EXPECT_EQ(lease_proof_message("n", "nonce", "n/agent", "session", "incarnation", "n/parent", key),
            "dario-agent-lease-v1\nnonce\nagent\nsession\nincarnation\nparent\n" + key);
  EXPECT_FALSE(lease_proof_message("n", "nonce", "other/agent", "session", "incarnation", std::nullopt, key));
  EXPECT_FALSE(lease_proof_message("n", "nonce", "n/agent/child", "session", "incarnation", std::nullopt, key));
  EXPECT_FALSE(lease_proof_message("n", "nonce", "n/agent\nforged", "session", "incarnation", std::nullopt, key));
  EXPECT_FALSE(lease_proof_message("n", "nonce", "n/agent", "session\nforged", "incarnation", std::nullopt, key));
  EXPECT_FALSE(lease_proof_message("n", "nonce", "n/agent", std::string("a\0b", 3), "incarnation", std::nullopt, key));
  EXPECT_FALSE(reserve_message("id", "n", "nonce", "n/parent", "n/child\x7f", key));
  EXPECT_FALSE(reserve_message("id\nforged", "n", "nonce", "n/parent", "n/child", key));
}

}  // namespace
}  // namespace vstreams::router
