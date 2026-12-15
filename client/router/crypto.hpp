#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace vstreams::router {

using PublicKey = std::array<std::uint8_t, 32>;
using Signature = std::array<std::uint8_t, 64>;

std::optional<PublicKey> decode_public_key(std::string_view hex) noexcept;
std::optional<Signature> decode_signature(std::string_view hex) noexcept;
bool usable_ed25519_key(const PublicKey& key) noexcept;
bool verify_ed25519(const Signature& signature, const PublicKey& key, std::string_view message) noexcept;
std::optional<std::string> lease_proof_message(std::string_view node, std::string_view nonce, std::string_view address,
                                std::string_view session, std::string_view incarnation,
                                std::optional<std::string_view> commissioner, std::string_view public_key);
std::optional<std::string> reserve_message(std::string_view node_id, std::string_view node, std::string_view nonce,
                            std::string_view commissioner, std::string_view address,
                            std::string_view public_key);

}  // namespace vstreams::router
