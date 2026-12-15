#include "crypto.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

extern "C" {
#include "../../third_party/monocypher/monocypher-ed25519.h"
#include "../../third_party/monocypher/monocypher.h"
}

namespace vstreams::router {
namespace {

constexpr std::array<PublicKey, 7> small_order_points{{
    {0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
     0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
     0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00},
    {0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
     0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
     0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00},
    {0x26, 0xe8, 0x95, 0x8f, 0xc2, 0xb2, 0x27, 0xb0, 0x45, 0xc3, 0xf4,
     0x89, 0xf2, 0xef, 0x98, 0xf0, 0xd5, 0xdf, 0xac, 0x05, 0xd3, 0xc6,
     0x33, 0x39, 0xb1, 0x38, 0x02, 0x88, 0x6d, 0x53, 0xfc, 0x05},
    {0xc7, 0x17, 0x6a, 0x70, 0x3d, 0x4d, 0xd8, 0x4f, 0xba, 0x3c, 0x0b,
     0x76, 0x0d, 0x10, 0x67, 0x0f, 0x2a, 0x20, 0x53, 0xfa, 0x2c, 0x39,
     0xcc, 0xc6, 0x4e, 0xc7, 0xfd, 0x77, 0x92, 0xac, 0x03, 0x7a},
    {0xec, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
     0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
     0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f},
    {0xed, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
     0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
     0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f},
    {0xee, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
     0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
     0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f},
}};

int hex_digit(char ch) noexcept {
  if (ch >= '0' && ch <= '9')
    return ch - '0';
  if (ch >= 'a' && ch <= 'f')
    return ch - 'a' + 10;
  return -1;
}

template <std::size_t N>
std::optional<std::array<std::uint8_t, N>>
decode_hex(std::string_view hex) noexcept {
  if (hex.size() != 2 * N)
    return std::nullopt;
  std::array<std::uint8_t, N> out{};
  for (std::size_t i = 0; i < N; ++i) {
    const int high = hex_digit(hex[2 * i]);
    const int low = hex_digit(hex[2 * i + 1]);
    if (high < 0 || low < 0)
      return std::nullopt;
    out[i] = static_cast<std::uint8_t>((high << 4) | low);
  }
  return out;
}

bool has_small_order(const PublicKey &key) noexcept {
  std::array<std::uint8_t, small_order_points.size()> differences{};
  for (std::size_t byte = 0; byte < key.size() - 1; ++byte) {
    for (std::size_t point = 0; point < small_order_points.size(); ++point) {
      differences[point] |= key[byte] ^ small_order_points[point][byte];
    }
  }
  for (std::size_t point = 0; point < small_order_points.size(); ++point) {
    differences[point] |=
        (key.back() & 0x7fU) ^ small_order_points[point].back();
  }
  unsigned int mismatch = 0;
  for (const std::uint8_t difference : differences)
    mismatch |= static_cast<unsigned int>(difference) - 1U;
  return ((mismatch >> 8U) & 1U) != 0;
}

bool contains_control(std::string_view text) noexcept {
  return std::ranges::any_of(
      text, [](unsigned char ch) { return ch < 0x20U || ch == 0x7fU; });
}

bool contains_record_separator(std::string_view text) noexcept {
  return text.find('\0') != std::string_view::npos ||
         text.find('\n') != std::string_view::npos;
}

std::optional<std::string_view> bare_id(std::string_view node,
                                        std::string_view address) noexcept {
  if (node.empty() || contains_control(node) || contains_control(address) ||
      address.size() <= node.size() + 1 || !address.starts_with(node) ||
      address[node.size()] != '/') {
    return std::nullopt;
  }
  const std::string_view agent = address.substr(node.size() + 1);
  if (agent.find('/') != std::string_view::npos)
    return std::nullopt;
  return agent;
}

void append_line(std::string &message, std::string_view field) {
  message.push_back('\n');
  message.append(field);
}

} // namespace

std::optional<PublicKey> decode_public_key(std::string_view hex) noexcept {
  return decode_hex<PublicKey{}.size()>(hex);
}

std::optional<Signature> decode_signature(std::string_view hex) noexcept {
  return decode_hex<Signature{}.size()>(hex);
}

bool usable_ed25519_key(const PublicKey &key) noexcept {
  Signature identity{};
  identity.front() = 1;
  const PublicKey zero_hash{};
  return !has_small_order(key) &&
         crypto_eddsa_check_equation(identity.data(), key.data(),
                                     zero_hash.data()) == 0;
}

bool verify_ed25519(const Signature &signature, const PublicKey &key,
                    std::string_view message) noexcept {
  return crypto_ed25519_check(
             signature.data(), key.data(),
             reinterpret_cast<const std::uint8_t *>(message.data()),
             message.size()) == 0;
}

std::optional<std::string> lease_proof_message(
    std::string_view node, std::string_view nonce, std::string_view address,
    std::string_view session, std::string_view incarnation,
    std::optional<std::string_view> commissioner, std::string_view public_key) {
  const auto agent = bare_id(node, address);
  const auto commissioner_id = commissioner
                                   ? bare_id(node, *commissioner)
                                   : std::optional<std::string_view>{""};
  if (!agent || !commissioner_id || contains_record_separator(nonce) ||
      contains_record_separator(session) ||
      contains_record_separator(incarnation) ||
      contains_record_separator(public_key)) {
    return {};
  }

  std::string message{"dario-agent-lease-v1"};
  for (const std::string_view field :
       {nonce, *agent, session, incarnation, *commissioner_id, public_key}) {
    append_line(message, field);
  }
  return message;
}

std::optional<std::string>
reserve_message(std::string_view node_id, std::string_view node,
                std::string_view nonce, std::string_view commissioner,
                std::string_view address, std::string_view public_key) {
  const auto commissioner_id = bare_id(node, commissioner);
  const auto agent = bare_id(node, address);
  if (!commissioner_id || !agent || contains_record_separator(node_id) ||
      contains_record_separator(nonce) ||
      contains_record_separator(public_key)) {
    return {};
  }

  std::string message{"dario-agent-reserve-v1"};
  for (const std::string_view field :
       {node_id, nonce, *commissioner_id, *agent, public_key}) {
    append_line(message, field);
  }
  return message;
}

} // namespace vstreams::router
