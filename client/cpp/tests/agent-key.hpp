// An agent's Ed25519 key for the tests and examples: made from random bytes
// with Monocypher (third_party/monocypher), as an agent process would hold
// it. The library itself never sees a secret key: Directory::claim takes
// the public key and a signer.
#pragma once

#include <vstreams/agent_mail.hpp>

#include <monocypher-ed25519.h>

#include <cstdint>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <string_view>

namespace agent_key {

struct Key {
    std::uint8_t secret[64], pub[32];

    static Key generate() {
        std::uint8_t seed[32];
        FILE *f = std::fopen("/dev/urandom", "rb");
        if (!f || std::fread(seed, 1, sizeof(seed), f) != sizeof(seed)) {
            if (f) std::fclose(f);
            throw std::runtime_error("cannot read /dev/urandom");
        }
        std::fclose(f);
        Key k;
        crypto_ed25519_key_pair(k.secret, k.pub, seed); // wipes the seed
        return k;
    }
    // The same key on every run for `name` (BLAKE2b of it as the seed): an
    // example that runs twice must lease its addresses with the key its
    // first run bound to them. Not a secret: for examples only.
    static Key from_name(std::string_view name) {
        std::uint8_t seed[32];
        crypto_blake2b(seed, sizeof(seed), reinterpret_cast<const std::uint8_t *>(name.data()), name.size());
        Key k;
        crypto_ed25519_key_pair(k.secret, k.pub, seed);
        return k;
    }
    std::string public_hex() const {
        return vstreams::agent_mail::to_hex(std::string_view(reinterpret_cast<const char *>(pub), sizeof(pub)));
    }
    std::string sign(std::string_view bytes) const {
        std::uint8_t sig[64];
        crypto_ed25519_sign(sig, secret, reinterpret_cast<const std::uint8_t *>(bytes.data()), bytes.size());
        return std::string(reinterpret_cast<const char *>(sig), sizeof(sig));
    }
    vstreams::agent_mail::Signer signer() const {
        return [k = *this](std::string_view bytes) { return k.sign(bytes); };
    }
    // This key's endorsement of `child_key_hex` for `address`, as `commissioner`.
    std::string endorse(std::string_view node, std::string_view commissioner, std::string_view address,
                        std::string_view child_key_hex) const {
        return vstreams::agent_mail::to_hex(
            sign(vstreams::agent_mail::commission_bytes(node, commissioner, address, child_key_hex)));
    }
};

} // namespace agent_key
