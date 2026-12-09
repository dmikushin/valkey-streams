#include "vstreams/lease.hpp"

#include <utility>

namespace vstreams {

std::optional<Lease> Lease::acquire(Connection &c, std::string key, std::string token, std::chrono::milliseconds ttl) {
    Reply r = c.call("SET", key, token, "NX", "PX", ttl.count());
    if (r.is_nil()) return std::nullopt;
    return Lease(c, std::move(key), std::move(token), ttl);
}

bool Lease::renew() {
    if (!held_) return false;
    // XX is implied by IFEQ (and the server rejects the two together).
    Reply r = conn_->call("SET", key_, token_, "PX", ttl_.count(), "IFEQ", token_);
    held_ = !r.is_nil();
    return held_;
}

void Lease::release() {
    if (!held_) return;
    held_ = false;
    conn_->call("DELIFEQ", key_, token_);
}

Lease::Lease(Lease &&o) noexcept
    : conn_(o.conn_), key_(std::move(o.key_)), token_(std::move(o.token_)), ttl_(o.ttl_),
      held_(std::exchange(o.held_, false)) {}

Lease &Lease::operator=(Lease &&o) noexcept {
    if (this != &o) {
        try {
            release();
        } catch (const Error &) {
        }
        conn_ = o.conn_;
        key_ = std::move(o.key_);
        token_ = std::move(o.token_);
        ttl_ = o.ttl_;
        held_ = std::exchange(o.held_, false);
    }
    return *this;
}

Lease::~Lease() {
    // A destructor must not throw; if the release fails, the lease expires.
    try {
        release();
    } catch (const Error &) {
    }
}

} // namespace vstreams
