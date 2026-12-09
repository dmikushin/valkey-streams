// vstreams: leases - exclusive, expiring ownership of a key.
//
// A lease is a string key holding its owner's token with a TTL:
// acquire = SET key token NX PX ttl, renew = SET key token PX ttl IFEQ token,
// release = DELIFEQ key token. Only the owner can renew or release it, and a
// crashed owner's lease simply expires. A Lease keeps a reference to its
// Connection, which must outlive it.
#pragma once

#include "vstreams/connection.hpp"

#include <chrono>
#include <optional>
#include <string>

namespace vstreams {

class Lease {
  public:
    // Takes the lease if nobody holds it; nothing if somebody does.
    static std::optional<Lease> acquire(Connection &c, std::string key, std::string token,
                                        std::chrono::milliseconds ttl);

    // Extends the lease by its TTL. False if it is no longer ours (it expired
    // and somebody else took it, or it was deleted); then held() is false too.
    bool renew();

    // Gives the lease up, if it is still ours. Also done by the destructor.
    void release();

    bool held() const { return held_; }
    const std::string &key() const { return key_; }
    const std::string &token() const { return token_; }
    std::chrono::milliseconds ttl() const { return ttl_; }
    // Marks the lease as no longer ours without touching the server (someone
    // else holds it now; releasing would be a no-op anyway).
    void forget() { held_ = false; }

    Lease(Lease &&other) noexcept;
    Lease &operator=(Lease &&other) noexcept;
    Lease(const Lease &) = delete;
    Lease &operator=(const Lease &) = delete;
    ~Lease();

  private:
    Lease(Connection &c, std::string key, std::string token, std::chrono::milliseconds ttl)
        : conn_(&c), key_(std::move(key)), token_(std::move(token)), ttl_(ttl), held_(true) {}

    Connection *conn_;
    std::string key_, token_;
    std::chrono::milliseconds ttl_;
    bool held_;
};

} // namespace vstreams
