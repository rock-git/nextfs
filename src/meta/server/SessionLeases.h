#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <unordered_map>
#include <vector>

#include "meta/core/Session.h"

namespace nextfs::meta {

// How long each session has left (section 5.3 of docs/meta-server-design.md). Only in the memory of the
// leader, and counted in ticks of the main loop, not by the clock: a paused process must not wake up to find
// every session expired. Loop thread only.
class SessionLeases {
 public:
  explicit SessionLeases(std::uint64_t ticks)
      : ticks_(ticks) {}

  // A new term: every lease starts over.
  void clear() { leases_.clear(); }
  void tick() { ++now_; }
  // For any message of the session. Returns the highest watermark it has sent.
  std::uint64_t renew(std::uint32_t id, std::uint64_t ack) {
    auto &lease = leases_[id];
    lease.seen = now_;
    return lease.ack = std::max(lease.ack, ack);
  }
  void forget(std::uint32_t id) { leases_.erase(id); }

  // Up to `max` sessions past their lease. One not heard of in this term starts now.
  std::vector<std::uint32_t> expired(const std::map<std::uint32_t, Session> &sessions, std::size_t max) {
    std::vector<std::uint32_t> out;
    for (const auto &[id, session] : sessions) {
      if (out.size() >= max) break;
      const auto [it, fresh] = leases_.try_emplace(id, Lease{now_, 0});
      if (!fresh && now_ - it->second.seen >= ticks_) out.push_back(id);
    }
    return out;
  }

 private:
  struct Lease {
    std::uint64_t seen{0};
    std::uint64_t ack{0};
  };
  std::uint64_t ticks_;
  std::uint64_t now_{0};
  std::unordered_map<std::uint32_t, Lease> leases_;
};

}  // namespace nextfs::meta
