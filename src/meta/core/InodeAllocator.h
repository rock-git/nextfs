#pragma once

#include <cstdint>
#include <deque>
#include <span>
#include <vector>

#include "meta/core/Types.h"

namespace nextfs::meta {

struct FreeInode {
  std::uint32_t inode;
  std::uint32_t ftime;  // when it was freed, seconds
};

// Hands out inode numbers from a bitmap and delays their reuse (section 6).
//
// A freed number waits in a FIFO queue, still marked used, because client caches and handles may keep naming
// it. The leader releases the expired head of the queue through the log. The cursor belongs to each replica:
// the numbers it picks are written to the log, so replicas need not agree on it.
class InodeAllocator {
 public:
  static constexpr std::uint32_t kMinReuseDelay = 12 * 3600;  // the shortest delay under pressure

  explicit InodeAllocator(std::uint32_t limit = kInodeLimit);

  bool used(std::uint32_t ino) const { return ino / 32 < bits_.size() && (bits_[ino / 32] >> (ino % 32) & 1); }
  // The number the next create takes, 0 when none is free. Does not claim it.
  std::uint32_t next();
  // Marks a number used and moves the cursor after it. A replica follows only numbers close to its cursor.
  void claim(std::uint32_t ino, bool replay);
  // False when out of range or already used.
  bool markUsed(std::uint32_t ino);
  void retire(std::uint32_t ino, std::uint32_t now) { queue_.push_back({ino, now}); }

  // Leader: frees up to `max` numbers from the head of the queue that have waited longer than `delay`.
  std::vector<std::uint32_t> release(std::uint32_t now, std::uint32_t delay, std::size_t max);
  // `delay`, or something shorter when the queue is too long for the numbers left.
  std::uint32_t pressureDelay(std::uint32_t delay) const;
  // Leader: moves the cursor back to the lowest free number `keep` seconds after the first release.
  void rewindIfDue(std::uint32_t now, std::uint64_t keep);
  // Replica: repeats the leader's decision. False when a number is not queued here.
  bool replayFree(std::span<const std::uint32_t> freed, std::span<const std::uint32_t> delayed, std::uint32_t ts);

  // Snapshot state. The bitmap is not saved: loading marks live and queued numbers again.
  const std::deque<FreeInode> &queue() const { return queue_; }
  std::uint32_t maxInode() const { return maxInode_; }
  std::uint32_t searchNext() const { return searchNext_; }
  std::uint32_t freed() const { return freed_; }
  std::uint32_t firstFreedAt() const { return firstFreedAt_; }
  void restore(std::uint32_t maxInode, std::uint32_t searchNext, std::uint32_t freed, std::uint32_t firstFreedAt);
  bool restoreQueued(FreeInode item);

 private:
  std::uint32_t findFrom(std::uint64_t start) const;
  void free(std::uint32_t ino, std::uint32_t ts);
  void rewind();

  std::vector<std::uint32_t> bits_;
  std::deque<FreeInode> queue_;
  std::uint32_t limit_;
  std::uint32_t maxInode_{0};
  std::uint32_t searchNext_{0};
  std::uint32_t searchStart_{0};  // in words; every word before it is full
  std::uint32_t freed_{0};        // released since the last rewind
  std::uint32_t firstFreedAt_{0};
};

}  // namespace nextfs::meta
