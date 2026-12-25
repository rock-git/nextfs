#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

namespace nextfs::meta {

// The main index (section 5.1): cuckoo hashing with two candidate buckets of seven slots. It grows and
// shrinks one bucket per operation, so no request waits for a full rehash. Up to kSmall items it is just a
// std::unordered_map. A missing key reads as V{}.
template <class K, class V>
class Cuckoo {
 public:
  static constexpr std::uint32_t kSlots = 7;
  static constexpr std::uint32_t kShard = 8192;  // buckets allocated at a time
  static constexpr std::size_t kSmall = 28672;

  V find(K key) const {
    if (capacity_) {
      for (auto b : candidates(key)) {
        const auto &bucket = at(b);
        for (std::uint32_t i = 0; i < bucket.count; ++i) {
          if (bucket.keys[i] == key) return bucket.values[i];
        }
      }
    }
    const auto it = stash_.find(key);
    return it == stash_.end() ? V{} : it->second;
  }

  // `key` must be absent.
  void insert(K key, V value) {
    grow();
    place(key, value);
  }

  void erase(K key) {
    if (capacity_) {
      shrink();
      for (auto b : candidates(key)) {
        auto &bucket = at(b);
        for (std::uint32_t i = 0; i < bucket.count; ++i) {
          if (bucket.keys[i] != key) continue;
          bucket.remove(i);
          --count_;
          return;
        }
      }
    }
    stash_.erase(key);
  }

  // Sizes an empty table for `n` items at 90% load.
  void resize(std::size_t n) {
    if (size() != 0 || n <= kSmall) return;
    std::uint32_t capacity = kShard;
    while (capacity < kMaxBuckets && n * 10 > std::size_t{capacity} * kSlots * 9) capacity *= 2;
    capacity_ = active_ = capacity;
    shards_.resize(capacity / kShard);
    for (auto &shard : shards_) shard = std::make_unique<Bucket[]>(kShard);
  }

  // The table does not reorganize while visiting, so `f` may read it. Allocates nothing.
  void visit(auto &&f) const {
    frozen_ = true;
    for (std::uint32_t b = 0; b < active_; ++b) {
      const auto &bucket = at(b);
      for (std::uint32_t i = 0; i < bucket.count; ++i) f(bucket.keys[i], bucket.values[i]);
    }
    for (const auto &[key, value] : stash_) f(key, value);
    frozen_ = false;
  }

  std::size_t size() const { return count_ + stash_.size(); }
  std::uint32_t capacity() const { return capacity_; }  // target buckets, 0 while small
  std::uint32_t active() const { return active_; }      // buckets in use
  std::size_t stashed() const { return stash_.size(); }

 private:
  static constexpr std::uint32_t kMaxBuckets = 1u << 30;
  static constexpr std::size_t kBatch = 999;

  struct Bucket {
    std::uint32_t count;
    K keys[kSlots];
    V values[kSlots];

    void append(K key, V value) {
      keys[count] = key;
      values[count++] = value;
    }
    void remove(std::uint32_t i) {
      --count;
      keys[i] = keys[count];
      values[i] = values[count];
    }
  };

  Bucket &at(std::uint32_t b) const { return shards_[b / kShard][b % kShard]; }

  std::array<std::uint32_t, 2> candidates(K key) const {
    const std::uint32_t mask = capacity_ - 1;
    // A bucket that has not been split yet folds back onto the one it will split from.
    const auto fold = [&](std::uint32_t b) { return b < active_ ? b : b & (mask >> 1); };
    return {fold(static_cast<std::uint32_t>(key) & mask),
            fold(static_cast<std::uint32_t>((std::uint64_t{key} * 0xa7) >> 8) & mask)};
  }

  void place(K key, V value) {
    if (capacity_) {
      const auto both = candidates(key);
      for (auto b : both) {
        if (at(b).count < kSlots) {
          at(b).append(key, value);
          ++count_;
          return;
        }
      }
      // Move one item of a full bucket to its other bucket; only one level deep.
      for (auto b : both) {
        auto &bucket = at(b);
        for (std::uint32_t i = 0; !frozen_ && i < bucket.count; ++i) {
          const auto theirs = candidates(bucket.keys[i]);
          const auto other = theirs[0] == b ? theirs[1] : theirs[0];
          if (at(other).count >= kSlots) continue;
          at(other).append(bucket.keys[i], bucket.values[i]);
          bucket.keys[i] = key;
          bucket.values[i] = value;
          ++count_;
          return;
        }
      }
    }
    stash_.emplace(key, value);
  }

  void grow() {
    if (frozen_) return;
    if (shrinking_) {
      if (count_ * 10 > std::size_t{active_} * kSlots * 8) shrinking_ = false;
    } else if (capacity_ && active_ < capacity_) {
      split();
    } else if (moveBackPending_) {
      moveBackPending_ = moveBack();
    } else if (!capacity_) {
      if (stash_.size() >= kSmall) expand();
    } else if ((count_ + 2) * 10 > std::size_t{active_} * kSlots * 9 && capacity_ < kMaxBuckets) {
      expand();
    }
  }

  void expand() {
    if (!capacity_) {
      capacity_ = active_ = kShard;
      shards_.push_back(std::make_unique<Bucket[]>(kShard));
      moveBackPending_ = moveBack();
    } else {
      capacity_ *= 2;  // the new buckets are split one by one
      shards_.resize(capacity_ / kShard);
      moveBackPending_ = true;
    }
  }

  void split() {
    const auto dst = active_;
    const auto src = dst & ((capacity_ - 1) >> 1);
    auto &shard = shards_[dst / kShard];
    if (!shard) {
      if (count_ * 10 < std::size_t{active_} * kSlots * 8) return;  // wait for 80% load
      shard = std::make_unique<Bucket[]>(kShard);
    }
    ++active_;
    auto &from = at(src);
    auto &to = at(dst);
    for (std::uint32_t i = 0; i < from.count;) {
      const auto both = candidates(from.keys[i]);
      if (both[0] == src || both[1] == src) {
        ++i;
      } else {
        to.append(from.keys[i], from.values[i]);
        from.remove(i);
      }
    }
  }

  // Moves stashed items back into buckets, a batch at a time. True while another batch is worthwhile.
  bool moveBack() {
    std::array<std::pair<K, V>, kBatch> batch;
    const bool whole = stash_.size() <= kBatch;
    std::size_t n = 0;
    for (auto it = stash_.begin(); it != stash_.end() && n < kBatch; it = stash_.erase(it)) batch[n++] = *it;
    const auto rest = stash_.size();
    for (std::size_t i = 0; i < n; ++i) place(batch[i].first, batch[i].second);
    if (!whole) return n - (stash_.size() - rest) > 100;
    std::unordered_map<K, V>(stash_.begin(), stash_.end()).swap(stash_);  // give the old bucket array back
    return false;
  }

  void shrink() {
    if (frozen_) return;
    const auto n = size() * 10;
    if (!shrinking_) {
      shrinking_ = capacity_ > kShard && n < std::size_t{active_} * kSlots * 7 + 20 &&
                   n < std::size_t{active_ - kShard} * kSlots * 9 + 20;
      return;
    }
    if (active_ > capacity_ / 2) {
      --active_;
      const Bucket last = at(active_);
      at(active_).count = 0;
      count_ -= last.count;
      for (std::uint32_t i = 0; i < last.count; ++i) place(last.keys[i], last.values[i]);
      if (active_ % kShard == 0) shards_[active_ / kShard].reset();
    }
    if (active_ == capacity_ / 2) {
      capacity_ /= 2;
      shards_.resize(capacity_ / kShard);
      shrinking_ = false;
      moveBackPending_ = moveBack();
    } else if (n > std::size_t{active_} * kSlots * 8 || n > std::size_t{active_ - kShard} * kSlots * 9) {
      shrinking_ = false;
    }
  }

  std::vector<std::unique_ptr<Bucket[]>> shards_;
  std::unordered_map<K, V> stash_;  // the whole table while small, the overflow afterwards
  std::size_t count_{0};            // items in buckets
  std::uint32_t capacity_{0};
  std::uint32_t active_{0};
  bool moveBackPending_{false};
  bool shrinking_{false};
  mutable bool frozen_{false};
};

}  // namespace nextfs::meta
