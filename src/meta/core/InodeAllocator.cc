#include "meta/core/InodeAllocator.h"

#include <algorithm>
#include <bit>

namespace nextfs::meta {
namespace {

constexpr std::uint32_t kGrowWords = 128;

}  // namespace

InodeAllocator::InodeAllocator(std::uint32_t limit)
    : limit_(limit) {
  markUsed(0);
}

std::uint32_t InodeAllocator::findFrom(std::uint64_t start) const {
  auto word = start / 32;
  auto skip = (std::uint32_t{1} << (start % 32)) - 1;  // numbers below start in the first word
  while (word < bits_.size() && (bits_[word] | skip) == ~std::uint32_t{0}) {
    ++word;
    skip = 0;
  }
  const auto bits = (word < bits_.size() ? bits_[word] : 0) | skip;
  const auto ino = word * 32 + std::countr_one(bits);
  return ino < limit_ ? static_cast<std::uint32_t>(ino) : 0;
}

std::uint32_t InodeAllocator::next() {
  if (const auto ino = findFrom(searchNext_)) return ino;
  while (searchStart_ < bits_.size() && bits_[searchStart_] == ~std::uint32_t{0}) ++searchStart_;
  return findFrom(std::uint64_t{searchStart_} * 32);
}

bool InodeAllocator::markUsed(std::uint32_t ino) {
  if (ino >= limit_ || used(ino)) return false;
  if (ino / 32 >= bits_.size()) bits_.resize((ino / 32 / kGrowWords + 1) * kGrowWords);
  bits_[ino / 32] |= std::uint32_t{1} << (ino % 32);
  maxInode_ = std::max(maxInode_, ino);
  return true;
}

void InodeAllocator::claim(std::uint32_t ino, bool replay) {
  markUsed(ino);
  if (replay) {
    if (ino >= searchNext_ && ino - searchNext_ < 1024) searchNext_ = ino + 1;
    return;
  }
  if (ino < searchNext_) freed_ = firstFreedAt_ = 0;  // wrapped around
  searchNext_ = ino + 1;
}

void InodeAllocator::free(std::uint32_t ino, std::uint32_t ts) {
  bits_[ino / 32] &= ~(std::uint32_t{1} << (ino % 32));
  searchStart_ = std::min(searchStart_, ino / 32);
  if (freed_++ == 0) firstFreedAt_ = ts;
}

std::vector<std::uint32_t> InodeAllocator::release(std::uint32_t now, std::uint32_t delay, std::size_t max) {
  std::vector<std::uint32_t> inos;
  while (inos.size() < max && !queue_.empty() && std::uint64_t{queue_.front().ftime} + delay < now) {
    inos.push_back(queue_.front().inode);
    free(inos.back(), now);
    queue_.pop_front();
  }
  return inos;
}

std::uint32_t InodeAllocator::pressureDelay(std::uint32_t delay) const {
  const std::uint64_t pending = queue_.size();
  const std::uint64_t bytes = pending * sizeof(FreeInode) * 2;  // 16 B per item as in section 6
  if (bytes <= (1u << 30) && pending <= std::uint64_t{freed_} + (limit_ - std::min(maxInode_, limit_))) return delay;
  const auto ratio = std::max(static_cast<double>(bytes) / (1u << 30),
                              static_cast<double>(pending) / static_cast<double>(limit_ + 1.0 - maxInode_));
  return std::max(static_cast<std::uint32_t>(delay / std::max(ratio, 1.0)), kMinReuseDelay);
}

void InodeAllocator::rewind() {
  searchNext_ = searchStart_ * 32;
  freed_ = firstFreedAt_ = 0;
}

void InodeAllocator::rewindIfDue(std::uint32_t now, std::uint64_t keep) {
  if (firstFreedAt_ > 0 && now > firstFreedAt_ + keep) rewind();
}

bool InodeAllocator::replayFree(std::span<const std::uint32_t> freed,
                                std::span<const std::uint32_t> delayed,
                                std::uint32_t ts) {
  // The leader takes the head of its queue, so the search normally stops at once.
  const auto find = [&](std::uint32_t ino) {
    return std::find_if(queue_.begin(), queue_.end(), [&](const FreeInode &f) { return f.inode == ino; });
  };
  for (auto ino : freed) {
    const auto it = find(ino);
    if (it == queue_.end()) return false;
    queue_.erase(it);
    free(ino, ts);
  }
  for (auto ino : delayed) {
    const auto it = find(ino);
    if (it == queue_.end()) return false;
    queue_.erase(it);
    queue_.push_back({ino, ts});
  }
  return true;
}

void InodeAllocator::restore(std::uint32_t maxInode,
                             std::uint32_t searchNext,
                             std::uint32_t freed,
                             std::uint32_t firstFreedAt) {
  maxInode_ = std::max(maxInode_, maxInode);
  searchNext_ = searchNext;
  freed_ = freed;
  firstFreedAt_ = firstFreedAt;
}

bool InodeAllocator::restoreQueued(FreeInode item) {
  if (!markUsed(item.inode)) return false;
  queue_.push_back(item);
  return true;
}

}  // namespace nextfs::meta
