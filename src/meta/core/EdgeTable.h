#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>
#include <vector>

#include "meta/core/Node.h"

namespace nextfs::meta {

// (parent, name) -> edge for the whole zone (section 5.2). Chains run through Edge::next. The table only
// grows, and every operation first migrates a few old buckets.
class EdgeTable {
 public:
  // At least 2^minBits buckets; tests lower it to force rehashing.
  explicit EdgeTable(std::uint32_t minBits = 18)
      : minBits_(minBits) {}

  Edge *find(const DirNode *parent, std::string_view name);
  // `inodes` sizes the table on the first insert.
  void insert(Edge *edge, std::size_t inodes);
  void erase(Edge *edge);

  std::uint32_t buckets() const { return size_; }
  bool rehashing() const { return pos_ < size_; }

 private:
  static constexpr std::uint32_t kPageBits = 18;
  static constexpr std::uint32_t kMaxBuckets = 1u << 30;

  Edge *&head(std::uint32_t i) { return pages_[i >> kPageBits][i & ((1u << kPageBits) - 1)]; }
  Edge *&chain(std::uint32_t hash);
  void allocPages();
  void migrate();

  std::vector<std::unique_ptr<Edge *[]>> pages_;
  std::size_t count_{0};
  std::uint32_t size_{0};  // buckets, a power of two
  std::uint32_t pos_{0};   // migration cursor; equal to size_ when idle
  std::uint32_t minBits_;
};

}  // namespace nextfs::meta
