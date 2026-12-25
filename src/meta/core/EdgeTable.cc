#include "meta/core/EdgeTable.h"

#include <cstring>

namespace nextfs::meta {
namespace {

std::uint32_t hashOf(const DirNode *parent, std::string_view name) {
  std::uint32_t h = parent->inode * 0x5F2318BD + static_cast<std::uint32_t>(name.size());
  for (const unsigned char c : name) h = h * 33 + c;
  return h;
}

}  // namespace

Edge *&EdgeTable::chain(std::uint32_t hash) {
  auto i = hash & (size_ - 1);
  if (i >= pos_) i -= size_ / 2;  // not migrated yet
  return head(i);
}

void EdgeTable::allocPages() {
  while (pages_.size() < ((std::size_t{size_} + (1u << kPageBits) - 1) >> kPageBits)) {
    pages_.push_back(std::make_unique<Edge *[]>(1u << kPageBits));
  }
}

// Splits old buckets until about five edges have been looked at.
void EdgeTable::migrate() {
  for (std::size_t seen = 0; pos_ < size_ && seen < 5; ++pos_) {
    Edge **from = &head(pos_ - size_ / 2);
    Edge **to = &head(pos_);
    while (auto *edge = *from) {
      ++seen;
      if (edge->hashval & (size_ / 2)) {
        *from = edge->next;
        edge->next = *to;
        *to = edge;
      } else {
        from = &edge->next;
      }
    }
  }
}

Edge *EdgeTable::find(const DirNode *parent, std::string_view name) {
  if (!size_) return nullptr;
  migrate();
  const auto hash = hashOf(parent, name);
  for (auto *edge = chain(hash); edge; edge = edge->next) {
    if (edge->parent == parent && edge->hashval == hash && edge->view() == name) return edge;
  }
  return nullptr;
}

void EdgeTable::insert(Edge *edge, std::size_t inodes) {
  if (!size_) {
    size_ = 1u << minBits_;
    while (size_ <= inodes && size_ < kMaxBuckets) size_ *= 2;
    pos_ = size_;
    allocPages();
  }
  migrate();
  edge->hashval = hashOf(edge->parent, edge->view());
  auto &first = chain(edge->hashval);
  edge->next = first;
  first = edge;
  if (++count_ > size_ && !rehashing() && size_ < kMaxBuckets) {
    size_ *= 2;  // pos_ now is half of size_
    allocPages();
  }
}

void EdgeTable::erase(Edge *edge) {
  migrate();
  auto **slot = &chain(edge->hashval);
  while (*slot != edge) {
    check(*slot != nullptr);
    slot = &(*slot)->next;
  }
  *slot = edge->next;
  --count_;
}

}  // namespace nextfs::meta
