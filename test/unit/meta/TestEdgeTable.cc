#include <gtest/gtest.h>

#include <random>
#include <string>
#include <vector>

#include "meta/core/EdgeTable.h"

namespace nextfs::meta {
namespace {

Edge *makeEdge(DirNode *parent, const std::string &name) {
  auto *edge = new (alloc(Edge::bytes(name.size()))) Edge;
  edge->parent = parent;
  edge->nleng = static_cast<std::uint16_t>(name.size());
  name.copy(edge->data(), name.size());
  return edge;
}

TEST(EdgeTable, FindsEverythingWhileRehashing) {
  EdgeTable table(2);
  DirNode dirs[3]{};
  for (int i = 0; i < 3; ++i) dirs[i].inode = i + 1;
  std::vector<Edge *> edges;
  std::mt19937 rng(1);
  int midway = 0;
  for (int i = 0; i < 20'000; ++i) {
    auto *dir = &dirs[rng() % 3];
    const auto name = "n" + std::to_string(i);
    EXPECT_EQ(table.find(dir, name), nullptr);
    edges.push_back(makeEdge(dir, name));
    table.insert(edges.back(), 1);
    midway += table.rehashing();
    for (int k = 0; k < 4; ++k) {
      auto *edge = edges[rng() % edges.size()];
      ASSERT_EQ(table.find(edge->parent, edge->view()), edge) << i;
    }
    if (rng() % 4 == 0) {
      const auto at = rng() % edges.size();
      auto *edge = edges[at];
      table.erase(edge);
      ASSERT_EQ(table.find(edge->parent, edge->view()), nullptr);
      release(edge, Edge::bytes(edge->nleng));
      edges[at] = edges.back();
      edges.pop_back();
    }
  }
  EXPECT_GT(midway, 100);
  EXPECT_GE(table.buckets(), 16384u);
  for (auto *edge : edges) {
    ASSERT_EQ(table.find(edge->parent, edge->view()), edge);
    table.erase(edge);
    release(edge, Edge::bytes(edge->nleng));
  }
}

// An exchange briefly leaves two edges with one name in one directory.
TEST(EdgeTable, DuplicateNamesAreErasedIndividually) {
  EdgeTable table(2);
  DirNode dir{};
  dir.inode = 7;
  auto *old = makeEdge(&dir, "x");
  auto *fresh = makeEdge(&dir, "x");
  table.insert(old, 1);
  table.insert(fresh, 1);
  table.erase(old);
  EXPECT_EQ(table.find(&dir, "x"), fresh);
  table.erase(fresh);
  EXPECT_EQ(table.find(&dir, "x"), nullptr);
  release(old, Edge::bytes(1));
  release(fresh, Edge::bytes(1));
}

}  // namespace
}  // namespace nextfs::meta
