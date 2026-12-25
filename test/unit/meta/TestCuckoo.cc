#include <gtest/gtest.h>

#include <random>
#include <unordered_map>
#include <vector>

#include "meta/core/Cuckoo.h"

namespace nextfs::meta {
namespace {

using Table = Cuckoo<std::uint32_t, std::uint64_t>;

void expectSame(const Table &table, const std::unordered_map<std::uint32_t, std::uint64_t> &model) {
  ASSERT_EQ(table.size(), model.size());
  for (const auto &[key, value] : model) ASSERT_EQ(table.find(key), value) << key;
  std::size_t visited = 0;
  table.visit([&](std::uint32_t key, std::uint64_t value) {
    ++visited;
    EXPECT_EQ(model.at(key), value);
  });
  ASSERT_EQ(visited, model.size());
}

// Dense keys like inode numbers, and scattered keys that collide more.
TEST(Cuckoo, MatchesUnorderedMapThroughGrowthAndShrink) {
  for (const bool dense : {true, false}) {
    std::mt19937 rng(dense);
    Table table;
    std::unordered_map<std::uint32_t, std::uint64_t> model;
    std::vector<std::uint32_t> keys;
    std::uint32_t next = 1;
    bool split = false, stashed = false, shrunk = false;
    std::uint32_t peak = 0;
    const auto run = [&](std::size_t target) {
      for (std::size_t step = 0; model.size() != target; ++step) {
        const bool grow = model.size() < target;
        if (keys.empty() || rng() % 4 < (grow ? 3u : 1u)) {
          const auto key = dense ? next++ : static_cast<std::uint32_t>(rng() * 64 + 1);
          if (model.count(key)) continue;
          table.insert(key, key * 3ull);
          model.emplace(key, key * 3ull);
          keys.push_back(key);
        } else {
          const auto i = rng() % keys.size();
          const auto key = keys[i];
          keys[i] = keys.back();
          keys.pop_back();
          table.erase(key);
          model.erase(key);
          ASSERT_EQ(table.find(key), 0u);
        }
        split |= table.active() < table.capacity();
        stashed |= table.capacity() && table.stashed();
        shrunk |= table.capacity() < peak;
        peak = std::max(peak, table.capacity());
        if (!keys.empty()) {
          const auto key = keys[rng() % keys.size()];
          ASSERT_EQ(table.find(key), key * 3ull);
        }
        if (step % 20011 == 0) expectSame(table, model);
      }
      expectSame(table, model);
    };
    run(20'000);  // still a plain map
    EXPECT_EQ(table.capacity(), 0u);
    run(300'000);
    run(100);
    run(120'000);
    EXPECT_TRUE(split);
    EXPECT_TRUE(shrunk);
    EXPECT_TRUE(dense || stashed);
  }
}

TEST(Cuckoo, ResizePreallocates) {
  Table table;
  table.resize(200'000);
  const auto capacity = table.capacity();
  EXPECT_GE(capacity * 7 * 9 / 10, 200'000u);
  for (std::uint32_t key = 1; key <= 200'000; ++key) table.insert(key, key);
  EXPECT_EQ(table.capacity(), capacity);
  for (std::uint32_t key = 1; key <= 200'000; ++key) ASSERT_EQ(table.find(key), key);
}

}  // namespace
}  // namespace nextfs::meta
