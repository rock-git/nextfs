#include <gtest/gtest.h>

#include "meta/core/InodeAllocator.h"

namespace nextfs::meta {
namespace {

constexpr std::uint32_t kWeek = 7 * 86400;
constexpr std::uint64_t kKeep = 90 * 86400;

std::uint32_t take(InodeAllocator &inodes) {
  const auto ino = inodes.next();
  if (ino) inodes.claim(ino, false);
  return ino;
}

TEST(InodeAllocator, HandsOutConsecutiveNumbers) {
  InodeAllocator inodes;
  for (std::uint32_t want = 1; want < 10'000; ++want) EXPECT_EQ(take(inodes), want);
  EXPECT_EQ(inodes.maxInode(), 9999u);
}

TEST(InodeAllocator, ReusesOnlyAfterDelayAndRewind) {
  InodeAllocator inodes;
  for (int i = 0; i < 100; ++i) take(inodes);
  inodes.retire(3, 100);
  inodes.retire(5, 200);
  EXPECT_TRUE(inodes.release(100 + kWeek, kWeek, 10).empty());
  EXPECT_EQ(inodes.release(101 + kWeek, kWeek, 10), std::vector<std::uint32_t>{3});
  EXPECT_FALSE(inodes.used(3));
  EXPECT_TRUE(inodes.used(5));
  EXPECT_EQ(take(inodes), 101u);  // still behind the cursor

  inodes.rewindIfDue(101 + kWeek + kKeep, kKeep);
  EXPECT_EQ(take(inodes), 102u);
  inodes.rewindIfDue(102 + kWeek + kKeep, kKeep);
  EXPECT_EQ(take(inodes), 3u);
  EXPECT_EQ(take(inodes), 103u);
}

TEST(InodeAllocator, ExhaustsThenWraps) {
  InodeAllocator inodes(200);
  for (int i = 1; i < 200; ++i) ASSERT_NE(take(inodes), 0u);
  EXPECT_EQ(inodes.next(), 0u);
  inodes.retire(70, 0);
  EXPECT_EQ(inodes.next(), 0u);
  inodes.release(kWeek + 1, kWeek, 10);
  EXPECT_EQ(take(inodes), 70u);
  EXPECT_EQ(inodes.freed(), 0u);  // the cursor wrapped
  EXPECT_EQ(inodes.next(), 0u);
}

TEST(InodeAllocator, PressureShortensDelayDownToTheMinimum) {
  InodeAllocator inodes(200);
  for (int i = 1; i < 200; ++i) take(inodes);
  EXPECT_EQ(inodes.pressureDelay(kWeek), kWeek);
  for (std::uint32_t ino = 1; ino <= 100; ++ino) inodes.retire(ino, 0);
  EXPECT_EQ(inodes.pressureDelay(kWeek), InodeAllocator::kMinReuseDelay);
}

TEST(InodeAllocator, ReplicaRepeatsReleases) {
  InodeAllocator inodes;
  for (std::uint32_t ino = 1; ino < 10; ++ino) inodes.claim(ino, true);
  for (std::uint32_t ino = 2; ino < 6; ++ino) inodes.retire(ino, 1);
  EXPECT_TRUE(inodes.replayFree(std::vector<std::uint32_t>{2, 3}, std::vector<std::uint32_t>{4}, 50));
  EXPECT_FALSE(inodes.used(2));
  ASSERT_EQ(inodes.queue().size(), 2u);
  EXPECT_EQ(inodes.queue().back().inode, 4u);  // delayed: to the tail with a new time
  EXPECT_EQ(inodes.queue().back().ftime, 50u);
  EXPECT_FALSE(inodes.replayFree(std::vector<std::uint32_t>{9}, {}, 60));
}

// A replica follows only allocations near its cursor, and still never hands out a number twice.
TEST(InodeAllocator, LaggingCursorDoesNotRepeatNumbers) {
  InodeAllocator inodes;
  inodes.claim(1, false);
  inodes.claim(5000, true);
  EXPECT_EQ(inodes.searchNext(), 2u);
  inodes.claim(2, true);
  EXPECT_EQ(inodes.searchNext(), 3u);
  for (std::uint32_t ino = 3; ino < 5000; ++ino) ASSERT_EQ(take(inodes), ino);
  EXPECT_EQ(take(inodes), 5001u);
}

}  // namespace
}  // namespace nextfs::meta
