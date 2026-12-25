#pragma once

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <string>

#include "meta/core/MetaCore.h"

namespace nextfs::meta {

struct StringSink : SnapshotSink {
  std::string data;
  void write(std::string_view bytes) override { data.append(bytes); }
};

inline std::string snapshot(const MetaCore &core) {
  StringSink sink;
  core.save(sink, 42, 3);
  return std::move(sink.data);
}

inline Context user(std::uint32_t uid, std::vector<std::uint32_t> gids, std::uint32_t ts = 1) {
  Context ctx;
  ctx.ts = ts;
  ctx.uid = uid;
  ctx.gids = std::move(gids);
  return ctx;
}

// Everything a client can see, in readdir order, as text. Equal for a leader, its replicas and reloads.
inline std::string dump(MetaCore &core) {
  std::string out;
  const Context root;
  std::vector<std::uint32_t> dirs{kRootInode};
  while (!dirs.empty()) {
    const auto dir = dirs.back();
    dirs.pop_back();
    std::vector<DirEntry> entries;
    EXPECT_EQ(core.readdir(root, dir, true, entries), kOk);
    out += std::to_string(dir) + ":\n";
    for (const auto &e : entries) {
      const auto &a = e.attr;
      out += "  " + e.name;
      for (std::uint64_t v : {std::uint64_t{e.inode}, std::uint64_t{a.type}, std::uint64_t{a.mode},
                              std::uint64_t{a.uid}, std::uint64_t{a.gid}, std::uint64_t{a.atime},
                              std::uint64_t{a.mtime}, std::uint64_t{a.ctime}, std::uint64_t{a.nlink}, a.length,
                              std::uint64_t{a.winattr}, std::uint64_t{core.node(e.inode)->vid}}) {
        out += " " + std::to_string(v);
      }
      if (a.type == kSymlink) {
        std::string target;
        EXPECT_EQ(core.readlink(root, e.inode, target), kOk);
        out += " " + target;
      }
      out += "\n";
      if (a.type == kDir && e.name != "." && e.name != "..") dirs.push_back(e.inode);
    }
  }
  const auto &c = core.counters();
  for (auto v : {c.nodes, c.usedspace, c.filenodes, c.dirnodes, c.symnodes, c.hardlinks}) {
    out += std::to_string(v) + " ";
  }
  return out;
}

// Delivers the leader's new log lines to a replica.
inline void replicate(MetaCore &leader, MetaCore &follower) {
  const auto lines = leader.takeLog();
  auto version = leader.version() - lines.size();
  for (const auto &line : lines) ASSERT_EQ(follower.replay(++version, line), kOk) << line;
  ASSERT_EQ(follower.version(), leader.version());
  ASSERT_TRUE(follower.takeLog().empty());
}

}  // namespace nextfs::meta
