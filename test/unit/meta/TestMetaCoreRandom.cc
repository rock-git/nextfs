#include <malloc.h>

#include <algorithm>
#include <cstdio>
#include <iostream>
#include <random>

#include "test/unit/meta/TestMeta.h"

#ifndef __has_feature  // clang only
#define __has_feature(x) 0
#endif

namespace nextfs::meta {
namespace {

// An independent, deliberately simple implementation of the same rules.
struct Model {
  struct Inode {
    std::uint8_t type;
    std::uint16_t mode;
    std::uint32_t uid, gid, atime, mtime, ctime;
    std::uint8_t winattr;
    std::string target;
    std::vector<std::pair<std::string, std::uint32_t>> children;  // newest first
  };
  std::map<std::uint32_t, Inode> inodes{{1, {kDir, 0777, 0, 0, 0, 0, 0, 0, {}, {}}}};

  bool isDir(std::uint32_t ino) { return inodes.at(ino).type == kDir; }
  std::uint32_t find(std::uint32_t dir, const std::string &name) {
    for (auto &[n, ino] : inodes.at(dir).children) {
      if (n == name) return ino;
    }
    return 0;
  }
  bool can(const Context &c, std::uint32_t ino, unsigned want) {
    const auto &n = inodes.at(ino);
    if (c.uid == 0) return true;
    const int shift = c.uid == n.uid ? 6 : c.inGroup(n.gid) ? 3 : 0;
    return ((n.mode >> shift) & want) == want;
  }
  bool sticky(const Context &c, std::uint32_t dir, std::uint32_t child) {
    return c.uid != 0 && (inodes.at(dir).mode & 01000) && inodes.at(dir).uid != c.uid &&
           inodes.at(child).uid != c.uid;
  }
  bool under(std::uint32_t ino, std::uint32_t top) {
    if (ino == top) return true;
    for (auto &[_, child] : inodes.at(top).children) {
      if (under(ino, child)) return true;
    }
    return false;
  }
  Status parent(std::uint32_t ino, const std::string &name) {
    if (!inodes.count(ino)) return kNoEnt;
    if (!isDir(ino)) return kNotDir;
    return name == ".." ? kInval : kOk;
  }
  Status modify(const Context &c, std::uint32_t dir, bool removing) {
    if (!can(c, dir, 3)) return kAccess;
    return (inodes.at(dir).winattr & (removing ? 3 : 1)) ? kPerm : kOk;
  }
  void touch(std::uint32_t ino, std::uint32_t ts) { inodes.at(ino).mtime = inodes.at(ino).ctime = ts; }
  void add(std::uint32_t dir, const std::string &name, std::uint32_t ino, std::uint32_t ts) {
    auto &children = inodes.at(dir).children;
    children.insert(children.begin(), {name, ino});
    touch(dir, ts);
    inodes.at(ino).ctime = ts;
  }
  void drop(std::uint32_t dir, const std::string &name, std::uint32_t ino, std::uint32_t ts) {
    auto &children = inodes.at(dir).children;
    // the oldest entry of that name: an exchange adds the new one first
    for (auto it = children.end(); it != children.begin();) {
      --it;
      if (it->first == name && it->second == ino) {
        children.erase(it);
        break;
      }
    }
    touch(dir, ts);
    inodes.at(ino).ctime = ts;
  }
  std::uint32_t names(std::uint32_t ino) {
    std::uint32_t count = 0;
    for (auto &[_, node] : inodes) {
      for (auto &[_, child] : node.children) count += child == ino;
    }
    return count;
  }
  void unlink0(std::uint32_t dir, const std::string &name, std::uint32_t ino, std::uint32_t ts) {
    drop(dir, name, ino, ts);
    if (!names(ino)) inodes.erase(ino);
  }

  // `ino` is what the core allocated; the model does not predict numbers.
  Status create(const Context &c, std::uint32_t dir, const std::string &name, std::uint8_t type,
                std::uint16_t mode, std::uint32_t ino) {
    if (!inodes.count(dir)) return kNoEnt;
    if (dir == 1 && type != kDir && type != kSymlink) return kPerm;
    if (auto st = parent(dir, name); st != kOk) return st;
    if (auto st = modify(c, dir, false); st != kOk) return st;
    if (find(dir, name)) return kExist;
    EXPECT_FALSE(inodes.count(ino)) << "the allocator handed out a live number";
    const auto &p = inodes.at(dir);
    std::uint32_t gid = c.gid();
    if (p.mode & 02000) {
      gid = p.gid;
      if (type == kDir) mode |= 02000;
      else if (type != kSymlink && (mode & 02010) == 02010 && c.uid != 0 && !c.inGroup(gid)) mode &= ~02000;
    }
    const std::uint8_t winattr = p.winattr & 4;
    inodes[ino] = {type, mode, c.uid, gid, c.ts, c.ts, c.ts, winattr, type == kSymlink ? name : "", {}};
    add(dir, name, ino, c.ts);
    return kOk;
  }
  Status link(const Context &c, std::uint32_t ino, std::uint32_t dir, const std::string &name) {
    if (!inodes.count(ino) || !inodes.count(dir)) return kNoEnt;
    if (isDir(ino)) return kPerm;
    if (auto st = parent(dir, name); st != kOk) return st;
    if (auto st = modify(c, dir, false); st != kOk) return st;
    if (find(dir, name)) return kExist;
    add(dir, name, ino, c.ts);
    return kOk;
  }
  Status remove(const Context &c, std::uint32_t dir, const std::string &name, bool rmdir) {
    if (auto st = parent(dir, name); st != kOk) return st;
    if (auto st = modify(c, dir, true); st != kOk) return st;
    const auto ino = find(dir, name);
    if (!ino) return kNoEnt;
    if (sticky(c, dir, ino) || (inodes.at(ino).winattr & 3)) return kPerm;
    if (!rmdir && isDir(ino)) return kPerm;
    if (rmdir && !isDir(ino)) return kNotDir;
    if (rmdir && !inodes.at(ino).children.empty()) return kNotEmpty;
    unlink0(dir, name, ino, c.ts);
    return kOk;
  }
  Status rename(const Context &c, std::uint32_t sd, const std::string &sn, std::uint32_t dd, const std::string &dn,
                std::uint32_t flags) {
    if (!inodes.count(sd) || !inodes.count(dd)) return kNoEnt;
    if (auto st = parent(sd, sn); st != kOk) return st;
    if (auto st = modify(c, sd, true); st != kOk) return st;
    if (inodes.at(dd).winattr & 1) return kPerm;
    const auto src = find(sd, sn);
    if (!src) return kNoEnt;
    if (sticky(c, sd, src) || (inodes.at(src).winattr & 3)) return kPerm;
    if (auto st = parent(dd, dn); st != kOk) return st;
    if (!can(c, dd, 3)) return kAccess;
    if (isDir(src) && under(dd, src)) return kInval;
    const auto dst = find(dd, dn);
    const bool exchange = flags == kRenameExchange;
    if (flags == kRenameNoReplace && dst) return kExist;
    if (exchange && !dst) return kNoEnt;
    if (exchange && isDir(dst) && under(sd, dst)) return kInval;
    if (src == dst) return kOk;
    if (dst && !exchange) {
      if (isDir(dst) && !inodes.at(dst).children.empty()) return kNotEmpty;
      if (isDir(dst) && !isDir(src)) return kIsDir;
      if (!isDir(dst) && isDir(src)) return kNotDir;
    }
    if (dst && (sticky(c, dd, dst) || (inodes.at(dd).winattr & 2) || (inodes.at(dst).winattr & 3))) return kPerm;
    if (dst && !exchange) unlink0(dd, dn, dst, c.ts);
    if (exchange) {
      add(sd, sn, dst, c.ts);
      drop(dd, dn, dst, c.ts);
    }
    add(dd, dn, src, c.ts);
    drop(sd, sn, src, c.ts);
    return kOk;
  }
  Status chmod(const Context &c, std::uint32_t ino, std::uint16_t mode, std::uint8_t mask, std::uint8_t winattr) {
    if (!inodes.count(ino)) return kNoEnt;
    auto &n = inodes.at(ino);
    if ((n.winattr & 3) && (mask & ~1)) return kPerm;
    const bool kill = mask == kSetMode && mode == (n.mode & 01777) && (n.mode & 06000);
    if (c.uid != 0 && !kill && c.uid != n.uid && (mask & kSetMode)) return kPerm;
    auto next = n;
    if (mask & kSetMode) next.mode = (c.uid != 0 && !c.inGroup(n.gid)) ? mode & ~02000 : mode;
    if (mask & kSetWinattr) next.winattr = winattr;
    if (next.mode != n.mode || next.winattr != n.winattr) next.ctime = c.ts;
    n = next;
    return kOk;
  }

  std::pair<std::uint64_t, std::uint64_t> subtree(std::uint32_t dir) {  // inodes, size
    std::uint64_t count = 0, size = 0;
    for (auto &[_, child] : inodes.at(dir).children) {
      if (isDir(child)) {
        const auto [c, s] = subtree(child);
        count += c, size += s;
      }
      ++count;
      size += 4096;
    }
    return {count, size};
  }

  void expectEqual(MetaCore &core) {
    ASSERT_EQ(core.counters().nodes, inodes.size());
    std::uint64_t extra = 0;
    const Context root;
    for (auto &[ino, node] : inodes) {
      Attr attr;
      ASSERT_EQ(core.getattr(root, ino, false, attr), kOk) << ino;
      ASSERT_EQ(attr.type, node.type) << ino;
      ASSERT_EQ(attr.mode, node.mode) << ino;
      ASSERT_EQ(attr.uid, node.uid) << ino;
      ASSERT_EQ(attr.gid, node.gid) << ino;
      ASSERT_EQ(attr.atime, node.atime) << ino;
      ASSERT_EQ(attr.mtime, node.mtime) << ino;
      ASSERT_EQ(attr.ctime, node.ctime) << ino;
      ASSERT_EQ(attr.winattr, node.winattr) << ino;
      if (node.type != kDir) {
        ASSERT_EQ(attr.nlink, std::min(names(ino), 32u)) << ino;
        ASSERT_EQ(attr.length, node.target.size()) << ino;
        extra += names(ino) - 1;
        continue;
      }
      const auto [count, size] = subtree(ino);
      ASSERT_EQ(attr.nlink, count + 2) << ino;
      ASSERT_EQ(attr.length, size + 4096) << ino;
      std::vector<DirEntry> entries;
      ASSERT_EQ(core.readdir(root, ino, false, entries), kOk);
      std::vector<std::pair<std::string, std::uint32_t>> listed;
      for (std::size_t i = 2; i < entries.size(); ++i) listed.emplace_back(entries[i].name, entries[i].inode);
      ASSERT_EQ(listed, node.children) << ino;
      // Volumes: a directory belongs where its parent says. A file keeps the volume of the name added last,
      // even after that name is gone.
      for (auto &[_, child] : node.children) {
        if (!isDir(child)) continue;
        const auto *p = core.node(ino);
        ASSERT_EQ(core.node(child)->vid, p->vid == 1 ? p->inode : p->vid) << child;
      }
    }
    ASSERT_EQ(core.counters().hardlinks, extra);
  }
};

std::uint32_t rootChecksum(MetaCore &core) {
  core.updateChecksum(0, false, ~0u);
  return core.node(kRootInode)->checksum;
}

class MetaCoreRandomTest : public ::testing::TestWithParam<unsigned> {};

TEST_P(MetaCoreRandomTest, MatchesModelAndReplica) {
  std::mt19937 rng(GetParam());
  const auto pick = [&](std::size_t n) { return static_cast<std::size_t>(rng() % n); };
  const Config config{.strict = true};
  auto leader = std::make_unique<MetaCore>(config);
  auto follower = std::make_unique<MetaCore>(config);
  std::vector<std::string> history;
  Model model;
  int succeeded = 0;

  // Sessions on a volume no random name can reach. Even seeds step an hour, so numbers get released and
  // records expire; odd seeds step seconds, so records live until acknowledged.
  const std::uint32_t perStep = GetParam() % 2 ? 7 : 3600;
  std::vector<std::uint32_t> sessions(3);
  std::map<std::uint32_t, std::uint64_t> msgids;
  std::vector<std::tuple<std::uint32_t, std::uint64_t, OpResult>> answered;
  int resent = 0;
  for (auto &id : sessions) {
    ASSERT_EQ(leader->openSession(user(0, {0}), "volume", true, 0, "h,%:1", id), kOk);
  }
  ASSERT_EQ(model.create(user(0, {0}), 1, "volume", kDir, 0777, leader->session(1)->root), kOk);
  {
    auto lines = leader->takeLog();
    std::uint64_t version = 0;
    for (auto &line : lines) {
      ASSERT_EQ(follower->replay(++version, line), kOk) << line;
      history.push_back(std::move(line));
    }
  }

  for (int step = 1; step <= 4000; ++step) {
    Context ctx = user(static_cast<std::uint32_t>(pick(3)), {static_cast<std::uint32_t>(pick(3))}, step * perStep);
    if (pick(2)) ctx.uid = 0;
    if (pick(4)) {
      ctx.sessionId = sessions[pick(sessions.size())];
      ctx.msgid = ++msgids[ctx.sessionId];
      ctx.ack = ctx.msgid - 1 - std::min<std::uint64_t>(ctx.msgid - 1, pick(8));
    }
    const auto name = [&] { return pick(30) ? std::string(1, static_cast<char>('a' + pick(5))) : std::string(".."); };
    // Mostly live inodes, sometimes one that never existed or is gone.
    const auto ino = [&] {
      return pick(20) == 0 ? static_cast<std::uint32_t>(1 + pick(3000))
                           : std::next(model.inodes.begin(), pick(model.inodes.size()))->first;
    };
    const auto a = ino(), b = ino();
    const auto n1 = name(), n2 = name();
    Entry entry;
    Attr attr;
    Status got = kOk, want = kOk;
    switch (pick(11)) {
      case 0:
      case 1:
      case 2: {
        static constexpr std::uint8_t kTypes[] = {kFile, kDir, kDir, kSymlink, kFifo};
        const auto type = kTypes[pick(5)];
        const std::uint16_t mode = type == kSymlink ? 0777 : pick(3) ? 02775 : pick(010000);
        got = type == kSymlink ? leader->symlink(ctx, a, n1, n1, entry)
                               : leader->create(ctx, a, n1, type, mode, 0, 0, 1, entry);
        want = model.create(ctx, a, n1, type, mode, entry.inode);
        break;
      }
      case 3:
        got = leader->link(ctx, a, b, n1, entry);
        want = model.link(ctx, a, b, n1);
        break;
      case 4: {
        const bool rmdir = pick(2);
        got = rmdir ? leader->rmdir(ctx, a, n1) : leader->unlink(ctx, a, n1);
        want = model.remove(ctx, a, n1, rmdir);
        break;
      }
      case 5:
      case 6: {
        const auto flags = static_cast<std::uint32_t>(pick(3));
        std::uint32_t moved = 0;
        got = leader->rename(ctx, a, n1, b, n2, flags, moved, attr);
        want = model.rename(ctx, a, n1, b, n2, flags);
        break;
      }
      case 7: {
        const std::uint8_t mask = pick(8) ? kSetMode : kSetWinattr;
        SetAttr req{.mask = mask, .mode = static_cast<std::uint16_t>(pick(3) ? 0777 : pick(010000))};
        req.winattr = pick(3) ? 0 : static_cast<std::uint8_t>(pick(8));
        got = leader->setattr(ctx, a, false, req, attr);
        want = model.chmod(ctx, a, req.mode, mask, req.winattr);
        break;
      }
      case 8: {  // rmr as root: compare the outcome, then take the core's survivors
        if (pick(4)) continue;
        RmrResult result;
        ctx.uid = 0;
        got = leader->rmr(ctx, a, n1, 0, result);
        if (got != kOk) continue;
        // Mirror the rule: everything goes except read-only or append-only entries and their ancestors.
        const auto walk = [&](auto &&self, std::uint32_t dir, const std::string &entryName) -> void {
          const auto child = model.find(dir, entryName);
          if ((model.inodes.at(dir).winattr | model.inodes.at(child).winattr) & 3) return;
          if (model.isDir(child)) {
            const auto children = model.inodes.at(child).children;
            for (const auto &c : children) self(self, child, c.first);
            if (!model.inodes.at(child).children.empty()) return;
          }
          model.unlink0(dir, entryName, child, ctx.ts);
        };
        walk(walk, a, n1);
        break;
      }
      case 9:
        leader->freeInodes(ctx.ts);
        break;
      default:
        leader->updateChecksum(ctx.ts, true, 1 + pick(50));
    }
    ASSERT_EQ(got, want) << "step " << step;
    succeeded += got == kOk;
    if (ctx.sessionId) {
      const auto &done = leader->session(ctx.sessionId)->done;
      if (const auto it = done.find(ctx.msgid); it != done.end()) {
        answered.emplace_back(ctx.sessionId, ctx.msgid, it->second.result);
      }
    }
    // A resend gets the saved reply, or is refused once the record is gone.
    if (!answered.empty()) {
      const auto &[id, msgid, result] = answered[answered.size() - 1 - pick(std::min<std::size_t>(answered.size(), 20))];
      const auto *session = leader->session(id);
      const auto record = session->done.find(msgid);
      Context again;
      again.sessionId = id;
      again.msgid = msgid;
      OpResult saved;
      const auto st = leader->findDone(again, record == session->done.end() ? Op::kCreate : record->second.op, saved);
      if (msgid <= session->trimmedTo) {
        ASSERT_EQ(st, kIo);
      } else {
        ASSERT_EQ(st, kOk);
        ASSERT_EQ(saved, result);
        ++resent;
      }
    }
    {
      auto lines = leader->takeLog();
      auto version = leader->version() - lines.size();
      for (auto &line : lines) {
        ASSERT_EQ(follower->replay(++version, line), kOk) << "step " << step << ": " << line;
        history.push_back(std::move(line));
      }
    }
    ASSERT_EQ(follower->sessions(), leader->sessions()) << "step " << step;
    if (step % 200 != 0) continue;

    model.expectEqual(*leader);
    if (::testing::Test::HasFatalFailure()) return;
    const auto content = dump(*leader);
    ASSERT_EQ(dump(*follower), content);
    auto loaded = MetaCore::load(snapshot(*leader), config);
    ASSERT_TRUE(loaded);
    ASSERT_EQ(dump(*loaded), content);
    ASSERT_EQ(loaded->sessions(), leader->sessions());
    // Checksums kept up to date incrementally equal those computed once from the whole log.
    MetaCore fresh;
    std::uint64_t version = 0;
    for (const auto &line : history) ASSERT_EQ(fresh.replay(++version, line), kOk) << line;
    const auto sum = rootChecksum(fresh);
    ASSERT_EQ(rootChecksum(*leader), sum) << "step " << step;
    ASSERT_EQ(rootChecksum(*loaded), sum);
    // Carry on from the restored copies, switching roles as after a failover.
    follower = std::move(leader);
    leader = std::move(loaded);
    follower->takeLog();
  }
  EXPECT_GT(succeeded, 500);
  if (perStep < kDoneTtl) {
    EXPECT_GT(resent, 100);
  }
}

INSTANTIATE_TEST_SUITE_P(Seeds, MetaCoreRandomTest, ::testing::Range(0u, 20u));

TEST(MetaCoreMemory, BytesPerSmallFile) {
#if defined(__SANITIZE_ADDRESS__) || __has_feature(address_sanitizer)
  GTEST_SKIP() << "allocator is instrumented";
#endif
  constexpr int kFiles = 200'000;
  const auto used = [] {
    const auto info = mallinfo2();
    return info.uordblks + info.hblkhd;
  };
  const auto before = used();
  MetaCore core;
  const Context ctx;
  Entry dir{.inode = kRootInode}, entry;
  for (int i = 0; i < kFiles; ++i) {
    if (i % 100 == 0) {
      ASSERT_EQ(core.create(ctx, 1, "dir" + std::to_string(i), kDir, 0755, 0, 0, 1, dir), kOk);
    }
    char name[17];
    std::snprintf(name, sizeof(name), "file-%011d", i);
    ASSERT_EQ(core.create(ctx, dir.inode, name, kFile, 0644, 0, 0, 1, entry), kOk);
    core.takeLog();
  }
  const auto bytes = (used() - before) / kFiles;
  std::cout << "bytes per file: " << bytes << std::endl;
  EXPECT_LE(bytes, 200u);
}

}  // namespace
}  // namespace nextfs::meta
