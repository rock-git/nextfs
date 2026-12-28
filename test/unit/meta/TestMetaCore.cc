#include "test/unit/meta/TestMeta.h"

namespace nextfs::meta {
namespace {

class MetaCoreTest : public ::testing::Test {
 protected:
  std::uint32_t make(const Context &ctx, std::uint32_t parent, std::string_view name, std::uint8_t type,
                     std::uint16_t mode) {
    Entry entry;
    EXPECT_EQ(core.create(ctx, parent, name, type, mode, 0, 0, 1, entry), kOk) << name;
    return entry.inode;
  }
  std::uint32_t mkdir(const Context &ctx, std::uint32_t parent, std::string_view name, std::uint16_t mode = 0755) {
    return make(ctx, parent, name, kDir, mode);
  }
  std::uint32_t touch(const Context &ctx, std::uint32_t parent, std::string_view name, std::uint16_t mode = 0644) {
    return make(ctx, parent, name, kFile, mode);
  }
  Status create(const Context &ctx, std::uint32_t parent, std::string_view name, std::uint8_t type = kFile) {
    Entry entry;
    return core.create(ctx, parent, name, type, 0644, 0, 0, 1, entry);
  }
  Status rename(const Context &ctx, std::uint32_t sp, std::string_view sn, std::uint32_t dp, std::string_view dn,
                std::uint32_t flags = 0, std::uint32_t ino = 0) {
    Attr attr;
    return core.rename(ctx, sp, sn, dp, dn, flags, ino, attr);
  }
  Status setattr(const Context &ctx, std::uint32_t ino, const SetAttr &req) {
    Attr attr;
    return core.setattr(ctx, ino, false, req, attr);
  }
  Attr attrOf(std::uint32_t ino) {
    Attr attr;
    EXPECT_EQ(core.getattr(root, ino, false, attr), kOk);
    return attr;
  }
  std::vector<std::string> names(std::uint32_t dir) {
    std::vector<DirEntry> entries;
    EXPECT_EQ(core.readdir(root, dir, false, entries), kOk);
    std::vector<std::string> out;
    for (const auto &e : entries) out.push_back(e.name);
    return out;
  }
  // The call must fail with `want` and leave no trace.
  void rejected(Status want, const std::function<Status()> &call, int line = __builtin_LINE()) {
    core.takeLog();
    const auto before = snapshot(core);
    EXPECT_EQ(call(), want) << "line " << line;
    EXPECT_TRUE(core.takeLog().empty()) << "line " << line;
    EXPECT_EQ(snapshot(core), before) << "line " << line;
  }

  MetaCore core;
  Context root = user(0, {0});
};

TEST_F(MetaCoreTest, LogLines) {
  auto ctx = user(0, {0}, 100);
  Entry e;
  std::uint32_t id = 0;
  ASSERT_EQ(core.openSession(ctx, "d", true, 0, "host:1", id), kOk);
  ctx.sessionId = id;
  ctx.msgid = 90215;
  ctx.ack = 90214;
  ASSERT_EQ(core.create(ctx, 2, "a,b\xe4\xb8\xad.txt", kFile, 420, 18, 0, 1, e), kOk);
  ctx.sessionId = 0;
  ASSERT_EQ(core.symlink(ctx, 2, "l", "/x (y)%\"\\", e), kOk);
  ASSERT_EQ(core.link(ctx, 3, 2, "h", e), kOk);
  ASSERT_EQ(rename(ctx, 2, "h", 2, "h2"), kOk);
  ASSERT_EQ(rename(ctx, 2, "h2", 2, "l", kRenameExchange), kOk);
  ctx.flags = kSkipTrash;
  ASSERT_EQ(core.unlink(ctx, 2, "h2"), kOk);
  ctx.flags = 0;
  ASSERT_EQ(setattr(ctx, 3, {.mask = kSetMode | kSetMtime, .mode = 0600, .mtime = 7}), kOk);
  RmrResult result;
  ASSERT_EQ(core.rmr(ctx, 1, "d", 0, result), kOk);
  EXPECT_EQ(result.deleted, 3u);
  EXPECT_EQ(result.remain, 0u);
  core.freeInodes(100 + 7 * 86400 + 1);
  core.updateChecksum(5, true);
  const auto lines = core.takeLog();
  const std::vector<std::string> want = {
      "100|CREATE(1,d,2,511,0,0,0,0,0):2",
      "100|SESADD(2,0,host:1):1",
      "100|CREATE(2,a%2Cb%E4%B8%AD.txt,1,420,18,0,0,0,1):3|(1,90215,90214)",
      "100|SYMLINK(2,l,/x %28y%29%25%22%5C,0,0):4",
      "100|LINK(3,2,h)",
      "100|MOVE(2,h,2,h2):3",
      "100|MOVE(2,h2,2,l,2):3",
      "100|UNLINK(2,h2,32768):4",
      "100|ATTR(3,384,0,0,100,7,0,384)",
      "100|RMR(1,d,0,0):3,3,3,2",  // newest first: l is inode 3 after the exchange, then the file
      "604901|FREEINODES(4,3,2;):3,0",
  };
  ASSERT_EQ(lines.size(), want.size() + 1);
  for (std::size_t i = 0; i < want.size(); ++i) EXPECT_EQ(lines[i], want[i]);
  EXPECT_TRUE(lines.back().starts_with("5|CHECKSUM(2,1,")) << lines.back();

  MetaCore follower;
  auto version = std::uint64_t{0};
  for (const auto &line : lines) ASSERT_EQ(follower.replay(++version, line), kOk) << line;
  EXPECT_EQ(dump(follower), dump(core));
  EXPECT_EQ(follower.version(), core.version());
}

TEST_F(MetaCoreTest, ReplayRejectsDivergence) {
  const auto vol = mkdir(root, 1, "v");  // 2
  touch(root, vol, "a");                 // 3
  const auto dir = mkdir(root, vol, "d");  // 4
  touch(root, dir, "f");                 // 5
  const auto next = core.version() + 1;
  const auto fails = [&](Status want, const std::string &line) {
    auto copy = MetaCore::load(snapshot(core));
    ASSERT_TRUE(copy);
    EXPECT_EQ(copy->replay(next, line), want) << line;
  };
  EXPECT_NE(core.replay(next - 1, "1|LINK(3,2,z)"), kOk);  // seen
  EXPECT_NE(core.replay(next + 1, "1|LINK(3,2,z)"), kOk);  // gap
  fails(kOk, "1|LINK(3,2,z)");
  fails(kExist, "1|CREATE(2,a,1,0,0,0,0,0,1):9");     // same name (F3)
  fails(kMismatch, "1|CREATE(2,z,1,0,0,0,0,0,1):3");  // number taken
  fails(kNoEnt, "1|CREATE(77,z,1,0,0,0,0,0,1):9");
  fails(kMismatch, "1|UNLINK(2,a):4");  // another inode (F4)
  fails(kNotEmpty, "1|UNLINK(2,d):4");
  fails(kMismatch, "1|RMR(2,d,0,0):7,5,4");  // another count (F4)
  fails(kMismatch, "1|MOVE(2,a,2,b):4");
  fails(kMismatch, "1|MOVE(2,a,2,a):3");  // the leader never logs this
  fails(kNoEnt, "1|ATTR(99,0,0,0,0,0,0,0)");
  fails(kMismatch, "1|FREEINODES(3;):1,0");
  fails(kMismatch, "1|LINK(3,2,z%2c)");  // lower-case escape
  fails(kMismatch, "1|LINK(3,2,z");
  fails(kMismatch, "1|LINK(3,2,z)x");
  fails(kMismatch, "1|NOPE(1)");
  fails(kMismatch, "LINK(3,2,z)");
}

TEST_F(MetaCoreTest, ChecksErrorsInOrder) {
  const auto alice = user(1, {10});
  const auto dir = mkdir(root, 1, "d", 0755);
  const auto file = touch(root, dir, "f");
  const auto sub = mkdir(root, dir, "sub");
  touch(root, sub, "x");
  auto ro = alice;
  ro.flags = kReadOnlySession;
  auto append = alice;
  append.flags = kAppendOnlySession;
  const std::string longName(256, 'x');

  rejected(kRofs, [&] { return create(ro, 99, ""); });
  rejected(kPerm, [&] { return core.unlink(append, 99, ""); });
  rejected(kInval, [&] { return create(alice, 99, "", kSymlink); });
  rejected(kNoEnt, [&] { return create(alice, 99, ""); });
  rejected(kPerm, [&] { return create(alice, 1, ""); });  // only directories under the global root
  rejected(kNotDir, [&] { return create(alice, file, ""); });
  rejected(kInval, [&] { return create(alice, dir, ""); });
  rejected(kNameTooLong, [&] { return create(alice, dir, longName); });
  rejected(kInval, [&] { return create(alice, dir, ".."); });
  rejected(kInval, [&] { return create(alice, dir, "a/b"); });
  rejected(kAccess, [&] { return create(alice, dir, "f"); });
  rejected(kExist, [&] { return create(root, dir, "f"); });
  rejected(kAccess, [&] { return core.unlink(alice, dir, "nope"); });
  rejected(kNoEnt, [&] { return core.unlink(root, dir, "nope"); });
  rejected(kPerm, [&] { return core.unlink(root, dir, "sub"); });
  rejected(kNotDir, [&] { return core.rmdir(root, dir, "f"); });
  rejected(kNotEmpty, [&] { return core.rmdir(root, dir, "sub"); });

  Entry e;
  rejected(kInval, [&] { return core.symlink(root, 99, "s", "", e); });
  rejected(kInval, [&] { return core.symlink(root, dir, "s", std::string(4097, 'x'), e); });
  rejected(kNoEnt, [&] { return core.link(root, 99, dir, "z", e); });
  rejected(kPerm, [&] { return core.link(root, sub, file, "z", e); });
  rejected(kNotDir, [&] { return core.link(root, file, file, "z", e); });
  rejected(kExist, [&] { return core.link(root, file, dir, "sub", e); });

  // rename, in the order of section 9.6
  rejected(kRofs, [&] { return rename(ro, 99, "f", 99, "g"); });
  rejected(kNoEnt, [&] { return rename(alice, dir, "", 99, "g"); });
  rejected(kInval, [&] { return rename(alice, dir, "", dir, "g"); });
  rejected(kAccess, [&] { return rename(alice, dir, "nope", dir, "g"); });
  rejected(kNoEnt, [&] { return rename(root, dir, "nope", dir, ""); });
  rejected(kAgain, [&] { return rename(root, dir, "f", dir, "", kRenameCheckSrc, 999); });
  rejected(kInval, [&] { return rename(root, dir, "f", dir, ""); });
  rejected(kInval, [&] { return rename(root, 1, "d", sub, "g"); });
  rejected(kExist, [&] { return rename(root, dir, "f", dir, "sub", kRenameNoReplace); });
  rejected(kNoEnt, [&] { return rename(root, dir, "f", dir, "g", kRenameExchange); });
  rejected(kInval, [&] { return rename(root, sub, "x", 1, "d", kRenameExchange); });
  rejected(kNotSup, [&] { return rename(root, dir, "f", dir, "g", 4); });
  rejected(kInval, [&] { return rename(root, dir, "f", dir, "g", 3); });
  rejected(kInval, [&] { return rename(root, dir, "f", dir, "g", 0x20 | 2); });  // unknown bit (F5)
  rejected(kNotEmpty, [&] { return rename(root, dir, "f", dir, "sub"); });
  rejected(kNotEmpty, [&] { return rename(root, sub, "x", 1, "d"); });  // before the type checks
  mkdir(root, dir, "empty");
  rejected(kIsDir, [&] { return rename(root, dir, "f", dir, "empty"); });
  rejected(kNotDir, [&] { return rename(root, dir, "empty", dir, "f"); });
  rejected(kOk, [&] { return rename(root, dir, "f", dir, "g", kRenamePreflight); });
  rejected(kOk, [&] { return rename(root, dir, "f", dir, "f"); });
}

TEST_F(MetaCoreTest, StickyAndWinattrProtectBothSides) {
  const auto alice = user(1, {10});
  const auto bob = user(2, {20});
  const auto tmp = mkdir(root, 1, "tmp", 01777);
  touch(bob, tmp, "bob");
  touch(alice, tmp, "mine");
  rejected(kPerm, [&] { return core.unlink(alice, tmp, "bob"); });
  rejected(kPerm, [&] { return rename(alice, tmp, "bob", tmp, "x"); });
  rejected(kPerm, [&] { return rename(alice, tmp, "mine", tmp, "bob"); });
  rejected(kPerm, [&] { return rename(alice, tmp, "mine", tmp, "bob", kRenameExchange); });  // F6

  const auto a = touch(root, tmp, "a");
  touch(root, tmp, "b");
  ASSERT_EQ(setattr(root, a, {.mask = kSetWinattr, .winattr = kWinAppendOnly}), kOk);
  rejected(kPerm, [&] { return rename(root, tmp, "b", tmp, "a", kRenameExchange); });
  rejected(kPerm, [&] { return core.unlink(root, tmp, "a"); });
  rejected(kPerm, [&] { return setattr(root, a, {.mask = kSetMode, .mode = 0}); });
  ASSERT_EQ(setattr(root, tmp, {.mask = kSetWinattr, .winattr = kWinReadOnly}), kOk);
  rejected(kPerm, [&] { return create(root, tmp, "c"); });
  rejected(kPerm, [&] { return core.unlink(root, tmp, "b"); });
}

TEST_F(MetaCoreTest, SetgidIsStrippedInTheCreateLine) {
  const auto dir = mkdir(root, 1, "d", 02777);
  ASSERT_EQ(setattr(root, dir, {.mask = kSetGid, .gid = 50, .sugidClearMode = 0}), kOk);
  ASSERT_EQ(attrOf(dir).mode, 02777);
  MetaCore follower;
  replicate(core, follower);
  const auto alice = user(1, {10});
  const auto sub = attrOf(mkdir(alice, dir, "sub", 0700));
  EXPECT_EQ(sub.gid, 50u);
  EXPECT_EQ(sub.mode, 02700);
  const auto file = attrOf(touch(alice, dir, "f", 02755));
  EXPECT_EQ(file.gid, 50u);
  EXPECT_EQ(file.mode, 0755);
  EXPECT_EQ(attrOf(touch(user(1, {10, 50}), dir, "g", 02755)).mode, 02755);
  replicate(core, follower);
  EXPECT_EQ(dump(follower), dump(core));
}

TEST_F(MetaCoreTest, SetattrRules) {
  const auto alice = user(1, {10, 11}, 5);
  const auto bob = user(2, {20}, 7);
  const auto ino = touch(alice, mkdir(root, 1, "d", 0777), "f", 0646);
  rejected(kPerm, [&] { return setattr(bob, ino, {.mask = kSetMode, .mode = 0777}); });
  rejected(kPerm, [&] { return setattr(bob, ino, {.mask = kSetMtime, .mtime = 1}); });
  rejected(kPerm, [&] { return setattr(alice, ino, {.mask = kSetUid, .uid = 2}); });
  rejected(kPerm, [&] { return setattr(alice, ino, {.mask = kSetGid, .gid = 20}); });
  auto squashed = alice;
  squashed.flags = kMapAll;
  rejected(kPerm, [&] { return setattr(squashed, ino, {.mask = kSetUid, .uid = 1}); });
  rejected(kOk, [&] { return setattr(alice, ino, {.mask = kSetMode, .mode = 0646}); });  // nothing changes

  EXPECT_EQ(setattr(bob, ino, {.mask = kSetMtimeNow}), kOk);  // write permission is enough
  EXPECT_EQ(attrOf(ino).mtime, 7u);
  EXPECT_EQ(setattr(alice, ino, {.mask = kSetMode, .mode = 0600}), kOk);
  rejected(kAccess, [&] { return setattr(bob, ino, {.mask = kSetMtimeNow}); });

  EXPECT_EQ(setattr(alice, ino, {.mask = kSetMode, .mode = 06755}), kOk);
  EXPECT_EQ(setattr(bob, ino, {.mask = kSetMode, .mode = 0755}), kOk);  // the kernel's kill-suid
  EXPECT_EQ(attrOf(ino).mode, 0755);
  // mode after chown of a file with suid and sgid, per sugidclearmode, without group execute
  const std::uint16_t want[] = {06744, 0744, 0744, 06744, 02744, 02744};
  for (std::uint8_t clear = 0; clear < 6; ++clear) {
    ASSERT_EQ(setattr(root, ino, {.mask = kSetUid, .uid = 1, .sugidClearMode = 0}), kOk);
    ASSERT_EQ(setattr(root, ino, {.mask = kSetMode, .mode = 06744}), kOk);
    auto owner = alice;
    if (clear == 0 || clear == 1 || clear >= 3) owner.uid = 0;
    ASSERT_EQ(setattr(owner, ino, {.mask = kSetGid, .gid = 11u - clear % 2, .sugidClearMode = clear}), kOk);
    EXPECT_EQ(attrOf(ino).mode, want[clear]) << int(clear);
  }
  ASSERT_EQ(setattr(root, ino, {.mask = kSetGid, .gid = 99}), kOk);
  EXPECT_EQ(setattr(alice, ino, {.mask = kSetMode, .mode = 02755}), kOk);
  EXPECT_EQ(attrOf(ino).mode, 0755);
}

TEST_F(MetaCoreTest, ReadsAndSessionRoot) {
  const auto vol = mkdir(root, 1, "vol");
  const auto other = mkdir(root, 1, "other");
  const auto dir = mkdir(root, vol, "d", 0700);
  const auto file = touch(root, dir, "f");
  Entry e;
  ASSERT_EQ(core.symlink(root, dir, "l", "target", e), kOk);
  EXPECT_EQ(names(dir), (std::vector<std::string>{".", "..", "l", "f"}));  // newest first
  EXPECT_EQ(attrOf(vol).nlink, 5u);  // three inodes below, plus two
  EXPECT_EQ(attrOf(vol).length, 4u * 4096);
  EXPECT_EQ(attrOf(e.inode).length, 6u);

  auto session = user(0, {0});
  session.rootInode = vol;
  ASSERT_EQ(core.lookup(session, 1, "d", e), kOk);
  EXPECT_EQ(e.inode, dir);
  EXPECT_EQ(e.access, 0xff);
  ASSERT_EQ(core.lookup(session, dir, "..", e), kOk);
  EXPECT_EQ(e.inode, 1u);
  ASSERT_EQ(core.lookup(session, 1, "..", e), kOk);
  EXPECT_EQ(e.inode, 1u);
  EXPECT_EQ(core.lookup(session, other, ".", e), kNoEntNoCache);  // outside the session root
  Attr attr;
  EXPECT_EQ(core.getattr(session, other, false, attr), kNoEnt);
  EXPECT_EQ(core.getattr(session, other, true, attr), kOk);
  ASSERT_EQ(create(session, 1, "made"), kOk);
  EXPECT_TRUE(core.takeLog().back().find("CREATE(" + std::to_string(vol) + ",made,") != std::string::npos);
  session.rootInode = 0;
  EXPECT_EQ(core.getattr(session, 1, false, attr), kNoEnt);

  const auto alice = user(1, {10});
  EXPECT_EQ(core.lookup(alice, dir, "f", e), kAccess);
  EXPECT_EQ(core.lookup(alice, dir, "..", e), kOk);  // no permission needed
  EXPECT_EQ(core.lookup(alice, file, "f", e), kNotDir);
  EXPECT_EQ(core.lookup(alice, 99, "f", e), kNoEntNoCache);
  EXPECT_EQ(core.lookup(root, vol, "nope", e), kNoEnt);
  EXPECT_EQ(core.lookup(root, vol, "", e), kInval);
  std::vector<DirEntry> entries;
  EXPECT_EQ(core.readdir(alice, dir, false, entries), kAccess);
  EXPECT_EQ(core.readdir(alice, file, false, entries), kNotDir);
  std::string target;
  EXPECT_EQ(core.readlink(root, file, target), kInval);
  EXPECT_EQ(core.access(alice, file, 4), kOk);
  EXPECT_EQ(core.access(alice, file, 2), kAccess);
  auto ro = alice;
  ro.flags = kReadOnlySession;
  EXPECT_EQ(core.access(ro, 99, 2), kRofs);

  for (int i = 0; i < 40; ++i) ASSERT_EQ(core.link(root, file, other, "h" + std::to_string(i), e), kOk);
  EXPECT_EQ(attrOf(file).nlink, 32u);  // NLINK_LIMIT
  EXPECT_EQ(core.counters().hardlinks, 40u);
}

TEST_F(MetaCoreTest, MovingBetweenVolumesRenumbersTheSubtree) {
  const auto a = mkdir(root, 1, "a");
  const auto b = mkdir(root, 1, "b");
  const auto dir = mkdir(root, a, "d");
  const auto deep = mkdir(root, mkdir(root, dir, "x"), "y");
  const auto file = touch(root, deep, "f");
  EXPECT_EQ(core.node(file)->vid, a);
  ASSERT_EQ(rename(root, a, "d", b, "d"), kOk);
  EXPECT_EQ(core.node(dir)->vid, b);
  EXPECT_EQ(core.node(file)->vid, b);
  EXPECT_EQ(attrOf(b).nlink, 6u);
  EXPECT_EQ(attrOf(a).nlink, 2u);
}

TEST_F(MetaCoreTest, RmrSkipsWhatItMayNotRemove) {
  const auto alice = user(1, {10, 20});
  const auto top = mkdir(alice, mkdir(root, 1, "v", 0777), "top");
  const auto open = mkdir(alice, top, "open");
  touch(alice, open, "a");
  const auto locked = mkdir(alice, top, "locked");
  touch(alice, locked, "kept");
  ASSERT_EQ(setattr(alice, locked, {.mask = kSetMode, .mode = 0555}), kOk);
  const auto frozen = touch(alice, top, "frozen");
  ASSERT_EQ(setattr(alice, frozen, {.mask = kSetWinattr, .winattr = kWinReadOnly}), kOk);
  const auto v = core.node(top)->vid;

  MetaCore follower;
  replicate(core, follower);
  RmrResult result;
  rejected(kRange, [&] { return core.rmr(root, v, "top", 3, result); });
  rejected(kNoEnt, [&] { return core.rmr(root, v, "nope", 0, result); });
  ASSERT_EQ(core.rmr(alice, v, "top", 100, result), kOk);
  EXPECT_EQ(result.deleted, 2u);  // open/a and open
  EXPECT_EQ(result.remain, 4u);  // frozen, locked, locked/kept, and top
  EXPECT_EQ(names(top), (std::vector<std::string>{".", "..", "frozen", "locked"}));
  replicate(core, follower);
  EXPECT_EQ(dump(follower), dump(core));
}

// The replica sees one group and the ignoregid bit from the line, and removes the same set (F8).
TEST_F(MetaCoreTest, RmrPermissionsReplayIdentically) {
  const auto dir = mkdir(root, mkdir(root, 1, "v", 0777), "dir", 0777);
  const auto sub = mkdir(root, dir, "sub", 0707);
  touch(root, sub, "f");
  ASSERT_EQ(setattr(root, sub, {.mask = kSetGid, .gid = 20}), kOk);
  MetaCore follower;
  replicate(core, follower);

  auto alice = user(1, {10, 20});  // the supplementary group must not count
  alice.flags = kIgnoreGid;
  RmrResult result;
  ASSERT_EQ(core.rmr(alice, core.node(dir)->vid, "dir", 0, result), kOk);
  EXPECT_EQ(result.deleted, 3u);
  replicate(core, follower);
  EXPECT_EQ(dump(follower), dump(core));
}

TEST_F(MetaCoreTest, InodeReuseIsReplicated) {
  constexpr std::uint32_t kWeek = 7 * 86400;
  MetaCore follower;
  const auto dir = mkdir(root, 1, "d");
  const auto first = touch(root, dir, "a");
  ASSERT_EQ(core.unlink(root, dir, "a"), kOk);
  core.freeInodes(kWeek);
  core.freeInodes(kWeek + 2);
  const auto later = user(0, {0}, kWeek + 91 * 86400);
  EXPECT_NE(touch(later, dir, "b"), first);
  core.freeInodes(later.ts);  // rewinds
  EXPECT_EQ(touch(later, dir, "c"), first);
  core.skip();
  auto lines = core.takeLog();
  ASSERT_EQ(lines.size(), 6u);
  std::uint64_t version = 0;
  for (const auto &line : lines) ASSERT_EQ(follower.replay(++version, line), kOk) << line;
  follower.skip();
  EXPECT_EQ(follower.version(), core.version());
  EXPECT_EQ(dump(follower), dump(core));
}

TEST_F(MetaCoreTest, ReportsNoSpace) {
  MetaCore small({.inodeLimit = 4});
  Entry e;
  ASSERT_EQ(small.create(root, 1, "a", kDir, 0755, 0, 0, 1, e), kOk);
  ASSERT_EQ(small.create(root, 1, "b", kDir, 0755, 0, 0, 1, e), kOk);
  EXPECT_EQ(small.create(root, 1, "c", kDir, 0755, 0, 0, 1, e), kNoSpace);
  EXPECT_EQ(small.symlink(root, e.inode ? e.inode : 2, "s", "t", e), kNoSpace);
  EXPECT_EQ(small.create(root, 1, "a", kDir, 0755, 0, 0, 1, e), kExist);  // checked before space
  EXPECT_EQ(e.inode, 2u);
}

TEST_F(MetaCoreTest, ChecksumPublication) {
  MetaCore follower({.strict = true});
  const auto dir = mkdir(root, 1, "d");
  touch(root, dir, "a");
  core.updateChecksum(1000, true, 1);
  EXPECT_EQ(core.node(1)->checksum, 0u);  // out of budget
  for (int i = 0; i < 5; ++i) core.updateChecksum(1000, true, 1);
  EXPECT_NE(core.node(1)->checksum, 0u);
  core.updateChecksum(1000, true);  // nothing new to publish
  touch(root, dir, "b");
  core.updateChecksum(1500, true);  // less than 600 s later
  auto lines = core.takeLog();
  ASSERT_EQ(lines.size(), 4u);  // mkdir, a, CHECKSUM, b
  core.updateChecksum(1600, true);
  for (auto &line : core.takeLog()) lines.push_back(line);
  ASSERT_EQ(lines.size(), 5u);
  std::uint64_t version = 0;
  for (const auto &line : lines) ASSERT_EQ(follower.replay(++version, line), kOk) << line;

  const std::string bad = "1|CHECKSUM(2,1,12345)";
  EXPECT_EQ(follower.replay(version + 1, bad), kMismatch);
  MetaCore lenient;
  EXPECT_EQ(lenient.replay(1, bad), kOk);
}

TEST_F(MetaCoreTest, SnapshotRoundTripAndDamage) {
  const auto dir = mkdir(root, 1, "d");
  const auto file = touch(root, dir, "f");
  Entry e;
  ASSERT_EQ(core.symlink(root, dir, "l", "target", e), kOk);
  ASSERT_EQ(core.create(root, dir, "c", kCharDev, 0600, 0, 0x103, 1, e), kOk);
  ASSERT_EQ(core.create(root, dir, "p", kFifo, 0600, 0, 0, 1, e), kOk);
  ASSERT_EQ(core.link(root, file, mkdir(root, dir, "sub"), "h", e), kOk);
  touch(root, dir, "gone");
  ASSERT_EQ(core.unlink(root, dir, "gone"), kOk);
  core.updateChecksum(1, false, 3);

  const auto image = snapshot(core);
  auto loaded = MetaCore::load(image);
  ASSERT_TRUE(loaded);
  EXPECT_EQ(dump(*loaded), dump(core));
  EXPECT_EQ(loaded->version(), core.version());
  EXPECT_EQ(loaded->cluster(), 0u);
  EXPECT_EQ(loaded->term(), 3u);
  EXPECT_EQ(snapshot(*loaded).size(), image.size());

  for (std::size_t n = 0; n < image.size(); ++n) EXPECT_FALSE(MetaCore::load(image.substr(0, n))) << n;
  EXPECT_FALSE(MetaCore::load(image + "x"));
  for (std::size_t i = 0; i < image.size(); ++i) {
    auto bad = image;
    bad[i] ^= 0x41;
    const auto damaged = MetaCore::load(bad);
    EXPECT_TRUE((i >= 8 && i < 40) || !damaged) << i;  // only the header fields are not protected
  }
}

// A long chain of directories must not exhaust the stack.
TEST_F(MetaCoreTest, DeepTrees) {
  constexpr int kDepth = 20'000;
  std::uint32_t top = mkdir(root, 1, "v");
  std::uint32_t at = top;
  for (int i = 0; i < kDepth; ++i) at = mkdir(root, at, "d");
  core.updateChecksum(1, false, kDepth + 10);
  EXPECT_NE(core.node(1)->checksum, 0u);
  auto loaded = MetaCore::load(snapshot(core));
  ASSERT_TRUE(loaded);
  const auto other = mkdir(root, 1, "w");
  ASSERT_EQ(rename(root, top, "d", other, "d"), kOk);
  EXPECT_EQ(core.node(at)->vid, other);
  RmrResult result;
  ASSERT_EQ(core.rmr(root, 1, "w", 0, result), kOk);
  EXPECT_EQ(result.deleted, kDepth + 1u);
}

}  // namespace
}  // namespace nextfs::meta
