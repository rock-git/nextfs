#include "test/unit/meta/TestMeta.h"

namespace nextfs::meta {
namespace {

class SessionTest : public ::testing::Test {
 protected:
  std::uint32_t open(MetaCore &core, std::string_view volume = "v", std::string_view info = "h:1") {
    std::uint32_t id = 0;
    EXPECT_EQ(core.openSession(user(0, {0}), volume, true, 0, info, id), kOk);
    return id;
  }
  Context request(std::uint32_t id, std::uint64_t msgid, std::uint64_t ack = 0, std::uint32_t ts = 100) {
    auto ctx = user(0, {0}, ts);
    ctx.sessionId = id;
    ctx.msgid = msgid;
    ctx.ack = ack;
    ctx.rootInode = core.session(id)->root;
    return ctx;
  }
  Status mkdir(const Context &ctx, std::string_view name) {
    Entry entry;
    return core.create(ctx, kRootInode, name, kDir, 0755, 0, 0, 0, entry);
  }
  void sync() { replicate(core, follower); }

  MetaCore core, follower;
};

TEST_F(SessionTest, OpensClosesAndSurvivesASnapshot) {
  const auto id = open(core, "v", "a b,(%):1");
  const auto other = open(core);
  EXPECT_EQ(other, id + 1);
  EXPECT_EQ(core.session(id)->root, core.session(other)->root);
  ASSERT_EQ(core.setCluster(user(0, {0}), 0xfedcba9876543210), kOk);
  EXPECT_EQ(core.setCluster(user(0, {0}), 1), kExist);
  sync();
  EXPECT_EQ(follower.sessions(), core.sessions());
  EXPECT_EQ(follower.session(id)->info, "a b,(%):1");
  EXPECT_EQ(follower.cluster(), 0xfedcba9876543210);

  const auto loaded = MetaCore::load(snapshot(core));
  ASSERT_TRUE(loaded);
  EXPECT_EQ(loaded->sessions(), core.sessions());
  EXPECT_EQ(loaded->cluster(), core.cluster());

  ASSERT_EQ(core.closeSession(user(0, {0}), id), kOk);
  EXPECT_EQ(core.closeSession(user(0, {0}), id), kBadSession);
  sync();
  EXPECT_FALSE(follower.session(id));
}

TEST_F(SessionTest, ChecksTheVolume) {
  std::uint32_t id = 0;
  const auto root = user(0, {0});
  EXPECT_EQ(core.openSession(root, "none", false, 0, "", id), kNoEnt);
  EXPECT_EQ(core.openSession(root, "none", true, kReadOnlySession, "", id), kNoEnt);
  EXPECT_EQ(core.openSession(root, "a/b", true, 0, "", id), kInval);
  EXPECT_EQ(core.openSession(root, "v", true, 0, std::string(256, 'x'), id), kNameTooLong);
  Entry entry;
  ASSERT_EQ(core.symlink(root, kRootInode, "link", "t", entry), kOk);
  EXPECT_EQ(core.openSession(root, "link", true, 0, "", id), kNotDir);
  EXPECT_TRUE(core.sessions().empty());
}

TEST_F(SessionTest, NumbersWrapAndSkipThoseInUse) {
  const auto first = open(core);
  EXPECT_EQ(first, 1u);
  sync();
  ASSERT_EQ(follower.replay(follower.version() + 1, "1|SESADD(2,0,x):4294967295"), kOk);
  EXPECT_EQ(open(follower), 2u);
}

TEST_F(SessionTest, AnswersResendsByTheTable) {
  const auto id = open(core);
  OpResult result;
  EXPECT_EQ(core.findDone(request(id, 1), Op::kCreate, result), std::nullopt);
  ASSERT_EQ(mkdir(request(id, 1), "a"), kOk);
  EXPECT_EQ(core.findDone(request(id, 1), Op::kCreate, result), kOk);
  EXPECT_EQ(result.inode, core.session(id)->done.at(1).result.inode);
  EXPECT_EQ(core.findDone(request(id, 1), Op::kUnlink, result), kIo);  // a number used twice
  EXPECT_EQ(core.findDone(request(id, 1, 1), Op::kCreate, result), kIo);  // the client is done with it
  EXPECT_EQ(mkdir(request(id, 2), "a"), kExist);  // failures are not recorded
  EXPECT_EQ(core.findDone(request(id, 2), Op::kCreate, result), std::nullopt);

  auto gone = request(id, 3);
  ASSERT_EQ(core.closeSession(user(0, {0}), id), kOk);
  EXPECT_EQ(core.findDone(gone, Op::kCreate, result), kBadSession);
  EXPECT_EQ(mkdir(gone, "b"), kBadSession);
}

TEST_F(SessionTest, EveryWriteKeepsItsWholeReply) {
  const auto id = open(core);
  std::uint64_t msgid = 0;
  const auto next = [&] { return request(id, ++msgid); };
  const auto saved = [&](Op op) {
    OpResult result;
    EXPECT_EQ(core.findDone(request(id, msgid), op, result), kOk) << static_cast<int>(op);
    return result;
  };
  Entry dir, file, entry;
  ASSERT_EQ(core.create(next(), 1, "d", kDir, 0755, 0, 0, 0, dir), kOk);
  EXPECT_EQ(saved(Op::kCreate), (OpResult{.inode = dir.inode, .attr = dir.attr}));
  ASSERT_EQ(core.create(next(), dir.inode, "f", kFile, 0644, 0, 0, 0, file), kOk);
  ASSERT_EQ(core.symlink(next(), 1, "s", "target", entry), kOk);
  EXPECT_EQ(saved(Op::kSymlink), (OpResult{.inode = entry.inode, .attr = entry.attr}));
  ASSERT_EQ(core.link(next(), file.inode, 1, "h", entry), kOk);
  EXPECT_EQ(saved(Op::kLink), (OpResult{.inode = entry.inode, .attr = entry.attr}));
  Attr attr;
  ASSERT_EQ(core.setattr(next(), file.inode, false, {.mask = kSetMode, .mode = 0600}, attr), kOk);
  EXPECT_EQ(saved(Op::kSetattr).attr, attr);
  std::uint32_t moved = 0;
  ASSERT_EQ(core.rename(next(), 1, "h", 1, "h2", 0, moved, attr), kOk);
  EXPECT_EQ(saved(Op::kRename), (OpResult{.inode = moved, .attr = attr}));
  ASSERT_EQ(core.unlink(next(), 1, "h2"), kOk);
  saved(Op::kUnlink);
  Entry empty;
  ASSERT_EQ(core.create(next(), 1, "e", kDir, 0755, 0, 0, 0, empty), kOk);
  ASSERT_EQ(core.rmdir(next(), 1, "e"), kOk);
  saved(Op::kRmdir);
  RmrResult removed;
  ASSERT_EQ(core.rmr(next(), 1, "d", 0, removed), kOk);
  EXPECT_EQ(saved(Op::kRmr).rmr, removed);
  sync();
  EXPECT_EQ(follower.sessions(), core.sessions());

  // Nothing changed, so nothing is logged or recorded.
  ASSERT_EQ(core.setattr(next(), 1, false, {.mask = kSetMode, .mode = 0777}, attr), kOk);
  EXPECT_TRUE(core.takeLog().empty());
  EXPECT_FALSE(core.session(id)->done.contains(msgid));
}

TEST_F(SessionTest, TrimsByWatermarkAndByAge) {
  const auto id = open(core);
  const auto kept = [&] {
    std::vector<std::uint64_t> out;
    for (const auto &[msgid, r] : core.session(id)->done) out.push_back(msgid);
    return out;
  };
  using Ids = std::vector<std::uint64_t>;
  ASSERT_EQ(mkdir(request(id, 1), "a"), kOk);
  ASSERT_EQ(mkdir(request(id, 2), "b"), kOk);
  ASSERT_EQ(mkdir(request(id, 3, 1), "c"), kOk);  // acknowledged
  EXPECT_EQ(kept(), (Ids{2, 3}));
  EXPECT_EQ(core.session(id)->trimmedTo, 1u);
  ASSERT_EQ(mkdir(request(id, 4, 1, 100 + kDoneTtl), "d"), kOk);  // 2 and 3 are too old
  EXPECT_EQ(kept(), (Ids{4}));
  EXPECT_EQ(core.session(id)->trimmedTo, 3u);
  // 5 is stuck: later records are held only for kDoneTtl.
  for (std::uint64_t msgid = 6; msgid < 20; ++msgid) {
    ASSERT_EQ(mkdir(request(id, msgid, 4, 1000 + msgid * kDoneTtl / 4), "n" + std::to_string(msgid)), kOk);
  }
  EXPECT_LE(kept().size(), 4u);
  OpResult result;
  EXPECT_EQ(core.findDone(request(id, 5), Op::kCreate, result), kIo);
  sync();
  EXPECT_EQ(follower.sessions(), core.sessions());

  // A late write below an expired record keeps its own.
  ASSERT_EQ(mkdir(request(id, 100, 19, 10'000), "x"), kOk);
  ASSERT_EQ(mkdir(request(id, 30, 19, 20'000), "y"), kOk);
  EXPECT_LT(core.session(id)->trimmedTo, 30u);
  EXPECT_EQ(core.findDone(request(id, 30), Op::kCreate, result), kOk);
}

TEST_F(SessionTest, ALineOfAnUnknownSessionDiverges) {
  const auto id = open(core);
  sync();
  EXPECT_EQ(follower.replay(follower.version() + 1, "1|CREATE(1,d,2,493,0,0,0,0,0):9|(7,1,0)"), kBadSession);
  EXPECT_EQ(follower.replay(follower.version() + 1, "1|ATTR(1,511,0,0,0,0,0,511)|(7,1,0)"), kBadSession);
  EXPECT_EQ(follower.replay(follower.version() + 1, "1|SESDEL(7)"), kBadSession);
  EXPECT_NE(follower.replay(follower.version() + 1, "1|SESADD(2,0,x):" + std::to_string(id)), kOk);
}

}  // namespace
}  // namespace nextfs::meta
