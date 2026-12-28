#include <algorithm>
#include <cerrno>
#include <folly/coro/Sleep.h>
#include <future>

#include "test/unit/meta_rpc/TestCluster.h"

namespace nextfs::meta::test {
namespace {

using folly::coro::blockingWait;
using Start = MetaServer::Start;

const Caller kRoot;
constexpr std::uint16_t kFull = 0755;

int mkdir(MetaClient &client, std::string_view name, std::uint64_t parent = 1) {
  MetaClient::Entry entry;
  return blockingWait(client.create(kRoot, parent, name, kDir, kFull, 0, 0, 0, entry));
}

std::vector<std::string> names(MetaClient &client, std::uint64_t dir = 1) {
  std::vector<MetaClient::DirEntry> entries;
  EXPECT_EQ(blockingWait(client.readdir(kRoot, dir, false, entries)), 0);
  std::vector<std::string> out;
  for (const auto &e : entries) {
    if (e.name != "." && e.name != "..") out.push_back(e.name);
  }
  std::sort(out.begin(), out.end());
  return out;
}

using Names = std::vector<std::string>;

TEST(MetaServer, StartsOnlyAsTheDataDirectoryAllows) {
  Cluster cluster;
  cluster.start(1);
  EXPECT_NE(cluster.error(1).find("--bootstrap"), std::string::npos);

  // One after another: the early ones wait for the last.
  cluster.start(1, Start::kBootstrap);
  cluster.start(2, Start::kBootstrap);
  std::this_thread::sleep_for(300ms);
  EXPECT_EQ(cluster.status(1).info.cluster, 0u);
  cluster.start(3, Start::kBootstrap);
  ASSERT_TRUE(eventually([&] { return cluster.status(3).info.cluster != 0; }));
  const auto id = cluster.status(3).info.cluster;

  EXPECT_EQ(cluster.stop(3), 0);
  cluster.start(3, Start::kBootstrap);
  EXPECT_NE(cluster.error(3).find("already initialized"), std::string::npos);
  cluster.start(3, Start::kJoin);
  EXPECT_NE(cluster.error(3).find("already initialized"), std::string::npos);

  // A replaced disk must not vote again as the node it was.
  std::filesystem::remove_all(cluster.layout.root / "3");
  cluster.start(3, Start::kBootstrap);
  EXPECT_NE(cluster.error(3).find("--bootstrap is refused"), std::string::npos);
  cluster.start(3, Start::kJoin);
  EXPECT_NE(cluster.error(3).find("new node id"), std::string::npos);

  EXPECT_EQ(cluster.stop(1), 0);
  EXPECT_EQ(cluster.stop(2), 0);
  // Restarted replicas without a leader have applied nothing, yet must still know of the cluster.
  cluster.cut(1);
  cluster.cut(2);
  cluster.start(1);
  cluster.start(2);
  cluster.start(3, Start::kBootstrap);
  EXPECT_NE(cluster.error(3).find("--bootstrap is refused"), std::string::npos);
  cluster.heal();
  ASSERT_TRUE(eventually([&] { return cluster.leader() != 0 && cluster.status(1).info.cluster == id; }));
}

TEST(MetaServer, ServesAVolume) {
  Cluster cluster;
  cluster.bootstrap();
  auto options = cluster.clientOptions();
  options.create = false;
  EXPECT_TRUE(blockingWait(MetaClient::open(options)).hasError());  // no such volume
  auto client = openClient(cluster.clientOptions());
  ASSERT_TRUE(client);

  MetaClient::Entry dir, file, entry;
  ASSERT_EQ(blockingWait(client->create(kRoot, 1, "d", kDir, kFull, 0, 0, 0, dir)), 0);
  ASSERT_EQ(blockingWait(client->create(kRoot, dir.inode, "f", kFile, 0644, 0, 0, 0, file)), 0);
  EXPECT_EQ(blockingWait(client->create(kRoot, dir.inode, "f", kFile, 0644, 0, 0, 0, entry)), EEXIST);
  EXPECT_EQ(entry.inode, file.inode);
  ASSERT_EQ(blockingWait(client->lookup(kRoot, dir.inode, "f", entry)), 0);
  EXPECT_EQ(entry.inode, file.inode);
  EXPECT_EQ(blockingWait(client->lookup(kRoot, dir.inode, "none", entry)), ENOENT);
  EXPECT_EQ(blockingWait(client->lookup(kRoot, kZoneSpan + 1, "d", entry)), ENOENT);  // another zone

  Attr attr;
  ASSERT_EQ(blockingWait(client->setattr(kRoot, file.inode, {.mask = kSetMode, .mode = 0600}, attr)), 0);
  EXPECT_EQ(attr.mode, 0600);
  ASSERT_EQ(blockingWait(client->getattr(kRoot, file.inode, attr)), 0);
  EXPECT_EQ(attr.mode, 0600);
  EXPECT_EQ(blockingWait(client->access({7, {7}}, file.inode, 4)), EACCES);

  ASSERT_EQ(blockingWait(client->symlink(kRoot, 1, "s", "d/f", entry)), 0);
  std::string target;
  ASSERT_EQ(blockingWait(client->readlink(kRoot, entry.inode, target)), 0);
  EXPECT_EQ(target, "d/f");
  ASSERT_EQ(blockingWait(client->link(kRoot, file.inode, 1, "h", entry)), 0);
  EXPECT_EQ(entry.attr.nlink, 2u);
  std::uint64_t moved = 0;
  ASSERT_EQ(blockingWait(client->rename(kRoot, 1, "h", 1, "h2", 0, moved, attr)), 0);
  EXPECT_EQ(moved, file.inode);
  EXPECT_EQ(names(*client), (Names{"d", "h2", "s"}));
  EXPECT_EQ(blockingWait(client->rmdir(kRoot, 1, "d")), ENOTEMPTY);
  ASSERT_EQ(blockingWait(client->unlink(kRoot, 1, "h2")), 0);
  ASSERT_EQ(mkdir(*client, "e"), 0);
  ASSERT_EQ(blockingWait(client->rmdir(kRoot, 1, "e")), 0);
  RmrResult removed;
  ASSERT_EQ(blockingWait(client->rmr(kRoot, 1, "d", 0, removed)), 0);
  EXPECT_EQ(removed.deleted, 2u);
  EXPECT_EQ(names(*client), (Names{"s"}));

  auto readonly = cluster.clientOptions();
  readonly.readonly = true;
  auto reader = openClient(std::move(readonly));
  EXPECT_EQ(mkdir(*reader, "x"), EROFS);
  EXPECT_EQ(cluster.status(cluster.leader()).sessions, 2u);
  blockingWait(reader->close());
  blockingWait(client->close());
  EXPECT_EQ(mkdir(*client, "late"), EIO);
  EXPECT_EQ(cluster.status(cluster.leader()).sessions, 0u);
}

// Resends, a failover and a restart: each write takes effect once.
TEST(MetaServer, LateCopiesDoNotRunAgain) {
  Cluster cluster;
  cluster.bootstrap();
  std::vector<std::function<CoTask<void>()>> copies;
  auto options = cluster.clientOptions();
  options.onWrite = [&](auto resend) { copies.push_back(std::move(resend)); };
  auto client = openClient(std::move(options));
  ASSERT_EQ(mkdir(*client, "a"), 0);
  Attr attr;
  std::uint64_t moved = 0;
  ASSERT_EQ(blockingWait(client->rename(kRoot, 1, "a", 1, "b", 0, moved, attr)), 0);
  const auto resend = [&] {
    for (auto &copy : copies) blockingWait(copy());
  };
  resend();
  EXPECT_EQ(names(*client), (Names{"b"}));

  const auto old = cluster.leader();
  ASSERT_EQ(cluster.stop(old), 0);
  ASSERT_EQ(mkdir(*client, "c"), 0);
  cluster.start(old);
  resend();
  EXPECT_EQ(names(*client), (Names{"b", "c"}));
  blockingWait(client->close());
}

TEST(MetaServer, AClientWhoseSessionExpiredRegistersAgain) {
  Cluster cluster;
  cluster.sessionLease = 1s;
  cluster.bootstrap();
  auto options = cluster.clientOptions();
  options.heartbeat = 1h;
  auto client = openClient(std::move(options));
  ASSERT_EQ(mkdir(*client, "a"), 0);
  ASSERT_TRUE(eventually([&] { return cluster.status(cluster.leader()).sessions == 0; }));
  EXPECT_EQ(mkdir(*client, "b"), 0);  // certainly not executed, so sent again in the new session
  EXPECT_EQ(names(*client), (Names{"a", "b"}));
  blockingWait(client->close());
}

// What a cut-off leader has only in memory: a plain read may see it, a committed read never does.
TEST(MetaServer, ReadCommittedHidesWhatMayBeLost) {
  for (const bool committed : {false, true}) {
    Cluster cluster;
    cluster.readCommitted = committed;
    cluster.bootstrap();
    auto writer = openClient(cluster.clientOptions());
    auto reader = openClient(cluster.clientOptions());
    ASSERT_EQ(mkdir(*writer, "seen"), 0);
    MetaClient::Entry entry;
    ASSERT_EQ(blockingWait(reader->lookup(kRoot, 1, "seen", entry)), 0);

    const auto old = cluster.leader();
    cluster.cut(old);
    auto write = std::async(std::launch::async, [&] { return mkdir(*writer, "maybe"); });
    std::this_thread::sleep_for(50ms);
    const int error = blockingWait(reader->lookup(kRoot, 1, "maybe", entry));
    if (committed) {
      // Answered by the new leader, before or after the resent write got there.
      EXPECT_TRUE(error == ENOENT || cluster.leader() != old) << error;
    } else {
      EXPECT_EQ(error, 0);
    }
    EXPECT_EQ(write.get(), 0);
    cluster.heal();
    ASSERT_TRUE(eventually([&] { return cluster.revive() > 0; }));
    blockingWait(writer->close());
    blockingWait(reader->close());
  }
}

// Section 10: replace node 3 with node 4.
TEST(MetaServer, ReplacesAReplica) {
  Cluster cluster;
  cluster.bootstrap();
  auto client = openClient(cluster.clientOptions());
  ASSERT_TRUE(client);
  ASSERT_EQ(mkdir(*client, "a"), 0);
  // The others learn node 4's address first, one restart at a time.
  cluster.extra = {4};
  for (raft::NodeId id : {1, 2, 3}) {
    ASSERT_EQ(cluster.stop(id), 0);
    cluster.start(id);
    ASSERT_EQ(mkdir(*client, "while-" + std::to_string(id)), 0);
  }
  cluster.start(4, Start::kJoin);
  // It must have joined before it is added: a member is not let in with an empty directory.
  ASSERT_TRUE(eventually([&] { return cluster.status(4).info.node == 4; }));

  const auto act = [&](auto call) {
    raft::NodeId leader = 0;
    EXPECT_TRUE(eventually([&] { return (leader = cluster.leader()) != 0; }));
    if (!leader) return raft::Error::NotLeader;
    auto ctx = cluster.net().serdeCtx(cluster.layout.admin.at(leader));
    auto rsp = blockingWait(call(ctx));
    EXPECT_TRUE(rsp.hasValue());
    return rsp.hasValue() ? static_cast<raft::Error>(rsp->error) : raft::Error::Storage;
  };
  const auto add = [&](std::uint64_t node) {
    return act([node](serde::ClientContext &ctx) -> CoTryTask<rpc::ActionRsp> {
      rpc::NodeReq req;
      req.node = node;
      co_return co_await rpc::MetaAdminRpc<>::addLearner(ctx, req);
    });
  };
  ASSERT_TRUE(eventually([&] { return cluster.leader() != 0; }));
  EXPECT_EQ(add(9), raft::Error::InvalidMembership);  // no address
  ASSERT_EQ(add(4), raft::Error::Ok);
  ASSERT_TRUE(eventually([&] { return cluster.status(4).applied >= cluster.status(cluster.leader()).commit; }));

  if (cluster.leader() == 3) ASSERT_EQ(cluster.stop(3), 0);
  else cluster.cut(3);
  ASSERT_TRUE(eventually([&] { return cluster.leader() != 0; }));
  ASSERT_EQ(act([](serde::ClientContext &ctx) -> CoTryTask<rpc::ActionRsp> {
              rpc::MembersReq req;
              req.voters = {1, 2, 4};
              co_return co_await rpc::MetaAdminRpc<>::changeMembers(ctx, req);
            }),
            raft::Error::Ok);
  ASSERT_TRUE(eventually([&] {
    const auto now = cluster.status(cluster.leader());
    return !now.joint && now.info.voters == std::vector<std::uint64_t>{1, 2, 4};
  }));
  ASSERT_EQ(act([](serde::ClientContext &ctx) -> CoTryTask<rpc::ActionRsp> {
              rpc::NodeReq req;
              req.node = 4;
              co_return co_await rpc::MetaAdminRpc<>::transferLeader(ctx, req);
            }),
            raft::Error::Ok);
  ASSERT_TRUE(eventually([&] { return cluster.leader() == 4; }));
  ASSERT_EQ(mkdir(*client, "b"), 0);
  EXPECT_EQ(names(*client), (Names{"a", "b", "while-1", "while-2", "while-3"}));
  blockingWait(client->close());
}

}  // namespace
}  // namespace nextfs::meta::test
