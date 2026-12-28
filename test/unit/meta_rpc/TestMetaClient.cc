// MetaClient against servers that answer from a script (sections 8.2 to 8.4).

#include <cerrno>
#include <folly/coro/Sleep.h>
#include <future>

#include "test/unit/meta_rpc/TestCluster.h"

namespace nextfs::meta::test {
namespace {

using folly::coro::blockingWait;

struct Seen {
  std::uint64_t node{0};
  std::string method;
  rpc::RequestHeader header;
  bool create{false};
};

struct Answer {
  Status status{kOk};
  std::uint32_t leader{0};
  std::chrono::milliseconds delay{0};  // over the client's timeout: the reply is as good as lost
};

struct Script {
  std::mutex mutex;
  std::function<Answer(const Seen &)> answer = [](const Seen &) { return Answer{}; };
  std::vector<Seen> seen;
  std::uint32_t sessions{0};

  // Everything but the heartbeats, in order of arrival.
  std::vector<Seen> requests(std::string_view method) {
    std::lock_guard lock(mutex);
    std::vector<Seen> out;
    for (const auto &s : seen) {
      if (s.method == method) out.push_back(s);
    }
    return out;
  }
};

class FakeMeta : public serde::ServiceWrapper<FakeMeta, rpc::MetaRpc> {
 public:
  FakeMeta(std::uint64_t node, Script &script)
      : node_(node),
        script_(script) {}

#define FAKE(name, Req, Rsp)                                                  \
  CoTryTask<rpc::Rsp> name(serde::CallContext &, const rpc::Req &req) {      \
    co_return co_await reply<rpc::Rsp>(Seen{node_, #name, req.header, false}); \
  }
  FAKE(closeSession, SessionReq, StatusRsp)
  FAKE(heartbeat, SessionReq, StatusRsp)
  FAKE(lookup, NameReq, EntryRsp)
  FAKE(getattr, InodeReq, EntryRsp)
  FAKE(access, AccessReq, StatusRsp)
  FAKE(readdir, InodeReq, ReaddirRsp)
  FAKE(readlink, InodeReq, ReadlinkRsp)
  FAKE(setattr, SetattrReq, WriteRsp)
  FAKE(create, CreateReq, WriteRsp)
  FAKE(symlink, SymlinkReq, WriteRsp)
  FAKE(link, LinkReq, WriteRsp)
  FAKE(unlink, NameReq, WriteRsp)
  FAKE(rmdir, NameReq, WriteRsp)
  FAKE(rename, RenameReq, WriteRsp)
  FAKE(rmr, RmrReq, WriteRsp)
#undef FAKE

  CoTryTask<rpc::InfoRsp> info(serde::CallContext &, const rpc::InfoReq &) { co_return rpc::InfoRsp{}; }
  CoTryTask<rpc::OpenSessionRsp> openSession(serde::CallContext &, const rpc::OpenSessionReq &req) {
    auto rsp = co_await reply<rpc::OpenSessionRsp>(Seen{node_, "openSession", req.header, req.create});
    std::lock_guard lock(script_.mutex);
    rsp.session = ++script_.sessions;
    rsp.cluster = 77;
    co_return rsp;
  }

 private:
  template <class Rsp>
  CoTask<Rsp> reply(Seen seen) {
    Answer answer;
    {
      std::lock_guard lock(script_.mutex);
      answer = script_.answer(seen);
      script_.seen.push_back(std::move(seen));
    }
    if (answer.delay.count()) co_await folly::coro::sleep(answer.delay);
    Rsp rsp;
    rsp.header.status = static_cast<std::uint8_t>(answer.status);
    rsp.header.leader = answer.leader;
    co_return rsp;
  }

  std::uint64_t node_;
  Script &script_;
};

class MetaClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
    for (std::uint64_t node : {1, 2, 3}) {
      auto &config = configs_.emplace_back(std::make_unique<net::Server::Config>());
      config->groups(0).set_services({"MetaRpc"});
      config->groups(0).set_network_type(net::Address::LOCAL);
      auto &server = servers_.emplace_back(std::make_unique<net::Server>(*config));
      ASSERT_TRUE(server->addSerdeService(std::make_unique<FakeMeta>(node, script)).hasValue());
      ASSERT_TRUE(server->setup().hasValue());
      ASSERT_TRUE(server->start().hasValue());
      options.peers[node] = loopback(server->groups().front()->addressList().front().port);
    }
    options.volume = "v";
    options.deadline = 3s;
    options.rpcTimeout = 1s;
    options.heartbeat = 1h;
  }
  void TearDown() override {
    client.reset();
    for (auto &server : servers_) server->stopAndJoin();
  }
  void open() {
    client = openClient(options);
    ASSERT_TRUE(client);
  }
  int create() {
    MetaClient::Entry entry;
    return blockingWait(client->create({}, 1, "n", kFile, 0644, 0, 0, 0, entry));
  }
  // The answers for the next writes, then success.
  void onCreate(std::vector<Answer> answers) {
    std::lock_guard lock(script.mutex);
    script.answer = [answers = std::move(answers), at = std::size_t{0}](const Seen &seen) mutable {
      return seen.method == "create" && at < answers.size() ? answers[at++] : Answer{};
    };
  }
  std::vector<std::uint64_t> nodes(const std::vector<Seen> &requests) {
    std::vector<std::uint64_t> out;
    for (const auto &r : requests) out.push_back(r.node);
    return out;
  }

  Script script;
  MetaClient::Options options;
  std::unique_ptr<MetaClient> client;

 private:
  std::vector<std::unique_ptr<net::Server::Config>> configs_;
  std::vector<std::unique_ptr<net::Server>> servers_;
};

using Nodes = std::vector<std::uint64_t>;

TEST_F(MetaClientTest, FollowsTheLeaderAndKeepsTheNumber) {
  open();
  onCreate({{kNotLeader, 3}, {kNotLeader, 0}, {kBusy}});
  EXPECT_EQ(create(), 0);
  const auto sent = script.requests("create");
  EXPECT_EQ(nodes(sent), (Nodes{1, 3, 1, 1}));  // named leader, then the next node, then the same one
  for (const auto &s : sent) {
    EXPECT_EQ(s.header.msgid, 1u);
    EXPECT_EQ(s.header.ack, 0u);
    EXPECT_EQ(s.header.session, 1u);
    EXPECT_EQ(s.header.cluster, 77u);
  }
  // The next call starts where the answer came from.
  EXPECT_EQ(create(), 0);
  EXPECT_EQ(script.requests("create").back().node, 1u);
  EXPECT_EQ(script.requests("create").back().header.msgid, 2u);
  EXPECT_EQ(script.requests("create").back().header.ack, 1u);
}

TEST_F(MetaClientTest, TriesTheNextNodeAfterATimeout) {
  open();
  onCreate({{kOk, 0, 1500ms}});
  EXPECT_EQ(create(), 0);
  EXPECT_EQ(nodes(script.requests("create")), (Nodes{1, 2}));
  EXPECT_EQ(script.requests("create")[1].header.msgid, 1u);
}

TEST_F(MetaClientTest, ReturnsFailuresAndGivesUpWithEio) {
  open();
  onCreate({{kExist}, {kIo}, {kWrongCluster}});
  EXPECT_EQ(create(), EEXIST);
  EXPECT_EQ(create(), EIO);
  EXPECT_EQ(create(), EIO);
  EXPECT_EQ(script.requests("create").size(), 3u);

  onCreate(std::vector<Answer>(1000, {kBusy}));
  const auto start = std::chrono::steady_clock::now();
  EXPECT_EQ(create(), EIO);
  EXPECT_GE(std::chrono::steady_clock::now() - start, 2900ms);
  // Given up is concluded: the watermark passes it.
  onCreate({});
  EXPECT_EQ(create(), 0);
  EXPECT_EQ(script.requests("create").back().header.ack, 4u);
}

TEST_F(MetaClientTest, TheWatermarkStaysBelowAWriteWithoutConclusion) {
  options.rpcTimeout = 3s;
  open();
  onCreate({{kOk, 0, 1500ms}});
  auto slow = std::async(std::launch::async, [&] { return create(); });
  ASSERT_TRUE(eventually([&] { return script.requests("create").size() == 1; }));
  EXPECT_EQ(create(), 0);
  EXPECT_EQ(create(), 0);
  EXPECT_EQ(slow.get(), 0);
  EXPECT_EQ(create(), 0);
  const auto sent = script.requests("create");
  ASSERT_EQ(sent.size(), 4u);
  EXPECT_EQ(sent[1].header.ack, 0u);
  EXPECT_EQ(sent[2].header.ack, 0u);
  EXPECT_EQ(sent[3].header.ack, 3u);
}

TEST_F(MetaClientTest, AWriteThatNeverRanMovesToANewSession) {
  options.create = true;
  open();
  onCreate({{kBusy}, {kBadSession}});
  EXPECT_EQ(create(), 0);
  const auto sent = script.requests("create");
  ASSERT_EQ(sent.size(), 3u);
  EXPECT_EQ(sent[2].header.session, 2u);
  EXPECT_EQ(sent[2].header.msgid, 2u);
  const auto registered = script.requests("openSession");
  ASSERT_EQ(registered.size(), 2u);
  EXPECT_TRUE(registered[0].create);
  EXPECT_FALSE(registered[1].create);
  EXPECT_EQ(registered[1].header.cluster, 77u);
}

TEST_F(MetaClientTest, AWriteThatMayHaveRunIsNotSentInANewSession) {
  open();
  onCreate({{kOk, 0, 1500ms}, {kBadSession}});
  EXPECT_EQ(create(), EIO);
  EXPECT_EQ(script.requests("create").size(), 2u);
  onCreate({{kNotLeader, 2}, {kBadSession}});
  EXPECT_EQ(create(), EIO);
  EXPECT_EQ(script.requests("create").size(), 4u);
}

TEST_F(MetaClientTest, AReadIsSentAgainInTheNewSession) {
  open();
  script.answer = [](const Seen &seen) {
    return Answer{seen.method == "getattr" && seen.header.session == 1 ? kBadSession : kOk};
  };
  Attr attr;
  EXPECT_EQ(blockingWait(client->getattr({}, 1, attr)), 0);
  const auto sent = script.requests("getattr");
  ASSERT_EQ(sent.size(), 2u);
  EXPECT_EQ(sent[1].header.session, 2u);
  EXPECT_EQ(sent[1].header.msgid, 0u);
  blockingWait(client->close());
  EXPECT_EQ(script.requests("closeSession").back().header.session, 2u);
}

TEST_F(MetaClientTest, SendsHeartbeatsToTheLeaderWhenIdle) {
  options.heartbeat = 50ms;
  script.answer = [](const Seen &seen) {
    return seen.method == "heartbeat" && seen.node != 2 ? Answer{kNotLeader, 2} : Answer{};
  };
  open();
  EXPECT_TRUE(eventually([&] {
    const auto beats = script.requests("heartbeat");
    return beats.size() >= 3 && beats.back().node == 2;
  }));
}

}  // namespace
}  // namespace nextfs::meta::test
