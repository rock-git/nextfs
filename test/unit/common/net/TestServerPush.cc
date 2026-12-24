#include <algorithm>
#include <atomic>
#include <folly/ScopeGuard.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <memory>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <vector>

#include "common/net/Client.h"
#include "common/net/Server.h"
#include "common/serde/ClientContext.h"
#include "test/unit/GtestHelpers.h"

namespace nextfs::net::test {
namespace {

using namespace std::chrono_literals;

struct PushReq {
  SERDE_STRUCT_FIELD(data, std::string{});
};

struct PushRsp {
  SERDE_STRUCT_FIELD(dummy, Void{});
};

// served by the client, called by the server.
SERDE_SERVICE(Notify, 200) { SERDE_SERVICE_METHOD(notify, 1, PushReq, PushRsp); };
// served by the server, remembers the connection to push to.
SERDE_SERVICE(Subscribe, 201) { SERDE_SERVICE_METHOD(subscribe, 1, PushReq, PushRsp); };

struct NotifyImpl : serde::ServiceWrapper<NotifyImpl, Notify> {
  explicit NotifyImpl(std::atomic<uint32_t> &received)
      : received_(received) {}
  CoTryTask<PushRsp> notify(serde::CallContext &, const PushReq &) {
    ++received_;
    co_return PushRsp{};
  }
  std::atomic<uint32_t> &received_;
};

struct SubscribeImpl : serde::ServiceWrapper<SubscribeImpl, Subscribe> {
  explicit SubscribeImpl(std::weak_ptr<Transport> &subscriber)
      : subscriber_(subscriber) {}
  CoTryTask<PushRsp> subscribe(serde::CallContext &ctx, const PushReq &) {
    subscriber_ = ctx.transport();
    co_return PushRsp{};
  }
  std::weak_ptr<Transport> &subscriber_;
};

class TestServerPush : public testing::Test {
 public:
  void SetUp() override {
    ASSERT_OK(server_.addSerdeService(std::make_unique<SubscribeImpl>(subscriber_)));
    ASSERT_OK(server_.setup());
    ASSERT_OK(server_.start());
    ASSERT_OK(client_.addSerdeService(std::make_unique<NotifyImpl>(received_)));
    ASSERT_OK(client_.start());
  }

  void TearDown() override {
    client_.stopAndJoin();
    server_.stopAndJoin();
  }

  Address serverAddr() const { return server_.groups().front()->addressList().front(); }

  Result<PushRsp> subscribe() {
    auto ctx = client_.serdeCtx(serverAddr());
    return folly::coro::blockingWait(Subscribe<>::subscribe(ctx, PushReq{}));
  }

  static CoTryTask<PushRsp> push(TransportPtr tr, size_t size) {
    serde::ClientContext ctx(tr);
    UserRequestOptions options;
    options.timeout = 5_s;
    options.sendRetryTimes = 1;  // must be ignored for a push.
    PushReq req;
    req.data.assign(size, 'x');
    co_return co_await Notify<>::notify(ctx, req, &options);
  }

 protected:
  std::weak_ptr<Transport> subscriber_;
  std::atomic<uint32_t> received_{0};
  Server::Config serverConfig_;
  bool initServerConfig_ = [this] {
    serverConfig_.groups(0).set_network_type(Address::TCP);
    return true;
  }();
  Server server_{serverConfig_};
  Client::Config clientConfig_;
  Client client_{clientConfig_};
};

TEST_F(TestServerPush, Normal) {
  ASSERT_OK(subscribe());
  auto tr = subscriber_.lock();
  ASSERT_TRUE(tr);
  for (auto i = 1u; i <= 10; ++i) {
    ASSERT_OK(folly::coro::blockingWait(push(tr, 64)));
    ASSERT_EQ(received_, i);
  }
}

// a push queued on a broken connection must fail, not be re-sent to another client.
TEST_F(TestServerPush, DisconnectedClient) {
  // 1. a client that never reads.
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(fd, 0);
  auto guard = folly::makeGuard([&] { ::close(fd); });
  int bufSize = 4096;
  ASSERT_EQ(::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufSize, sizeof(bufSize)), 0);
  struct sockaddr_in addr {};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(serverAddr().port);
  addr.sin_addr.s_addr = serverAddr().ip;
  ASSERT_EQ(::connect(fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)), 0);

  TransportPtr stalled;
  for (int i = 0; i < 100 && !stalled; ++i) {
    std::this_thread::sleep_for(10ms);
    server_.groups().front()->ioWorker().pool().forEach([&](const TransportPtr &tr) { stalled = tr; });
  }
  ASSERT_TRUE(stalled);

  // 2. another client is connected later.
  ASSERT_OK(subscribe());

  // 3. disconnect with pushes left in the write queue.
  std::thread disconnect([&] {
    std::this_thread::sleep_for(300ms);
    guard.dismiss();
    ::close(fd);
  });
  std::vector<CoTryTask<PushRsp>> pushes;
  for (int i = 0; i < 64; ++i) {
    pushes.push_back(push(stalled, 1_MB));
  }
  auto results = folly::coro::blockingWait(folly::coro::collectAllRange(std::move(pushes)));
  disconnect.join();

  EXPECT_EQ(received_, 0);
  EXPECT_TRUE(std::none_of(results.begin(), results.end(), [](auto &r) { return r.hasValue(); }));
  // some were still in the queue, otherwise nothing is tested here.
  EXPECT_TRUE(std::any_of(results.begin(), results.end(), [](auto &r) {
    return r.hasError() && r.error().code() == RPCCode::kSendFailed;
  }));
}

}  // namespace
}  // namespace nextfs::net::test
