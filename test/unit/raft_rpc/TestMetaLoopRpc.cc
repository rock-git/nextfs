#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <map>
#include <memory>
#include <thread>

#include "meta/server/MetaLoop.h"
#include "raft/Memory.h"
#include "raft/rpc/Transport.h"

namespace nextfs::meta {
namespace {

using namespace std::chrono_literals;

// How M2 wires a replica: RPC threads deliver into the loop, and the loop flushes its own sends.
struct Replica {
  explicit Replica(raft::NodeId id)
      : network(id, {.network_type = net::Address::LOCAL}) {
    MetaLoop::Options options;
    options.raft.heartbeat_interval = 2;
    options.raft.election_timeout_min = 40;
    options.raft.election_timeout_max = 80;
    options.tick = 5ms;
    loop = std::make_unique<MetaLoop>(id, options, std::make_shared<raft::MemoryLogStorage>(), &network.bus(),
                                      [this] { network.flush(); });
    network.bus().on_inbound([this](raft::Envelope message) { return loop->deliver(std::move(message)); });
  }

  raft::rpc::RpcNetwork network;
  std::unique_ptr<MetaLoop> loop;
  std::thread thread;
};

raft::Error create(MetaLoop &loop, const std::string &name) {
  auto promise = std::make_shared<std::promise<raft::Error>>();
  loop.submit(
      [name](MetaCore &core, SessionLeases &) {
        Entry entry;
        Context ctx;
        ctx.ts = 100;
        (void)core.create(ctx, kRootInode, name, kDir, 0755, 022, 0, 0, entry);
        return MetaLoop::Release::kCommitted;
      },
      [promise](raft::Error error) { promise->set_value(error); });
  auto future = promise->get_future();
  return future.wait_for(10s) == std::future_status::ready ? future.get() : raft::Error::Pending;
}

TEST(MetaLoopRpc, AnUnreachableReplicaDoesNotSlowWrites) {
  std::map<raft::NodeId, std::unique_ptr<Replica>> replicas;
  std::map<raft::NodeId, net::Address> peers;
  for (raft::NodeId id : {1, 2, 3}) {
    replicas[id] = std::make_unique<Replica>(id);
    ASSERT_TRUE(replicas[id]->network.start().hasValue());
    peers[id] = replicas[id]->network.address();
  }
  for (auto &[id, replica] : replicas) {
    replica->network.set_peers(peers);
    ASSERT_TRUE(replica->loop->initialize(raft::Membership{{1, 2, 3}}).ok());
    replica->thread = std::thread([loop = replica->loop.get()] { EXPECT_EQ(loop->run(), 0); });
  }

  raft::NodeId leader = 0;
  for (int attempt = 0; attempt < 500 && leader == 0; ++attempt) {
    std::this_thread::sleep_for(10ms);
    for (auto &[id, replica] : replicas) {
      if (create(*replica->loop, "probe" + std::to_string(attempt)) == raft::Error::Ok) leader = id;
    }
  }
  ASSERT_NE(leader, 0u);

  const raft::NodeId down = leader == 3 ? 2 : 3;
  replicas[down]->loop->stop();
  replicas[down]->thread.join();
  replicas[down]->network.stop();

  auto slowest = 0ms;
  for (int i = 0; i < 200; ++i) {
    const auto started = std::chrono::steady_clock::now();
    ASSERT_EQ(create(*replicas[leader]->loop, "f" + std::to_string(i)), raft::Error::Ok);
    slowest = std::max(slowest, std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - started));
  }
  EXPECT_LT(slowest, 100ms);

  for (auto &[id, replica] : replicas) {
    if (id == down) continue;
    replica->loop->stop();
    replica->thread.join();
    replica->network.stop();
  }
}

}  // namespace
}  // namespace nextfs::meta
