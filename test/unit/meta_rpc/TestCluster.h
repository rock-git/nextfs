#pragma once

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <folly/coro/BlockingWait.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <random>
#include <set>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

#include "meta/client/MetaClient.h"
#include "meta/server/MetaServer.h"

namespace nextfs::meta::test {

using namespace std::chrono_literals;

// Ports nothing listens on now, below the range outgoing connections take theirs from.
inline std::vector<std::uint16_t> freePorts(std::size_t count) {
  static std::mt19937 rng(std::random_device{}());
  std::vector<std::uint16_t> out;
  std::vector<int> held;
  while (out.size() < count) {
    const auto port = static_cast<std::uint16_t>(10000 + rng() % 20000);
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);
    if (::bind(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0) {
      out.push_back(port);
      held.push_back(fd);
    } else {
      ::close(fd);
    }
  }
  for (const int fd : held) ::close(fd);
  return out;
}

inline net::Address loopback(std::uint16_t port) { return net::Address{htonl(INADDR_LOOPBACK), port, net::Address::TCP}; }

// Addresses of nodes 1 to n, and a directory for their data.
struct Layout {
  explicit Layout(std::size_t nodes = 4) {
    static std::atomic<int> sequence{0};
    root = std::filesystem::temp_directory_path() /
           ("metaserver-" + std::to_string(::getpid()) + "-" + std::to_string(sequence++));
    std::filesystem::create_directories(root);
    const auto ports = freePorts(nodes * 3);
    for (std::size_t i = 0; i < nodes; ++i) {
      raft[i + 1] = loopback(ports[i * 3]);
      client[i + 1] = loopback(ports[i * 3 + 1]);
      admin[i + 1] = loopback(ports[i * 3 + 2]);
    }
  }
  ~Layout() { std::filesystem::remove_all(root); }

  std::filesystem::path root;
  std::map<raft::NodeId, net::Address> raft, client, admin;
};

inline rpc::AdminStatusRsp adminStatus(net::Client &client, net::Address address, bool checksum = false) {
  auto ctx = client.serdeCtx(address);
  rpc::StatusReq req;
  req.checksum = checksum;
  net::UserRequestOptions options;
  options.timeout = Duration{5s};
  auto rsp = folly::coro::blockingWait(rpc::MetaAdminRpc<>::status(ctx, req, &options));
  if (rsp.hasError()) return {};
  return std::move(*rsp);
}

template <class Pred>
bool eventually(Pred pred, std::chrono::seconds limit = 20s) {
  const auto deadline = std::chrono::steady_clock::now() + limit;
  while (!pred()) {
    if (std::chrono::steady_clock::now() > deadline) return false;
    std::this_thread::sleep_for(10ms);
  }
  return true;
}

// Replicas as MetaServers of one process, so that the raft messages between them can be cut.
class Cluster {
 public:
  explicit Cluster(std::size_t members = 3, std::size_t addresses = 4)
      : layout(addresses),
        members_(members) {
    client_ = std::make_unique<net::Client>(clientConfig_, "TestAdm");
    EXPECT_TRUE(client_->start("TestAdm").hasValue());
  }
  ~Cluster() {
    while (!replicas_.empty()) stop(replicas_.begin()->first);
    client_->stopAndJoin();
  }

  MetaServer::Options options(raft::NodeId id) {
    MetaServer::Options options;
    options.node = id;
    options.data = layout.root / std::to_string(id);
    // A node knows only the members, plus itself and whoever a test added.
    for (raft::NodeId peer = 1; peer <= layout.raft.size(); ++peer) {
      if (peer > members_ && peer != id && !extra.contains(peer)) continue;
      options.raftPeers[peer] = layout.raft.at(peer);
      options.clientPeers[peer] = layout.client.at(peer);
    }
    options.networkType = net::Address::LOCAL;
    options.adminPort = layout.admin.at(id).port;
    options.readCommitted = readCommitted;
    options.loop.tick = 10ms;
    options.loop.raft.heartbeat_interval = 3;
    options.loop.raft.election_timeout_min = 30;
    options.loop.raft.election_timeout_max = 60;
    options.loop.sessionLease = sessionLease;
    options.dropRaft = [this](const raft::Envelope &message) {
      std::lock_guard lock(mutex_);
      return cut_.contains(message.from) || cut_.contains(message.to);
    };
    return options;
  }

  void start(raft::NodeId id, MetaServer::Start how = MetaServer::Start::kNormal) {
    auto &replica = replicas_[id];
    replica = std::make_unique<Replica>(options(id));
    replica->thread = std::thread([replica = replica.get(), how] {
      auto code = replica->server.run(how);
      if (code.hasError()) replica->error = code.error().describe();
      replica->code = code.hasError() ? 2 : *code;
    });
  }
  void bootstrap() {
    for (raft::NodeId id = 1; id <= members_; ++id) start(id, MetaServer::Start::kBootstrap);
    ASSERT_TRUE(eventually([&] { return leader() != 0 && status(leader()).info.cluster != 0; }));
  }
  // Returns what run() returned: 0, 1, or 2 for an error.
  int stop(raft::NodeId id) {
    auto &replica = *replicas_.at(id);
    replica.server.stop();
    replica.thread.join();
    const int code = replica.code;
    replicas_.erase(id);
    return code;
  }
  // Waits for run() to return by itself.
  std::string error(raft::NodeId id) {
    auto &replica = *replicas_.at(id);
    EXPECT_TRUE(eventually([&] { return replica.code >= 0; }));
    const auto error = replica.error;
    replica.thread.join();
    replicas_.erase(id);
    return error;
  }
  // Restarts replicas that gave up after a conflict; returns how many.
  int revive() {
    std::vector<raft::NodeId> down;
    for (const auto &[id, replica] : replicas_) {
      if (replica->code >= 0) down.push_back(id);
    }
    for (const auto id : down) {
      EXPECT_EQ(stop(id), 1) << id;
      start(id);
    }
    return static_cast<int>(down.size());
  }

  void cut(raft::NodeId id) {
    std::lock_guard lock(mutex_);
    cut_.insert(id);
  }
  void heal() {
    std::lock_guard lock(mutex_);
    cut_.clear();
  }

  // Empty for node 0, "no leader", so that status(leader()) is safe while there is none.
  rpc::AdminStatusRsp status(raft::NodeId id, bool checksum = false) {
    if (!id) return {};
    return adminStatus(*client_, layout.admin.at(id), checksum);
  }
  // The leader that is not cut off, 0 when there is none.
  raft::NodeId leader() {
    for (const auto &[id, replica] : replicas_) {
      {
        std::lock_guard lock(mutex_);
        if (cut_.contains(id)) continue;
      }
      if (status(id).info.role == static_cast<std::uint8_t>(raft::Role::Leader)) return id;
    }
    return 0;
  }
  net::Client &net() { return *client_; }

  MetaClient::Options clientOptions(std::string volume = "v") {
    MetaClient::Options options;
    options.peers = layout.client;
    options.volume = std::move(volume);
    options.create = true;
    options.deadline = 30s;
    options.rpcTimeout = 500ms;
    options.heartbeat = 100ms;
    return options;
  }

  Layout layout;
  std::set<raft::NodeId> extra;  // nodes beyond the members that the others know the address of
  bool readCommitted{false};
  std::chrono::milliseconds sessionLease{600s};

 private:
  struct Replica {
    explicit Replica(MetaServer::Options options)
        : server(std::move(options)) {}
    MetaServer server;
    std::thread thread;
    std::atomic<int> code{-1};
    std::string error;
  };

  std::size_t members_;
  net::Client::Config clientConfig_;
  std::unique_ptr<net::Client> client_;
  std::mutex mutex_;
  std::set<raft::NodeId> cut_;
  std::map<raft::NodeId, std::unique_ptr<Replica>> replicas_;
};

inline std::unique_ptr<MetaClient> openClient(MetaClient::Options options) {
  auto client = folly::coro::blockingWait(MetaClient::open(std::move(options)));
  EXPECT_TRUE(client.hasValue()) << (client.hasError() ? client.error().describe() : "");
  return client.hasValue() ? std::move(*client) : nullptr;
}

}  // namespace nextfs::meta::test
