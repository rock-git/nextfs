#pragma once

#include <atomic>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>

#include "common/net/Client.h"
#include "common/net/Server.h"
#include "common/utils/Address.h"
#include "common/utils/Result.h"
#include "meta/server/MetaAdmin.h"
#include "meta/server/MetaLoop.h"
#include "meta/server/MetaService.h"
#include "raft/rpc/Transport.h"

namespace nextfs::meta {

// One replica: the main loop, the raft network and the client and admin endpoints (sections 3 and 9 of
// docs/meta-server-design.md).
class MetaServer {
 public:
  struct Options {
    raft::NodeId node{0};
    std::filesystem::path data;
    // Every node of the cluster, this one included. Only for finding each other: who votes is in the log.
    std::map<raft::NodeId, net::Address> raftPeers, clientPeers;
    net::Address::Type networkType{net::Address::TCP};  // of the raft and client ports
    std::uint16_t adminPort{9902};
    net::Address::Type adminNetworkType{net::Address::LOCAL};
    bool readCommitted{false};
    MetaLoop::Options loop;
    // For tests: true drops the raft message on arrival.
    std::function<bool(const raft::Envelope &)> dropRaft;
  };
  // How to start on the data directory (section 9.1).
  enum class Start { kNormal, kBootstrap, kJoin };

  explicit MetaServer(Options options)
      : options_(std::move(options)) {}
  ~MetaServer();
  MetaServer(const MetaServer &) = delete;
  MetaServer &operator=(const MetaServer &) = delete;

  // Listens, serves until stop() or a failure, and shuts down. Returns 0 after stop(), 1 when the process has
  // to be restarted, or an error when it cannot start. Call once.
  Result<int> run(Start start);
  void stop();

 private:
  Result<Void> listen();
  Result<Void> prepare(Start start);
  // Asks one peer about the cluster; nullopt when it does not answer.
  std::optional<rpc::InfoRsp> probe(raft::NodeId peer);

  Options options_;
  std::atomic<bool> stopping_{false};
  std::unique_ptr<raft::rpc::RpcNetwork> network_;
  // Guards loop_ for stop() from another thread.
  std::mutex mutex_;
  std::unique_ptr<MetaLoop> loop_;
  MetaService *service_{nullptr};  // owned by server_
  MetaAdmin *admin_{nullptr};
  net::Server::Config serverConfig_;
  std::unique_ptr<net::Server> server_;
  net::Client::Config clientConfig_;
  std::unique_ptr<net::Client> client_;  // for probing peers
};

}  // namespace nextfs::meta
