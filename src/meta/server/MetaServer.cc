#include "meta/server/MetaServer.h"

#include <algorithm>
#include <chrono>
#include <folly/coro/BlockingWait.h>
#include <folly/logging/xlog.h>
#include <thread>

#include "raft/File.h"

namespace nextfs::meta {
namespace {

using namespace std::chrono_literals;

constexpr std::size_t kClientRequests = 16384;  // a request waiting for its commit holds its place

}  // namespace

MetaServer::~MetaServer() {
  // run() shuts down itself; this is for a server that never ran.
  if (server_) server_->stopAndJoin();
}

void MetaServer::stop() {
  stopping_ = true;
  std::lock_guard lock(mutex_);
  if (loop_) loop_->stop();
}

Result<Void> MetaServer::listen() {
  if (!options_.raftPeers.contains(options_.node) || !options_.clientPeers.contains(options_.node)) {
    return makeError(StatusCode::kInvalidConfig, "this node is missing from the peer addresses");
  }
  network_ = std::make_unique<raft::rpc::RpcNetwork>(
      options_.node,
      raft::rpc::RpcNetworkOptions{.network_type = options_.networkType,
                                   .listen_port = options_.raftPeers.at(options_.node).port});
  auto loop = std::make_unique<MetaLoop>(
      options_.node, options_.loop, std::make_shared<raft::FileLogStorage>(options_.data), &network_->bus(),
      [network = network_.get()] { network->flush(); });
  {
    std::lock_guard lock(mutex_);
    loop_ = std::move(loop);
  }
  network_->set_peers(options_.raftPeers);
  network_->bus().on_inbound([this](raft::Envelope message) {
    if (options_.dropRaft && options_.dropRaft(message)) return true;
    return loop_->deliver(std::move(message));
  });

  // Two groups, so that a pile of client requests cannot take the admin's places.
  serverConfig_.set_groups_length(2);
  auto &clients = serverConfig_.groups(0);
  clients.set_services({"MetaRpc"});
  clients.set_network_type(options_.networkType);
  clients.listener().set_listen_port(options_.clientPeers.at(options_.node).port);
  clients.processor().set_max_processing_requests_num(kClientRequests);
  auto &admin = serverConfig_.groups(1);
  admin.set_services({"MetaAdminRpc"});
  admin.set_network_type(options_.adminNetworkType);
  admin.listener().set_listen_port(options_.adminPort);
  server_ = std::make_unique<net::Server>(serverConfig_);

  std::set<raft::NodeId> known;
  for (const auto &[id, address] : options_.raftPeers) known.insert(id);
  auto service = std::make_unique<MetaService>(*loop_, options_.node, options_.readCommitted);
  auto adminService = std::make_unique<MetaAdmin>(*loop_, options_.node, std::move(known));
  service_ = service.get();
  admin_ = adminService.get();
  RETURN_AND_LOG_ON_ERROR(server_->addSerdeService(std::move(service), true));
  RETURN_AND_LOG_ON_ERROR(server_->addSerdeService(std::move(adminService), true));
  RETURN_AND_LOG_ON_ERROR(server_->setup());
  RETURN_AND_LOG_ON_ERROR(server_->start());
  return Void{};
}

std::optional<rpc::InfoRsp> MetaServer::probe(raft::NodeId peer) {
  auto ctx = client_->serdeCtx(options_.clientPeers.at(peer));
  net::UserRequestOptions options;
  options.timeout = 1000_ms;
  auto rsp = folly::coro::blockingWait(rpc::MetaRpc<>::info(ctx, rpc::InfoReq{}, &options));
  if (rsp.hasError()) return std::nullopt;
  return std::move(*rsp);
}

// Section 9: an empty directory joins the cluster only when told how, so that a replaced disk cannot vote
// again as if it had forgotten nothing.
Result<Void> MetaServer::prepare(Start start) {
  if (loop_->initialized()) {
    if (start == Start::kNormal) return Void{};
    return makeError(StatusCode::kInvalidArg,
                     "the data directory is already initialized; start without --bootstrap or --join");
  }
  if (start == Start::kNormal) {
    return makeError(StatusCode::kInvalidArg,
                     "the data directory is empty; start a new cluster with --bootstrap, or join an existing one "
                     "with --join under a node id that was never used");
  }

  client_ = std::make_unique<net::Client>(clientConfig_, "MetaProbe");
  RETURN_AND_LOG_ON_ERROR(client_->start("MetaProbe"));
  const auto retry = [&] { std::this_thread::sleep_for(200ms); };
  std::vector<raft::NodeId> voters;
  std::vector<raft::NodeId> learners;
  if (start == Start::kBootstrap) {
    // Every peer must answer and none may have a cluster: then no client data exists anywhere.
    for (const auto &[id, address] : options_.clientPeers) {
      voters.push_back(id);
      if (id == options_.node) continue;
      std::optional<rpc::InfoRsp> info;
      while (!stopping_ && !(info = probe(id))) retry();
      if (stopping_) return Void{};
      if (info->node != id) {
        return makeError(StatusCode::kInvalidConfig,
                         fmt::format("node {} answered at the address of node {}", info->node, id));
      }
      if (info->cluster != 0) {
        return makeError(StatusCode::kInvalidArg,
                         fmt::format("node {} already belongs to a cluster; --bootstrap is refused", id));
      }
    }
  } else {
    std::optional<rpc::InfoRsp> leader;
    while (!stopping_ && !leader) {
      for (const auto &[id, address] : options_.clientPeers) {
        if (id == options_.node || stopping_) continue;
        auto info = probe(id);
        if (info && info->cluster != 0 && info->leader == info->node) leader = std::move(info);
      }
      if (!leader) retry();
    }
    if (stopping_) return Void{};
    voters = leader->voters;
    learners = leader->learners;
    for (const auto *members : {&voters, &learners}) {
      if (std::find(members->begin(), members->end(), options_.node) != members->end()) {
        return makeError(StatusCode::kInvalidArg,
                         fmt::format("node {} is already a member; join under a new node id", options_.node));
      }
    }
  }
  const auto initialized = loop_->initialize(raft::Membership{std::move(voters), std::move(learners)});
  if (!initialized.ok()) {
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("cannot initialize: {}", raft::to_string(initialized.error())));
  }
  return Void{};
}

Result<int> MetaServer::run(Start start) {
  auto result = [&]() -> Result<int> {
    RETURN_AND_LOG_ON_ERROR(listen());
    RETURN_AND_LOG_ON_ERROR(prepare(start));
    if (stopping_) return 0;
    RETURN_AND_LOG_ON_ERROR(network_->start());
    service_->serve();
    admin_->serve();
    XLOGF(INFO, "meta node {} is running", options_.node);
    return loop_->run();
  }();
  // The loop answered everything it held, so the endpoints have nothing left to wait for.
  if (network_) network_->stop();
  if (server_) server_->stopAndJoin();
  if (client_) client_->stopAndJoin();
  return result;
}

}  // namespace nextfs::meta
