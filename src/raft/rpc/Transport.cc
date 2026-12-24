#include "raft/rpc/Transport.h"

#include "common/serde/CallContext.h"
#include "common/serde/ClientContext.h"
#include "common/utils/Duration.h"
#include "raft/rpc/Service.h"

#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <utility>
#include <vector>

namespace nextfs::raft::rpc {
namespace {

net::Server::Config make_server_config(const RpcNetworkOptions& options) {
  net::Server::Config config;
  config.groups(0).set_network_type(options.network_type);
  config.groups(0).listener().set_listen_port(options.listen_port);
  if (!options.filter_list.empty()) {
    config.groups(0).listener().set_filter_list(options.filter_list);
  }
  return config;
}

}  // namespace

void RpcMessageBus::send(const Envelope& message) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (outbound_.size() >= max_queued) {
    return;
  }
  outbound_.push_back(message);
}

bool RpcMessageBus::try_enqueue_inbound(Envelope message) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (inbound_.size() >= max_queued) {
    return false;
  }
  inbound_.push_back(std::move(message));
  return true;
}

std::deque<Envelope> RpcMessageBus::take_inbound() {
  std::lock_guard<std::mutex> lock(mutex_);
  std::deque<Envelope> taken;
  taken.swap(inbound_);
  return taken;
}

std::deque<Envelope> RpcMessageBus::take_outbound() {
  std::lock_guard<std::mutex> lock(mutex_);
  std::deque<Envelope> taken;
  taken.swap(outbound_);
  return taken;
}

bool RpcMessageBus::inbound_empty() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return inbound_.empty();
}

bool RpcMessageBus::outbound_empty() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return outbound_.empty();
}

class RpcNetwork::Service final : public serde::ServiceWrapper<RpcNetwork::Service, RaftRpc> {
 public:
  Service(NodeId self, RpcMessageBus* bus) : self_(self), bus_(bus) {}

  CoTryTask<DeliverAck> deliver(serde::CallContext&, const EnvelopeMessage& req) {
    if (req.to != self_) {
      co_return makeError(RPCCode::kRequestRefused, "raft envelope addressed to another node");
    }
    if (!bus_->try_enqueue_inbound(req)) {
      co_return makeError(StatusCode::kQueueFull, "raft inbound queue is full");
    }
    co_return DeliverAck{};
  }

 private:
  NodeId self_;
  RpcMessageBus* bus_;
};

RpcNetwork::RpcNetwork(NodeId self, RpcNetworkOptions options)
    : self_(self),
      options_(std::move(options)),
      server_config_(make_server_config(options_)) {
  client_config_.set_default_timeout(200_ms);
  open_endpoints();
}

RpcNetwork::~RpcNetwork() { stop(); }

void RpcNetwork::open_endpoints() {
  server_ = std::make_unique<net::Server>(server_config_);
  client_ = std::make_unique<net::Client>(client_config_, "RaftCli");
  service_registered_ = false;
}

Result<Void> RpcNetwork::start() {
  if (started_) {
    return Void{};
  }
  if (stopped_once_) {
    open_endpoints();
    stopped_once_ = false;
  }
  if (!service_registered_) {
    auto added = server_->addSerdeService(std::make_unique<Service>(self_, &bus_));
    if (added.hasError()) {
      open_endpoints();
      return added;
    }
    service_registered_ = true;
  }
  auto setup = server_->setup();
  if (setup.hasError()) {
    open_endpoints();
    return setup;
  }
  auto started = server_->start();
  if (started.hasError()) {
    server_->stopAndJoin();
    open_endpoints();
    return started;
  }
  auto client_started = client_->start("RaftCli");
  if (client_started.hasError()) {
    server_->stopAndJoin();
    client_->stopAndJoin();
    open_endpoints();
    return client_started;
  }
  started_ = true;
  return Void{};
}

void RpcNetwork::stop() {
  if (!started_) {
    return;
  }
  server_->stopAndJoin();
  client_->stopAndJoin();
  started_ = false;
  stopped_once_ = true;
}

net::Address RpcNetwork::address() const {
  const auto& addresses = server_->groups().front()->addressList();
  if (addresses.empty()) {
    return net::Address{};
  }
  return addresses.front();
}

void RpcNetwork::set_peer(NodeId id, net::Address address) { peers_[id] = address; }

void RpcNetwork::set_peers(const std::map<NodeId, net::Address>& peers) { peers_ = peers; }

void RpcNetwork::flush() {
  auto outbound = bus_.take_outbound();
  if (outbound.empty() || client_ == nullptr) {
    return;
  }
  std::vector<CoTask<void>> sends;
  sends.reserve(outbound.size());
  for (Envelope& message : outbound) {
    const auto peer = peers_.find(message.to);
    if (peer == peers_.end()) {
      continue;
    }
    auto ctx = client_->serdeCtx(peer->second);
    sends.push_back([](serde::ClientContext ctx, Envelope envelope) -> CoTask<void> {
      (void)co_await RaftRpc<>{}.deliver(ctx, envelope);
    }(std::move(ctx), std::move(message)));
  }
  if (sends.empty()) {
    return;
  }
  // Wait for this batch so the caller's next deliver() can observe replies,
  // but send to every peer concurrently so one slow peer does not stall the rest.
  folly::coro::blockingWait(folly::coro::collectAllRange(std::move(sends)));
}

std::deque<Envelope> RpcNetwork::poll() { return bus_.take_inbound(); }

RpcReplica::RpcReplica(NodeId id,
                       Config config,
                       std::shared_ptr<RaftLogStorage> storage,
                       std::shared_ptr<RaftStateMachine> state_machine,
                       RpcNetworkOptions network,
                       GroupId group)
    : storage_(std::move(storage)),
      state_machine_(std::move(state_machine)),
      network_(id, std::move(network)),
      node_(std::make_unique<RaftNode>(id, std::move(config), storage_, state_machine_, &network_.bus(), group)) {}

Result<Void> RpcReplica::start() { return network_.start(); }

void RpcReplica::stop() { network_.stop(); }

void RpcReplica::set_peer(NodeId id, net::Address address) { network_.set_peer(id, address); }

void RpcReplica::set_peers(const std::map<NodeId, net::Address>& peers) { network_.set_peers(peers); }

net::Address RpcReplica::address() const { return network_.address(); }

raft::Result<void> RpcReplica::initialize(Membership membership) {
  return node_->initialize(std::move(membership));
}

std::size_t RpcReplica::deliver() {
  auto inbound = network_.poll();
  const std::size_t count = inbound.size();
  for (const Envelope& message : inbound) {
    if (message.to != node_->id()) {
      continue;
    }
    node_->on_message(message);
  }
  return count;
}

void RpcReplica::tick() { node_->tick(); }

void RpcReplica::flush() { network_.flush(); }

MemoryStateMachine* RpcReplica::memory_state_machine() {
  return dynamic_cast<MemoryStateMachine*>(state_machine_.get());
}

void drive(const std::vector<RpcReplica*>& replicas, int rounds) {
  for (RpcReplica* replica : replicas) {
    replica->deliver();
    replica->tick();
  }
  for (int round = 0; round < rounds; ++round) {
    bool progress = false;
    for (RpcReplica* replica : replicas) {
      replica->flush();
    }
    for (RpcReplica* replica : replicas) {
      if (replica->deliver() != 0) {
        progress = true;
      }
    }
    if (!progress) {
      break;
    }
  }
  for (RpcReplica* replica : replicas) {
    replica->flush();
  }
}

}  // namespace nextfs::raft::rpc
