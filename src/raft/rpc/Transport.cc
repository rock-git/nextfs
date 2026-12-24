#include "raft/rpc/Transport.h"

#include "common/serde/CallContext.h"
#include "common/serde/ClientContext.h"
#include "raft/rpc/Service.h"

#include <utility>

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
  outbound_.push_back(message);
}

void RpcMessageBus::enqueue_inbound(Envelope message) {
  std::lock_guard<std::mutex> lock(mutex_);
  inbound_.push_back(std::move(message));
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
  explicit Service(RpcMessageBus* bus) : bus_(bus) {}

  CoTryTask<DeliverAck> deliver(serde::CallContext&, const EnvelopeMessage& req) {
    bus_->enqueue_inbound(req);
    co_return DeliverAck{};
  }

 private:
  RpcMessageBus* bus_;
};

RpcNetwork::RpcNetwork(RpcNetworkOptions options)
    : options_(std::move(options)),
      server_config_(make_server_config(options_)),
      server_(server_config_),
      client_(client_config_) {}

RpcNetwork::~RpcNetwork() { stop(); }

Result<Void> RpcNetwork::start() {
  if (started_) {
    return Void{};
  }
  RETURN_ON_ERROR(server_.addSerdeService(std::make_unique<Service>(&bus_)));
  RETURN_ON_ERROR(server_.setup());
  RETURN_ON_ERROR(server_.start());
  started_ = true;
  return Void{};
}

void RpcNetwork::stop() {
  if (!started_) {
    return;
  }
  server_.stopAndJoin();
  started_ = false;
}

net::Address RpcNetwork::address() const {
  const auto& addresses = server_.groups().front()->addressList();
  if (addresses.empty()) {
    return net::Address{};
  }
  return addresses.front();
}

void RpcNetwork::set_peer(NodeId id, net::Address address) { peers_[id] = address; }

void RpcNetwork::set_peers(const std::map<NodeId, net::Address>& peers) { peers_ = peers; }

void RpcNetwork::flush() {
  auto outbound = bus_.take_outbound();
  for (Envelope& message : outbound) {
    const auto peer = peers_.find(message.to);
    if (peer == peers_.end()) {
      continue;
    }
    auto ctx = client_.serdeCtx(peer->second);
    (void)RaftRpc<>{}.deliverSync(ctx, message);
  }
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
      network_(std::move(network)),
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
