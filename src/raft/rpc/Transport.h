#pragma once

#include "common/net/Client.h"
#include "common/net/Server.h"
#include "common/utils/Address.h"
#include "common/utils/Result.h"
#include "raft/Memory.h"
#include "raft/Network.h"
#include "raft/Node.h"
#include "raft/rpc/Service.h"

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

namespace nextfs::raft::rpc {

using nextfs::Result;
using nextfs::Void;

// Queues envelopes. send() never delivers, matching MessageBus. The RPC
// server pushes inbound envelopes from its own threads; the Raft thread
// drains them later.
class RpcMessageBus final : public MessageBus {
 public:
  void send(const Envelope& message) override;

  // Takes inbound envelopes instead of the queue, on an RPC thread. It returns
  // false to refuse one. Set before the server starts.
  void on_inbound(std::function<bool(Envelope)> handler) { handler_ = std::move(handler); }
  // False when the inbound queue is already at `max_queued`.
  bool try_enqueue_inbound(Envelope message);
  std::deque<Envelope> take_inbound();
  std::deque<Envelope> take_outbound();
  bool inbound_empty() const;
  bool outbound_empty() const;

  static constexpr std::size_t max_queued = 4096;

 private:
  mutable std::mutex mutex_;
  std::deque<Envelope> inbound_;
  std::deque<Envelope> outbound_;
  std::function<bool(Envelope)> handler_;
};

struct RpcNetworkOptions {
  net::Address::Type network_type{net::Address::TCP};
  std::uint16_t listen_port{0};
  std::set<std::string> filter_list{};
};

// One Raft node's TCP/unix/RDMA endpoint: a serde server that accepts
// envelopes and an async client that sends them to peers.
class RpcNetwork {
 public:
  explicit RpcNetwork(NodeId self, RpcNetworkOptions options = {});
  ~RpcNetwork();

  RpcNetwork(const RpcNetwork&) = delete;
  RpcNetwork& operator=(const RpcNetwork&) = delete;
  RpcNetwork(RpcNetwork&&) = delete;
  RpcNetwork& operator=(RpcNetwork&&) = delete;

  Result<Void> start();
  void stop();

  net::Address address() const;
  void set_peer(NodeId id, net::Address address);
  void set_peers(const std::map<NodeId, net::Address>& peers);

  RpcMessageBus& bus() { return bus_; }
  const RpcMessageBus& bus() const { return bus_; }

  // Starts sending every queued envelope and returns at once. A send that
  // cannot reach its peer, or finds kMaxInFlight already on the way to it, is
  // dropped: raft retries on the next heartbeat.
  void flush();
  // Blocks until every started send has finished.
  void wait_idle();

  static constexpr std::size_t kMaxInFlight = 64;
  std::deque<Envelope> poll();

 private:
  class Service;

  struct InFlight {
    std::mutex mutex;
    std::condition_variable idle;
    std::map<NodeId, std::size_t> per_peer;
    std::size_t total{0};
  };

  void open_endpoints();
  static CoTask<void> deliver(serde::ClientContext ctx, Envelope envelope, InFlight* flight);

  NodeId self_{0};
  RpcNetworkOptions options_;
  net::Server::Config server_config_;
  net::Client::Config client_config_;
  std::unique_ptr<net::Server> server_;
  std::unique_ptr<net::Client> client_;
  RpcMessageBus bus_;
  InFlight in_flight_;
  std::map<NodeId, net::Address> peers_;
  bool started_{false};
  bool service_registered_{false};
  bool stopped_once_{false};
};

// Owns storage, the state machine, the Raft node, and the RPC endpoint.
// Not thread-safe: drive deliver/tick/flush from one thread.
class RpcReplica {
 public:
  RpcReplica(NodeId id,
             Config config,
             std::shared_ptr<RaftLogStorage> storage,
             std::shared_ptr<RaftStateMachine> state_machine,
             RpcNetworkOptions network = {},
             GroupId group = 0);

  RpcReplica(const RpcReplica&) = delete;
  RpcReplica& operator=(const RpcReplica&) = delete;
  RpcReplica(RpcReplica&&) = delete;
  RpcReplica& operator=(RpcReplica&&) = delete;

  Result<Void> start();
  void stop();

  void set_peer(NodeId id, net::Address address);
  void set_peers(const std::map<NodeId, net::Address>& peers);
  net::Address address() const;

  raft::Result<void> initialize(Membership membership);

  // Apply queued inbound envelopes. Returns how many were delivered.
  std::size_t deliver();
  void tick();
  void flush();
  void wait_idle() { network_.wait_idle(); }

  RaftNode& node() { return *node_; }
  const RaftNode& node() const { return *node_; }
  RaftStateMachine& state_machine() { return *state_machine_; }
  MemoryStateMachine* memory_state_machine();

 private:
  std::shared_ptr<RaftLogStorage> storage_;
  std::shared_ptr<RaftStateMachine> state_machine_;
  RpcNetwork network_;
  std::unique_ptr<RaftNode> node_;
};

// For tests: one cluster step, delivering inbound RPCs, ticking, and sending,
// waiting for each round of sends so the next can see the replies.
void drive(const std::vector<RpcReplica*>& replicas, int rounds = 8);

}  // namespace nextfs::raft::rpc
