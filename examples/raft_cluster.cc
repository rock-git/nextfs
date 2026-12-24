// Three Raft nodes in one process, talking over nextfs-rpc on loopback.
#include <folly/init/Init.h>

#include <chrono>
#include <iostream>
#include <map>
#include <memory>
#include <thread>
#include <vector>

#include "raft/Raft.h"
#include "raft/rpc/Transport.h"

using namespace nextfs;
using namespace nextfs::raft;
using namespace nextfs::raft::rpc;

namespace {

Config node_config(int timeout) {
  Config config;
  config.heartbeat_interval = 1;
  config.election_timeout_min = timeout;
  config.election_timeout_max = timeout;
  return config;
}

}  // namespace

int main(int argc, char* argv[]) {
  folly::unsafe_unscoped_init(&argc, &argv);

  const std::vector<NodeId> ids{1, 2, 3};
  std::map<NodeId, std::unique_ptr<RpcReplica>> replicas;
  RpcNetworkOptions network;
  network.network_type = net::Address::LOCAL;

  for (std::size_t i = 0; i < ids.size(); ++i) {
    const NodeId id = ids[i];
    replicas.emplace(id,
                     std::make_unique<RpcReplica>(id,
                                                  node_config(8 + static_cast<int>(i) * 4),
                                                  std::make_shared<MemoryLogStorage>(),
                                                  std::make_shared<MemoryStateMachine>(),
                                                  network));
    auto started = replicas.at(id)->start();
    if (started.hasError()) {
      std::cerr << "start node " << id << " failed: " << started.error().describe() << std::endl;
      return 1;
    }
    std::cout << "node " << id << " listening on " << replicas.at(id)->address().str() << std::endl;
  }

  std::map<NodeId, net::Address> peers;
  for (NodeId id : ids) {
    peers.emplace(id, replicas.at(id)->address());
  }
  const Membership membership{ids};
  for (NodeId id : ids) {
    replicas.at(id)->set_peers(peers);
    if (!replicas.at(id)->initialize(membership).ok()) {
      std::cerr << "initialize node " << id << " failed" << std::endl;
      return 1;
    }
  }

  std::vector<RpcReplica*> ptrs;
  for (NodeId id : ids) {
    ptrs.push_back(replicas.at(id).get());
  }

  NodeId leader = 0;
  for (int step = 0; step < 80 && leader == 0; ++step) {
    drive(ptrs);
    for (NodeId id : ids) {
      if (replicas.at(id)->node().role() == Role::Leader) {
        leader = id;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  if (leader == 0) {
    std::cerr << "no leader elected" << std::endl;
    return 1;
  }
  std::cout << "leader=" << leader << " term=" << replicas.at(leader)->node().term() << std::endl;

  auto written = replicas.at(leader)->node().write("hello-raft-rpc");
  if (!written.ok()) {
    std::cerr << "write failed: " << to_string(written.error()) << std::endl;
    return 1;
  }

  bool replicated = false;
  for (int step = 0; step < 40 && !replicated; ++step) {
    drive(ptrs);
    replicated = true;
    for (NodeId id : ids) {
      auto* machine = replicas.at(id)->memory_state_machine();
      bool found = false;
      if (machine != nullptr) {
        for (const std::string& row : machine->data()) {
          if (row == "hello-raft-rpc") {
            found = true;
            break;
          }
        }
      }
      if (!found) {
        replicated = false;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  if (!replicated) {
    std::cerr << "proposal was not applied on every node" << std::endl;
    return 1;
  }

  for (NodeId id : ids) {
    const RaftNode& node = replicas.at(id)->node();
    std::cout << "node " << id << " role=" << node.role() << " commit=" << node.commit_index()
              << " applied=" << node.last_applied() << " data=";
    for (const std::string& row : replicas.at(id)->memory_state_machine()->data()) {
      std::cout << row << " ";
    }
    std::cout << std::endl;
  }

  for (NodeId id : ids) {
    replicas.at(id)->stop();
  }
  return 0;
}
