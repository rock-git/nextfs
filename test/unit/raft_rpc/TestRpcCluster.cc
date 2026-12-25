#include "raft/Raft.h"
#include "raft/rpc/Transport.h"
#include "raft/rpc/Wire.h"
#include "test/unit/raft/Cluster.h"

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <string>
#include <vector>

namespace nextfs::raft::rpc {
namespace {

Config cluster_config(int timeout) {
  Config config;
  config.heartbeat_interval = 1;
  config.election_timeout_min = timeout;
  config.election_timeout_max = timeout;
  config.enable_pre_vote = true;
  config.log_retain_bytes = 0;
  config.max_snapshot_chunk = 16;
  return config;
}

RpcNetworkOptions local_network() {
  RpcNetworkOptions options;
  options.network_type = net::Address::LOCAL;
  return options;
}

Envelope sample_append() {
  Envelope envelope;
  envelope.from = 1;
  envelope.to = 2;
  envelope.group = 7;
  AppendEntriesRequest request;
  request.vote.leader.term = 3;
  request.vote.leader.node = 1;
  request.vote.committed = true;
  request.prev_log_id = LogId{2, 1, 4};
  request.entries.push_back(LogEntry{LogId{3, 1, 5}, EntryKind::Application, "hello"});
  request.leader_commit = 4;
  request.heartbeat_seq = 9;
  request.sent_tick = 11;
  envelope.payload = request;
  return envelope;
}

TEST(RaftRpcWire, EnvelopeRoundTrip) {
  const Envelope original = sample_append();
  const auto encoded = serde::serialize(original);
  Envelope decoded;
  ASSERT_TRUE(serde::deserialize(decoded, encoded));
  EXPECT_EQ(decoded.from, original.from);
  EXPECT_EQ(decoded.to, original.to);
  EXPECT_EQ(decoded.group, original.group);
  ASSERT_TRUE(std::holds_alternative<AppendEntriesRequest>(decoded.payload));
  const auto& got = std::get<AppendEntriesRequest>(decoded.payload);
  const auto& want = std::get<AppendEntriesRequest>(original.payload);
  EXPECT_EQ(got.vote, want.vote);
  ASSERT_TRUE(got.prev_log_id.has_value());
  EXPECT_EQ(*got.prev_log_id, *want.prev_log_id);
  ASSERT_EQ(got.entries.size(), 1u);
  EXPECT_EQ(got.entries[0], want.entries[0]);
  EXPECT_EQ(got.leader_commit, want.leader_commit);
  EXPECT_EQ(got.heartbeat_seq, want.heartbeat_seq);
  EXPECT_EQ(got.sent_tick, want.sent_tick);
}

TEST(RaftRpcWire, SnapshotAndVoteRoundTrip) {
  Envelope vote;
  vote.from = 2;
  vote.to = 1;
  RequestVote request;
  request.body.vote.leader.term = 4;
  request.body.vote.leader.node = 2;
  request.body.last_log_id = LogId{3, 1, 8};
  vote.payload = request;

  Envelope snapshot;
  snapshot.from = 1;
  snapshot.to = 3;
  InstallSnapshotRequest install;
  install.vote.leader.term = 4;
  install.vote.leader.node = 1;
  install.vote.committed = true;
  install.meta.last_included = LogId{4, 1, 8};
  install.meta.membership = Membership{{1, 2, 3}};
  install.meta.snapshot_id = snapshot_id_from(install.meta.last_included);
  install.data = "state";
  install.done = true;
  snapshot.payload = install;

  for (const Envelope& original : {vote, snapshot}) {
    const auto encoded = serde::serialize(original);
    Envelope decoded;
    ASSERT_TRUE(serde::deserialize(decoded, encoded));
    EXPECT_EQ(decoded.from, original.from);
    EXPECT_EQ(decoded.to, original.to);
    EXPECT_EQ(decoded.payload.index(), original.payload.index());
  }

  const auto encoded = serde::serialize(snapshot);
  Envelope decoded;
  ASSERT_TRUE(serde::deserialize(decoded, encoded));
  const auto& got = std::get<InstallSnapshotRequest>(decoded.payload);
  const Membership expected{{1, 2, 3}};
  EXPECT_EQ(got.meta.membership, expected);
  EXPECT_EQ(got.data, "state");
  EXPECT_TRUE(got.done);
}

class RpcCluster {
 public:
  explicit RpcCluster(std::vector<NodeId> ids) : ids_(std::move(ids)) {
    for (std::size_t i = 0; i < ids_.size(); ++i) {
      const NodeId id = ids_[i];
      auto storage = std::make_shared<MemoryLogStorage>();
      auto machine = std::make_shared<MemoryStateMachine>();
      stores_.emplace(id, storage);
      machines_.emplace(id, machine);
      replicas_.emplace(id,
                        std::make_unique<RpcReplica>(id,
                                                     cluster_config(8 + static_cast<int>(i) * 4),
                                                     storage,
                                                     machine,
                                                     local_network()));
    }
    for (NodeId id : ids_) {
      const auto started = replicas_.at(id)->start();
      if (started.hasError()) {
        throw std::runtime_error(started.error().describe());
      }
    }
    std::map<NodeId, net::Address> peers;
    for (NodeId id : ids_) {
      peers.emplace(id, replicas_.at(id)->address());
    }
    const Membership membership{ids_};
    for (NodeId id : ids_) {
      replicas_.at(id)->set_peers(peers);
      const auto initialized = replicas_.at(id)->initialize(membership);
      if (!initialized.ok()) {
        throw std::runtime_error("initialize failed");
      }
    }
  }

  ~RpcCluster() {
    for (NodeId id : ids_) {
      replicas_.at(id)->stop();
    }
  }

  void step() {
    std::vector<RpcReplica*> ptrs;
    ptrs.reserve(ids_.size());
    for (NodeId id : ids_) {
      ptrs.push_back(replicas_.at(id).get());
    }
    drive(ptrs);
  }

  template <typename Pred>
  bool until(Pred pred, int max_steps) {
    if (pred()) {
      return true;
    }
    for (int i = 0; i < max_steps; ++i) {
      step();
      if (pred()) {
        return true;
      }
    }
    return false;
  }

  RpcReplica& replica(NodeId id) { return *replicas_.at(id); }
  const MemoryStateMachine& machine(NodeId id) const { return *machines_.at(id); }

  // A node that is not in the membership yet, ready to be added as a learner.
  void add_node(NodeId id) {
    stores_.emplace(id, std::make_shared<MemoryLogStorage>());
    machines_.emplace(id, std::make_shared<MemoryStateMachine>());
    replicas_.emplace(id, std::make_unique<RpcReplica>(id, cluster_config(40), stores_.at(id),
                                                       machines_.at(id), local_network()));
    ASSERT_TRUE(replicas_.at(id)->start().hasValue());
    const std::vector<NodeId> voters = ids_;
    ids_.push_back(id);
    std::map<NodeId, net::Address> peers;
    for (NodeId peer : ids_) {
      peers.emplace(peer, replicas_.at(peer)->address());
    }
    for (NodeId peer : ids_) {
      replicas_.at(peer)->set_peers(peers);
    }
    ASSERT_TRUE(replicas_.at(id)->initialize(Membership{voters}).ok());
  }

  std::vector<NodeId> leaders() const {
    std::vector<NodeId> found;
    for (NodeId id : ids_) {
      if (replicas_.at(id)->node().role() == Role::Leader) {
        found.push_back(id);
      }
    }
    return found;
  }

  bool agreed_on(NodeId leader) const {
    if (replicas_.at(leader)->node().role() != Role::Leader) {
      return false;
    }
    const Term term = replicas_.at(leader)->node().term();
    for (NodeId id : ids_) {
      const RaftNode& node = replicas_.at(id)->node();
      if (node.term() != term) {
        return false;
      }
      if (id != leader && (node.role() == Role::Leader || node.current_leader() != leader)) {
        return false;
      }
    }
    return true;
  }

  bool applied_on_all(const std::string& data) const {
    for (NodeId id : ids_) {
      const auto& rows = machines_.at(id)->data();
      bool found = false;
      for (const std::string& row : rows) {
        if (row == data) {
          found = true;
          break;
        }
      }
      if (!found) {
        return false;
      }
    }
    return true;
  }

 private:
  std::vector<NodeId> ids_;
  std::map<NodeId, std::shared_ptr<MemoryLogStorage>> stores_;
  std::map<NodeId, std::shared_ptr<MemoryStateMachine>> machines_;
  std::map<NodeId, std::unique_ptr<RpcReplica>> replicas_;
};

TEST(RaftRpcCluster, ElectsLeaderAndReplicates) {
  RpcCluster cluster({1, 2, 3});
  ASSERT_TRUE(cluster.until([&] { return cluster.leaders().size() == 1; }, 80));
  const NodeId leader = cluster.leaders().front();
  ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(leader); }, 40));

  const auto written = cluster.replica(leader).node().write("rpc-hello");
  ASSERT_TRUE(written.ok()) << to_string(written.error());
  ASSERT_TRUE(cluster.until([&] { return cluster.applied_on_all("rpc-hello"); }, 40));

  for (NodeId id : {NodeId{1}, NodeId{2}, NodeId{3}}) {
    EXPECT_GE(cluster.replica(id).node().commit_index(), *written);
    EXPECT_GE(cluster.replica(id).node().last_applied(), *written);
  }
}

TEST(RaftRpcCluster, SendsASnapshotInChunksReadFromTheFile) {
  RpcCluster cluster({1, 2, 3});
  ASSERT_TRUE(cluster.until([&] { return cluster.leaders().size() == 1; }, 80));
  const NodeId leader = cluster.leaders().front();
  ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(leader); }, 40));
  for (int i = 0; i < 20; ++i) {
    ASSERT_TRUE(cluster.replica(leader).node().write("row" + std::to_string(i)).ok());
  }
  ASSERT_TRUE(cluster.until([&] { return cluster.applied_on_all("row19"); }, 40));
  ASSERT_TRUE(test::take_snapshot(cluster.replica(leader).node(), cluster.machine(leader)).ok());

  cluster.add_node(4);
  ASSERT_TRUE(cluster.replica(leader).node().add_learner(4).ok());
  ASSERT_TRUE(cluster.until([&] { return cluster.applied_on_all("row19"); }, 400));
  EXPECT_TRUE(cluster.replica(4).node().snapshot_meta().has_value());
  EXPECT_EQ(cluster.machine(4).data(), cluster.machine(leader).data());
}

}  // namespace
}  // namespace nextfs::raft::rpc
