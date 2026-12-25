#include "test/unit/raft/Cluster.h"

#include <gtest/gtest.h>

#include <chrono>
#include <mutex>
#include <random>
#include <thread>

namespace nextfs::raft {
namespace {

// Stands in for a disk: writes take a random time, and after power_off()
// nothing more reaches it. The lock lets the test look while the writer runs.
class FlakyDisk final : public test::ForwardingStorage {
 public:
  Result<void> save_vote(const Vote& vote) override {
    std::lock_guard<std::mutex> lock(mutex_);
    return inner_.save_vote(vote);
  }
  Result<void> save_membership(const Membership& membership) override {
    return write([&] { return inner_.save_membership(membership); });
  }
  Result<std::optional<SnapshotInfo>> load_snapshot() override {
    std::lock_guard<std::mutex> lock(mutex_);
    return inner_.load_snapshot();
  }
  // The memory storage keeps these in members the writer thread also moves.
  Result<UniqueFd> create_snapshot() override {
    std::lock_guard<std::mutex> lock(mutex_);
    return inner_.create_snapshot();
  }
  Result<UniqueFd> pending_snapshot() override {
    std::lock_guard<std::mutex> lock(mutex_);
    return inner_.pending_snapshot();
  }
  void discard_snapshot() override {
    std::lock_guard<std::mutex> lock(mutex_);
    inner_.discard_snapshot();
  }
  Result<UniqueFd> open_snapshot(LogIndex index) override {
    std::lock_guard<std::mutex> lock(mutex_);
    return inner_.open_snapshot(index);
  }
  Result<void> write_snapshot_chunk(std::uint64_t offset, std::string_view data) override {
    return write([&] { return inner_.write_snapshot_chunk(offset, data); });
  }
  Result<void> adopt_snapshot(const SnapshotInfo& info, bool received) override {
    return write([&] { return inner_.adopt_snapshot(info, received); });
  }
  Result<void> purge_through(LogIndex index) override {
    return write([&] { return inner_.purge_through(index); });
  }
  Result<void> reset_log(const LogId& prev) override {
    return write([&] { return inner_.reset_log(prev); });
  }
  Result<void> append(const std::vector<LogEntry>& entries) override {
    return write([&] { return inner_.append(entries); });
  }
  Result<void> truncate_from(LogIndex index) override {
    return write([&] { return inner_.truncate_from(index); });
  }
  Result<std::vector<LogEntry>> read(LogIndex from, LogIndex to) override {
    std::lock_guard<std::mutex> lock(mutex_);
    return inner_.read(from, to);
  }

  void power_off() {
    std::lock_guard<std::mutex> lock(mutex_);
    off_ = true;
  }
  void power_on() { off_ = false; }

 private:
  template <typename Fn>
  Result<void> write(Fn fn) {
    std::this_thread::sleep_for(std::chrono::microseconds(rng_() % 300));
    std::lock_guard<std::mutex> lock(mutex_);
    return off_ ? Result<void>::success() : fn();
  }

  std::mutex mutex_;
  std::mt19937 rng_{7};
  bool off_{false};
};

LogEntry app(Term term, LogIndex index, std::string data) {
  return {{term, 1, index}, EntryKind::Application, std::move(data)};
}

TEST(LogWriter, ReportsEachDurableIndexWithItsEpoch) {
  auto disk = std::make_shared<FlakyDisk>();
  std::mutex mutex;
  std::vector<std::pair<std::uint64_t, LogIndex>> reports;
  {
    LogWriter writer(disk, [&](std::uint64_t epoch, LogIndex index) {
      std::lock_guard<std::mutex> lock(mutex);
      reports.emplace_back(epoch, index);
    });
    ASSERT_TRUE(writer.append({app(1, 1, "a"), app(1, 2, "b")}).ok());
    ASSERT_TRUE(writer.append({app(1, 3, "c")}).ok());
    ASSERT_TRUE(writer.truncate_from(2).ok());
    ASSERT_TRUE(writer.append({app(2, 2, "B")}).ok());
    const auto read = writer.read(1, 10);
    ASSERT_EQ(read.value().size(), 2u);
    EXPECT_EQ(read.value()[1].data, "B");
  }
  ASSERT_GE(reports.size(), 3u);
  EXPECT_EQ(reports.back(), (std::pair<std::uint64_t, LogIndex>{1, 2}));
  for (const auto& [epoch, index] : reports) {
    EXPECT_LE(index, epoch == 0 ? 3u : 2u);
  }
}

// A report for a write that a later truncation undid must not count.
TEST(LogWriter, EngineIgnoresAReportFromBeforeATruncation) {
  Config config;
  Engine follower(2, config);
  follower.set_deferred_durability();
  follower.recover(Membership{{1, 2, 3}}, Vote{}, {});

  AppendEntriesRequest request;
  request.vote = Vote{{1, 1}, true};
  request.entries = {app(1, 1, "a"), app(1, 2, "old")};
  EXPECT_TRUE(follower.on_append(request).deferred);

  request.vote = Vote{{2, 3}, true};
  request.prev_log_id = LogId{1, 1, 1};
  request.entries = {LogEntry{{2, 3, 2}, EntryKind::Application, "new"}};
  EXPECT_TRUE(follower.on_append(request).deferred);

  EXPECT_TRUE(follower.on_durable(0, 2).outbound.empty());
  EXPECT_EQ(follower.durable_index(), 0u);
  EXPECT_TRUE(follower.on_durable(1, 1).outbound.empty());
  const StepResult done = follower.on_durable(1, 2);
  ASSERT_EQ(done.outbound.size(), 1u);
  EXPECT_EQ(done.outbound[0].to, 3u);
  EXPECT_EQ(std::get<AppendEntriesResponse>(done.outbound[0].payload).match_index, 2u);
}

// Three nodes, each with its own writer thread, under random partitions,
// snapshots and power failures. Whatever a follower acknowledges is already on
// its disk, and no committed write is ever lost.
TEST(LogWriter, AcknowledgedEntriesSurvivePowerLoss) {
  struct Peer {
    std::shared_ptr<FlakyDisk> disk = std::make_shared<FlakyDisk>();
    std::shared_ptr<MemoryStateMachine> machine;
    std::shared_ptr<LogWriter> writer;
    std::unique_ptr<RaftNode> node;
    std::mutex mutex;
    std::vector<std::pair<std::uint64_t, LogIndex>> durable;
    std::vector<std::pair<bool, bool>> adopted;
  };
  struct Bus final : MessageBus {
    std::map<NodeId, Peer>* peers;
    std::deque<Envelope> queue;
    void send(const Envelope& message) override {
      if (const auto* reply = std::get_if<AppendEntriesResponse>(&message.payload); reply && reply->success) {
        FlakyDisk& disk = *peers->at(message.from).disk;
        const auto stored = disk.read(reply->match_index, reply->match_index);
        const auto image = disk.load_snapshot();
        const bool covered = image.value() && image.value()->meta.last_included.index >= reply->match_index;
        EXPECT_TRUE(reply->match_index == 0 || covered || !stored.value().empty())
            << "node " << message.from << " acknowledged " << reply->match_index << " before storing it";
      }
      queue.push_back(message);
      if (!load_chunk(queue.back())) {
        queue.pop_back();
      }
    }
  };
  std::map<NodeId, Peer> peers;
  Bus bus;
  bus.peers = &peers;

  const auto start = [&](NodeId id) {
    Peer& peer = peers[id];
    peer.disk->power_on();
    peer.machine = std::make_shared<MemoryStateMachine>();
    peer.writer = std::make_shared<LogWriter>(
        peer.disk,
        [&peer](std::uint64_t epoch, LogIndex index) {
          std::lock_guard<std::mutex> lock(peer.mutex);
          peer.durable.emplace_back(epoch, index);
        },
        [&peer](bool received, bool ok) {
          std::lock_guard<std::mutex> lock(peer.mutex);
          peer.adopted.emplace_back(received, ok);
        });
    Config config;
    config.log_retain_bytes = 500;
    config.max_snapshot_chunk = 64;
    config.election_timeout_min = 10;
    config.election_timeout_max = 20;
    peer.node = std::make_unique<RaftNode>(id, config, peer.writer, peer.machine, &bus);
  };
  for (NodeId id : {1, 2, 3}) {
    start(id);
    ASSERT_TRUE(peers[id].node->initialize(Membership{{1, 2, 3}}).ok());
  }

  std::mt19937 rng(1);
  std::map<LogIndex, std::string> written;  // index -> data, on whoever was leader
  std::set<std::string> committed;
  NodeId cut_off = 0;
  const auto step = [&] {
    for (auto& [id, peer] : peers) {
      peer.node->tick();
      std::vector<std::pair<std::uint64_t, LogIndex>> durable;
      std::vector<std::pair<bool, bool>> adopted;
      {
        std::lock_guard<std::mutex> lock(peer.mutex);
        durable.swap(peer.durable);
        adopted.swap(peer.adopted);
      }
      for (const auto& [epoch, index] : durable) {
        peer.node->on_durable(epoch, index);
      }
      for (const auto& [received, ok] : adopted) {
        peer.node->on_snapshot_adopted(received, ok);
      }
      EXPECT_FALSE(peer.node->failed()) << "node " << id;
    }
    for (std::size_t n = bus.queue.size(); n > 0; --n) {
      const Envelope message = bus.queue.front();
      bus.queue.pop_front();
      if (message.from != cut_off && message.to != cut_off) {
        peers.at(message.to).node->on_message(message);
      }
    }
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  };

  int sequence = 0;
  for (int round = 0; round < 3000; ++round) {
    step();
    for (auto& [id, peer] : peers) {
      for (const std::string& row : peer.machine->data()) {
        committed.insert(row);
      }
      if (peer.node->role() == Role::Leader && rng() % 4 == 0) {
        ASSERT_TRUE(peer.node->write("w" + std::to_string(++sequence)).ok());
      }
      if (rng() % 100 == 0) {
        (void)test::take_snapshot(*peer.node, *peer.machine);
      }
    }
    if (rng() % 200 == 0) {
      cut_off = rng() % 4;  // 0 heals
    }
    if (rng() % 300 == 0) {
      const NodeId victim = 1 + rng() % 3;
      Peer& peer = peers[victim];
      peer.disk->power_off();
      peer.node.reset();
      peer.writer.reset();
      peer.durable.clear();
      peer.adopted.clear();
      std::erase_if(bus.queue, [victim](const Envelope& m) { return m.from == victim || m.to == victim; });
      start(victim);
    }
  }
  cut_off = 0;
  for (int round = 0; round < 300; ++round) {
    step();
  }
  ASSERT_GT(committed.size(), 100u);
  EXPECT_TRUE(peers[1].node->snapshot_meta().has_value());
  const std::vector<std::string>& rows = peers[1].machine->data();
  for (auto& [id, peer] : peers) {
    EXPECT_EQ(peer.machine->data(), rows) << "node " << id;
  }
  const std::set<std::string> survived(rows.begin(), rows.end());
  for (const std::string& row : committed) {
    EXPECT_TRUE(survived.contains(row)) << row;
  }
  for (auto& [id, peer] : peers) {
    peer.node.reset();
    peer.writer.reset();
  }
}

}  // namespace
}  // namespace nextfs::raft
