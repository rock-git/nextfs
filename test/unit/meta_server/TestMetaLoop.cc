#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <map>
#include <random>
#include <set>
#include <thread>

#include <unistd.h>

#include "meta/server/MetaLoop.h"
#include "raft/File.h"
#include "test/unit/meta/TestMeta.h"

namespace nextfs::meta {
namespace {

using namespace std::chrono_literals;

struct State {
  raft::Role role{};
  raft::Term term{0};
  std::uint64_t version{0};
  raft::LogIndex applied{0}, lastLog{0}, compacted{0};
  std::vector<raft::NodeId> voters;
  std::string tree;
};

// MetaLoops in one process, each on its own thread, with files under a temporary directory. The network is a
// function call that can be cut.
class Zone {
 public:
  explicit Zone(MetaLoop::Options options = fast(), std::vector<raft::NodeId> ids = {1, 2, 3})
      : options_(std::move(options)),
        voters_(ids) {
    static std::atomic<int> sequence{0};
    root_ = std::filesystem::temp_directory_path() /
            ("metaloop-" + std::to_string(::getpid()) + "-" + std::to_string(sequence++));
    for (const auto id : ids) start(id);
    // A new cluster serves only once its first leader has seen every voter, so faults come after that.
    EXPECT_TRUE(eventually([&] {
      return std::any_of(replicas_.begin(), replicas_.end(),
                         [](const auto &r) { return r.second->loop->info().cluster != 0; });
    }));
  }

  ~Zone() {
    std::vector<raft::NodeId> ids;
    for (const auto &[id, replica] : replicas_) ids.push_back(id);
    for (const auto id : ids) stop(id);
    std::filesystem::remove_all(root_);
  }

  static MetaLoop::Options fast() {
    MetaLoop::Options options;
    options.raft.heartbeat_interval = 2;
    options.raft.election_timeout_min = 20;
    options.raft.election_timeout_max = 40;
    options.tick = 5ms;
    return options;
  }

  void start(raft::NodeId id) {
    auto &replica = replicas_[id];
    replica = std::make_unique<Replica>();
    replica->bus.zone = this;
    auto storage = std::make_shared<raft::FileLogStorage>(dir(id), 4096);
    replica->loop = std::make_unique<MetaLoop>(id, options_, std::move(storage), &replica->bus);
    if (!replica->loop->initialized()) {
      ASSERT_TRUE(replica->loop->initialize(raft::Membership{voters_}).ok());
    }
    {
      std::lock_guard lock(mutex_);
      routes_[id] = replica->loop.get();
    }
    replica->thread = std::thread([replica = replica.get()] {
      replica->code = replica->loop->run();
      replica->done = true;
    });
  }

  // Returns run()'s exit code.
  int stop(raft::NodeId id) {
    {
      std::lock_guard lock(mutex_);
      routes_.erase(id);
    }
    auto &replica = *replicas_.at(id);
    replica.loop->stop();
    replica.thread.join();
    const int code = replica.code;
    replicas_.erase(id);
    return code;
  }

  bool exited(raft::NodeId id) const { return replicas_.at(id)->done; }
  bool running(raft::NodeId id) const { return replicas_.contains(id); }
  MetaLoop &loop(raft::NodeId id) { return *replicas_.at(id)->loop; }
  std::filesystem::path dir(raft::NodeId id) const { return root_ / std::to_string(id); }

  void cut(raft::NodeId id) {
    std::lock_guard lock(mutex_);
    cut_.insert(id);
  }
  void heal() {
    std::lock_guard lock(mutex_);
    cut_.clear();
  }

  std::optional<State> state(raft::NodeId id) {
    if (!running(id)) return std::nullopt;
    auto promise = std::make_shared<std::promise<State>>();
    auto future = promise->get_future();
    loop(id).post([promise](raft::RaftNode &node, MetaCore &core) {
      State state{node.role(),           node.term(),           core.version(),  node.last_applied(),
                  node.last_log_index(), node.compacted_index(), node.membership().voters(), dump(core)};
      promise->set_value(std::move(state));
    });
    while (future.wait_for(1ms) != std::future_status::ready) {
      if (exited(id)) return std::nullopt;
    }
    return future.get();
  }

  template <typename Pred>
  static bool eventually(Pred pred, std::chrono::seconds limit = 10s) {
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (!pred()) {
      if (std::chrono::steady_clock::now() > deadline) return false;
      std::this_thread::sleep_for(2ms);
    }
    return true;
  }

  // A node that is leader, not cut off, and not excluded.
  raft::NodeId leader(raft::NodeId excluded = 0) {
    raft::NodeId found = 0;
    EXPECT_TRUE(eventually([&] {
      raft::Term best = 0;
      for (const auto &[id, replica] : replicas_) {
        if (id == excluded || isCut(id)) continue;
        const auto now = state(id);
        if (now && now->role == raft::Role::Leader && now->term >= best) {
          best = now->term;
          found = id;
        }
      }
      return found != 0;
    }));
    return found;
  }

  std::future<raft::Error> create(raft::NodeId id, const std::string &name) {
    auto promise = std::make_shared<std::promise<raft::Error>>();
    loop(id).submit(
        [name](MetaCore &core, SessionLeases &) {
          Entry entry;
          Context ctx;
          ctx.ts = 100;
          if (const auto st = core.create(ctx, kRootInode, name, kDir, 0755, 022, 0, 0, entry); st != kOk) {
            std::fprintf(stderr, "create %s: status %d\n", name.c_str(), static_cast<int>(st));
          }
          return MetaLoop::Release::kCommitted;
        },
        [promise](raft::Error error) { promise->set_value(error); });
    return promise->get_future();
  }

  // True once the change is committed.
  bool write(raft::NodeId id, const std::string &name) {
    auto future = create(id, name);
    return future.wait_for(10s) == std::future_status::ready && future.get() == raft::Error::Ok;
  }

  // All running replicas hold the same namespace.
  bool converged() {
    return eventually([&] {
      std::optional<State> first;
      for (const auto &[id, replica] : replicas_) {
        const auto now = state(id);
        if (!now || now->applied != now->lastLog) return false;
        if (!first) first = now;
        if (now->tree != first->tree || now->version != first->version) return false;
      }
      return true;
    });
  }

 private:
  struct Bus final : raft::MessageBus {
    Zone *zone{nullptr};
    void send(const raft::Envelope &message) override { zone->route(message); }
  };
  struct Replica {
    Bus bus;
    std::unique_ptr<MetaLoop> loop;
    std::thread thread;
    std::atomic<bool> done{false};
    int code{0};
  };

  bool isCut(raft::NodeId id) {
    std::lock_guard lock(mutex_);
    return cut_.contains(id);
  }

  void route(raft::Envelope message) {
    if (!raft::load_chunk(message)) return;
    std::lock_guard lock(mutex_);
    if (cut_.contains(message.from) || cut_.contains(message.to)) return;
    if (const auto it = routes_.find(message.to); it != routes_.end()) it->second->deliver(std::move(message));
  }

  MetaLoop::Options options_;
  std::vector<raft::NodeId> voters_;
  std::filesystem::path root_;
  std::mutex mutex_;
  std::map<raft::NodeId, MetaLoop *> routes_;
  std::set<raft::NodeId> cut_;
  std::map<raft::NodeId, std::unique_ptr<Replica>> replicas_;
};

bool has(const State &state, const std::string &name) { return state.tree.find("  " + name + " ") != std::string::npos; }

TEST(MetaLoop, ReplicatesWritesAndRefusesThemOnAFollower) {
  Zone zone;
  const auto leader = zone.leader();
  std::vector<std::future<raft::Error>> pending;
  for (int i = 0; i < 500; ++i) pending.push_back(zone.create(leader, "f" + std::to_string(i)));
  for (auto &future : pending) ASSERT_EQ(future.get(), raft::Error::Ok);
  const raft::NodeId follower = leader == 1 ? 2 : 1;
  EXPECT_EQ(zone.create(follower, "nope").get(), raft::Error::NotLeader);
  ASSERT_TRUE(zone.converged());
  EXPECT_TRUE(has(*zone.state(follower), "f499"));
}

TEST(MetaLoop, AFullQueueAnswersBusy) {
  auto options = Zone::fast();
  options.clientQueue = 1;
  Zone zone(options, {1});
  const auto leader = zone.leader();
  std::promise<void> entered, release;
  zone.loop(leader).post([&](raft::RaftNode &, MetaCore &) {
    entered.set_value();
    release.get_future().wait();
  });
  entered.get_future().wait();
  auto first = zone.create(leader, "a");
  EXPECT_EQ(zone.create(leader, "b").get(), raft::Error::Busy);
  release.set_value();
  EXPECT_EQ(first.get(), raft::Error::Ok);
}

// Raft's own entries take versions too, including the one it appends between two requests.
TEST(MetaLoop, VersionStaysTheLogIndexAcrossMembershipChanges) {
  Zone zone;
  const auto leader = zone.leader();
  std::vector<std::future<raft::Error>> pending;
  const auto keep = [&] {
    std::vector<raft::NodeId> two{leader, leader == 1 ? raft::NodeId{2} : raft::NodeId{1}};
    std::sort(two.begin(), two.end());
    return two;
  }();
  for (int i = 0; i < 200; ++i) {
    if (i == 50) zone.loop(leader).post([keep](raft::RaftNode &node, MetaCore &) { (void)node.change_membership(keep); });
    if (i == 120) {
      ASSERT_TRUE(Zone::eventually([&] { return zone.state(leader)->voters == keep; }));
      zone.loop(leader).post([](raft::RaftNode &node, MetaCore &) { (void)node.change_membership({1, 2, 3}); });
    }
    pending.push_back(zone.create(leader, "f" + std::to_string(i)));
    if (i % 10 == 0) std::this_thread::sleep_for(3ms);
  }
  for (auto &future : pending) ASSERT_EQ(future.get(), raft::Error::Ok);
  ASSERT_TRUE(Zone::eventually([&] { return zone.state(leader)->voters == std::vector<raft::NodeId>{1, 2, 3}; }));
  ASSERT_TRUE(zone.converged());
  for (raft::NodeId id : {1, 2, 3}) {
    EXPECT_EQ(zone.state(id)->version, zone.state(id)->lastLog) << id;
    EXPECT_FALSE(zone.exited(id));
  }
}

// A leader that lost its place with a change nobody else has must be rebuilt from disk.
TEST(MetaLoop, ADeposedLeaderExitsAndRestartsWithoutItsChange) {
  Zone zone;
  const auto old = zone.leader();
  ASSERT_TRUE(zone.write(old, "kept"));
  zone.cut(old);
  auto lost = zone.create(old, "lost");
  EXPECT_EQ(lost.get(), raft::Error::NotLeader);
  const auto next = zone.leader(old);
  ASSERT_TRUE(zone.write(next, "won"));
  zone.heal();
  ASSERT_TRUE(Zone::eventually([&] { return zone.exited(old); }));
  EXPECT_EQ(zone.stop(old), 1);
  zone.start(old);
  ASSERT_TRUE(zone.converged());
  const auto state = zone.state(old);
  EXPECT_TRUE(has(*state, "kept"));
  EXPECT_TRUE(has(*state, "won"));
  EXPECT_FALSE(has(*state, "lost"));
}

MetaLoop::Options snapshotting() {
  auto options = Zone::fast();
  options.snapshot.minLogBytes = 2000;
  options.raft.log_retain_bytes = 500;
  options.raft.max_snapshot_chunk = 512;
  return options;
}

// Every replica forks its own snapshots; a restart loads one, and a replica too far behind is sent one.
TEST(MetaLoop, ForksSnapshotsAndCatchesUpFromThem) {
  Zone zone(snapshotting());
  auto leader = zone.leader();
  const raft::NodeId behind = leader == 3 ? 2 : 3;
  zone.cut(behind);
  int files = 0;
  const auto fill = [&] {
    std::vector<std::future<raft::Error>> pending;
    for (int i = 0; i < 100; ++i) pending.push_back(zone.create(leader, "f" + std::to_string(files++)));
    for (auto &future : pending) ASSERT_EQ(future.get(), raft::Error::Ok);
  };
  ASSERT_TRUE(Zone::eventually([&] {
    fill();
    return zone.state(leader)->compacted > 200;
  }));
  zone.heal();
  leader = zone.leader();
  ASSERT_TRUE(zone.converged());
  EXPECT_GT(zone.state(behind)->compacted, 0u);
  EXPECT_TRUE(std::filesystem::exists(zone.dir(behind) / "snapshot.meta"));

  zone.stop(behind);
  zone.start(behind);
  ASSERT_TRUE(zone.converged());
  EXPECT_TRUE(has(*zone.state(behind), "f0"));
  EXPECT_FALSE(std::filesystem::exists(zone.dir(behind) / "metadata.recv"));
}

// Random isolation, restarts and snapshots under load: nothing acknowledged is lost, and the replicas agree.
TEST(MetaLoop, RandomFaultsLoseNoAcknowledgedWrite) {
  Zone zone(snapshotting());
  std::mt19937 rng(12345);
  std::vector<std::pair<std::string, std::future<raft::Error>>> sent;
  int files = 0;
  int restarts = 0;
  for (int round = 0; round < 40; ++round) {
    for (raft::NodeId id : {1, 2, 3}) {
      // A conflict ends the process; whatever supervises it starts it again.
      if (zone.running(id) && zone.exited(id)) {
        ASSERT_EQ(zone.stop(id), 1);
        zone.start(id);
        ++restarts;
      }
    }
    const raft::NodeId victim = 1 + rng() % 3;
    switch (rng() % 4) {
      case 0:
        zone.cut(victim);
        break;
      case 1:
        zone.stop(victim);
        zone.start(victim);
        break;
      default:
        zone.heal();
    }
    for (raft::NodeId id : {1, 2, 3}) {
      for (int i = 0; i < 20; ++i) {
        const auto name = "f" + std::to_string(files++);
        sent.emplace_back(name, zone.create(id, name));
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(rng() % 250));
  }
  zone.heal();
  ASSERT_TRUE(Zone::eventually([&] {
    for (raft::NodeId id : {1, 2, 3}) {
      if (zone.exited(id)) {
        zone.stop(id);
        zone.start(id);
      }
    }
    const auto leader = zone.leader();
    return zone.write(leader, "last" + std::to_string(files++));
  }));
  ASSERT_TRUE(zone.converged());
  const auto state = *zone.state(1);
  int acknowledged = 0;
  for (auto &[name, future] : sent) {
    if (future.wait_for(0ms) == std::future_status::ready && future.get() == raft::Error::Ok) {
      ++acknowledged;
      EXPECT_TRUE(has(state, name)) << name;
    }
  }
  EXPECT_GT(acknowledged, 100);
  EXPECT_GT(state.compacted, 0u);
  std::printf("acknowledged %d of %zu, %d restarts after a conflict, snapshot at %llu\n", acknowledged, sent.size(),
              restarts, static_cast<unsigned long long>(state.compacted));
}

// Submits and waits for the release. Pending: not released within `limit`.
raft::Error submit(MetaLoop &loop, MetaLoop::Request request, std::chrono::milliseconds limit = 10s) {
  auto promise = std::make_shared<std::promise<raft::Error>>();
  auto future = promise->get_future();
  loop.submit(std::move(request), [promise](raft::Error error) { promise->set_value(error); });
  return future.wait_for(limit) == std::future_status::ready ? future.get() : raft::Error::Pending;
}

std::uint32_t openSession(MetaLoop &loop, bool renew = true) {
  auto id = std::make_shared<std::uint32_t>(0);
  EXPECT_EQ(submit(loop,
                   [id, renew](MetaCore &core, SessionLeases &leases) {
                     Context ctx;
                     ctx.ts = 100;
                     EXPECT_EQ(core.openSession(ctx, "volume", true, 0, "test", *id), kOk);
                     if (renew) leases.renew(*id, 0);
                     return MetaLoop::Release::kCommitted;
                   }),
            raft::Error::Ok);
  return *id;
}

bool hasSession(MetaLoop &loop, std::uint32_t id) {
  auto found = std::make_shared<std::promise<bool>>();
  loop.post([found, id](raft::RaftNode &, MetaCore &core) { found->set_value(core.session(id) != nullptr); });
  return found->get_future().get();
}

MetaLoop::Options shortLease() {
  auto options = Zone::fast();
  options.sessionLease = 1500ms;
  return options;
}

TEST(MetaLoop, TheFirstLeaderNamesTheClusterOnceEveryVoterIsThere) {
  Zone zone;
  const auto leader = zone.leader();
  ASSERT_TRUE(zone.write(leader, "a"));
  const auto cluster = zone.loop(leader).info().cluster;
  EXPECT_NE(cluster, 0u);
  EXPECT_EQ(zone.loop(leader).info().leader, leader);
  ASSERT_TRUE(zone.converged());
  for (raft::NodeId id : {1, 2, 3}) {
    ASSERT_TRUE(Zone::eventually([&] { return zone.loop(id).info().cluster == cluster; })) << id;
  }
}

// An answer that rests on an uncommitted change waits for it, whether it succeeded or not.
TEST(MetaLoop, HoldsAnAnswerUntilWhatItSawIsCommitted) {
  Zone zone;
  const auto leader = zone.leader();
  ASSERT_TRUE(zone.write(leader, "a"));
  zone.cut(leader);
  auto unseen = zone.create(leader, "b");
  // Cut off, it is still leader for a moment, and "b" is in memory only.
  auto failed = zone.create(leader, "b");
  EXPECT_EQ(submit(zone.loop(leader),
                   [](MetaCore &, SessionLeases &) { return MetaLoop::Release::kNow; }),
            raft::Error::Ok);
  EXPECT_EQ(failed.get(), raft::Error::NotLeader);
  EXPECT_EQ(unseen.get(), raft::Error::NotLeader);
}

TEST(MetaLoop, ExpiresAnIdleSessionAndKeepsARenewedOne) {
  Zone zone(shortLease());
  const auto leader = zone.leader();
  const auto idle = openSession(zone.loop(leader));
  const auto busy = openSession(zone.loop(leader));
  const auto silent = openSession(zone.loop(leader), false);  // never renewed in this term
  ASSERT_TRUE(Zone::eventually([&] {
    (void)submit(zone.loop(leader), [busy](MetaCore &, SessionLeases &leases) {
      leases.renew(busy, 0);
      return MetaLoop::Release::kNow;
    });
    return !hasSession(zone.loop(leader), idle) && !hasSession(zone.loop(leader), silent);
  }));
  EXPECT_TRUE(hasSession(zone.loop(leader), busy));
  ASSERT_TRUE(zone.converged());
}

// A stalled loop counts no ticks, so it does not wake up to find the sessions expired.
TEST(MetaLoop, AStallAndAFailoverDoNotExpireSessions) {
  Zone zone(shortLease(), {1});
  const auto leader = zone.leader();
  const auto id = openSession(zone.loop(leader));
  zone.loop(leader).post([](raft::RaftNode &, MetaCore &) { std::this_thread::sleep_for(3s); });
  EXPECT_TRUE(hasSession(zone.loop(leader), id));
  std::this_thread::sleep_for(100ms);
  EXPECT_TRUE(hasSession(zone.loop(leader), id));

  // Restarting is a new term: the lease starts over.
  zone.stop(1);
  zone.start(1);
  const auto again = zone.leader();
  ASSERT_TRUE(zone.write(again, "after"));
  EXPECT_TRUE(hasSession(zone.loop(again), id));
  EXPECT_TRUE(Zone::eventually([&] { return !hasSession(zone.loop(again), id); }));
}

}  // namespace
}  // namespace nextfs::meta
