#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <variant>
#include <vector>

#include "meta/server/MetaStateMachine.h"
#include "meta/server/SessionLeases.h"
#include "meta/server/SnapshotSaver.h"
#include "raft/LogWriter.h"
#include "raft/Network.h"
#include "raft/Node.h"

namespace nextfs::meta {

// The single thread that owns a zone's namespace and its raft node (sections 3 and 4). Other threads only hand
// it work: deliver(), submit(), post(), info() and stop() are thread-safe.
class MetaLoop {
 public:
  struct Options {
    raft::Config raft{.heartbeat_interval = 5, .election_timeout_min = 35, .election_timeout_max = 70};
    std::chrono::milliseconds tick{100};
    std::chrono::milliseconds roundBudget{10};  // also the replay budget of a follower
    std::size_t clientQueue{4096};
    std::size_t maxUncommittedBytes{64 << 20};
    std::chrono::milliseconds sessionLease{std::chrono::seconds(600)};
    SnapshotSaver::Options snapshot;
    Config core;
  };
  // `bus` queues what raft sends and `flush` starts sending it, after each round.
  using Flush = std::function<void()>;
  // Ok when the reply may go out; NotLeader, or Busy when the queue is full. After NotLeader the request may
  // or may not have been executed.
  using Done = std::function<void(raft::Error)>;
  // When the reply of a request may go out: at once, or once everything logged so far is committed, so that
  // it cannot rest on a change that is later lost.
  enum class Release { kNow, kCommitted };
  // Runs on the loop thread of a leader that may serve. It reads or changes the namespace.
  using Request = std::function<Release(MetaCore &, SessionLeases &)>;
  // What any replica can say about the cluster.
  struct Info {
    raft::Role role{};
    raft::Term term{0};
    raft::NodeId leader{0};  // 0 when unknown
    // 0 before the first leader has made one. Taken from the log too, committed or not: a replica that just
    // restarted must not tell a newcomer that there is no cluster yet.
    std::uint64_t cluster{0};
    std::vector<raft::NodeId> voters, learners;

    friend bool operator==(const Info &, const Info &) = default;
  };

  // Loads the snapshot and the log; throws when they are damaged.
  MetaLoop(raft::NodeId id, Options options, std::shared_ptr<raft::RaftLogStorage> storage, raft::MessageBus *bus,
           Flush flush = {});

  MetaLoop(const MetaLoop &) = delete;
  MetaLoop &operator=(const MetaLoop &) = delete;

  // Only for a new replica, before run().
  raft::Result<void> initialize(raft::Membership membership);
  bool initialized() const { return node_->initialized(); }

  // Returns after stop() with 0, or with 1 when the process has to restart (section 11).
  int run();
  void stop();

  // A raft message. False when the queue is full.
  bool deliver(raft::Envelope message);
  // `done` runs on the loop thread, or on the caller's when the queue is full.
  void submit(Request request, Done done);
  Info info() const;
  // Runs `fn` on the loop thread whatever the role: membership changes and inspection. Once the loop stops,
  // `fn` is destroyed without running.
  void post(std::function<void(raft::RaftNode &, MetaCore &)> fn);

  static constexpr std::size_t kPeerQueue = 4096;

 private:
  struct Durable {
    std::uint64_t epoch;
    raft::LogIndex index;
  };
  struct Adopted {
    bool received, ok;
  };
  using Post = std::function<void(raft::RaftNode &, MetaCore &)>;
  using Event = std::variant<raft::Envelope, Durable, Adopted, Post>;
  struct Client {
    Request request;
    Done done;
  };
  struct Waiting {
    raft::LogIndex index;
    raft::Term term;
    Done done;
  };

  void push(Event event);
  void round();
  bool mayServe() const;
  void handle(Event event);
  // Runs `request` and writes the log lines it produced. Returns the last index, or 0 when it wrote none.
  void execute(const std::function<void(MetaCore &)> &change);
  void serve(Client client);
  // Before touching the leases.
  void followTerm();
  void publish();
  std::uint64_t knownCluster() const;
  void tick();
  // Completes what committed, and fails what a lost leadership leaves behind.
  void settle();

  raft::NodeId id_;
  Options options_;
  Flush flush_;

  mutable std::mutex mutex_;
  std::condition_variable wake_;
  std::deque<Event> events_;
  std::deque<Client> clients_;
  bool stopping_{false};
  Info info_;

  // Declared after the queues: the writer thread pushes into them until it is destroyed.
  std::shared_ptr<MetaStateMachine> machine_;
  std::shared_ptr<raft::LogWriter> writer_;
  std::unique_ptr<raft::RaftNode> node_;
  std::unique_ptr<SnapshotSaver> saver_;

  std::deque<Waiting> waiting_;
  SessionLeases leases_;
  raft::Term leasesTerm_{0};
  unsigned ticksSinceExpiry_{0};
  std::chrono::steady_clock::time_point nextTick_{};
  bool replayBehind_{false};
  bool broken_{false};  // memory changed and the log does not have it
};

}  // namespace nextfs::meta
