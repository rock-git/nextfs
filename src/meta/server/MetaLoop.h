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

#include "meta/server/MetaStateMachine.h"
#include "meta/server/SnapshotSaver.h"
#include "raft/LogWriter.h"
#include "raft/Network.h"
#include "raft/Node.h"

namespace nextfs::meta {

// The single thread that owns a zone's namespace and its raft node (sections 3 and 4). Other threads only hand
// it work: deliver(), submit(), post() and stop() are thread-safe.
class MetaLoop {
 public:
  struct Options {
    raft::Config raft{.heartbeat_interval = 5, .election_timeout_min = 35, .election_timeout_max = 70};
    std::chrono::milliseconds tick{100};
    std::chrono::milliseconds roundBudget{10};  // also the replay budget of a follower
    std::size_t clientQueue{4096};
    std::size_t maxUncommittedBytes{64 << 20};
    SnapshotSaver::Options snapshot;
    Config core;
  };
  // `bus` queues what raft sends and `flush` starts sending it, after each round.
  using Flush = std::function<void()>;
  // kOk once the change is committed; kNotLeader, or kBusy when the queue is full.
  using Done = std::function<void(raft::Error)>;
  // Runs on the loop thread of a leader that may serve. It reads or changes the namespace.
  using Request = std::function<void(MetaCore &)>;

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
  // Runs `fn` on the loop thread whatever the role: membership changes and inspection.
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
  raft::LogIndex execute(const Request &request);
  void serve(Client client);
  void tick();
  // Completes what committed, and fails what a lost leadership leaves behind.
  void settle();

  raft::NodeId id_;
  Options options_;
  Flush flush_;

  std::mutex mutex_;
  std::condition_variable wake_;
  std::deque<Event> events_;
  std::deque<Client> clients_;
  bool stopping_{false};

  // Declared after the queues: the writer thread pushes into them until it is destroyed.
  std::shared_ptr<MetaStateMachine> machine_;
  std::shared_ptr<raft::LogWriter> writer_;
  std::unique_ptr<raft::RaftNode> node_;
  std::unique_ptr<SnapshotSaver> saver_;

  std::deque<Waiting> waiting_;
  std::chrono::steady_clock::time_point nextTick_{};
  bool replayBehind_{false};
  bool broken_{false};  // memory changed and the log does not have it
};

}  // namespace nextfs::meta
