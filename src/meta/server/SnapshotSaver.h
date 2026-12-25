#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

#include <sys/types.h>

#include "meta/server/MetaStateMachine.h"
#include "raft/Node.h"

namespace nextfs::meta {

// Writes metadata snapshots in a forked child (section 8), so the main loop keeps serving. Single-threaded:
// only the main loop calls it.
class SnapshotSaver {
 public:
  struct Options {
    std::uint64_t minLogBytes{64 << 20};  // and at least a fifth of the last snapshot
    std::chrono::seconds interval{std::chrono::hours(24)};
    unsigned minFreeMemoryPercent{15};  // of this process's resident size
  };
  using Clock = std::chrono::steady_clock;

  // `lastSize` is the size of the snapshot on disk, 0 if none. `seed` spreads the replicas' triggers apart.
  SnapshotSaver(Options options, std::uint64_t lastSize, std::uint64_t seed);
  // Kills a child still running.
  ~SnapshotSaver();
  SnapshotSaver(const SnapshotSaver &) = delete;
  SnapshotSaver &operator=(const SnapshotSaver &) = delete;

  // Once per loop round: reaps the child, and starts one when due.
  void poll(raft::RaftNode &node, MetaStateMachine &machine);
  bool running() const { return child_ > 0; }

 private:
  void reap(raft::RaftNode &node);
  void start(raft::RaftNode &node, MetaStateMachine &machine);
  void killChild();

  Options options_;
  double factor_;  // 1.0 to 1.5, so replicas do not all fork at once
  std::uint64_t lastSize_;
  std::uint64_t bytesAtLast_{0};
  Clock::time_point lastTime_;
  Clock::time_point retryAt_{};

  pid_t child_{-1};
  raft::SnapshotMeta meta_;
  raft::UniqueFd file_;
  Clock::time_point started_{};
  Clock::duration forkTook_{};
  std::uint64_t seenSize_{0};
  Clock::time_point grewAt_{};
};

}  // namespace nextfs::meta
