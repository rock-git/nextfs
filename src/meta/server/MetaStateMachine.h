#pragma once

#include <cstdint>
#include <deque>
#include <memory>
#include <optional>

#include "meta/core/MetaCore.h"
#include "raft/Node.h"

namespace nextfs::meta {

// Joins "change first, then replicate" to a raft library that applies after commit (section 5).
//
// The leader has already changed the MetaCore when an entry commits, so apply() only checks that the committed
// entry is the one it executed. Everything else is replayed. Invariant: core().version() is a log index.
class MetaStateMachine final : public raft::RaftStateMachine {
 public:
  explicit MetaStateMachine(Config config = {});

  // Fails when this replica diverged: the process has to restart from its snapshot and the committed log.
  raft::Result<void> apply(const raft::LogEntry &entry) override;
  raft::LogIndex last_applied() const override { return applied_; }
  raft::Result<void> install_snapshot(const raft::SnapshotMeta &meta, std::string_view data) override;

  MetaCore &core() { return *core_; }

  // Records an entry the leader is about to write for a change already made in memory.
  void executed(raft::LogId id) { executed_.push_back(id); }
  // Before a leader executes anything: raft writes entries of its own (the blank one, the second half of a
  // membership change), and each takes a version.
  void syncVersion(const raft::RaftNode &node);
  // The id of the entry at core().version(), which is what a copy of memory holds.
  std::optional<raft::LogId> lastExecuted(const raft::RaftNode &node) const;

  // Log payload applied since this process started; what the snapshot trigger counts.
  std::uint64_t appliedBytes() const { return appliedBytes_; }

 private:
  Config config_;
  std::unique_ptr<MetaCore> core_;
  std::deque<raft::LogId> executed_;  // executed, not yet committed
  raft::LogIndex applied_{0};
  std::uint64_t appliedBytes_{0};
};

}  // namespace nextfs::meta
