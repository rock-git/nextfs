// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#pragma once

#include "raft/Engine.h"
#include "raft/Network.h"
#include "raft/StateMachine.h"
#include "raft/Storage.h"

#include <chrono>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace nextfs::raft {

// Runtime around Engine: persists commands, applies committed entries, and
// exchanges RPCs on a MessageBus. Not thread-safe. Drive it with tick() and
// the on_* RPC entry points (the in-process network calls those).
//
// Each node belongs to one Raft group. The engine is unchanged. The node
// stamps its group on every outbound envelope and ignores an inbound envelope
// for any other group before the payload is applied. The default group is 0,
// which is the only group a single-group caller runs.
// The image a caller of RaftNode::begin_snapshot writes.
struct SnapshotFile {
  SnapshotMeta meta;
  UniqueFd file;
};

class RaftNode {
 public:
  // `group` selects this node's Raft group. Existing callers omit it.
  RaftNode(NodeId id,
           Config config,
           std::shared_ptr<RaftLogStorage> storage,
           std::shared_ptr<RaftStateMachine> state_machine,
           MessageBus* bus,
           GroupId group = 0);

  Result<void> initialize(Membership membership);
  Result<LogIndex> write(std::string data);
  // Only the leader starts a voter-set change. The joint entry is appended
  // locally; the uniform target is appended once the joint entry commits.
  // Learners stay in the learner set, except a learner listed in `voters`,
  // who is promoted and leaves that set. The old config keeps its quorum.
  // `quorum` is the new config's election and commit definition; the default
  // is a majority of the new voters. Returns the joint entry's index.
  // An unchanged voter set returns the last index and does not append.
  Result<LogIndex> change_membership(std::vector<NodeId> voters, Quorum quorum = {});
  // Only the leader changes the quorum of the current voter set. One uniform
  // entry is appended when every old election quorum intersects every new
  // commit quorum and the reverse. Otherwise the change is a joint config of
  // the same voters. Returns that entry's index. An unchanged definition
  // returns the last index.
  Result<LogIndex> change_quorum(Quorum quorum);
  // Only the leader changes the learner set. One uniform membership entry is
  // appended; joint consensus is not used. Returns that entry's index.
  Result<LogIndex> add_learner(NodeId learner);
  Result<LogIndex> remove_learner(NodeId learner);
  // Only the leader demotes a voter. Joint consensus removes it from the
  // voter set, and the uniform target adds it as a learner. Returns the
  // joint entry's index.
  Result<LogIndex> demote_voter(NodeId voter);
  // Snapshots are written by the owner, on the side. `begin_snapshot` hands
  // out the description and an empty file for the state through
  // `last_executed`, which must still be this log's entry at that index: an
  // index alone would let a deposed leader store old state under a new term.
  // `Rejected` means it is not, the current snapshot already covers it, or one
  // is already in progress. The index may be uncommitted.
  Result<SnapshotFile> begin_snapshot(LogId last_executed);
  // The file is complete and synced. It takes effect once the index commits
  // with the same id, and is discarded if that entry is replaced first.
  Result<void> finish_snapshot(const SnapshotMeta& meta);
  void abort_snapshot();
  // False once the snapshot of begin_snapshot took effect or was discarded.
  bool snapshot_pending(const SnapshotMeta& meta) const { return pending_ && pending_->info.meta == meta; }
  // From a storage with deferred durability, once adopt_snapshot has run.
  void on_snapshot_adopted(bool received, bool ok);
  std::optional<LogId> log_id(LogIndex index) const { return engine_.log_id(index); }
  // Leader only. Records the current commit index once this term has committed
  // an entry, confirms leadership with a commit quorum of AppendEntries acks,
  // and returns an id. Followers and learners return `NotLeader`. This node
  // does not forward the read to the leader. Poll the id until it is ready.
  // A successful poll consumes the id. `Error::Pending` means the confirmation
  // or the state-machine apply has not finished, and does not consume the id.
  // `NotLeader` means leadership was lost before the read was served; that
  // poll also consumes the id. `Rejected` means the id is unknown, or
  // `max_in_flight_reads` is already full.
  Result<std::uint64_t> linearizable_read();
  Result<LogIndex> poll_linearizable_read(std::uint64_t id);
  // Drops a pending, ready, or aborted read so the id can be reused in the
  // in-flight budget. `Rejected` when the id is unknown.
  Result<void> cancel_read(std::uint64_t id);
  // Leader only. Returns the applied commit index without a new quorum round,
  // and only when the state machine's own cursor already covers that index.
  // The read lease is the vote-rejection lease narrowed to real acks, measured
  // from the request's send tick and capped by each voter's `election_timeout_min`.
  // `LeaseExpired` returns no index and does not fall back to `linearizable_read`.
  // `Rejected` means the lease is valid but this term's commit is not applied
  // yet. Followers and learners return `NotLeader`. A leader that has a
  // transfer in flight returns `Rejected` and does not start a read.
  Result<LogIndex> lease_read();
  // Leader only. Catches `target` up with the existing replication path, then
  // sends TimeoutNow so that voter campaigns immediately. `target` must be a
  // different current voter that can win under the effective membership,
  // including a joint config and a non-default election quorum. A learner, an
  // unknown id, and this node are rejected. The leader does not choose a
  // different node. While the transfer runs, client writes, membership
  // changes, and new read rounds return `Rejected`. Poll until the result is
  // not `Pending`. Success means `target` is the committed leader.
  // `TransferFailed` means the target was not caught up within
  // `election_timeout_min` ticks, or did not become leader within another
  // `election_timeout_min` ticks after TimeoutNow, or another node became
  // leader. A leader that is still in charge then accepts writes again.
  Result<void> transfer_leader(NodeId target);
  Result<void> poll_leader_transfer() const;
  void tick();

  void on_message(const Envelope& message);
  // Manual apply: committed entries reach the state machine only through
  // apply_committed, which stops at `deadline`. Returns true when more remain.
  // Set before initialize(); a restored node has applied its snapshot only.
  void set_manual_apply() { engine_.set_manual_apply(); }
  bool apply_committed(std::chrono::steady_clock::time_point deadline);
  bool ready() const { return !failed_ && engine_.ready(); }
  bool voters_matched(LogIndex index) const { return !failed_ && engine_.voters_matched(index); }
  std::size_t uncommitted_bytes() const { return engine_.uncommitted_bytes(); }
  bool leader_transfer_active() const { return engine_.leader_transfer_active(); }
  // From a storage with deferred durability: see Engine::on_durable.
  void on_durable(std::uint64_t epoch, LogIndex index);

  bool initialized() const { return initialized_; }
  // A failed storage or state-machine command. The node stays inert until it
  // is destroyed and rebuilt from storage.
  bool failed() const { return failed_; }
  NodeId id() const { return id_; }
  GroupId group() const { return group_; }
  const Membership& membership() const { return engine_.membership(); }
  Role role() const { return engine_.role(); }
  Term term() const { return engine_.term(); }
  const Vote& vote() const { return engine_.vote(); }
  std::optional<NodeId> current_leader() const { return engine_.current_leader(); }
  LogIndex commit_index() const { return engine_.commit_index(); }
  LogIndex last_applied() const { return engine_.last_applied(); }
  LogIndex last_log_index() const { return engine_.last_index(); }
  LogIndex first_available_index() const { return engine_.first_available_index(); }
  LogIndex compacted_index() const { return engine_.compacted_index(); }
  std::optional<SnapshotMeta> snapshot_meta() const { return engine_.snapshot_meta(); }
  const std::deque<LogEntry>& log() const { return engine_.log(); }
  std::string debug() const { return engine_.debug(); }

 private:
  void restore_if_present();
  void load_state_machine(const SnapshotMeta& meta, std::uint64_t size);
  // Discards or adopts the pending snapshot as the log and commit index allow.
  void check_snapshot();
  void apply(const StepResult& step);
  // Entry points with no result: a storage failure stays latched in failed_.
  template <typename Fn>
  void guarded(Fn fn) {
    if (failed_ || !initialized_) {
      return;
    }
    try {
      fn();
    } catch (const std::runtime_error&) {
      failed_ = true;
    }
  }
  void flush_reads();
  void publish_read(const Command& command);
  std::size_t tracked_reads() const;
  Result<LogIndex> finish_membership(ProposeResult proposed);
  void send(NodeId to, Payload payload);
  void dispatch(const Envelope& message);

  NodeId id_;
  GroupId group_;
  std::shared_ptr<RaftLogStorage> storage_;
  std::shared_ptr<RaftStateMachine> state_machine_;
  MessageBus* bus_;
  Engine engine_;
  bool initialized_{false};
  bool failed_{false};
  // Ids returned by linearizable_read that are not ready and not aborted.
  std::set<std::uint64_t> outstanding_reads_;
  std::map<std::uint64_t, LogIndex> ready_reads_;
  std::set<std::uint64_t> aborted_reads_;
  // Held until the outermost apply finishes and the state machine cursor
  // covers a ready index. Nested reads started from an apply callback stay here.
  std::vector<Command> deferred_reads_;
  int apply_depth_{0};

  struct PendingSnapshot {
    SnapshotInfo info;
    bool finished{false};
    // Handed to the storage; no longer possible to discard.
    bool adopting{false};
  };
  std::optional<PendingSnapshot> pending_;
  // The current image, shared with the chunks being sent from it.
  std::shared_ptr<const UniqueFd> image_;
  LogIndex image_index_{0};
};

}  // namespace nextfs::raft
