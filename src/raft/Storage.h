// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#pragma once

#include "raft/Error.h"
#include "raft/Fd.h"
#include "raft/Types.h"

#include <cstdint>
#include <optional>
#include <string_view>
#include <vector>

namespace nextfs::raft {

// Persistent Raft log and hard state for one Raft group.
//
// One instance is one group's vote, membership, log, and snapshot. A second
// group needs its own instance. `FileLogStorage::open_group` puts each group
// in its own directory, and `MemoryGroupStore` holds one `MemoryLogStorage`
// per group. Records from two groups never share a log file.
//
// Persists the vote, the membership (voter configs, their quorums, and
// learners), the log, and at most one snapshot of applied state. A default
// majority quorum is stored in the existing voter and learner encodings. The
// commit index is not persisted past that snapshot: after a restart the node
// is a follower and a leader re-commits the suffix.
//
// A snapshot is a file the protocol never parses, plus its description. It is
// written on the side, by this node (`create_snapshot`) or from a leader's
// chunks (`write_snapshot_chunk`), and replaces the current one only in
// `adopt_snapshot`, which is crash-atomic. The log is trimmed separately:
// entries below the snapshot may be kept so a follower that is only a little
// behind does not need the whole image.
class RaftLogStorage {
 public:
  virtual ~RaftLogStorage() = default;

  virtual Result<void> save_vote(const Vote& vote) = 0;
  virtual Result<std::optional<Vote>> load_vote() = 0;

  virtual Result<void> save_membership(const Membership& membership) = 0;
  virtual Result<std::optional<Membership>> load_membership() = 0;

  // An empty temporary file for the image this node is about to write.
  virtual Result<UniqueFd> create_snapshot() = 0;
  // Another descriptor on that file, to size it.
  virtual Result<UniqueFd> pending_snapshot() = 0;
  // Removes that file.
  virtual void discard_snapshot() = 0;
  // One chunk of an image being received, in order. Offset 0 starts over. A
  // failure makes the later adopt_snapshot fail.
  virtual Result<void> write_snapshot_chunk(std::uint64_t offset, std::string_view data) = 0;
  // Makes the file of create_snapshot (`received` false) or of the received
  // chunks the current snapshot. `info.size` must match the file.
  virtual Result<void> adopt_snapshot(const SnapshotInfo& info, bool received) = 0;
  virtual Result<std::optional<SnapshotInfo>> load_snapshot() = 0;
  // The image of the snapshot at `index`, for reading.
  virtual Result<UniqueFd> open_snapshot(LogIndex index) = 0;

  // Drops stored entries at or below `index`, which the current snapshot
  // covers. An implementation that drops whole files may keep more of them.
  virtual Result<void> purge_through(LogIndex index) = 0;
  // Drops every stored entry; the next one appended is `prev.index + 1`.
  virtual Result<void> reset_log(const LogId& prev) = 0;
  // The entry before the first stored one. Index 0 when nothing was dropped.
  virtual Result<LogId> log_start() = 0;

  // True when append() and truncate_from() return before the disk has them.
  // The owner then reports progress to RaftNode::on_durable.
  virtual bool deferred_durability() const { return false; }
  virtual Result<void> append(const std::vector<LogEntry>& entries) = 0;
  // Deletes the suffix from `index` (inclusive; 0 is everything). Fails when
  // the snapshot covers `index`.
  virtual Result<void> truncate_from(LogIndex index) = 0;
  // Inclusive range. An empty range returns an empty vector.
  virtual Result<std::vector<LogEntry>> read(LogIndex from, LogIndex to) = 0;
};

}  // namespace nextfs::raft
