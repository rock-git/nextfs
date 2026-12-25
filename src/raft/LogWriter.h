// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#pragma once

#include "raft/Storage.h"

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace nextfs::raft {

// Runs a RaftLogStorage's writes on one thread, so the caller never waits for
// the disk. Operations run in the order they were queued, adjacent appends
// share one write and one fsync, and a failed write ends the process: after a
// failed fsync the kernel may already have dropped the dirty pages.
//
// The vote is the exception. It is written on the caller's thread, because it
// has to be durable before the vote is sent. Loads wait for the queue to empty.
//
// The queue has no limit of its own: a leader stops taking writes at its
// uncommitted limit, and a follower has one batch in flight.
class LogWriter final : public RaftLogStorage {
 public:
  // Called on the writer thread once everything through `index` is on disk.
  // `epoch` counts the truncations that ran before it.
  using Durable = std::function<void(std::uint64_t epoch, LogIndex index)>;
  // Called on the writer thread once adopt_snapshot has run.
  using Adopted = std::function<void(bool received, bool ok)>;

  LogWriter(std::shared_ptr<RaftLogStorage> inner, Durable durable, Adopted adopted = {});
  // Finishes the queued writes.
  ~LogWriter() override;

  LogWriter(const LogWriter&) = delete;
  LogWriter& operator=(const LogWriter&) = delete;

  // Blocks until every queued operation has finished.
  void drain();

  Result<void> save_vote(const Vote& vote) override;
  Result<std::optional<Vote>> load_vote() override;
  Result<void> save_membership(const Membership& membership) override;
  Result<std::optional<Membership>> load_membership() override;
  // The descriptors below do not touch anything the writer thread changes.
  Result<UniqueFd> create_snapshot() override { return inner_->create_snapshot(); }
  Result<UniqueFd> pending_snapshot() override { return inner_->pending_snapshot(); }
  void discard_snapshot() override { inner_->discard_snapshot(); }
  Result<UniqueFd> open_snapshot(LogIndex index) override { return inner_->open_snapshot(index); }
  Result<void> write_snapshot_chunk(std::uint64_t offset, std::string_view data) override;
  Result<void> adopt_snapshot(const SnapshotInfo& info, bool received) override;
  Result<std::optional<SnapshotInfo>> load_snapshot() override;
  Result<void> purge_through(LogIndex index) override;
  Result<void> reset_log(const LogId& prev) override;
  Result<LogId> log_start() override;
  bool deferred_durability() const override { return true; }
  Result<void> append(const std::vector<LogEntry>& entries) override;
  Result<void> truncate_from(LogIndex index) override;
  Result<std::vector<LogEntry>> read(LogIndex from, LogIndex to) override;

 private:
  struct Operation {
    std::function<void()> run;
    // An append when `run` is empty.
    std::vector<LogEntry> entries;
  };

  void push(Operation operation);
  void run();
  void write(const std::vector<LogEntry>& entries);

  std::shared_ptr<RaftLogStorage> inner_;
  Durable durable_;
  Adopted adopted_;
  // Touched only by the writer thread.
  std::uint64_t epoch_{0};

  std::mutex mutex_;
  std::condition_variable wake_;
  std::condition_variable idle_;
  std::deque<Operation> queue_;
  bool busy_{false};
  bool stopping_{false};
  std::thread thread_;
};

}  // namespace nextfs::raft
