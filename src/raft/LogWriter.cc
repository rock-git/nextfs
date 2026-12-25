// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#include "raft/LogWriter.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iterator>
#include <utility>

namespace nextfs::raft {
namespace {

constexpr auto kSlowWrite = std::chrono::milliseconds(10);

void must(const Result<void>& result, const char* what) {
  if (!result.ok()) {
    std::fprintf(stderr, "raft: %s failed, exiting\n", what);
    std::_Exit(EXIT_FAILURE);
  }
}

}  // namespace

LogWriter::LogWriter(std::shared_ptr<RaftLogStorage> inner, Durable durable, Adopted adopted)
    : inner_(std::move(inner)),
      durable_(std::move(durable)),
      adopted_(std::move(adopted)),
      thread_([this] { run(); }) {}

LogWriter::~LogWriter() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    stopping_ = true;
  }
  wake_.notify_all();
  thread_.join();
}

void LogWriter::drain() {
  std::unique_lock<std::mutex> lock(mutex_);
  idle_.wait(lock, [this] { return queue_.empty() && !busy_; });
}

void LogWriter::push(Operation operation) {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    queue_.push_back(std::move(operation));
  }
  wake_.notify_one();
}

void LogWriter::run() {
  std::unique_lock<std::mutex> lock(mutex_);
  for (;;) {
    wake_.wait(lock, [this] { return !queue_.empty() || stopping_; });
    if (queue_.empty()) {
      return;
    }
    Operation operation = std::move(queue_.front());
    queue_.pop_front();
    while (!operation.run && !queue_.empty() && !queue_.front().run) {
      std::vector<LogEntry>& more = queue_.front().entries;
      operation.entries.insert(operation.entries.end(), std::make_move_iterator(more.begin()),
                               std::make_move_iterator(more.end()));
      queue_.pop_front();
    }
    busy_ = true;
    lock.unlock();
    if (operation.run) {
      operation.run();
    } else {
      write(operation.entries);
    }
    lock.lock();
    busy_ = false;
    if (queue_.empty()) {
      idle_.notify_all();
    }
  }
}

void LogWriter::write(const std::vector<LogEntry>& entries) {
  const auto started = std::chrono::steady_clock::now();
  must(inner_->append(entries), "log append");
  const auto took = std::chrono::steady_clock::now() - started;
  if (took > kSlowWrite) {
    std::fprintf(stderr, "raft: slow log write: %zu entries in %lld ms\n", entries.size(),
                 static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(took).count()));
  }
  durable_(epoch_, entries.back().id.index);
}

Result<void> LogWriter::append(const std::vector<LogEntry>& entries) {
  if (!entries.empty()) {
    push({{}, entries});
  }
  return Result<void>::success();
}

Result<void> LogWriter::truncate_from(LogIndex index) {
  push({[this, index] {
          must(inner_->truncate_from(index), "log truncate");
          ++epoch_;
          durable_(epoch_, index == 0 ? 0 : index - 1);
        },
        {}});
  return Result<void>::success();
}

Result<void> LogWriter::save_membership(const Membership& membership) {
  push({[this, membership] { must(inner_->save_membership(membership), "membership write"); }, {}});
  return Result<void>::success();
}

Result<void> LogWriter::write_snapshot_chunk(std::uint64_t offset, std::string_view data) {
  push({[this, offset, chunk = std::string(data)] {
          // Not fatal: the adoption fails and the leader starts over.
          (void)inner_->write_snapshot_chunk(offset, chunk);
        },
        {}});
  return Result<void>::success();
}

Result<void> LogWriter::adopt_snapshot(const SnapshotInfo& info, bool received) {
  push({[this, info, received] {
          const Result<void> adopted = inner_->adopt_snapshot(info, received);
          if (!received) {
            must(adopted, "snapshot adoption");
          }
          if (adopted_) {
            adopted_(received, adopted.ok());
          }
        },
        {}});
  return Result<void>::success();
}

Result<void> LogWriter::purge_through(LogIndex index) {
  push({[this, index] { must(inner_->purge_through(index), "log purge"); }, {}});
  return Result<void>::success();
}

Result<void> LogWriter::reset_log(const LogId& prev) {
  push({[this, prev] {
          must(inner_->reset_log(prev), "log reset");
          ++epoch_;
          durable_(epoch_, prev.index);
        },
        {}});
  return Result<void>::success();
}

Result<void> LogWriter::save_vote(const Vote& vote) { return inner_->save_vote(vote); }

Result<std::optional<Vote>> LogWriter::load_vote() {
  drain();
  return inner_->load_vote();
}

Result<std::optional<Membership>> LogWriter::load_membership() {
  drain();
  return inner_->load_membership();
}

Result<LogId> LogWriter::log_start() {
  drain();
  return inner_->log_start();
}

Result<std::optional<SnapshotInfo>> LogWriter::load_snapshot() {
  drain();
  return inner_->load_snapshot();
}

Result<std::vector<LogEntry>> LogWriter::read(LogIndex from, LogIndex to) {
  drain();
  return inner_->read(from, to);
}

}  // namespace nextfs::raft
