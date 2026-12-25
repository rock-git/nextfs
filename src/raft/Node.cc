// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#include "raft/Node.h"

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>

#include <sys/mman.h>
#include <sys/stat.h>

namespace nextfs::raft {
namespace {

template <typename T>
T check(Result<T> result) {
  if (!result.ok()) {
    throw std::runtime_error(std::string("raft storage error: ") + to_string(result.error()));
  }
  return std::move(result).value();
}

void check(Result<void> result) {
  if (!result.ok()) {
    throw std::runtime_error(std::string("raft storage error: ") + to_string(result.error()));
  }
}

}  // namespace

RaftNode::RaftNode(NodeId id,
                   Config config,
                   std::shared_ptr<RaftLogStorage> storage,
                   std::shared_ptr<RaftStateMachine> state_machine,
                   MessageBus* bus,
                   GroupId group)
    : id_(id),
      group_(group),
      storage_(std::move(storage)),
      state_machine_(std::move(state_machine)),
      bus_(bus),
      engine_(id, std::move(config)) {
  if (storage_->deferred_durability()) {
    engine_.set_deferred_durability();
  }
  restore_if_present();
}

namespace {

bool membership_ok(const Membership& membership, NodeId self) {
  // The first config is uniform. This process may be absent from it, or be a
  // learner, so it can catch up before a membership entry adds it as a voter.
  // Id 0 stays reserved for voters and learners. A node is never both.
  if (self == 0 || membership.empty() || membership.is_joint() ||
      membership.learners_overlap_voters() || !membership.quorums_intersect()) {
    return false;
  }
  for (NodeId voter : membership.voters()) {
    if (voter == 0) {
      return false;
    }
  }
  for (NodeId learner : membership.learners()) {
    if (learner == 0) {
      return false;
    }
  }
  return true;
}

bool voter_ids_ok(const std::vector<NodeId>& voters) {
  if (voters.empty()) {
    return false;
  }
  for (NodeId id : voters) {
    if (id == 0) {
      return false;
    }
  }
  return true;
}

}  // namespace

Result<void> RaftNode::initialize(Membership membership) {
  if (failed_) {
    return Result<void>::failure(Error::Storage);
  }
  if (initialized_) {
    return Result<void>::failure(Error::AlreadyInitialized);
  }
  if (!membership_ok(membership, id_)) {
    return Result<void>::failure(Error::InvalidMembership);
  }
  try {
    check(storage_->save_membership(membership));
    check(storage_->save_vote(Vote{}));
    apply(engine_.recover(std::move(membership), Vote{}, {}, state_machine_->last_applied()));
  } catch (const std::runtime_error&) {
    failed_ = true;
    return Result<void>::failure(Error::Storage);
  }
  initialized_ = true;
  return Result<void>::success();
}

Result<LogIndex> RaftNode::write(std::string data) {
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<LogIndex>::failure(Error::NotInitialized);
  }
  if (role() != Role::Leader) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  if (engine_.leader_transfer_active()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  ProposeResult proposed = engine_.propose(std::move(data));
  if (!proposed.accepted) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  try {
    apply(proposed.step);
  } catch (const std::runtime_error&) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  return Result<LogIndex>::success(proposed.index);
}

Result<LogIndex> RaftNode::change_membership(std::vector<NodeId> voters, Quorum quorum) {
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<LogIndex>::failure(Error::NotInitialized);
  }
  if (role() != Role::Leader) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  if (engine_.leader_transfer_active()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  std::vector<NodeId> unique = voters;
  std::sort(unique.begin(), unique.end());
  unique.erase(std::unique(unique.begin(), unique.end()), unique.end());
  if (!voter_ids_ok(unique) || !normalize_quorum(unique.size(), quorum)) {
    return Result<LogIndex>::failure(Error::InvalidMembership);
  }
  if (engine_.membership_changing()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  return finish_membership(engine_.change_membership(std::move(voters), quorum));
}

Result<LogIndex> RaftNode::change_quorum(Quorum quorum) {
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<LogIndex>::failure(Error::NotInitialized);
  }
  if (role() != Role::Leader) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  if (engine_.leader_transfer_active()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  // An in-flight change is retryable. Report it before rejecting the
  // definition, including while the current config is still joint.
  if (engine_.membership_changing()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  if (membership().empty() || !normalize_quorum(membership().voters().size(), quorum)) {
    return Result<LogIndex>::failure(Error::InvalidMembership);
  }
  return finish_membership(engine_.change_quorum(quorum));
}

Result<LogIndex> RaftNode::finish_membership(ProposeResult proposed) {
  if (!proposed.accepted) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  try {
    apply(proposed.step);
  } catch (const std::runtime_error&) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  return Result<LogIndex>::success(proposed.index);
}

Result<LogIndex> RaftNode::add_learner(NodeId learner) {
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<LogIndex>::failure(Error::NotInitialized);
  }
  if (role() != Role::Leader) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  if (engine_.leader_transfer_active()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  if (learner == 0 || membership().contains(learner) || membership().is_learner(learner)) {
    return Result<LogIndex>::failure(Error::InvalidMembership);
  }
  if (engine_.membership_changing()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  return finish_membership(engine_.add_learner(learner));
}

Result<LogIndex> RaftNode::remove_learner(NodeId learner) {
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<LogIndex>::failure(Error::NotInitialized);
  }
  if (role() != Role::Leader) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  if (engine_.leader_transfer_active()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  if (!membership().is_learner(learner)) {
    return Result<LogIndex>::failure(Error::InvalidMembership);
  }
  if (engine_.membership_changing()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  return finish_membership(engine_.remove_learner(learner));
}

Result<LogIndex> RaftNode::demote_voter(NodeId voter) {
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<LogIndex>::failure(Error::NotInitialized);
  }
  if (role() != Role::Leader) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  if (engine_.leader_transfer_active()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  if (voter == 0 || !membership().contains(voter) || membership().voters().size() < 2) {
    return Result<LogIndex>::failure(Error::InvalidMembership);
  }
  if (engine_.membership_changing()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  const Quorum current = membership().config_quorum(0);
  if (!current.is_default() &&
      !normalize_quorum(membership().voters().size() - 1, current)) {
    return Result<LogIndex>::failure(Error::InvalidMembership);
  }
  return finish_membership(engine_.demote_voter(voter));
}

Result<std::uint64_t> RaftNode::linearizable_read() {
  if (failed_) {
    return Result<std::uint64_t>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<std::uint64_t>::failure(Error::NotInitialized);
  }
  if (role() != Role::Leader) {
    return Result<std::uint64_t>::failure(Error::NotLeader);
  }
  if (engine_.leader_transfer_active()) {
    return Result<std::uint64_t>::failure(Error::Rejected);
  }
  if (tracked_reads() >= engine_.max_in_flight_reads()) {
    return Result<std::uint64_t>::failure(Error::Rejected);
  }
  const ReadStart started = engine_.begin_linearizable_read();
  if (!started.accepted) {
    return Result<std::uint64_t>::failure(started.capped ? Error::Rejected : Error::NotLeader);
  }
  outstanding_reads_.insert(started.id);
  try {
    apply(started.step);
  } catch (const std::runtime_error&) {
    return Result<std::uint64_t>::failure(Error::Storage);
  }
  if (failed_) {
    return Result<std::uint64_t>::failure(Error::Storage);
  }
  return Result<std::uint64_t>::success(started.id);
}

Result<LogIndex> RaftNode::lease_read() {
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<LogIndex>::failure(Error::NotInitialized);
  }
  if (engine_.leader_transfer_active()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  const Result<LogIndex> result = engine_.lease_read();
  if (!result.ok()) {
    return result;
  }
  // The engine cursor moves before apply callbacks run. Trust the state
  // machine's own cursor, which is still behind inside that callback.
  if (state_machine_ == nullptr || state_machine_->last_applied() < result.value()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  return result;
}

Result<void> RaftNode::transfer_leader(NodeId target) {
  if (failed_) {
    return Result<void>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<void>::failure(Error::NotInitialized);
  }
  if (role() != Role::Leader) {
    return Result<void>::failure(Error::NotLeader);
  }
  const TransferStart started = engine_.begin_transfer(target);
  if (!started.accepted) {
    return Result<void>::failure(Error::Rejected);
  }
  try {
    apply(started.step);
  } catch (const std::runtime_error&) {
    return Result<void>::failure(Error::Storage);
  }
  if (failed_) {
    return Result<void>::failure(Error::Storage);
  }
  return Result<void>::success();
}

Result<void> RaftNode::poll_leader_transfer() const {
  if (failed_) {
    return Result<void>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<void>::failure(Error::NotInitialized);
  }
  return engine_.poll_transfer();
}

Result<void> RaftNode::cancel_read(std::uint64_t id) {
  if (failed_) {
    return Result<void>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<void>::failure(Error::NotInitialized);
  }
  const bool in_engine = engine_.cancel_linearizable_read(id);
  const bool outstanding = outstanding_reads_.erase(id) != 0;
  const bool ready = ready_reads_.erase(id) != 0;
  const bool aborted = aborted_reads_.erase(id) != 0;
  std::vector<Command> kept;
  kept.reserve(deferred_reads_.size());
  bool deferred = false;
  for (const Command& command : deferred_reads_) {
    if (command.read_id == id) {
      deferred = true;
      continue;
    }
    kept.push_back(command);
  }
  deferred_reads_.swap(kept);
  if (!in_engine && !outstanding && !ready && !aborted && !deferred) {
    return Result<void>::failure(Error::Rejected);
  }
  return Result<void>::success();
}

Result<LogIndex> RaftNode::poll_linearizable_read(std::uint64_t id) {
  if (failed_) {
    return Result<LogIndex>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<LogIndex>::failure(Error::NotInitialized);
  }
  const auto ready = ready_reads_.find(id);
  if (ready != ready_reads_.end()) {
    const LogIndex index = ready->second;
    ready_reads_.erase(ready);
    return Result<LogIndex>::success(index);
  }
  if (aborted_reads_.erase(id) != 0) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  if (outstanding_reads_.find(id) != outstanding_reads_.end()) {
    return Result<LogIndex>::failure(Error::Pending);
  }
  if (role() != Role::Leader) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  return Result<LogIndex>::failure(Error::Rejected);
}

Result<SnapshotFile> RaftNode::begin_snapshot(LogId last_executed) {
  if (failed_) {
    return Result<SnapshotFile>::failure(Error::Storage);
  }
  if (!initialized_) {
    return Result<SnapshotFile>::failure(Error::NotInitialized);
  }
  if (pending_ || engine_.installing() || last_executed.index <= engine_.compacted_index() ||
      engine_.log_id(last_executed.index) != last_executed) {
    return Result<SnapshotFile>::failure(Error::Rejected);
  }
  Result<UniqueFd> file = storage_->create_snapshot();
  if (!file.ok()) {
    return Result<SnapshotFile>::failure(file.error());
  }
  SnapshotFile out;
  out.meta.last_included = last_executed;
  out.meta.membership = engine_.membership_at(last_executed.index);
  out.meta.snapshot_id = snapshot_id_from(last_executed);
  out.file = std::move(file).value();
  pending_ = PendingSnapshot{SnapshotInfo{out.meta, 0}};
  return Result<SnapshotFile>::success(std::move(out));
}

Result<void> RaftNode::finish_snapshot(const SnapshotMeta& meta) {
  if (failed_) {
    return Result<void>::failure(Error::Storage);
  }
  if (!snapshot_pending(meta) || pending_->finished) {
    return Result<void>::failure(Error::Rejected);
  }
  // The owner wrote through its own descriptor, so ask the file for its size.
  Result<UniqueFd> file = storage_->pending_snapshot();
  struct stat st {};
  if (!file.ok() || ::fstat(file.value().get(), &st) != 0) {
    abort_snapshot();
    return Result<void>::failure(Error::Storage);
  }
  pending_->info.size = static_cast<std::uint64_t>(st.st_size);
  pending_->finished = true;
  guarded([this] { check_snapshot(); });
  return failed_ ? Result<void>::failure(Error::Storage) : Result<void>::success();
}

void RaftNode::abort_snapshot() {
  if (pending_ && !pending_->adopting) {
    storage_->discard_snapshot();
    pending_.reset();
  }
}

void RaftNode::check_snapshot() {
  if (!pending_ || pending_->adopting) {
    return;
  }
  const LogId id = pending_->info.meta.last_included;
  // A newer image was installed, or the entry was truncated or replaced.
  if (engine_.compacted_index() >= id.index || engine_.log_id(id.index) != id) {
    abort_snapshot();
    return;
  }
  if (!pending_->finished || engine_.commit_index() < id.index) {
    return;
  }
  pending_->adopting = true;
  check(storage_->adopt_snapshot(pending_->info, false));
  if (!storage_->deferred_durability()) {
    on_snapshot_adopted(false, true);
  }
}

void RaftNode::on_snapshot_adopted(bool received, bool ok) {
  guarded([&] {
    if (received) {
      const std::optional<SnapshotInfo> installing = engine_.installing();
      if (ok && installing) {
        load_state_machine(installing->meta, installing->size);
      }
      apply(engine_.on_install_adopted(ok));
    } else if (pending_) {
      SnapshotInfo info = std::move(pending_->info);
      pending_.reset();
      apply(engine_.on_local_snapshot(std::move(info)));
    }
  });
}

void RaftNode::load_state_machine(const SnapshotMeta& meta, std::uint64_t size) {
  const UniqueFd file = check(storage_->open_snapshot(meta.last_included.index));
  void* data = size == 0 ? nullptr : ::mmap(nullptr, size, PROT_READ, MAP_PRIVATE, file.get(), 0);
  if (data == MAP_FAILED) {
    check(Result<void>::failure(Error::Storage));
  }
  const Result<void> loaded =
      state_machine_->install_snapshot(meta, std::string_view(static_cast<const char*>(data), size));
  if (data != nullptr) {
    ::munmap(data, size);
  }
  check(loaded);
}

void RaftNode::tick() {
  guarded([this] { apply(engine_.on_tick()); });
}

void RaftNode::on_message(const Envelope& message) {
  // A payload for another group is not a stale term or a conflicting log.
  // Drop it before the engine can vote, append, or install a snapshot.
  if (message.group != group_) {
    return;
  }
  guarded([&] { dispatch(message); });
}

bool RaftNode::apply_committed(std::chrono::steady_clock::time_point deadline) {
  const auto behind = [this] { return !failed_ && engine_.last_applied() < engine_.commit_index(); };
  while (behind()) {
    guarded([this] { apply(engine_.take_applies(16)); });
    if (std::chrono::steady_clock::now() >= deadline) {
      break;
    }
  }
  return behind();
}

void RaftNode::on_durable(std::uint64_t epoch, LogIndex index) {
  guarded([&] { apply(engine_.on_durable(epoch, index)); });
}

void RaftNode::restore_if_present() {
  auto membership = check(storage_->load_membership());
  if (!membership) {
    return;
  }
  auto vote = check(storage_->load_vote());
  Vote restored = vote.value_or(Vote{});
  auto snapshot = check(storage_->load_snapshot());
  if (snapshot && state_machine_ &&
      state_machine_->last_applied() < snapshot->meta.last_included.index) {
    load_state_machine(snapshot->meta, snapshot->size);
  }
  auto stored = check(storage_->read(1, UINT64_MAX));
  const LogId start = check(storage_->log_start());
  const LogIndex already_applied = state_machine_ ? state_machine_->last_applied() : 0;
  apply(engine_.recover(std::move(*membership), restored, std::move(stored), already_applied,
                        std::move(snapshot), start));
  initialized_ = true;
}

void RaftNode::apply(const StepResult& step) {
  if (failed_) {
    return;
  }
  // Nested calls, including a read started from an apply callback, only append
  // to `deferred_reads_`. Publication waits until the outermost call returns
  // and the state-machine cursor covers the index.
  ++apply_depth_;
  std::vector<Command> reads;
  // Set by a synchronous storage once a received image has been adopted.
  std::optional<bool> install;
  try {
    for (const Command& command : step.commands) {
      switch (command.kind) {
        case CommandKind::SaveVote:
          check(storage_->save_vote(command.vote));
          break;
        case CommandKind::SaveMembership:
          check(storage_->save_membership(command.membership));
          break;
        case CommandKind::Truncate:
          check(storage_->truncate_from(command.index));
          break;
        case CommandKind::Append:
          check(storage_->append(command.entries));
          break;
        case CommandKind::Apply:
          check(state_machine_->apply(command.entry));
          break;
        case CommandKind::WriteChunk:
          // A lost chunk fails the adoption, and the leader starts over.
          (void)storage_->write_snapshot_chunk(command.offset, command.data);
          break;
        case CommandKind::AdoptSnapshot: {
          const Result<void> adopted = storage_->adopt_snapshot(command.snapshot, true);
          if (!storage_->deferred_durability()) {
            install = adopted.ok();
          }
          break;
        }
        case CommandKind::Purge:
          check(storage_->purge_through(command.index));
          break;
        case CommandKind::ResetLog:
          check(storage_->reset_log(command.id));
          break;
        case CommandKind::ReadReady:
        case CommandKind::ReadAborted:
          reads.push_back(command);
          break;
      }
    }
  } catch (const std::runtime_error&) {
    // The engine shadow already moved. Refuse every later RPC and proposal so
    // a retry cannot acknowledge state that never reached storage.
    failed_ = true;
    --apply_depth_;
    throw;
  }
  deferred_reads_.insert(deferred_reads_.end(), reads.begin(), reads.end());
  for (const Outbound& message : step.outbound) {
    send(message.to, message.payload);
  }
  if (install) {
    on_snapshot_adopted(true, *install);
  }
  --apply_depth_;
  if (apply_depth_ == 0 && !failed_) {
    check_snapshot();
    flush_reads();
  }
}

void RaftNode::flush_reads() {
  std::vector<Command> held;
  for (const Command& command : deferred_reads_) {
    if (command.kind == CommandKind::ReadAborted) {
      std::vector<Command> still;
      still.reserve(held.size());
      for (const Command& waiting : held) {
        if (waiting.read_id != command.read_id) {
          still.push_back(waiting);
        }
      }
      held.swap(still);
      publish_read(command);
      continue;
    }
    if (command.kind == CommandKind::ReadReady &&
        (state_machine_ == nullptr || state_machine_->last_applied() < command.index)) {
      held.push_back(command);
      continue;
    }
    publish_read(command);
  }
  deferred_reads_.swap(held);
}

void RaftNode::publish_read(const Command& command) {
  if (command.kind == CommandKind::ReadReady) {
    aborted_reads_.erase(command.read_id);
    ready_reads_[command.read_id] = command.index;
    outstanding_reads_.erase(command.read_id);
  } else if (command.kind == CommandKind::ReadAborted) {
    ready_reads_.erase(command.read_id);
    outstanding_reads_.erase(command.read_id);
    aborted_reads_.insert(command.read_id);
  }
}

std::size_t RaftNode::tracked_reads() const {
  return outstanding_reads_.size() + ready_reads_.size() + aborted_reads_.size();
}

void RaftNode::send(NodeId to, Payload payload) {
  if (bus_ == nullptr || to == id_) {
    return;
  }
  Envelope envelope;
  envelope.from = id_;
  envelope.to = to;
  envelope.payload = std::move(payload);
  envelope.group = group_;
  if (auto* chunk = std::get_if<InstallSnapshotRequest>(&envelope.payload)) {
    const LogIndex index = chunk->meta.last_included.index;
    if (index != image_index_) {
      Result<UniqueFd> file = storage_->open_snapshot(index);
      if (!file.ok()) {
        return;
      }
      image_ = std::make_shared<const UniqueFd>(std::move(file).value());
      image_index_ = index;
    }
    chunk->file = image_;
  }
  bus_->send(envelope);
}

void RaftNode::dispatch(const Envelope& message) {
  std::visit(
      [&](const auto& payload) {
        using T = std::decay_t<decltype(payload)>;
        if constexpr (std::is_same_v<T, PreVoteRequest>) {
          VoteStep step = engine_.on_pre_vote(payload.body);
          apply(step.step);
          PreVoteResponse response;
          response.body = step.response;
          response.probe = payload.probe;
          send(message.from, response);
        } else if constexpr (std::is_same_v<T, PreVoteResponse>) {
          apply(engine_.on_pre_vote_response(message.from, payload));
        } else if constexpr (std::is_same_v<T, RequestVote>) {
          VoteStep step = engine_.on_vote(payload.body);
          apply(step.step);
          send(message.from, RequestVoteResponse{step.response});
        } else if constexpr (std::is_same_v<T, RequestVoteResponse>) {
          apply(engine_.on_vote_response(message.from, payload.body));
        } else if constexpr (std::is_same_v<T, AppendEntriesRequest>) {
          AppendStep step = engine_.on_append(payload);
          apply(step.step);
          if (!step.deferred) {
            send(message.from, step.response);
          }
        } else if constexpr (std::is_same_v<T, AppendEntriesResponse>) {
          apply(engine_.on_append_response(message.from, payload));
        } else if constexpr (std::is_same_v<T, InstallSnapshotRequest>) {
          InstallStep step = engine_.on_install(payload);
          apply(step.step);
          if (!step.deferred) {
            send(message.from, step.response);
          }
        } else if constexpr (std::is_same_v<T, InstallSnapshotResponse>) {
          apply(engine_.on_install_response(message.from, payload));
        } else if constexpr (std::is_same_v<T, TimeoutNow>) {
          apply(engine_.on_timeout_now(payload));
        }
      },
      message.payload);
}

}  // namespace nextfs::raft
