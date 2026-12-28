// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#include "raft/Engine.h"

#include <algorithm>
#include <sstream>
#include <utility>

namespace nextfs::raft {
namespace {

Command save_vote_command(const Vote& vote) {
  Command command;
  command.kind = CommandKind::SaveVote;
  command.vote = vote;
  return command;
}

Command save_membership_command(const Membership& membership) {
  Command command;
  command.kind = CommandKind::SaveMembership;
  command.membership = membership;
  return command;
}

struct RaiseFlag {
  bool& flag;
  explicit RaiseFlag(bool& raised) : flag(raised) { flag = true; }
  ~RaiseFlag() { flag = false; }
  RaiseFlag(const RaiseFlag&) = delete;
  RaiseFlag& operator=(const RaiseFlag&) = delete;
};

Command truncate_command(LogIndex index) {
  Command command;
  command.kind = CommandKind::Truncate;
  command.index = index;
  return command;
}

Command append_command(std::vector<LogEntry> entries) {
  Command command;
  command.kind = CommandKind::Append;
  command.entries = std::move(entries);
  return command;
}

Command apply_command(LogEntry entry) {
  Command command;
  command.kind = CommandKind::Apply;
  command.entry = std::move(entry);
  return command;
}

Command purge_command(LogIndex index) {
  Command command;
  command.kind = CommandKind::Purge;
  command.index = index;
  return command;
}

// What an entry costs besides its payload, for the retention budget.
constexpr std::size_t kEntryOverhead = 40;

}  // namespace

Engine::Engine(NodeId id, Config config)
    : id_(id),
      config_(config.normalized()),
      rng_(static_cast<std::uint32_t>(id * 2654435761u) | 1u) {
  election_timeout_ticks_ = sample_timeout();
  next_election_at_ = election_timeout_ticks_;
}

StepResult Engine::recover(Membership membership,
                            Vote vote,
                            std::vector<LogEntry> log,
                            LogIndex already_applied,
                            std::optional<SnapshotInfo> snapshot,
                            LogId start) {
  StepResult out;
  log_.assign(std::make_move_iterator(log.begin()), std::make_move_iterator(log.end()));
  purged_ = start;
  incoming_.reset();
  installing_snapshot_.reset();
  snapshot_ = std::move(snapshot);
  bool reset = false;
  if (snapshot_) {
    const LogId covered = snapshot_->meta.last_included;
    const LogEntry* local = find(covered.index);
    if (purged_ != covered && (local == nullptr || local->id != covered)) {
      // The log ends short of the image, or went another way.
      log_.clear();
      purged_ = covered;
      reset = true;
    }
    base_membership_ = snapshot_->meta.membership;
  }
  const LogIndex compacted = compacted_index();
  last_index_ = log_.empty() ? purged_.index : log_.back().id.index;
  commit_index_ = compacted;
  durable_ = last_index_;
  forget_acks();
  if (already_applied < compacted) {
    already_applied = compacted;
  }
  last_applied_ = already_applied > last_index_ ? last_index_ : already_applied;
  leading_ = false;
  role_ = Role::Follower;
  campaign_.reset();
  pre_campaign_.reset();
  progress_.clear();
  reads_.clear();
  transfer_.reset();
  ever_contacted_ = false;
  memberships_.clear();
  for (const LogEntry& entry : log_) {
    if (entry.id.index > compacted) {
      index_membership(entry);
    }
  }
  if (!snapshot_) {
    base_membership_ = infer_base(membership);
  }
  membership_ = membership_from_log();
  if (membership_ != membership) {
    out.commands.push_back(save_membership_command(membership_));
  }
  // A restarted process is not an established leader. Keep the term so a
  // higher vote is still required, but clear the committed bit that would
  // otherwise make this node resume leadership without a quorum.
  if (vote.committed && vote.leader.node == id_) {
    vote.committed = false;
    out.commands.push_back(save_vote_command(vote));
  }
  vote_ = vote;
  initialized_ = true;
  if (reset) {
    emit_reset(out, purged_);
  } else {
    // Redo a purge that a crash kept from running.
    compact(out);
  }
  return out;
}

StepResult Engine::on_tick() {
  StepResult out;
  if (!initialized_) {
    return out;
  }
  ++now_;
  if (leading_ && !check_quorum()) {
    // Same term, but no longer established: the committed bit would keep
    // current_leader() naming this node.
    vote_.committed = false;
    out.commands.push_back(save_vote_command(vote_));
    step_down(out);
    next_election_at_ = now_ + election_timeout_ticks_;
    return out;
  }
  if (leading_) {
    ++ticks_since_heartbeat_;
    if (ticks_since_heartbeat_ >= static_cast<std::uint64_t>(config_.heartbeat_interval)) {
      ticks_since_heartbeat_ = 0;
      replicate_all(out);
    }
    drive_transfer(out);
    return out;
  }
  drive_transfer(out);
  if (now_ >= next_election_at_) {
    election_timeout_ticks_ = sample_timeout();
    next_election_at_ = now_ + election_timeout_ticks_;
    if (!membership_.contains(id_)) {
      return out;
    }
    if (config_.enable_pre_vote) {
      pre_elect(out);
    } else {
      elect(out);
    }
  }
  return out;
}

ProposeResult Engine::propose(std::string data) {
  ProposeResult result;
  if (!initialized_ || role_ != Role::Leader || leader_transfer_active()) {
    return result;
  }
  append_local(result.step, EntryKind::Application, std::move(data));
  result.accepted = true;
  result.index = last_index_;
  replicate_new(result.step);
  return result;
}

ProposeResult Engine::change_membership(std::vector<NodeId> voters, Quorum quorum) {
  ProposeResult result;
  if (!initialized_ || !leading_ || role_ != Role::Leader || leader_transfer_active()) {
    return result;
  }
  std::sort(voters.begin(), voters.end());
  voters.erase(std::unique(voters.begin(), voters.end()), voters.end());
  if (voters.empty() || voters.front() == 0 || membership_changing()) {
    return result;
  }
  if (voters == membership_.voters()) {
    result.accepted = true;
    result.index = last_index_;
    return result;
  }
  if (!normalize_quorum(voters.size(), quorum) || !membership_.quorums_intersect()) {
    return result;
  }
  const std::vector<NodeId> prior = membership_.learners();
  const Quorum older = membership_.config_quorum(0);
  const Membership joint = Membership::joint_of(membership_.voters(), std::move(voters), prior, prior,
                                                older, quorum);
  if (!joint.quorums_intersect()) {
    return result;
  }
  const LogIndex joint_index = last_index_ + 1;
  append_local(result.step, EntryKind::Membership, joint.encode_for_log(prior));
  result.accepted = true;
  result.index = joint_index;
  replicate_new(result.step);
  return result;
}

ProposeResult Engine::change_quorum(Quorum quorum) {
  ProposeResult result;
  if (!initialized_ || !leading_ || role_ != Role::Leader || leader_transfer_active() ||
      membership_changing()) {
    return result;
  }
  if (membership_.is_joint() || membership_.configs().size() != 1 || membership_.empty()) {
    return result;
  }
  const std::vector<NodeId> voters = membership_.voters();
  const std::optional<Quorum> next = normalize_quorum(voters.size(), quorum);
  if (!next) {
    return result;
  }
  const Quorum current = membership_.config_quorum(0);
  if (*next == current) {
    result.accepted = true;
    result.index = last_index_;
    return result;
  }
  const std::vector<NodeId> prior = membership_.learners();
  const LogIndex index = last_index_ + 1;
  if (uniform_quorum_change_is_direct(voters, current, *next)) {
    const Membership uniform{voters, prior, *next};
    append_local(result.step, EntryKind::Membership, uniform.encode_for_log(prior, current));
  } else {
    const Membership joint = Membership::joint_of(voters, voters, prior, prior, current, *next);
    if (!joint.quorums_intersect()) {
      return result;
    }
    append_local(result.step, EntryKind::Membership, joint.encode_for_log(prior));
  }
  result.accepted = true;
  result.index = index;
  replicate_new(result.step);
  return result;
}

ProposeResult Engine::add_learner(NodeId learner) {
  ProposeResult result;
  if (!initialized_ || !leading_ || role_ != Role::Leader || leader_transfer_active() ||
      membership_changing()) {
    return result;
  }
  if (learner == 0 || membership_.empty() || membership_.is_joint() ||
      membership_.contains(learner) || membership_.is_learner(learner)) {
    return result;
  }
  const std::vector<NodeId> prior = membership_.learners();
  std::vector<NodeId> learners = prior;
  learners.push_back(learner);
  const Membership next{membership_.voters(), std::move(learners), membership_.config_quorum(0)};
  const LogIndex index = last_index_ + 1;
  append_local(result.step, EntryKind::Membership, next.encode_for_log(prior));
  result.accepted = true;
  result.index = index;
  replicate_new(result.step);
  return result;
}

ProposeResult Engine::remove_learner(NodeId learner) {
  ProposeResult result;
  if (!initialized_ || !leading_ || role_ != Role::Leader || leader_transfer_active() ||
      membership_changing()) {
    return result;
  }
  if (!membership_.is_learner(learner) || membership_.is_joint()) {
    return result;
  }
  const std::vector<NodeId> prior = membership_.learners();
  std::vector<NodeId> learners;
  learners.reserve(prior.size());
  for (NodeId id : prior) {
    if (id != learner) {
      learners.push_back(id);
    }
  }
  const Membership next{membership_.voters(), std::move(learners), membership_.config_quorum(0)};
  const LogIndex index = last_index_ + 1;
  append_local(result.step, EntryKind::Membership, next.encode_for_log(prior));
  result.accepted = true;
  result.index = index;
  replicate_new(result.step);
  return result;
}

ProposeResult Engine::demote_voter(NodeId voter) {
  ProposeResult result;
  if (!initialized_ || !leading_ || role_ != Role::Leader || leader_transfer_active() ||
      membership_changing()) {
    return result;
  }
  if (voter == 0 || membership_.is_joint() || !membership_.contains(voter) ||
      membership_.voters().size() < 2) {
    return result;
  }
  std::vector<NodeId> voters;
  voters.reserve(membership_.voters().size() - 1);
  for (NodeId id : membership_.voters()) {
    if (id != voter) {
      voters.push_back(id);
    }
  }
  const std::vector<NodeId> prior = membership_.learners();
  std::vector<NodeId> after = prior;
  after.push_back(voter);
  const Quorum older = membership_.config_quorum(0);
  if (!older.is_default() && !normalize_quorum(voters.size(), older)) {
    return result;
  }
  const Membership joint = Membership::joint_of(membership_.voters(), std::move(voters), prior,
                                                std::move(after), older, older);
  const LogIndex index = last_index_ + 1;
  append_local(result.step, EntryKind::Membership, joint.encode_for_log(prior));
  result.accepted = true;
  result.index = index;
  replicate_new(result.step);
  return result;
}

bool Engine::membership_changing() const {
  return membership_.is_joint() ||
         (!memberships_.empty() && memberships_.rbegin()->first > commit_index_);
}

VoteStep Engine::on_pre_vote(const VoteRequest& request) {
  VoteStep step;
  step.response.vote = vote_;
  step.response.last_log_id = last_log_id();
  step.response.granted = false;
  if (!initialized_ || !membership_.contains(id_)) {
    return step;
  }

  // PreVote is a pure query: nothing is persisted and the term does not move.
  if ((leading_ && leader_quorum_lease_valid()) || follower_lease_valid()) {
    return step;
  }
  if (!log_is_up_to_date(request.last_log_id, last_log_id())) {
    return step;
  }
  step.response.granted = request.vote >= vote_;
  return step;
}

StepResult Engine::on_pre_vote_response(NodeId from, const PreVoteResponse& response) {
  StepResult out;
  // Only the fixed voter set can complete a probe, and only the probe that is
  // still in flight. A delayed grant from the previous round is ignored.
  if (!membership_.contains(from) || from == id_) {
    return out;
  }
  if (!pre_campaign_ || response.probe != pre_campaign_->probe) {
    return out;
  }
  if (response.body.granted) {
    pre_campaign_->grants.insert(from);
    if (has_quorum(pre_campaign_->grants)) {
      elect(out);
    }
    return out;
  }
  // Their log is strictly ahead of ours; wait before campaigning again.
  if (response.body.last_log_id && !log_is_up_to_date(last_log_id(), response.body.last_log_id)) {
    next_election_at_ = now_ + election_timeout_ticks_;
  }
  // Catch up to a higher term without granting leadership or a lease.
  if (response.body.vote > vote_) {
    update_vote(out, response.body.vote.non_committed());
  }
  return out;
}

VoteStep Engine::on_vote(const VoteRequest& request) {
  VoteStep step;
  step.response.vote = vote_;
  step.response.last_log_id = last_log_id();
  step.response.granted = false;
  if (!initialized_ || !membership_.contains(id_)) {
    return step;
  }

  const bool from_current_leader = vote_.committed && request.vote.leader.node == vote_.leader.node &&
                                   request.vote.leader.node != 0;
  // A leadership transfer is the current leader telling followers to elect
  // now. The lease still rejects every other vote, including a transfer
  // authorized by a leader this node does not follow.
  const bool transfer_authorized = request.leadership_transfer_from && vote_.committed &&
                                   *request.leadership_transfer_from == vote_;
  if (leading_ && leader_quorum_lease_valid() && !from_current_leader && !transfer_authorized) {
    return step;
  }
  if (follower_lease_valid() && !from_current_leader && !transfer_authorized) {
    return step;
  }
  if (!log_is_up_to_date(request.last_log_id, last_log_id())) {
    return step;
  }
  if (!update_vote(step.step, request.vote)) {
    step.response.vote = vote_;
    return step;
  }
  // Giving a real vote waits out one election timeout, as in the Raft paper.
  next_election_at_ = now_ + election_timeout_ticks_;
  step.response.granted = true;
  step.response.vote = vote_;
  step.response.last_log_id = last_log_id();
  return step;
}

StepResult Engine::on_vote_response(NodeId from, const VoteResponse& response) {
  StepResult out;
  if (!membership_.contains(from) || from == id_) {
    return out;
  }
  if (!campaign_) {
    return out;
  }
  if (response.granted && response.vote == campaign_->vote) {
    campaign_->grants.insert(from);
    if (has_quorum(campaign_->grants)) {
      establish_leader(out);
    }
    return out;
  }
  if (response.last_log_id && !log_is_up_to_date(last_log_id(), response.last_log_id)) {
    next_election_at_ = now_ + election_timeout_ticks_;
  }
  if (response.vote > vote_) {
    update_vote(out, response.vote.non_committed());
  }
  return out;
}

AppendStep Engine::on_append(const AppendEntriesRequest& request) {
  AppendStep step;
  step.response.request_vote = request.vote;
  step.response.responder_vote = vote_;
  step.response.heartbeat_seq = request.heartbeat_seq;
  step.response.sent_tick = request.sent_tick;
  step.response.voter_timeout_min = static_cast<std::uint64_t>(config_.election_timeout_min);
  step.response.probed_next = request.prev_log_id ? request.prev_log_id->index + 1 : 1;
  step.response.hint_next = step.response.probed_next;
  if (!initialized_) {
    step.response.rejected_by_vote = true;
    return step;
  }

  if (!update_vote(step.step, request.vote)) {
    step.response.rejected_by_vote = true;
    step.response.responder_vote = vote_;
    return step;
  }
  // Accepted the leader's vote, so this node should not start an election
  // while that leader is still probing the log.
  if (!leading_) {
    note_leader_contact();
  }
  if (installing_snapshot_) {
    // The log is about to change under it. The leader will resend.
    step.deferred = true;
    return step;
  }

  if (!request.prev_log_id) {
    if (purged_.index > 0) {
      // The leader is speaking from index 1, which has been purged.
      step.response.success = false;
      step.response.compacted = true;
      step.response.hint_next = first_available_index();
      step.response.responder_vote = vote_;
      return step;
    }
  } else if (*request.prev_log_id == purged_) {
    // The purged prefix ends in the previous entry. Entries after it may append.
  } else if (request.prev_log_id->index <= purged_.index) {
    step.response.success = false;
    step.response.compacted = true;
    step.response.hint_next = first_available_index();
    step.response.responder_vote = vote_;
    return step;
  } else {
    const LogEntry* local = find(request.prev_log_id->index);
    if (local == nullptr || local->id != *request.prev_log_id) {
      // Drop only the conflicting suffix. A missing index is not local data,
      // and a snapshot is never truncated.
      if (local != nullptr && request.prev_log_id->index > commit_index_) {
        truncate_from(step.step, request.prev_log_id->index);
      }
      step.response.success = false;
      step.response.hint_next = std::max(last_index_ + 1, first_available_index());
      step.response.responder_vote = vote_;
      return step;
    }
  }

  std::size_t mismatch = request.entries.size();
  for (std::size_t i = 0; i < request.entries.size(); ++i) {
    const LogEntry* local = find(request.entries[i].id.index);
    if (local == nullptr || local->id != request.entries[i].id) {
      mismatch = i;
      break;
    }
  }
  if (mismatch < request.entries.size()) {
    const LogIndex conflict_at = request.entries[mismatch].id.index;
    if (conflict_at > last_index_ + 1) {
      step.response.success = false;
      step.response.hint_next = last_index_ + 1;
      step.response.responder_vote = vote_;
      return step;
    }
    if (conflict_at <= commit_index_) {
      // A committed prefix must never be rolled back. Refuse the append.
      step.response.success = false;
      step.response.hint_next = commit_index_ + 1;
      step.response.responder_vote = vote_;
      return step;
    }
    truncate_from(step.step, conflict_at);
    std::vector<LogEntry> tail(request.entries.begin() + static_cast<std::ptrdiff_t>(mismatch),
                               request.entries.end());
    if (!tail.empty()) {
      log_.insert(log_.end(), tail.begin(), tail.end());
      last_index_ = log_.back().id.index;
      for (const LogEntry& item : tail) {
        index_membership(item);
      }
      step.step.commands.push_back(append_command(std::move(tail)));
      adopt_membership(step.step, membership_from_log());
    }
  }

  if (request.entries.empty()) {
    step.response.match_index = request.prev_log_id ? request.prev_log_id->index : 0;
  } else {
    step.response.match_index = request.entries.back().id.index;
  }
  step.response.success = true;

  const LogIndex consistent = std::min(step.response.match_index, last_index_);
  verified_ = std::max(verified_, consistent);
  if (request.leader_commit > commit_index_) {
    const LogIndex next_commit = std::min(request.leader_commit, consistent);
    if (next_commit > commit_index_) {
      commit_index_ = next_commit;
      enqueue_applies(step.step);
    }
  }
  step.response.responder_vote = vote_;
  if (deferred_) {
    if (!request.entries.empty() && request.entries.back().id.index > durable_) {
      step.deferred = true;
      pending_ack_ = PendingAck{request.vote.leader.node, request.entries.back().id.index, step.response};
    } else {
      step.response.match_index = std::min(verified_, durable_);
    }
  }
  return step;
}

StepResult Engine::on_append_response(NodeId from, const AppendEntriesResponse& response) {
  StepResult out;
  if (response.responder_vote > vote_) {
    // Adopt the non-committed form so a peer cannot appoint us leader, while
    // the higher (term, node) still supersedes this leader.
    update_vote(out, response.responder_vote.non_committed());
  }
  if (!leading_ || response.request_vote != vote_) {
    return out;
  }
  auto found = progress_.find(from);
  if (found == progress_.end()) {
    return out;
  }
  Progress& progress = found->second;
  if (response.rejected_by_vote) {
    return out;
  }
  // A log conflict still recognizes this leader, so it counts for check-quorum.
  progress.last_ack_tick = now_;
  if (response.success) {
    if (response.match_index > progress.match_index) {
      progress.match_index = response.match_index;
      // The follower reports only what is on its disk, which can be behind the probe.
      progress.next_index = std::max(progress.next_index, response.match_index + 1);
    }
    if (progress.inflight != 0 && response.match_index >= progress.inflight) {
      progress.inflight = 0;
    }
    note_read_lease(progress, response.sent_tick, response.voter_timeout_min);
    const LogIndex before = commit_index_;
    advance_commit(out);
    note_read_ack(out, from, response.heartbeat_seq);
    if (commit_index_ > before) {
      replicate_all(out);
    } else if (progress.next_index <= last_index_ && !batch_in_flight(progress)) {
      send_append(out, from);
    }
    drive_transfer(out);
    return out;
  }
  // The follower already compacted this probe. Move forward to the hinted
  // index and let the next append check that log id. Do not credit a match.
  if (response.compacted) {
    if (response.hint_next > progress.next_index) {
      progress.next_index = response.hint_next;
    }
    if (progress.next_index < progress.match_index + 1) {
      progress.next_index = progress.match_index + 1;
    }
    progress.inflight = 0;
    send_append(out, from);
    return out;
  }
  // Conflict: walk the probe backward, but never into the matched prefix.
  if (response.probed_next > progress.match_index + 1) {
    LogIndex hint = response.hint_next;
    if (hint >= response.probed_next) {
      hint = response.probed_next - 1;
    }
    if (hint < progress.match_index + 1) {
      hint = progress.match_index + 1;
    }
    if (hint < 1) {
      hint = 1;
    }
    progress.next_index = hint;
    progress.inflight = 0;
    send_append(out, from);
  }
  return out;
}

std::optional<NodeId> Engine::current_leader() const {
  if (role_ == Role::Leader) {
    return id_;
  }
  if (vote_.committed && vote_.leader.node != 0) {
    return vote_.leader.node;
  }
  return std::nullopt;
}

std::string Engine::debug() const {
  std::ostringstream out;
  out << "n" << id_ << " " << role_ << " vote=" << vote_ << " commit=" << commit_index_
      << " last=" << last_index_ << " log=[";
  for (std::size_t i = 0; i < log_.size(); ++i) {
    if (i != 0) {
      out << ", ";
    }
    const LogEntry& entry = log_[i];
    out << entry.id;
    if (entry.kind == EntryKind::Blank) {
      out << " blank";
    } else if (entry.kind == EntryKind::Membership) {
      out << " membership";
    } else {
      out << " \"" << entry.data << "\"";
    }
  }
  out << "] snap=";
  if (snapshot_) {
    out << snapshot_->meta.last_included.index;
  } else {
    out << "-";
  }
  out << " membership=";
  const std::vector<std::vector<NodeId>>& configs = membership_.configs();
  for (std::size_t c = 0; c < configs.size(); ++c) {
    if (c != 0) {
      out << "|";
    }
    out << "[";
    for (std::size_t i = 0; i < configs[c].size(); ++i) {
      if (i != 0) {
        out << ",";
      }
      out << configs[c][i];
    }
    out << "] " << membership_.election_threshold(c) << "/" << membership_.commit_threshold(c);
  }
  out << " learners=[";
  const std::vector<NodeId>& learners = membership_.learners();
  for (std::size_t i = 0; i < learners.size(); ++i) {
    if (i != 0) {
      out << ",";
    }
    out << learners[i];
  }
  out << "]";
  if (transfer_) {
    out << " transfer=" << transfer_->target;
    switch (transfer_->status) {
      case Transfer::Status::Running:
        out << " running";
        break;
      case Transfer::Status::Succeeded:
        out << " succeeded";
        break;
      case Transfer::Status::Failed:
        out << " failed";
        break;
    }
  }
  return out.str();
}

const LogEntry* Engine::find(LogIndex index) const {
  if (log_.empty() || index < log_.front().id.index || index > log_.back().id.index) {
    return nullptr;
  }
  const auto offset = static_cast<std::size_t>(index - log_.front().id.index);
  if (offset >= log_.size()) {
    return nullptr;
  }
  const LogEntry& entry = log_[offset];
  if (entry.id.index != index) {
    return nullptr;
  }
  return &entry;
}

std::optional<LogId> Engine::last_log_id() const {
  if (!log_.empty()) {
    return log_.back().id;
  }
  if (purged_.index != 0) {
    return purged_;
  }
  return std::nullopt;
}

std::optional<LogId> Engine::log_id(LogIndex index) const {
  if (const LogEntry* entry = find(index)) {
    return entry->id;
  }
  if (index != 0 && index == purged_.index) {
    return purged_;
  }
  if (snapshot_ && index == snapshot_->meta.last_included.index) {
    return snapshot_->meta.last_included;
  }
  return std::nullopt;
}

LogIndex Engine::compacted_index() const {
  return snapshot_ ? snapshot_->meta.last_included.index : 0;
}

std::optional<SnapshotMeta> Engine::snapshot_meta() const {
  if (!snapshot_) {
    return std::nullopt;
  }
  return snapshot_->meta;
}

std::uint64_t Engine::sample_timeout() {
  const int min_timeout = config_.election_timeout_min;
  const int max_timeout = config_.election_timeout_max;
  if (max_timeout <= min_timeout) {
    return static_cast<std::uint64_t>(min_timeout);
  }
  rng_ = rng_ * 1664525u + 1013904223u;
  const auto span = static_cast<std::uint32_t>(max_timeout - min_timeout);
  const std::uint32_t pick = rng_ % (span + 1u);
  return static_cast<std::uint64_t>(min_timeout) + pick;
}

bool Engine::follower_lease_valid() const {
  if (!ever_contacted_ || !vote_.committed || vote_.leader.node == 0 || vote_.leader.node == id_) {
    return false;
  }
  return now_ - last_leader_contact_ < election_timeout_ticks_;
}

bool Engine::leader_quorum_lease_valid() const {
  if (!leading_) {
    return false;
  }
  return membership_.is_commit_quorum([&](NodeId voter) {
    if (voter == id_) {
      return true;
    }
    const auto found = progress_.find(voter);
    return found != progress_.end() &&
           now_ - found->second.last_ack_tick < election_timeout_ticks_;
  });
}

bool Engine::leader_read_lease_valid() const {
  if (!leading_) {
    return false;
  }
  // A peer counts only after a real ack, and only until the shorter of the
  // two minimum election timeouts has elapsed since this leader sent the
  // request. Arrival time and the optimistic stamp from becoming leader do
  // not extend the interval.
  return membership_.is_commit_quorum([&](NodeId voter) {
    if (voter == id_) {
      return true;
    }
    const auto found = progress_.find(voter);
    if (found == progress_.end() || !found->second.read_acked) {
      return false;
    }
    const Progress& progress = found->second;
    if (progress.read_ack_timeout == 0 || progress.read_ack_send_tick > now_) {
      return false;
    }
    return now_ - progress.read_ack_send_tick < progress.read_ack_timeout;
  });
}

void Engine::note_read_lease(Progress& progress, std::uint64_t sent_tick, std::uint64_t voter_min) {
  if (voter_min == 0 || sent_tick > now_) {
    return;
  }
  // A delayed reply for an older request must not replace a newer ack.
  if (progress.read_acked && sent_tick < progress.read_ack_send_tick) {
    return;
  }
  const auto local_min = static_cast<std::uint64_t>(config_.election_timeout_min);
  progress.read_acked = true;
  progress.read_ack_send_tick = sent_tick;
  progress.read_ack_timeout = voter_min < local_min ? voter_min : local_min;
}

void Engine::note_leader_contact() {
  ever_contacted_ = true;
  last_leader_contact_ = now_;
  next_election_at_ = now_ + election_timeout_ticks_;
  // A heartbeat from the current leader cancels a probe that has not yet
  // bumped the term. A delayed PreVote grant must not start an election.
  const bool pending = campaign_.has_value() || pre_campaign_.has_value();
  campaign_.reset();
  pre_campaign_.reset();
  if (pending && role_ == Role::Candidate) {
    role_ = Role::Follower;
  }
}

bool Engine::update_vote(StepResult& out, const Vote& incoming) {
  if (!(incoming >= vote_)) {
    return false;
  }
  if (!(incoming > vote_)) {
    if (incoming.committed && incoming.leader.node != id_) {
      note_leader_contact();
    }
    return true;
  }

  if (incoming.leader != vote_.leader) {
    forget_acks();
  }
  vote_ = incoming;
  out.commands.push_back(save_vote_command(vote_));
  if (vote_.committed && vote_.leader.node == id_) {
    become_leader(out);
    return true;
  }

  step_down(out);
  const bool self_campaign = campaign_ && campaign_->vote == vote_;
  if (self_campaign) {
    role_ = Role::Candidate;
  } else {
    role_ = Role::Follower;
    campaign_.reset();
    pre_campaign_.reset();
  }
  if (vote_.committed && vote_.leader.node != id_) {
    note_leader_contact();
  }
  observe_transfer();
  return true;
}

void Engine::become_leader(StepResult& out) {
  if (leading_) {
    role_ = Role::Leader;
    return;
  }
  leading_ = true;
  role_ = Role::Leader;
  campaign_.reset();
  pre_campaign_.reset();
  progress_.clear();
  ticks_since_heartbeat_ = 0;
  // The blank entry is this term's commit anchor. Entries from earlier
  // leaders commit only once this entry (or a later one of ours) is on a
  // commit quorum. That is the Raft rule OpenRaft keeps.
  uncommitted_bytes_ = payload_bytes(commit_index_, last_index_);
  term_start_ = last_index_ + 1;
  append_local(out, EntryKind::Blank, {});
  for (NodeId peer : peers()) {
    Progress progress;
    progress.next_index = std::max<LogIndex>(last_index_, 1);
    progress.match_index = 0;
    progress.last_ack_tick = now_;
    progress_.emplace(peer, progress);
  }
  replicate_all(out);
  // A new term of our own means the handoff did not stick.
  if (transfer_ && transfer_->status == Transfer::Status::Running &&
      vote_.leader != transfer_->authorizing.leader) {
    transfer_->status = Transfer::Status::Failed;
  }
}

void Engine::step_down(StepResult& out) {
  abort_reads(out);
  if (leading_) {
    leading_ = false;
    progress_.clear();
  }
  role_ = Role::Follower;
}

bool Engine::current_term_committed() const {
  if (!leading_ || commit_index_ == 0) {
    return false;
  }
  const std::optional<LogId> committed = log_id(commit_index_);
  return committed && committed->term == vote_.leader.term && committed->node == id_;
}

bool Engine::acks_commit_quorum(const std::set<NodeId>& acks) const {
  return membership_.is_commit_quorum([&](NodeId voter) {
    return voter == id_ || acks.find(voter) != acks.end();
  });
}

void Engine::begin_confirmation(StepResult& out, PendingRead& read) {
  if (read.aborted || read.confirmed) {
    return;
  }
  ++heartbeat_seq_;
  read.confirm_seq = heartbeat_seq_;
  read.confirming = true;
  read.acks.clear();
  ticks_since_heartbeat_ = 0;
  // A commit quorum of one is this node alone. No ack round is required.
  if (!read.needs_anchor && acks_commit_quorum(read.acks)) {
    read.confirmed = true;
    return;
  }
  replicate_all(out);
}

void Engine::assign_read_anchors() {
  if (!leading_ || !current_term_committed()) {
    return;
  }
  for (PendingRead& read : reads_) {
    if (read.aborted || !read.needs_anchor) {
      continue;
    }
    read.needs_anchor = false;
    read.read_index = commit_index_;
    if (!read.confirmed && read.confirming && acks_commit_quorum(read.acks)) {
      read.confirmed = true;
    }
  }
}

void Engine::note_read_ack(StepResult& out, NodeId from, std::uint64_t seq) {
  // Learners are not voters, so they cannot confirm a read.
  if (!leading_ || !membership_.contains(from)) {
    return;
  }
  for (PendingRead& read : reads_) {
    if (read.aborted || !read.confirming || seq < read.confirm_seq) {
      continue;
    }
    read.acks.insert(from);
    if (!read.needs_anchor && !read.confirmed && acks_commit_quorum(read.acks)) {
      read.confirmed = true;
    }
  }
  serve_reads(out);
}

void Engine::serve_reads(StepResult& out) {
  if (!leading_ || role_ != Role::Leader) {
    return;
  }
  std::vector<PendingRead> kept;
  kept.reserve(reads_.size());
  for (PendingRead& read : reads_) {
    if (read.aborted) {
      continue;
    }
    const bool servable = read.confirmed && !read.needs_anchor && read.read_index.has_value() &&
                          last_applied_ >= *read.read_index;
    if (!servable) {
      kept.push_back(std::move(read));
      continue;
    }
    Command command;
    command.kind = CommandKind::ReadReady;
    command.read_id = read.id;
    command.index = *read.read_index;
    out.commands.push_back(std::move(command));
  }
  reads_.swap(kept);
}

void Engine::abort_reads(StepResult& out) {
  for (const PendingRead& read : reads_) {
    if (read.aborted) {
      continue;
    }
    Command command;
    command.kind = CommandKind::ReadAborted;
    command.read_id = read.id;
    out.commands.push_back(std::move(command));
  }
  reads_.clear();
}

ReadStart Engine::begin_linearizable_read() {
  ReadStart started;
  if (!initialized_ || !leading_ || role_ != Role::Leader || leader_transfer_active()) {
    return started;
  }
  if (reads_.size() >= config_.max_in_flight_reads) {
    started.capped = true;
    return started;
  }
  PendingRead read;
  read.id = next_read_id_++;
  read.needs_anchor = !current_term_committed();
  if (!read.needs_anchor) {
    read.read_index = commit_index_;
  }
  const std::uint64_t id = read.id;
  reads_.push_back(std::move(read));
  begin_confirmation(started.step, reads_.back());
  serve_reads(started.step);
  started.accepted = true;
  started.id = id;
  return started;
}

bool Engine::cancel_linearizable_read(std::uint64_t id) {
  for (auto it = reads_.begin(); it != reads_.end(); ++it) {
    if (it->id != id) {
      continue;
    }
    reads_.erase(it);
    return true;
  }
  return false;
}

bool Engine::linearizable_read_pending(std::uint64_t id) const {
  for (const PendingRead& read : reads_) {
    if (read.id == id && !read.aborted) {
      return true;
    }
  }
  return false;
}

Result<LogIndex> Engine::lease_read() const {
  if (!initialized_) {
    return Result<LogIndex>::failure(Error::NotInitialized);
  }
  if (!leading_ || role_ != Role::Leader) {
    return Result<LogIndex>::failure(Error::NotLeader);
  }
  if (leader_transfer_active()) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  if (!leader_read_lease_valid()) {
    return Result<LogIndex>::failure(Error::LeaseExpired);
  }
  if (!current_term_committed() || last_applied_ < commit_index_) {
    return Result<LogIndex>::failure(Error::Rejected);
  }
  return Result<LogIndex>::success(commit_index_);
}

void Engine::append_local(StepResult& out, EntryKind kind, std::string data) {
  LogEntry entry;
  entry.id.term = vote_.leader.term;
  entry.id.node = id_;
  entry.id.index = last_index_ + 1;
  entry.kind = kind;
  entry.data = std::move(data);
  log_.push_back(entry);
  last_index_ = entry.id.index;
  uncommitted_bytes_ += entry.data.size();
  index_membership(entry);
  const bool membership_entry = entry.kind == EntryKind::Membership;
  std::vector<LogEntry> batch;
  batch.push_back(std::move(entry));
  out.commands.push_back(append_command(std::move(batch)));
  if (membership_entry) {
    adopt_membership(out, membership_from_log());
  }
  advance_commit(out);
}

void Engine::truncate_from(StepResult& out, LogIndex index) {
  if (index == 0 || index > last_index_ || index <= commit_index_ || index <= purged_.index) {
    return;
  }
  if (log_.empty() || index < log_.front().id.index) {
    return;
  }
  if (index == log_.front().id.index) {
    log_.clear();
  } else {
    log_.resize(static_cast<std::size_t>(index - log_.front().id.index));
  }
  last_index_ = log_.empty() ? purged_.index : log_.back().id.index;
  memberships_.erase(memberships_.lower_bound(index), memberships_.end());
  Membership next = membership_from_log();
  if (next != membership_) {
    membership_ = std::move(next);
    // Persist the restored config before deleting the suffix. A crash in
    // between leaves the log entry in place, and recover prefers the log.
    out.commands.push_back(save_membership_command(membership_));
    if (leading_) {
      sync_progress();
    }
  }
  emit_truncate(out, index);
}

void Engine::emit_truncate(StepResult& out, LogIndex index) {
  ++log_epoch_;
  durable_ = std::min(durable_, index - 1);
  verified_ = std::min(verified_, index - 1);
  if (pending_ack_ && pending_ack_->needed >= index) {
    pending_ack_.reset();
  }
  out.commands.push_back(truncate_command(index));
}

void Engine::emit_reset(StepResult& out, const LogId& prev) {
  ++log_epoch_;
  durable_ = prev.index;
  pending_ack_.reset();
  Command command;
  command.kind = CommandKind::ResetLog;
  command.id = prev;
  out.commands.push_back(std::move(command));
}

void Engine::forget_acks() {
  verified_ = 0;
  pending_ack_.reset();
}

StepResult Engine::on_durable(std::uint64_t epoch, LogIndex index) {
  StepResult out;
  index = std::min(index, last_index_);
  if (!initialized_ || epoch != log_epoch_ || index <= durable_) {
    return out;
  }
  durable_ = index;
  if (leading_) {
    const LogIndex before = commit_index_;
    advance_commit(out);
    if (commit_index_ > before) {
      replicate_all(out);
      drive_transfer(out);
    }
  } else if (pending_ack_ && pending_ack_->needed <= durable_) {
    AppendEntriesResponse& response = pending_ack_->response;
    response.match_index = std::min(verified_, durable_);
    response.responder_vote = vote_;
    out.outbound.push_back({pending_ack_->to, response});
    pending_ack_.reset();
  }
  return out;
}

bool Engine::has_quorum(const std::set<NodeId>& grants) const {
  return membership_.is_election_quorum([&](NodeId id) { return grants.find(id) != grants.end(); });
}

std::optional<LogIndex> Engine::quorum_match_index() const {
  if (membership_.configs().empty()) {
    return std::nullopt;
  }
  std::optional<LogIndex> agreed;
  const std::vector<std::vector<NodeId>>& configs = membership_.configs();
  for (std::size_t index = 0; index < configs.size(); ++index) {
    const std::vector<NodeId>& config = configs[index];
    if (config.empty()) {
      return std::nullopt;
    }
    std::vector<LogIndex> matched;
    matched.reserve(config.size());
    for (NodeId voter : config) {
      if (voter == id_) {
        matched.push_back(durable_index());
      } else {
        const auto found = progress_.find(voter);
        matched.push_back(found == progress_.end() ? 0 : found->second.match_index);
      }
    }
    std::sort(matched.begin(), matched.end());
    const std::size_t need = membership_.commit_threshold(index);
    if (need == 0 || need > matched.size()) {
      return std::nullopt;
    }
    const LogIndex committed = matched[matched.size() - need];
    if (!agreed || committed < *agreed) {
      agreed = committed;
    }
  }
  return agreed;
}

void Engine::advance_commit(StepResult& out) {
  if (!leading_ || membership_.empty()) {
    return;
  }
  // The highest index stored on a commit quorum of every voter config. Self is
  // fully caught up. Learners are not in those configs, so their match index
  // cannot move commit. One pass over the voters, not the uncommitted suffix.
  const std::optional<LogIndex> agreed = quorum_match_index();
  if (!agreed || *agreed <= commit_index_) {
    return;
  }
  const LogIndex quorum_index = *agreed;
  // Only an entry from this leader may advance commit. Every index at or
  // below quorum_index is on a commit quorum, so walk back to the newest such entry.
  for (LogIndex index = quorum_index; index > commit_index_; --index) {
    const LogEntry* entry = find(index);
    if (entry != nullptr && entry->id.term == vote_.leader.term && entry->id.node == id_) {
      uncommitted_bytes_ -= payload_bytes(commit_index_, index);
      commit_index_ = index;
      enqueue_applies(out);
      continue_membership(out);
      assign_read_anchors();
      serve_reads(out);
      return;
    }
  }
}

std::vector<NodeId> Engine::peers() const {
  std::vector<NodeId> ids = membership_.replication_targets();
  ids.erase(std::remove(ids.begin(), ids.end(), id_), ids.end());
  return ids;
}

void Engine::replicate_all(StepResult& out) {
  if (!leading_) {
    return;
  }
  for (NodeId peer : peers()) {
    send_append(out, peer);
  }
}

void Engine::replicate_new(StepResult& out) {
  if (!leading_) {
    return;
  }
  for (NodeId peer : peers()) {
    const auto found = progress_.find(peer);
    if (found != progress_.end() && !batch_in_flight(found->second)) {
      send_append(out, peer);
    }
  }
}

// A batch unanswered for one heartbeat interval counts as lost and is resent.
bool Engine::batch_in_flight(const Progress& progress) const {
  return progress.inflight != 0 &&
         now_ - progress.inflight_tick <= static_cast<std::uint64_t>(config_.heartbeat_interval);
}

bool Engine::check_quorum() const {
  const auto window = static_cast<std::uint64_t>(config_.election_timeout_min);
  return membership_.is_commit_quorum([&](NodeId voter) {
    if (voter == id_) {
      return true;
    }
    const auto found = progress_.find(voter);
    return found != progress_.end() && now_ - found->second.last_ack_tick <= window;
  });
}

void Engine::send_append(StepResult& out, NodeId to) {
  auto found = progress_.find(to);
  if (found == progress_.end()) {
    return;
  }
  Progress& progress = found->second;
  if (progress.next_index == 0) {
    progress.next_index = 1;
  }
  if (progress.next_index > last_index_ + 1) {
    progress.next_index = last_index_ + 1;
  }
  // The prefix was purged. A new voter or learner starts at index 1 and takes
  // this path once a snapshot exists.
  if (progress.next_index < first_available_index()) {
    send_snapshot(out, to);
    return;
  }

  AppendEntriesRequest request;
  request.vote = vote_;
  request.leader_commit = commit_index_;
  request.heartbeat_seq = heartbeat_seq_;
  request.sent_tick = now_;
  const LogIndex next = progress.next_index;
  if (next > 1) {
    request.prev_log_id = log_id(next - 1);
  }
  if (!batch_in_flight(progress)) {
    std::size_t bytes = 0;
    for (LogIndex index = next; index <= last_index_; ++index) {
      const LogEntry* entry = find(index);
      if (entry == nullptr ||
          (!request.entries.empty() && bytes + entry->data.size() > config_.max_append_bytes)) {
        break;
      }
      bytes += entry->data.size();
      request.entries.push_back(*entry);
    }
    progress.inflight = request.entries.empty() ? 0 : request.entries.back().id.index;
    progress.inflight_tick = now_;
  }
  Outbound message;
  message.to = to;
  message.payload = std::move(request);
  out.outbound.push_back(std::move(message));
}

void Engine::send_vote_requests(StepResult& out,
                                bool pre_vote,
                                const Vote& vote,
                                std::optional<Vote> transfer_from) {
  VoteRequest request;
  request.vote = vote;
  request.last_log_id = last_log_id();
  // PreVote never carries a transfer. The field would not be consulted.
  if (!pre_vote) {
    request.leadership_transfer_from = std::move(transfer_from);
  }
  for (NodeId voter : membership_.voters()) {
    if (voter == id_) {
      continue;
    }
    Outbound message;
    message.to = voter;
    if (pre_vote) {
      PreVoteRequest wrapped;
      wrapped.body = request;
      wrapped.probe = pre_campaign_ ? pre_campaign_->probe : 0;
      message.payload = std::move(wrapped);
    } else {
      message.payload = RequestVote{request};
    }
    out.outbound.push_back(std::move(message));
  }
}

void Engine::pre_elect(StepResult& out) {
  if (leading_ || follower_lease_valid()) {
    return;
  }
  // A new probe supersedes an unfinished campaign so a late vote response
  // cannot still appoint this node.
  campaign_.reset();
  Vote probed;
  probed.leader.term = vote_.leader.term + 1;
  probed.leader.node = id_;
  probed.committed = false;
  Campaign campaign;
  campaign.vote = probed;
  campaign.grants.insert(id_);
  campaign.probe = ++next_probe_;
  pre_campaign_ = campaign;
  if (has_quorum(pre_campaign_->grants)) {
    elect(out);
    return;
  }
  role_ = Role::Follower;
  send_vote_requests(out, true, probed);
}

void Engine::elect(StepResult& out, std::optional<Vote> transfer_from) {
  pre_campaign_.reset();
  // A transfer election was requested by the leader the target still follows.
  // The lease that would suppress an ordinary campaign does not apply.
  if (!transfer_from && leading_ && leader_quorum_lease_valid()) {
    return;
  }
  step_down(out);
  Vote candidate_vote;
  candidate_vote.leader.term = vote_.leader.term + 1;
  candidate_vote.leader.node = id_;
  candidate_vote.committed = false;

  Campaign campaign;
  campaign.vote = candidate_vote;
  campaign.grants.insert(id_);
  campaign_ = campaign;
  update_vote(out, candidate_vote);
  if (!campaign_) {
    return;
  }
  if (has_quorum(campaign_->grants)) {
    establish_leader(out);
    return;
  }
  role_ = Role::Candidate;
  send_vote_requests(out, false, candidate_vote, std::move(transfer_from));
}

void Engine::adopt_membership(StepResult& out, Membership next) {
  if (next == membership_) {
    return;
  }
  membership_ = std::move(next);
  out.commands.push_back(save_membership_command(membership_));
  if (leading_) {
    sync_progress();
  }
}

Membership Engine::infer_base(const Membership& stored) const {
  if (!memberships_.empty()) {
    const Membership* decoded = &memberships_.begin()->second;
    // The entry records the learner set from before it was appended. A
    // version-1 joint entry has no learners, so the old voter config is enough.
    if (decoded->is_joint() && decoded->configs().size() == 2) {
      const std::vector<NodeId>& base_learners =
          decoded->has_prior_learners() ? decoded->prior_learners() : decoded->learners();
      return Membership{decoded->configs().front(), base_learners, decoded->config_quorum(0)};
    }
    if (decoded->has_prior_learners() || decoded->has_prior_quorum()) {
      const std::vector<NodeId>& base_learners =
          decoded->has_prior_learners() ? decoded->prior_learners() : decoded->learners();
      const Quorum base_quorum =
          decoded->has_prior_quorum() ? decoded->prior_quorum() : decoded->config_quorum(0);
      return Membership{decoded->voters(), base_learners, base_quorum};
    }
    return stored;
  }
  return stored;
}

Membership Engine::membership_from_log() const {
  return memberships_.empty() ? base_membership_ : memberships_.rbegin()->second;
}

void Engine::index_membership(const LogEntry& entry) {
  if (entry.kind != EntryKind::Membership) {
    return;
  }
  if (std::optional<Membership> decoded = Membership::decode(entry.data)) {
    memberships_[entry.id.index] = std::move(*decoded);
  }
}

void Engine::sync_progress() {
  if (!leading_) {
    return;
  }
  const std::vector<NodeId> peer_ids = peers();
  std::set<NodeId> wanted(peer_ids.begin(), peer_ids.end());
  for (auto it = progress_.begin(); it != progress_.end();) {
    if (wanted.find(it->first) == wanted.end()) {
      it = progress_.erase(it);
    } else {
      ++it;
    }
  }
  for (NodeId voter : wanted) {
    if (progress_.find(voter) != progress_.end()) {
      continue;
    }
    Progress progress;
    // Index 1 asks for a snapshot when the prefix has been purged, and for the
    // log itself when it has not.
    progress.next_index = 1;
    progress.match_index = 0;
    progress.last_ack_tick = now_;
    progress_.emplace(voter, progress);
  }
}

void Engine::continue_membership(StepResult& out) {
  if (!leading_ || continuing_) {
    return;
  }
  RaiseFlag guard(continuing_);
  const Membership* joint = nullptr;
  Membership latest;
  if (memberships_.empty()) {
    // A committed joint can live only in the snapshot after the entry was purged.
    if (!snapshot_ || !snapshot_->meta.membership.is_joint() ||
        snapshot_->meta.membership.configs().size() != 2) {
      return;
    }
    joint = &snapshot_->meta.membership;
  } else {
    if (memberships_.rbegin()->first > commit_index_) {
      return;
    }
    // A copy: append_local below adds to the index.
    latest = memberships_.rbegin()->second;
    if (!latest.is_joint()) {
      if (!latest.contains(id_)) {
        step_down(out);
        campaign_.reset();
        pre_campaign_.reset();
      }
      return;
    }
    if (latest.configs().size() != 2) {
      return;
    }
    joint = &latest;
  }
  // The uniform target becomes effective when it is appended. It commits
  // under that new config, which no longer requires the old voters. Learners
  // carry forward, including a voter demoted into the learner set. The new
  // config keeps the quorum stored on that side of the joint entry.
  const std::vector<NodeId> prior = joint->learners();
  const Membership uniform{joint->configs()[1], joint->learners_after_joint(),
                           joint->config_quorum(1)};
  append_local(out, EntryKind::Membership, uniform.encode_for_log(prior));
}

void Engine::establish_leader(StepResult& out) {
  if (!campaign_) {
    return;
  }
  Vote committed = campaign_->vote;
  committed.committed = true;
  update_vote(out, committed);
}

void Engine::enqueue_applies(StepResult& out) {
  if (!manual_apply_) {
    apply_next(out, SIZE_MAX);
  }
}

void Engine::apply_next(StepResult& out, std::size_t max) {
  for (; max > 0 && last_applied_ < commit_index_; --max) {
    const LogEntry* entry = find(last_applied_ + 1);
    if (entry == nullptr) {
      break;
    }
    ++last_applied_;
    out.commands.push_back(apply_command(*entry));
  }
}

StepResult Engine::take_applies(std::size_t max) {
  StepResult out;
  apply_next(out, max);
  serve_reads(out);
  return out;
}

bool Engine::ready() const {
  return leading_ && role_ == Role::Leader && commit_index_ >= term_start_ && last_applied_ >= term_start_;
}

bool Engine::voters_matched(LogIndex index) const {
  if (!leading_) {
    return false;
  }
  for (NodeId voter : membership_.voters()) {
    if (voter == id_) {
      if (durable_index() < index) {
        return false;
      }
      continue;
    }
    const auto found = progress_.find(voter);
    if (found == progress_.end() || found->second.match_index < index) {
      return false;
    }
  }
  return true;
}

std::size_t Engine::payload_bytes(LogIndex after, LogIndex upto) const {
  std::size_t bytes = 0;
  for (LogIndex index = after + 1; index <= upto; ++index) {
    if (const LogEntry* entry = find(index)) {
      bytes += entry->data.size();
    }
  }
  return bytes;
}

Membership Engine::membership_at(LogIndex index) const {
  const auto next = memberships_.upper_bound(index);
  return next == memberships_.begin() ? base_membership_ : std::prev(next)->second;
}

void Engine::compact(StepResult& out) {
  if (!snapshot_) {
    return;
  }
  LogIndex upto = snapshot_->meta.last_included.index;
  std::size_t kept = 0;
  while (upto > purged_.index) {
    const LogEntry* entry = find(upto);
    if (entry == nullptr) {
      return;
    }
    kept += entry->data.size() + kEntryOverhead;
    if (kept > config_.log_retain_bytes) {
      break;
    }
    --upto;
  }
  if (upto <= purged_.index) {
    return;
  }
  purged_ = find(upto)->id;
  while (!log_.empty() && log_.front().id.index <= upto) {
    log_.pop_front();
  }
  out.commands.push_back(purge_command(upto));
}

StepResult Engine::on_local_snapshot(SnapshotInfo snapshot) {
  StepResult out;
  const LogIndex covered = snapshot.meta.last_included.index;
  if (!initialized_ || covered <= compacted_index() || covered > commit_index_) {
    return out;
  }
  base_membership_ = snapshot.meta.membership;
  memberships_.erase(memberships_.begin(), memberships_.upper_bound(covered));
  snapshot_ = std::move(snapshot);
  compact(out);
  return out;
}

void Engine::install_snapshot(StepResult& out, SnapshotInfo snapshot) {
  const LogId covered = snapshot.meta.last_included;
  const LogEntry* local = find(covered.index);
  const bool keep_suffix = purged_ == covered || (local != nullptr && local->id == covered);
  const Membership previous = membership_;
  if (!keep_suffix) {
    log_.clear();
    purged_ = covered;
    emit_reset(out, covered);
    last_index_ = covered.index;
    commit_index_ = covered.index;
  }
  base_membership_ = snapshot.meta.membership;
  snapshot_ = std::move(snapshot);
  memberships_.clear();
  for (const LogEntry& entry : log_) {
    if (entry.id.index > covered.index) {
      index_membership(entry);
    }
  }
  commit_index_ = std::max(commit_index_, covered.index);
  // The snapshot itself is durable, so nothing below it waits for the log.
  durable_ = std::max(durable_, covered.index);
  verified_ = std::max(verified_, covered.index);
  last_applied_ = covered.index;
  membership_ = membership_from_log();
  if (membership_ != previous) {
    out.commands.push_back(save_membership_command(membership_));
    if (leading_) {
      sync_progress();
    }
  }
  compact(out);
  enqueue_applies(out);
}

InstallStep Engine::on_install(const InstallSnapshotRequest& request) {
  InstallStep step;
  step.response.request_vote = request.vote;
  step.response.responder_vote = vote_;
  step.response.follower_index = last_applied_;
  step.response.snapshot_id = request.meta.snapshot_id;
  step.response.sent_tick = request.sent_tick;
  step.response.voter_timeout_min = static_cast<std::uint64_t>(config_.election_timeout_min);
  if (!initialized_) {
    step.response.rejected_by_vote = true;
    return step;
  }
  if (!update_vote(step.step, request.vote)) {
    step.response.rejected_by_vote = true;
    step.response.responder_vote = vote_;
    return step;
  }
  if (!leading_) {
    note_leader_contact();
  }
  step.response.responder_vote = vote_;
  if (installing_snapshot_) {
    step.deferred = true;
    return step;
  }
  const LogIndex incoming_index = request.meta.last_included.index;
  if (request.meta.snapshot_id.empty() || request.meta.membership.empty() || incoming_index == 0 ||
      incoming_index <= last_applied_ || incoming_index <= compacted_index()) {
    step.response.stale = true;
    return step;
  }
  const bool same = incoming_ && incoming_->meta == request.meta && incoming_->sender == request.vote;
  if (!same && request.offset == 0) {
    incoming_ = IncomingSnapshot{request.meta, request.vote, 0};
  } else if (!same) {
    incoming_.reset();
    return step;
  }
  if (request.offset != incoming_->received) {
    // A chunk already stored, resent: tell the leader where this copy is.
    if (request.offset + request.data.size() <= incoming_->received) {
      step.response.success = true;
      step.response.received = incoming_->received;
    } else {
      incoming_.reset();
    }
    return step;
  }
  Command chunk;
  chunk.kind = CommandKind::WriteChunk;
  chunk.offset = request.offset;
  chunk.data = request.data;
  step.step.commands.push_back(std::move(chunk));
  incoming_->received += request.data.size();
  step.response.success = true;
  step.response.received = incoming_->received;
  if (!request.done) {
    return step;
  }
  installing_snapshot_ = SnapshotInfo{incoming_->meta, incoming_->received};
  incoming_.reset();
  pending_install_ = {request.vote.leader.node, step.response};
  step.deferred = true;
  Command adopt;
  adopt.kind = CommandKind::AdoptSnapshot;
  adopt.snapshot = *installing_snapshot_;
  step.step.commands.push_back(std::move(adopt));
  return step;
}

StepResult Engine::on_install_adopted(bool ok) {
  StepResult out;
  if (!installing_snapshot_) {
    return out;
  }
  SnapshotInfo snapshot = std::move(*installing_snapshot_);
  installing_snapshot_.reset();
  InstallSnapshotResponse response = std::move(pending_install_.response);
  response.success = ok;
  response.installed = ok;
  if (ok) {
    install_snapshot(out, std::move(snapshot));
  }
  response.follower_index = last_applied_;
  response.responder_vote = vote_;
  out.outbound.push_back({pending_install_.leader, std::move(response)});
  return out;
}

StepResult Engine::on_install_response(NodeId from, const InstallSnapshotResponse& response) {
  StepResult out;
  if (response.responder_vote > vote_) {
    update_vote(out, response.responder_vote.non_committed());
  }
  if (!leading_ || response.request_vote != vote_) {
    return out;
  }
  auto found = progress_.find(from);
  if (found == progress_.end()) {
    return out;
  }
  Progress& progress = found->second;
  if (response.rejected_by_vote) {
    return out;
  }
  // A delayed ack for a previous image must not move this transfer.
  if (!snapshot_ || response.snapshot_id != snapshot_->meta.snapshot_id) {
    return out;
  }
  progress.last_ack_tick = now_;
  if (response.installed || response.stale) {
    progress.inflight = 0;
    // Trust the follower's applied index. The leader may have compacted
    // further while this reply was in flight; using the local snapshot index
    // would skip a prefix the follower has not installed.
    LogIndex caught = response.follower_index;
    if (caught > last_index_) {
      caught = last_index_;
    }
    if (caught > progress.match_index) {
      progress.match_index = caught;
    }
    progress.next_index = progress.match_index + 1;
    progress.snapshot_offset = 0;
    note_read_lease(progress, response.sent_tick, response.voter_timeout_min);
    const LogIndex before = commit_index_;
    advance_commit(out);
    if (commit_index_ > before) {
      replicate_all(out);
    } else {
      send_append(out, from);
    }
    drive_transfer(out);
    return out;
  }
  if (response.success) {
    note_read_lease(progress, response.sent_tick, response.voter_timeout_min);
    // A reply to a resent chunk must not start a second stream of chunks.
    if (response.received > progress.snapshot_offset) {
      progress.snapshot_offset = response.received;
      progress.inflight = 0;
      send_append(out, from);
    }
    return out;
  }
  progress.snapshot_offset = 0;
  progress.inflight = 0;
  return out;
}

void Engine::send_snapshot(StepResult& out, NodeId to) {
  if (!snapshot_) {
    return;
  }
  auto found = progress_.find(to);
  if (found == progress_.end()) {
    return;
  }
  Progress& progress = found->second;
  if (progress.snapshot_id != snapshot_->meta.snapshot_id) {
    progress.snapshot_id = snapshot_->meta.snapshot_id;
    progress.snapshot_offset = 0;
    progress.inflight = 0;
  }
  if (batch_in_flight(progress)) {
    return;
  }
  progress.inflight = snapshot_->meta.last_included.index;
  progress.inflight_tick = now_;
  if (progress.snapshot_offset > snapshot_->size) {
    progress.snapshot_offset = 0;
  }
  const std::uint64_t remain = snapshot_->size - progress.snapshot_offset;
  std::uint64_t chunk = config_.max_snapshot_chunk;
  if (chunk == 0 || chunk > remain) {
    chunk = remain;
  }
  InstallSnapshotRequest request;
  request.vote = vote_;
  request.meta = snapshot_->meta;
  request.offset = progress.snapshot_offset;
  request.length = static_cast<std::uint32_t>(chunk);
  request.done = progress.snapshot_offset + chunk == snapshot_->size;
  request.sent_tick = now_;
  Outbound message;
  message.to = to;
  message.payload = std::move(request);
  out.outbound.push_back(std::move(message));
}

bool Engine::leader_transfer_active() const {
  return transfer_ && transfer_->status == Transfer::Status::Running;
}

bool Engine::electable_target(NodeId target) const {
  if (target == 0 || target == id_ || !membership_.contains(target) || membership_.is_learner(target)) {
    return false;
  }
  // Best case: every current voter grants. That is an election quorum of
  // every config, including a joint pair and a non-default threshold, or the
  // membership cannot elect anyone. A learner is not a voter and cannot grant.
  return membership_.is_election_quorum([](NodeId) { return true; });
}

bool Engine::transfer_target_caught_up(NodeId target) const {
  const auto found = progress_.find(target);
  return found != progress_.end() && found->second.match_index >= last_index_;
}

void Engine::observe_transfer() {
  if (!transfer_ || transfer_->status != Transfer::Status::Running) {
    return;
  }
  if (!vote_.committed || vote_.leader.node == 0 || vote_.leader.node == id_) {
    return;
  }
  if (vote_.leader.node == transfer_->target) {
    transfer_->status = Transfer::Status::Succeeded;
  } else {
    transfer_->status = Transfer::Status::Failed;
  }
}

void Engine::send_timeout_now(StepResult& out) {
  if (!transfer_ || !leading_) {
    return;
  }
  TimeoutNow request;
  request.leader = vote_;
  request.last_log_id = last_log_id();
  Outbound message;
  message.to = transfer_->target;
  message.payload = std::move(request);
  out.outbound.push_back(std::move(message));
}

void Engine::drive_transfer(StepResult& out) {
  if (!leader_transfer_active()) {
    return;
  }
  observe_transfer();
  if (!leader_transfer_active()) {
    return;
  }
  if (!electable_target(transfer_->target)) {
    transfer_->status = Transfer::Status::Failed;
    return;
  }
  // The first time the target matches, start the election window even if the
  // catch-up bound expires on this same tick. A target that is still behind
  // when the bound expires fails without a TimeoutNow.
  if (leading_ && transfer_target_caught_up(transfer_->target)) {
    const bool first = !transfer_->timeout_sent;
    send_timeout_now(out);
    if (first) {
      transfer_->timeout_sent = true;
      transfer_->deadline = now_ + static_cast<std::uint64_t>(config_.election_timeout_min);
      return;
    }
  }
  if (now_ >= transfer_->deadline) {
    transfer_->status = Transfer::Status::Failed;
  }
}

TransferStart Engine::begin_transfer(NodeId target) {
  TransferStart started;
  if (!initialized_ || !leading_ || role_ != Role::Leader) {
    return started;
  }
  if (leader_transfer_active() || !electable_target(target)) {
    return started;
  }
  Transfer handoff;
  handoff.target = target;
  handoff.authorizing = vote_;
  handoff.deadline = now_ + static_cast<std::uint64_t>(config_.election_timeout_min);
  handoff.status = Transfer::Status::Running;
  transfer_ = handoff;
  send_append(started.step, target);
  drive_transfer(started.step);
  started.accepted = true;
  return started;
}

Result<void> Engine::poll_transfer() const {
  if (!initialized_) {
    return Result<void>::failure(Error::NotInitialized);
  }
  if (!transfer_) {
    return Result<void>::failure(Error::Rejected);
  }
  switch (transfer_->status) {
    case Transfer::Status::Running:
      return Result<void>::failure(Error::Pending);
    case Transfer::Status::Succeeded:
      return Result<void>::success();
    case Transfer::Status::Failed:
      return Result<void>::failure(Error::TransferFailed);
  }
  return Result<void>::failure(Error::Rejected);
}

StepResult Engine::on_timeout_now(const TimeoutNow& request) {
  StepResult out;
  // Learners are not voters and must not campaign. A leader does not campaign
  // on its own TimeoutNow.
  if (!initialized_ || leading_ || !membership_.contains(id_)) {
    return out;
  }
  if (!request.leader.committed || request.leader != vote_) {
    return out;
  }
  if (!log_is_up_to_date(last_log_id(), request.last_log_id)) {
    return out;
  }
  // The first TimeoutNow already moved the vote. Another one must not bump
  // the term again.
  if (vote_ > request.leader) {
    return out;
  }
  elect(out, request.leader);
  return out;
}

}  // namespace nextfs::raft
