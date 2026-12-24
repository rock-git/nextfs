// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#pragma once

#include "common/serde/Serde.h"
#include "common/utils/Result.h"
#include "raft/Messages.h"

#include <string>
#include <utility>

// Serde bindings for Raft envelopes. nextfs-raft itself stays free of the RPC
// library; this header is the only place the two encodings meet.
namespace nextfs::serde {
namespace raft_rpc_wire {

inline Result<Void> missing(std::string_view what) {
  return makeError(StatusCode::kSerdeInsufficientLength, fmt::format("raft rpc: {}", what));
}

}  // namespace raft_rpc_wire

template <>
struct SerdeMethod<raft::LeaderId> {
  static void serialize(const raft::LeaderId& o, auto& out) {
    ::nextfs::serde::serialize(o.term, out);
    ::nextfs::serde::serialize(o.node, out);
  }

  static Result<Void> deserialize(raft::LeaderId& o, auto& in) {
    // Binary Out prepends, so fields come back in reverse serialize order.
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.node, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.term, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::LogId> {
  static void serialize(const raft::LogId& o, auto& out) {
    ::nextfs::serde::serialize(o.term, out);
    ::nextfs::serde::serialize(o.node, out);
    ::nextfs::serde::serialize(o.index, out);
  }

  static Result<Void> deserialize(raft::LogId& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.index, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.node, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.term, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::Vote> {
  static void serialize(const raft::Vote& o, auto& out) {
    ::nextfs::serde::serialize(o.leader, out);
    ::nextfs::serde::serialize(o.committed, out);
  }

  static Result<Void> deserialize(raft::Vote& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.committed, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.leader, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::Membership> {
  static void serialize(const raft::Membership& o, auto& out) { ::nextfs::serde::serialize(o.encode(), out); }

  static Result<Void> deserialize(raft::Membership& o, auto& in) {
    std::string bytes;
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(bytes, in));
    auto decoded = raft::Membership::decode(bytes);
    if (!decoded) {
      return raft_rpc_wire::missing("invalid membership");
    }
    o = std::move(*decoded);
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::LogEntry> {
  static void serialize(const raft::LogEntry& o, auto& out) {
    ::nextfs::serde::serialize(o.id, out);
    ::nextfs::serde::serialize(o.kind, out);
    ::nextfs::serde::serialize(o.data, out);
  }

  static Result<Void> deserialize(raft::LogEntry& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.data, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.kind, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.id, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::SnapshotMeta> {
  static void serialize(const raft::SnapshotMeta& o, auto& out) {
    ::nextfs::serde::serialize(o.last_included, out);
    ::nextfs::serde::serialize(o.membership, out);
    ::nextfs::serde::serialize(o.snapshot_id, out);
  }

  static Result<Void> deserialize(raft::SnapshotMeta& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.snapshot_id, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.membership, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.last_included, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::VoteRequest> {
  static void serialize(const raft::VoteRequest& o, auto& out) {
    ::nextfs::serde::serialize(o.vote, out);
    ::nextfs::serde::serialize(o.last_log_id, out);
    ::nextfs::serde::serialize(o.leadership_transfer_from, out);
  }

  static Result<Void> deserialize(raft::VoteRequest& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.leadership_transfer_from, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.last_log_id, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.vote, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::VoteResponse> {
  static void serialize(const raft::VoteResponse& o, auto& out) {
    ::nextfs::serde::serialize(o.vote, out);
    ::nextfs::serde::serialize(o.last_log_id, out);
    ::nextfs::serde::serialize(o.granted, out);
  }

  static Result<Void> deserialize(raft::VoteResponse& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.granted, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.last_log_id, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.vote, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::AppendEntriesRequest> {
  static void serialize(const raft::AppendEntriesRequest& o, auto& out) {
    ::nextfs::serde::serialize(o.vote, out);
    ::nextfs::serde::serialize(o.prev_log_id, out);
    ::nextfs::serde::serialize(o.entries, out);
    ::nextfs::serde::serialize(o.leader_commit, out);
    ::nextfs::serde::serialize(o.heartbeat_seq, out);
    ::nextfs::serde::serialize(o.sent_tick, out);
  }

  static Result<Void> deserialize(raft::AppendEntriesRequest& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.sent_tick, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.heartbeat_seq, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.leader_commit, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.entries, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.prev_log_id, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.vote, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::AppendEntriesResponse> {
  static void serialize(const raft::AppendEntriesResponse& o, auto& out) {
    ::nextfs::serde::serialize(o.responder_vote, out);
    ::nextfs::serde::serialize(o.request_vote, out);
    ::nextfs::serde::serialize(o.success, out);
    ::nextfs::serde::serialize(o.rejected_by_vote, out);
    ::nextfs::serde::serialize(o.match_index, out);
    ::nextfs::serde::serialize(o.heartbeat_seq, out);
    ::nextfs::serde::serialize(o.sent_tick, out);
    ::nextfs::serde::serialize(o.voter_timeout_min, out);
    ::nextfs::serde::serialize(o.probed_next, out);
    ::nextfs::serde::serialize(o.hint_next, out);
    ::nextfs::serde::serialize(o.compacted, out);
  }

  static Result<Void> deserialize(raft::AppendEntriesResponse& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.compacted, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.hint_next, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.probed_next, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.voter_timeout_min, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.sent_tick, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.heartbeat_seq, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.match_index, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.rejected_by_vote, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.success, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.request_vote, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.responder_vote, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::InstallSnapshotRequest> {
  static void serialize(const raft::InstallSnapshotRequest& o, auto& out) {
    ::nextfs::serde::serialize(o.vote, out);
    ::nextfs::serde::serialize(o.meta, out);
    ::nextfs::serde::serialize(o.offset, out);
    ::nextfs::serde::serialize(o.data, out);
    ::nextfs::serde::serialize(o.done, out);
    ::nextfs::serde::serialize(o.sent_tick, out);
  }

  static Result<Void> deserialize(raft::InstallSnapshotRequest& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.sent_tick, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.done, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.data, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.offset, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.meta, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.vote, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::InstallSnapshotResponse> {
  static void serialize(const raft::InstallSnapshotResponse& o, auto& out) {
    ::nextfs::serde::serialize(o.responder_vote, out);
    ::nextfs::serde::serialize(o.request_vote, out);
    ::nextfs::serde::serialize(o.success, out);
    ::nextfs::serde::serialize(o.rejected_by_vote, out);
    ::nextfs::serde::serialize(o.stale, out);
    ::nextfs::serde::serialize(o.installed, out);
    ::nextfs::serde::serialize(o.received, out);
    ::nextfs::serde::serialize(o.follower_index, out);
    ::nextfs::serde::serialize(o.snapshot_id, out);
    ::nextfs::serde::serialize(o.sent_tick, out);
    ::nextfs::serde::serialize(o.voter_timeout_min, out);
  }

  static Result<Void> deserialize(raft::InstallSnapshotResponse& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.voter_timeout_min, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.sent_tick, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.snapshot_id, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.follower_index, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.received, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.installed, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.stale, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.rejected_by_vote, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.success, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.request_vote, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.responder_vote, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::PreVoteRequest> {
  static void serialize(const raft::PreVoteRequest& o, auto& out) {
    ::nextfs::serde::serialize(o.body, out);
    ::nextfs::serde::serialize(o.probe, out);
  }

  static Result<Void> deserialize(raft::PreVoteRequest& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.probe, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.body, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::PreVoteResponse> {
  static void serialize(const raft::PreVoteResponse& o, auto& out) {
    ::nextfs::serde::serialize(o.body, out);
    ::nextfs::serde::serialize(o.probe, out);
  }

  static Result<Void> deserialize(raft::PreVoteResponse& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.probe, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.body, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::RequestVote> {
  static void serialize(const raft::RequestVote& o, auto& out) { ::nextfs::serde::serialize(o.body, out); }

  static Result<Void> deserialize(raft::RequestVote& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.body, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::RequestVoteResponse> {
  static void serialize(const raft::RequestVoteResponse& o, auto& out) { ::nextfs::serde::serialize(o.body, out); }

  static Result<Void> deserialize(raft::RequestVoteResponse& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.body, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::TimeoutNow> {
  static void serialize(const raft::TimeoutNow& o, auto& out) {
    ::nextfs::serde::serialize(o.leader, out);
    ::nextfs::serde::serialize(o.last_log_id, out);
  }

  static Result<Void> deserialize(raft::TimeoutNow& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.last_log_id, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.leader, in));
    return Void{};
  }
};

template <>
struct SerdeMethod<raft::Envelope> {
  static void serialize(const raft::Envelope& o, auto& out) {
    ::nextfs::serde::serialize(o.from, out);
    ::nextfs::serde::serialize(o.to, out);
    ::nextfs::serde::serialize(o.group, out);
    ::nextfs::serde::serialize(o.payload, out);
  }

  static Result<Void> deserialize(raft::Envelope& o, auto& in) {
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.payload, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.group, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.to, in));
    RETURN_AND_LOG_ON_ERROR(::nextfs::serde::deserialize(o.from, in));
    return Void{};
  }
};

}  // namespace nextfs::serde
