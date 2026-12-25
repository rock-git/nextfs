// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#include "test/unit/raft/Cluster.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <system_error>
#include <variant>
#include <vector>

#include <unistd.h>

namespace nextfs::raft {
namespace {

class TempDir {
 public:
  TempDir() {
    static std::atomic<std::uint64_t> seq{0};
    path_ = std::filesystem::temp_directory_path() /
            ("raft-snap-" + std::to_string(::getpid()) + "-" + std::to_string(seq.fetch_add(1)));
    std::filesystem::create_directories(path_);
  }

  TempDir(const TempDir&) = delete;
  TempDir& operator=(const TempDir&) = delete;

  ~TempDir() {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }

  const std::filesystem::path& path() const { return path_; }

 private:
  std::filesystem::path path_;
};

LogEntry entry(Term term, NodeId node, LogIndex index, EntryKind kind, std::string data = {}) {
  LogEntry value;
  value.id = LogId{term, node, index};
  value.kind = kind;
  value.data = std::move(data);
  return value;
}

LogEntry app(LogIndex index, std::string data) {
  return entry(1, 1, index, EntryKind::Application, std::move(data));
}

test::Snapshot image_of(LogId id, Membership membership, std::string data) {
  test::Snapshot snapshot;
  snapshot.meta.last_included = id;
  snapshot.meta.membership = std::move(membership);
  snapshot.meta.snapshot_id = snapshot_id_from(id);
  snapshot.data = std::move(data);
  return snapshot;
}

SnapshotInfo info_of(const test::Snapshot& snapshot) {
  return {snapshot.meta, snapshot.data.size()};
}

std::string read_bytes(const std::filesystem::path& path) {
  std::ifstream in(path, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

void write_bytes(const std::filesystem::path& path, const std::string& bytes) {
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  ASSERT_TRUE(out.good());
  out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  out.flush();
  ASSERT_TRUE(out.good());
}

Config pinned(int timeout) {
  Config config;
  config.heartbeat_interval = 1;
  config.election_timeout_min = timeout;
  config.election_timeout_max = timeout;
  config.enable_pre_vote = true;
  config.log_retain_bytes = 0;
  return config;
}

TEST(SnapshotStateMachine, BuildAndInstallReplaceAppliedState) {
  MemoryStateMachine built;
  ASSERT_TRUE(built.apply(entry(1, 1, 1, EntryKind::Blank)).ok());
  std::string binary("a");
  binary.push_back('\0');
  binary.push_back('b');
  ASSERT_TRUE(built.apply(entry(1, 1, 2, EntryKind::Application, binary)).ok());
  ASSERT_TRUE(built.apply(entry(1, 1, 3, EntryKind::Application, "c")).ok());
  const auto bytes = built.build_snapshot();
  ASSERT_TRUE(bytes.ok()) << bytes.error();

  MemoryStateMachine installed;
  const SnapshotMeta meta = image_of(LogId{1, 1, 3}, Membership{{1, 2}}, *bytes).meta;
  ASSERT_TRUE(installed.install_snapshot(meta, *bytes).ok());
  EXPECT_EQ(installed.last_applied(), 3u);
  ASSERT_EQ(installed.data().size(), 2u);
  EXPECT_EQ(installed.data()[0], binary);
  EXPECT_EQ(installed.data()[1], "c");

  EXPECT_EQ(installed.install_snapshot(image_of(LogId{1, 1, 2}, Membership{{1}}, {}).meta, *bytes).error(),
            Error::Rejected);
  EXPECT_EQ(installed.last_applied(), 3u);
  EXPECT_EQ(installed.data().size(), 2u);

  EXPECT_FALSE(installed.install_snapshot(meta, "nope").ok());
  EXPECT_EQ(installed.last_applied(), 3u);
}

TEST(MemoryLogStorage, SnapshotSurvivesPurgeAndSuffixTruncate) {
  MemoryLogStorage storage;
  ASSERT_TRUE(storage.append({app(1, "one"), app(2, "two"), app(3, "three"), app(4, "four")}).ok());
  const test::Snapshot snapshot =
      image_of(LogId{2, 1, 2}, Membership::joint_of({1, 2}, {2, 3}), "state");
  ASSERT_TRUE(test::save_snapshot(storage, snapshot).ok());

  const auto loaded = test::load_snapshot(storage);
  ASSERT_TRUE(loaded.ok());
  ASSERT_TRUE(loaded.value().has_value());
  EXPECT_EQ(loaded.value()->meta, snapshot.meta);
  EXPECT_EQ(loaded.value()->data, "state");
  ASSERT_EQ(storage.read(1, 10).value().size(), 4u);

  EXPECT_FALSE(storage.truncate_from(2).ok());
  EXPECT_EQ(storage.read(1, 10).value().size(), 4u);
  EXPECT_TRUE(test::load_snapshot(storage).value().has_value());

  ASSERT_TRUE(storage.truncate_from(4).ok());
  ASSERT_EQ(storage.read(1, 10).value().size(), 3u);
  EXPECT_EQ(storage.read(1, 10).value().back().data, "three");

  ASSERT_TRUE(storage.purge_through(2).ok());
  const auto kept = storage.read(1, 10);
  ASSERT_TRUE(kept.ok());
  ASSERT_EQ(kept.value().size(), 1u);
  EXPECT_EQ(kept.value().front().id.index, 3u);
  EXPECT_EQ(kept.value().front().data, "three");
  EXPECT_FALSE(storage.append({app(1, "nope")}).ok());
  ASSERT_TRUE(storage.append({app(4, "four")}).ok());

  const test::Snapshot older = image_of(LogId{1, 1, 1}, Membership{{1}}, "old");
  EXPECT_FALSE(test::save_snapshot(storage, older).ok());
  EXPECT_EQ(test::load_snapshot(storage).value()->meta.last_included.index, 2u);
  EXPECT_FALSE(storage.purge_through(1).ok());

  ASSERT_TRUE(storage.truncate_from(0).ok());
  EXPECT_TRUE(storage.read(1, 10).value().empty());
  EXPECT_EQ(test::load_snapshot(storage).value()->data, "state");
  EXPECT_FALSE(storage.append({app(1, "reset")}).ok());
  ASSERT_TRUE(storage.append({app(3, "after")}).ok());
  EXPECT_EQ(storage.read(1, 10).value().front().data, "after");
}

TEST(FileLogStorage, SnapshotRoundTripPurgeAndReopen) {
  TempDir dir;
  const std::filesystem::path path = dir.path();
  const test::Snapshot snapshot =
      image_of(LogId{4, 2, 2}, Membership::joint_of({3, 1}, {1, 4}), std::string("bin\0ary", 7));
  {
    // One batch per segment, so purging through 2 drops a whole segment.
    FileLogStorage storage(path, 1);
    ASSERT_TRUE(storage.append({app(1, "one"), app(2, "two")}).ok());
    ASSERT_TRUE(storage.append({app(3, "three"), app(4, "four")}).ok());
    ASSERT_TRUE(test::save_snapshot(storage, snapshot).ok());
    EXPECT_FALSE(std::filesystem::exists(path / "metadata.tmp"));
    ASSERT_EQ(storage.read(1, 10).value().size(), 4u);
    EXPECT_FALSE(storage.truncate_from(2).ok());
    ASSERT_TRUE(storage.purge_through(2).ok());
    const auto kept = storage.read(1, 10);
    ASSERT_TRUE(kept.ok());
    ASSERT_EQ(kept.value().size(), 2u);
    EXPECT_EQ(kept.value()[0].id.index, 3u);
    EXPECT_EQ(kept.value()[0].data, "three");
    EXPECT_EQ(kept.value()[1].data, "four");
    ASSERT_TRUE(storage.truncate_from(4).ok());
    EXPECT_EQ(storage.read(1, 10).value().size(), 1u);
    EXPECT_EQ(test::load_snapshot(storage).value()->meta, snapshot.meta);
  }

  FileLogStorage reopened(path);
  const auto loaded = test::load_snapshot(reopened);
  ASSERT_TRUE(loaded.ok()) << loaded.error();
  ASSERT_TRUE(loaded.value().has_value());
  EXPECT_EQ(loaded.value()->meta, snapshot.meta);
  EXPECT_EQ(loaded.value()->data, snapshot.data);
  EXPECT_TRUE(loaded.value()->meta.membership.is_joint());
  const auto kept = reopened.read(1, 10);
  ASSERT_TRUE(kept.ok());
  ASSERT_EQ(kept.value().size(), 1u);
  EXPECT_EQ(kept.value().front().data, "three");
  EXPECT_FALSE(reopened.append({app(2, "rewind")}).ok());
  ASSERT_TRUE(reopened.append({app(4, "next")}).ok());
  EXPECT_FALSE(reopened.truncate_from(2).ok());
  EXPECT_EQ(test::load_snapshot(reopened).value()->meta.last_included.index, 2u);
}

TEST(FileLogStorage, IncompleteSnapshotIsIgnored) {
  TempDir dir;
  const auto path = dir.path();
  const test::Snapshot snapshot = image_of(LogId{1, 1, 2}, Membership{{1, 2, 3}}, "kept-state");
  {
    FileLogStorage storage(path, 1);
    ASSERT_TRUE(storage.append({app(1, "one"), app(2, "two")}).ok());
    ASSERT_TRUE(storage.append({app(3, "three")}).ok());
    ASSERT_TRUE(test::save_snapshot(storage, snapshot).ok());
  }
  write_bytes(path / "metadata.tmp", std::string("partial-snapshot"));

  {
    FileLogStorage storage(path);
    const auto loaded = test::load_snapshot(storage);
    ASSERT_TRUE(loaded.ok()) << loaded.error();
    ASSERT_TRUE(loaded.value().has_value());
    EXPECT_EQ(loaded.value()->data, "kept-state");
    ASSERT_EQ(storage.read(1, 10).value().size(), 3u);
    EXPECT_FALSE(std::filesystem::exists(path / "metadata.tmp"));
    ASSERT_TRUE(storage.purge_through(2).ok());
    ASSERT_EQ(storage.read(1, 10).value().size(), 1u);
    EXPECT_EQ(storage.read(1, 10).value().front().data, "three");
  }

  FileLogStorage again(path);
  EXPECT_EQ(again.read(1, 10).value().front().data, "three");
  EXPECT_EQ(test::load_snapshot(again).value()->data, "kept-state");
}

TEST(FileLogStorage, CorruptSnapshotFailsOpenAndLeavesTheLog) {
  TempDir dir;
  const auto path = dir.path();
  {
    FileLogStorage storage(path);
    ASSERT_TRUE(storage.append({app(1, "survive")}).ok());
    ASSERT_TRUE(test::save_snapshot(storage, image_of(LogId{1, 1, 1}, Membership{{1}}, "state")).ok());
  }
  const auto log_bytes = read_bytes(path / "log.1");
  std::string broken = read_bytes(path / "snapshot.meta");
  ASSERT_FALSE(broken.empty());
  broken.back() = static_cast<char>(static_cast<unsigned char>(broken.back()) ^ 0xffu);
  write_bytes(path / "snapshot.meta", broken);

  FileLogStorage storage(path);
  EXPECT_FALSE(test::load_snapshot(storage).ok());
  EXPECT_FALSE(storage.read(1, 10).ok());
  EXPECT_EQ(read_bytes(path / "log.1"), log_bytes);
  EXPECT_NE(log_bytes.find("survive"), std::string::npos);
}

TEST(FileLogStorage, CorruptSnapshotDoesNotRepairATornLog) {
  TempDir dir;
  const auto path = dir.path();
  const auto log_path = path / "log.1";
  {
    FileLogStorage storage(path);
    ASSERT_TRUE(storage.append({app(1, "one"), app(2, "two"), app(3, "three")}).ok());
    ASSERT_TRUE(test::save_snapshot(storage, image_of(LogId{1, 1, 1}, Membership{{1}}, "state")).ok());
  }
  std::string torn = read_bytes(log_path);
  ASSERT_GT(torn.size(), 20u);
  torn.resize(torn.size() - 10);
  write_bytes(log_path, torn);
  std::string broken = read_bytes(path / "snapshot.meta");
  ASSERT_FALSE(broken.empty());
  broken.back() = static_cast<char>(static_cast<unsigned char>(broken.back()) ^ 0xffu);
  write_bytes(path / "snapshot.meta", broken);

  FileLogStorage storage(path);
  EXPECT_FALSE(storage.read(1, 10).ok());
  EXPECT_EQ(read_bytes(log_path), torn);
}

TEST(FileLogStorage, PurgedSuffixKeepsTornTailRecovery) {
  TempDir dir;
  const auto path = dir.path();
  const auto log_path = path / "log.2";
  const test::Snapshot snapshot = image_of(LogId{1, 1, 1}, Membership{{1, 2}}, "state");
  {
    FileLogStorage storage(path, 1);
    ASSERT_TRUE(storage.append({app(1, "covered")}).ok());
    ASSERT_TRUE(storage.append({app(2, "keep-two"), app(3, "keep-three"), app(4, "drop-four")}).ok());
    ASSERT_TRUE(test::save_snapshot(storage, snapshot).ok());
    ASSERT_TRUE(storage.purge_through(1).ok());
  }
  {
    std::string bytes = read_bytes(log_path);
    ASSERT_GT(bytes.size(), 20u);
    bytes.resize(bytes.size() - 10);
    write_bytes(log_path, bytes);
  }

  FileLogStorage storage(path);
  const auto kept = storage.read(1, 10);
  ASSERT_TRUE(kept.ok()) << kept.error();
  ASSERT_EQ(kept.value().size(), 2u);
  EXPECT_EQ(kept.value()[0].id.index, 2u);
  EXPECT_EQ(kept.value()[0].data, "keep-two");
  EXPECT_EQ(kept.value()[1].data, "keep-three");
  EXPECT_EQ(test::load_snapshot(storage).value()->data, "state");
  EXPECT_FALSE(storage.append({app(2, "rewind")}).ok());
  ASSERT_TRUE(storage.append({app(4, "replacement")}).ok());
  EXPECT_EQ(storage.read(2, 10).value().back().data, "replacement");
}

TEST(EngineSnapshot, RecoverUsesSnapshotMembershipThenLaterLogEntries) {
  std::vector<LogEntry> log;
  log.push_back(app(1, "old"));
  log.push_back(app(2, "covered"));
  LogEntry membership_entry;
  membership_entry.id = LogId{3, 1, 3};
  membership_entry.kind = EntryKind::Membership;
  membership_entry.data = Membership::joint_of({1, 2, 3}, {3, 4}).encode();
  log.push_back(membership_entry);
  log.push_back(app(4, "later"));

  Engine engine(2, pinned(5));
  const test::Snapshot snapshot = image_of(LogId{1, 1, 2}, Membership{{1, 2, 3}}, "state");
  const StepResult recovered =
      engine.recover(Membership{{9}}, Vote{}, log, 0, info_of(snapshot));
  EXPECT_EQ(engine.membership(), Membership::joint_of({1, 2, 3}, {3, 4}));
  ASSERT_EQ(engine.log().size(), 2u);
  EXPECT_EQ(engine.log().front().id.index, 3u);
  EXPECT_EQ(engine.log().back().data, "later");
  EXPECT_EQ(engine.compacted_index(), 2u);
  EXPECT_EQ(engine.commit_index(), 2u);
  EXPECT_EQ(engine.last_applied(), 2u);
  EXPECT_EQ(engine.first_available_index(), 3u);
  bool purged = false;
  for (const Command& command : recovered.commands) {
    if (command.kind == CommandKind::Purge && command.index == 2) {
      purged = true;
    }
    EXPECT_NE(command.kind, CommandKind::Truncate);
  }
  EXPECT_TRUE(purged);

  Engine bare(2, pinned(5));
  const StepResult only_snapshot =
      bare.recover(Membership{{9}}, Vote{}, {app(1, "old"), app(2, "covered")}, 0, info_of(snapshot));
  EXPECT_EQ(bare.membership(), (Membership{{1, 2, 3}}));
  EXPECT_TRUE(bare.log().empty());
  EXPECT_EQ(bare.last_index(), 2u);
  bool saved = false;
  for (const Command& command : only_snapshot.commands) {
    if (command.kind == CommandKind::SaveMembership) {
      saved = true;
      EXPECT_EQ(command.membership, (Membership{{1, 2, 3}}));
    }
  }
  EXPECT_TRUE(saved);
}

TEST(EngineSnapshot, StaleInstallIsIgnoredAndANewerImageKeepsAMatchingSuffix) {
  Engine engine(2, pinned(5));
  Vote vote;
  vote.leader = LeaderId{4, 1};
  vote.committed = true;
  std::vector<LogEntry> log;
  log.push_back(entry(1, 1, 1, EntryKind::Blank));
  log.push_back(entry(1, 1, 2, EntryKind::Application, "a"));
  log.push_back(entry(1, 1, 3, EntryKind::Application, "b"));
  log.push_back(entry(1, 1, 4, EntryKind::Application, "c"));
  log.push_back(entry(2, 1, 5, EntryKind::Application, "keep"));
  const test::Snapshot current = image_of(LogId{1, 1, 3}, Membership{{1, 2}}, "state");
  engine.recover(Membership{{1, 2}}, vote, log, 3, info_of(current));
  ASSERT_EQ(engine.log().size(), 2u);
  EXPECT_EQ(engine.log().front().data, "c");

  InstallSnapshotRequest stale;
  stale.vote = vote;
  stale.meta = image_of(LogId{1, 1, 2}, Membership{{1, 2}}, "older").meta;
  stale.data = "older";
  stale.done = true;
  const InstallStep rejected = engine.on_install(stale);
  EXPECT_TRUE(rejected.response.stale);
  EXPECT_FALSE(rejected.response.installed);
  EXPECT_TRUE(rejected.step.commands.empty());
  EXPECT_EQ(engine.compacted_index(), 3u);
  EXPECT_EQ(engine.log().front().data, "c");
  EXPECT_EQ(rejected.response.follower_index, 3u);

  InstallSnapshotRequest same = stale;
  same.meta = current.meta;
  same.data = current.data;
  EXPECT_TRUE(engine.on_install(same).response.stale);

  const std::string payload = "next-state";
  InstallSnapshotRequest newer;
  newer.vote = vote;
  newer.meta = image_of(LogId{1, 1, 4}, Membership{{1, 2, 3}}, payload).meta;
  newer.data = payload.substr(0, 4);
  newer.offset = 0;
  newer.done = false;
  const InstallStep partial = engine.on_install(newer);
  EXPECT_TRUE(partial.response.success);
  EXPECT_FALSE(partial.response.installed);
  EXPECT_EQ(partial.response.received, 4u);
  EXPECT_EQ(engine.compacted_index(), 3u);

  newer.offset = 4;
  newer.data = payload.substr(4);
  newer.done = true;
  const InstallStep last = engine.on_install(newer);
  ASSERT_TRUE(last.deferred) << "the reply waits for the image to be adopted";
  ASSERT_TRUE(engine.installing().has_value());
  EXPECT_EQ(engine.installing()->size, payload.size());
  const StepResult installed = engine.on_install_adopted(true);
  ASSERT_EQ(installed.outbound.size(), 1u);
  EXPECT_TRUE(std::get<InstallSnapshotResponse>(installed.outbound[0].payload).installed);
  EXPECT_EQ(engine.compacted_index(), 4u);
  EXPECT_EQ(engine.last_applied(), 4u);
  EXPECT_EQ(engine.membership(), (Membership{{1, 2, 3}}));
  ASSERT_EQ(engine.log().size(), 1u);
  EXPECT_EQ(engine.log().front().id.index, 5u);
  EXPECT_EQ(engine.log().front().data, "keep");
  ASSERT_FALSE(last.step.commands.empty());
  EXPECT_EQ(last.step.commands.back().kind, CommandKind::AdoptSnapshot);
  bool purged = false;
  for (const Command& command : installed.commands) {
    if (command.kind == CommandKind::Purge && command.index == 4) {
      purged = true;
    }
    EXPECT_NE(command.kind, CommandKind::Truncate);
    EXPECT_NE(command.kind, CommandKind::ResetLog);
  }
  EXPECT_TRUE(purged);
}

TEST(EngineSnapshot, ConflictingSnapshotDropsTheSuffix) {
  Engine engine(2, pinned(5));
  Vote vote;
  vote.leader = LeaderId{3, 1};
  vote.committed = true;
  std::vector<LogEntry> log{entry(1, 1, 1, EntryKind::Application, "a"),
                            entry(9, 9, 2, EntryKind::Application, "diverge"),
                            entry(9, 9, 3, EntryKind::Application, "tail")};
  engine.recover(Membership{{1, 2}}, vote, std::move(log), 1);

  InstallSnapshotRequest request;
  request.vote = vote;
  request.meta = image_of(LogId{1, 1, 2}, Membership{{2, 4}}, "snap").meta;
  request.data = "snap";
  request.done = true;
  ASSERT_TRUE(engine.on_install(request).deferred);
  const StepResult installed = engine.on_install_adopted(true);
  EXPECT_TRUE(engine.log().empty());
  EXPECT_EQ(engine.membership(), (Membership{{2, 4}}));
  EXPECT_EQ(engine.last_applied(), 2u);
  bool reset = false;
  for (const Command& command : installed.commands) {
    reset |= command.kind == CommandKind::ResetLog && command.id == LogId{1, 1, 2};
  }
  EXPECT_TRUE(reset);
}

std::uint64_t prevote_probe(const StepResult& step) {
  for (const Outbound& message : step.outbound) {
    if (const auto* request = std::get_if<PreVoteRequest>(&message.payload)) {
      return request->probe;
    }
  }
  return 0;
}

void become_leader(Engine& engine) {
  std::uint64_t probe = 0;
  for (int tick = 0; tick < 8 && engine.role() != Role::Leader; ++tick) {
    probe = std::max(probe, prevote_probe(engine.on_tick()));
    if (probe != 0 && engine.role() != Role::Leader && engine.term() == 0) {
      PreVoteResponse grant;
      grant.probe = probe;
      grant.body.granted = true;
      engine.on_pre_vote_response(2, grant);
    }
    if (engine.role() == Role::Candidate) {
      VoteResponse vote;
      vote.granted = true;
      vote.vote = engine.vote();
      engine.on_vote_response(2, vote);
    }
  }
}

void ack_from(Engine& engine, NodeId from) {
  AppendEntriesResponse response;
  response.success = true;
  response.request_vote = engine.vote();
  response.responder_vote = engine.vote().non_committed();
  response.match_index = engine.last_index();
  engine.on_append_response(from, response);
}

// What a runtime does after writing a local image through the applied index.
LogIndex compact_now(Engine& engine) {
  const LogId id = *engine.log_id(engine.last_applied());
  engine.on_local_snapshot({{id, engine.membership_at(id.index), snapshot_id_from(id)}, 5});
  return engine.compacted_index();
}

bool sends_current_snapshot(const StepResult& step, NodeId to, LogIndex index) {
  bool saw = false;
  for (const Outbound& message : step.outbound) {
    if (message.to != to) {
      continue;
    }
    if (std::holds_alternative<AppendEntriesRequest>(message.payload)) {
      return false;
    }
    if (const auto* request = std::get_if<InstallSnapshotRequest>(&message.payload)) {
      if (request->meta.last_included.index != index) {
        return false;
      }
      saw = true;
    }
  }
  return saw;
}

TEST(EngineSnapshot, InstallReplyDoesNotSkipANewerLocalSnapshot) {
  Engine engine(1, pinned(4));
  engine.recover(Membership{{1, 2, 3}}, Vote{}, {});
  become_leader(engine);
  ASSERT_EQ(engine.role(), Role::Leader);

  ASSERT_TRUE(engine.propose("one").accepted);
  ack_from(engine, 2);
  ASSERT_TRUE(engine.propose("two").accepted);
  ack_from(engine, 2);
  const LogIndex first_index = compact_now(engine);
  ASSERT_GT(first_index, 0u);
  const std::string first_id = engine.snapshot_meta()->snapshot_id;

  ASSERT_TRUE(engine.propose("three").accepted);
  ack_from(engine, 2);
  const LogIndex second_index = compact_now(engine);
  ASSERT_GT(second_index, first_index);

  InstallSnapshotResponse installed;
  installed.success = true;
  installed.installed = true;
  installed.request_vote = engine.vote();
  installed.responder_vote = engine.vote().non_committed();
  installed.follower_index = first_index;
  installed.snapshot_id = first_id;
  const StepResult followed = engine.on_install_response(3, installed);
  EXPECT_FALSE(sends_current_snapshot(followed, 3, second_index)) << engine.debug();
  EXPECT_TRUE(sends_current_snapshot(engine.on_tick(), 3, second_index)) << engine.debug();

  InstallSnapshotResponse stale;
  stale.stale = true;
  stale.request_vote = engine.vote();
  stale.responder_vote = engine.vote().non_committed();
  stale.follower_index = first_index;
  Engine other(1, pinned(4));
  other.recover(Membership{{1, 2, 3}}, Vote{}, {});
  become_leader(other);
  ASSERT_TRUE(other.propose("one").accepted);
  ack_from(other, 2);
  ASSERT_TRUE(other.propose("two").accepted);
  ack_from(other, 2);
  const LogIndex stale_index = compact_now(other);
  const std::string stale_id = other.snapshot_meta()->snapshot_id;
  ASSERT_TRUE(other.propose("three").accepted);
  ack_from(other, 2);
  const LogIndex newer_index = compact_now(other);
  stale.follower_index = stale_index;
  stale.snapshot_id = stale_id;
  stale.request_vote = other.vote();
  stale.responder_vote = other.vote().non_committed();
  const StepResult ignored = other.on_install_response(3, stale);
  EXPECT_FALSE(sends_current_snapshot(ignored, 3, newer_index)) << other.debug();
  EXPECT_TRUE(sends_current_snapshot(other.on_tick(), 3, newer_index)) << other.debug();
}

TEST(EngineSnapshot, LeaderSendsSnapshotToANewVoter) {
  Engine engine(1, pinned(2));
  engine.recover(Membership{{1}}, Vote{}, {});
  engine.on_tick();
  engine.on_tick();
  ASSERT_EQ(engine.role(), Role::Leader);
  ASSERT_TRUE(engine.propose("hello").accepted);
  ASSERT_EQ(compact_now(engine), 2u);
  EXPECT_TRUE(engine.log().empty());

  const ProposeResult changed = engine.change_membership({1, 2});
  ASSERT_TRUE(changed.accepted);
  bool saw_snapshot = false;
  for (const Outbound& message : changed.step.outbound) {
    if (message.to != 2) {
      continue;
    }
    const auto* request = std::get_if<InstallSnapshotRequest>(&message.payload);
    ASSERT_NE(request, nullptr);
    EXPECT_EQ(request->offset, 0u);
    EXPECT_EQ(request->length, 5u);
    EXPECT_TRUE(request->done);
    EXPECT_EQ(request->meta.last_included.index, 2u);
    saw_snapshot = true;
  }
  EXPECT_TRUE(saw_snapshot);
}

TEST(NodeSnapshot, OpenPurgesAPrefixLeftBehindByACrash) {
  TempDir dir;
  auto storage = std::make_shared<FileLogStorage>(dir.path(), 1);
  MemoryStateMachine seeded;
  ASSERT_TRUE(seeded.apply(entry(1, 1, 1, EntryKind::Blank)).ok());
  ASSERT_TRUE(seeded.apply(entry(1, 1, 2, EntryKind::Application, "kept")).ok());
  const auto bytes = seeded.build_snapshot();
  ASSERT_TRUE(bytes.ok());
  ASSERT_TRUE(storage->save_membership(Membership{{1, 2}}).ok());
  Vote vote;
  vote.leader = LeaderId{2, 1};
  vote.committed = true;
  ASSERT_TRUE(storage->save_vote(vote).ok());
  ASSERT_TRUE(storage
                  ->append({entry(1, 1, 1, EntryKind::Blank),
                            entry(1, 1, 2, EntryKind::Application, "kept")})
                  .ok());
  ASSERT_TRUE(storage->append({entry(2, 1, 3, EntryKind::Application, "suffix")}).ok());
  ASSERT_TRUE(test::save_snapshot(*storage, image_of(LogId{1, 1, 2}, Membership{{1, 2}}, *bytes)).ok());
  ASSERT_EQ(storage->read(1, 10).value().size(), 3u);

  auto machine = std::make_shared<MemoryStateMachine>();
  RaftNode node(1, pinned(6), storage, machine, nullptr);
  ASSERT_TRUE(node.initialized());
  EXPECT_EQ(node.compacted_index(), 2u);
  EXPECT_EQ(node.first_available_index(), 3u);
  ASSERT_EQ(node.log().size(), 1u);
  EXPECT_EQ(node.log().front().data, "suffix");
  EXPECT_EQ(node.membership(), (Membership{{1, 2}}));
  ASSERT_EQ(machine->data().size(), 1u);
  EXPECT_EQ(machine->data().front(), "kept");
  const auto stored = storage->read(1, 10);
  ASSERT_TRUE(stored.ok());
  ASSERT_EQ(stored.value().size(), 1u);
  EXPECT_EQ(stored.value().front().data, "suffix");
}

class SnapshotCluster : public ::testing::TestWithParam<test::StorageMode> {};

TEST_P(SnapshotCluster, RestartRestoresSnapshotAndReplaysTheSuffix) {
  test::Cluster cluster({1, 2, 3}, test::fast_config(4), true, GetParam());
  ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(1); }, 30)) << cluster.debug();
  ASSERT_TRUE(cluster.node(1).write("kept").ok());
  ASSERT_TRUE(cluster.node(1).write("also").ok());
  ASSERT_TRUE(cluster.until(
      [&] {
        return cluster.machine(1).data().size() == 2 && cluster.machine(2).data().size() == 2 &&
               cluster.machine(3).data().size() == 2;
      },
      30))
      << cluster.debug();
  ASSERT_TRUE(cluster.snapshot(1).ok()) << cluster.debug();
  ASSERT_TRUE(cluster.node(1).write("later").ok());
  ASSERT_TRUE(cluster.until(
      [&] { return cluster.machine(2).data().size() == 3 && cluster.machine(3).data().size() == 3; },
      30))
      << cluster.debug();

  const auto meta = cluster.node(1).snapshot_meta();
  ASSERT_TRUE(meta.has_value());
  EXPECT_EQ(meta->membership, (Membership{{1, 2, 3}}));
  EXPECT_FALSE(cluster.log_contains(1, "kept"));
  EXPECT_TRUE(cluster.log_contains(1, "later"));
  EXPECT_GT(cluster.node(1).first_available_index(), 1u);

  cluster.restart(1);
  ASSERT_TRUE(cluster.node(1).snapshot_meta().has_value());
  ASSERT_EQ(cluster.machine(1).data().size(), 2u) << cluster.debug();
  EXPECT_EQ(cluster.machine(1).data()[0], "kept");
  EXPECT_EQ(cluster.machine(1).data()[1], "also");
  EXPECT_TRUE(cluster.log_contains(1, "later"));
  EXPECT_FALSE(cluster.log_contains(1, "kept"));
  EXPECT_EQ(cluster.node(1).membership(), (Membership{{1, 2, 3}}));

  ASSERT_TRUE(cluster.until(
      [&] {
        return cluster.machine(1).data().size() == 3 && cluster.machine(1).data().back() == "later";
      },
      40))
      << cluster.debug();
}

TEST_P(SnapshotCluster, UncommittedSuffixIsNotCompacted) {
  test::Cluster cluster({1, 2, 3}, test::fast_config(4), true, GetParam());
  ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(1); }, 30)) << cluster.debug();
  ASSERT_TRUE(cluster.node(1).write("kept").ok());
  ASSERT_TRUE(cluster.until(
      [&] { return cluster.machine(1).data().size() == 1 && cluster.machine(2).data().size() == 1; },
      20))
      << cluster.debug();
  cluster.isolate(1);
  ASSERT_TRUE(cluster.node(1).write("transient").ok()) << cluster.debug();
  ASSERT_TRUE(cluster.snapshot(1).ok()) << cluster.debug();

  const auto meta = cluster.node(1).snapshot_meta();
  ASSERT_TRUE(meta.has_value());
  EXPECT_FALSE(cluster.log_contains(1, "kept"));
  EXPECT_TRUE(cluster.log_contains(1, "transient"));
  LogIndex transient_index = 0;
  for (const LogEntry& item : cluster.node(1).log()) {
    if (item.data == "transient") {
      transient_index = item.id.index;
    }
  }
  EXPECT_GT(transient_index, meta->last_included.index);
  ASSERT_EQ(cluster.machine(1).data().size(), 1u);
  EXPECT_EQ(cluster.machine(1).data().front(), "kept");
  EXPECT_EQ(cluster.node(1).snapshot_meta()->membership, (Membership{{1, 2, 3}}));
}

TEST_P(SnapshotCluster, LaggingFollowerCatchesUpFromASnapshot) {
  Config config = test::fast_config(4);
  config.max_snapshot_chunk = 3;
  test::Cluster cluster({1, 2, 3}, config, true, GetParam());
  ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(1); }, 30)) << cluster.debug();
  cluster.stop(3);
  ASSERT_TRUE(cluster.node(1).write("alpha").ok());
  ASSERT_TRUE(cluster.node(1).write("beta").ok());
  ASSERT_TRUE(cluster.until(
      [&] { return cluster.machine(1).data().size() == 2 && cluster.machine(2).data().size() == 2; },
      20))
      << cluster.debug();
  ASSERT_TRUE(cluster.snapshot(1).ok()) << cluster.debug();
  ASSERT_TRUE(cluster.node(1).write("gamma").ok());
  ASSERT_TRUE(cluster.until([&] { return cluster.machine(2).data().size() == 3; }, 20))
      << cluster.debug();
  EXPECT_GT(cluster.node(1).first_available_index(), 1u);
  EXPECT_FALSE(cluster.log_contains(1, "alpha"));

  cluster.restart(3);
  ASSERT_TRUE(cluster.until(
      [&] {
        return cluster.node(3).snapshot_meta().has_value() && cluster.machine(3).data().size() == 3;
      },
      40))
      << cluster.debug();
  EXPECT_EQ(cluster.machine(3).data()[0], "alpha");
  EXPECT_EQ(cluster.machine(3).data()[1], "beta");
  EXPECT_EQ(cluster.machine(3).data()[2], "gamma");
  EXPECT_FALSE(cluster.log_contains(3, "alpha"));
  EXPECT_FALSE(cluster.log_contains(3, "beta"));
  EXPECT_TRUE(cluster.log_contains(3, "gamma"));
  EXPECT_EQ(cluster.node(3).snapshot_meta()->last_included.index,
            cluster.node(1).snapshot_meta()->last_included.index);
}

TEST_P(SnapshotCluster, NewVoterCatchesUpFromASnapshot) {
  Config config = test::fast_config(4);
  config.max_snapshot_chunk = 4;
  test::Cluster cluster({1, 2, 3}, config, true, GetParam());
  ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(1); }, 30)) << cluster.debug();
  ASSERT_TRUE(cluster.node(1).write("alpha").ok());
  ASSERT_TRUE(cluster.node(1).write("beta").ok());
  ASSERT_TRUE(cluster.until(
      [&] { return cluster.machine(2).data().size() == 2 && cluster.machine(3).data().size() == 2; },
      20))
      << cluster.debug();
  ASSERT_TRUE(cluster.snapshot(1).ok()) << cluster.debug();
  EXPECT_FALSE(cluster.log_contains(1, "alpha"));

  cluster.add_node(4);
  ASSERT_TRUE(cluster.node(1).change_membership({1, 2, 3, 4}).ok()) << cluster.debug();
  ASSERT_TRUE(cluster.until(
      [&] {
        return cluster.node(4).snapshot_meta().has_value() && cluster.machine(4).data().size() == 2 &&
               cluster.node(4).membership().voters() == std::vector<NodeId>{1, 2, 3, 4};
      },
      80))
      << cluster.debug();
  EXPECT_EQ(cluster.machine(4).data()[0], "alpha");
  EXPECT_EQ(cluster.machine(4).data()[1], "beta");
  EXPECT_FALSE(cluster.log_contains(4, "alpha"));
  EXPECT_FALSE(cluster.log_contains(4, "beta"));
  EXPECT_GT(cluster.node(4).first_available_index(), 1u);
}

TEST_P(SnapshotCluster, FollowerCompactsLocallyAndStillReplicates) {
  test::Cluster cluster({1, 2, 3}, test::fast_config(4), true, GetParam());
  ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(1); }, 30)) << cluster.debug();
  ASSERT_TRUE(cluster.node(1).write("kept").ok());
  ASSERT_TRUE(cluster.until([&] { return cluster.machine(2).data().size() == 1; }, 20))
      << cluster.debug();
  ASSERT_EQ(cluster.node(2).role(), Role::Follower);
  ASSERT_TRUE(cluster.snapshot(2).ok()) << cluster.debug();
  EXPECT_FALSE(cluster.log_contains(2, "kept"));
  EXPECT_TRUE(cluster.log_contains(1, "kept"));
  ASSERT_EQ(cluster.machine(2).data().size(), 1u);
  EXPECT_EQ(cluster.machine(2).data().front(), "kept");

  ASSERT_TRUE(cluster.node(1).write("next").ok());
  ASSERT_TRUE(cluster.until(
      [&] { return cluster.machine(2).data().size() == 2 && cluster.machine(2).data().back() == "next"; },
      20))
      << cluster.debug();
  EXPECT_TRUE(cluster.log_contains(2, "next"));
}

TEST(EngineSnapshot, CompactedRejectionAdvancesTheProbe) {
  Engine leader(1, pinned(4));
  leader.recover(Membership{{1, 2}}, Vote{}, {});
  become_leader(leader);
  ASSERT_EQ(leader.role(), Role::Leader) << leader.debug();
  ASSERT_TRUE(leader.propose("one").accepted);
  ASSERT_TRUE(leader.propose("two").accepted);
  ASSERT_TRUE(leader.propose("three").accepted);

  AppendEntriesResponse rejected;
  rejected.success = false;
  rejected.compacted = true;
  rejected.probed_next = 1;
  rejected.hint_next = 4;
  rejected.request_vote = leader.vote();
  rejected.responder_vote = leader.vote().non_committed();
  const StepResult stepped = leader.on_append_response(2, rejected);
  bool saw = false;
  for (const Outbound& message : stepped.outbound) {
    if (message.to != 2) {
      continue;
    }
    const auto* request = std::get_if<AppendEntriesRequest>(&message.payload);
    ASSERT_NE(request, nullptr);
    ASSERT_FALSE(request->entries.empty());
    EXPECT_EQ(request->entries.front().id.index, 4u);
    saw = true;
  }
  EXPECT_TRUE(saw) << leader.debug();
}

TEST(EngineSnapshot, CompactedJointStillFinishes) {
  Engine engine(1, pinned(4));
  const Membership joint = Membership::joint_of({1, 2, 3}, {1, 2, 4});
  engine.recover(joint, Vote{}, {}, 2, info_of(image_of(LogId{1, 1, 2}, joint, "state")));
  EXPECT_TRUE(engine.membership().is_joint());
  become_leader(engine);
  ASSERT_EQ(engine.role(), Role::Leader) << engine.debug();
  ack_from(engine, 2);

  bool finished = false;
  for (const LogEntry& item : engine.log()) {
    if (item.kind != EntryKind::Membership) {
      continue;
    }
    const std::optional<Membership> decoded = Membership::decode(item.data);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_FALSE(decoded->is_joint());
    EXPECT_EQ(decoded->voters(), (std::vector<NodeId>{1, 2, 4}));
    finished = true;
  }
  EXPECT_TRUE(finished) << engine.debug();
}

class CursorMachine final : public RaftStateMachine {
 public:
  explicit CursorMachine(LogIndex applied) : last_(applied) {}

  Result<void> apply(const LogEntry& applied) override {
    if (applied.id.index > last_) {
      last_ = applied.id.index;
    }
    return Result<void>::success();
  }

  LogIndex last_applied() const override { return last_; }

  Result<void> install_snapshot(const SnapshotMeta& meta, std::string_view) override {
    ++installs;
    if (meta.last_included.index < last_) {
      return Result<void>::failure(Error::Rejected);
    }
    last_ = meta.last_included.index;
    return Result<void>::success();
  }

  int installs{0};

 private:
  LogIndex last_;
};

TEST(NodeSnapshot, KeepsAStateMachineAheadOfTheSnapshot) {
  auto storage = std::make_shared<MemoryLogStorage>();
  ASSERT_TRUE(storage->save_membership(Membership{{1}}).ok());
  ASSERT_TRUE(storage->save_vote(Vote{}).ok());
  const LogEntry first = entry(1, 1, 1, EntryKind::Application, "a");
  const LogEntry second = entry(1, 1, 2, EntryKind::Application, "b");
  ASSERT_TRUE(storage->append({first, second}).ok());
  ASSERT_TRUE(test::save_snapshot(*storage, image_of(first.id, Membership{{1}}, "state")).ok());

  auto machine = std::make_shared<CursorMachine>(2);
  RaftNode node(1, pinned(6), storage, machine, nullptr);
  EXPECT_TRUE(node.initialized());
  EXPECT_EQ(machine->installs, 0);
  EXPECT_EQ(machine->last_applied(), 2u);
  ASSERT_EQ(node.log().size(), 1u);
  EXPECT_EQ(node.log().front().id.index, 2u);
}

// Executes a write on the leader and snapshots it before it commits.
SnapshotMeta snapshot_uncommitted(test::Cluster& cluster, NodeId leader, const std::string& data) {
  const Result<LogIndex> index = cluster.node(leader).write(data);
  EXPECT_TRUE(index.ok());
  Result<SnapshotFile> file = cluster.node(leader).begin_snapshot(*cluster.node(leader).log_id(index.value()));
  EXPECT_TRUE(file.ok()) << file.error();
  EXPECT_TRUE(cluster.node(leader).finish_snapshot(file.value().meta).ok());
  EXPECT_TRUE(cluster.node(leader).snapshot_pending(file.value().meta));
  EXPECT_FALSE(cluster.node(leader).snapshot_meta().has_value());
  return file.value().meta;
}

TEST(NodeSnapshot, AnUncommittedSnapshotTakesEffectOnceItsEntryCommits) {
  test::Cluster cluster({1, 2, 3}, test::fast_config(8), true, test::StorageMode::File);
  ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(1); }, 30)) << cluster.debug();
  const SnapshotMeta meta = snapshot_uncommitted(cluster, 1, "later");
  cluster.tick_n(2);
  EXPECT_FALSE(cluster.node(1).snapshot_pending(meta));
  ASSERT_TRUE(cluster.node(1).snapshot_meta().has_value()) << cluster.debug();
  EXPECT_EQ(cluster.node(1).snapshot_meta()->last_included, meta.last_included);
}

TEST(NodeSnapshot, AnUncommittedSnapshotIsDiscardedWhenItsEntryIsReplaced) {
  test::Cluster cluster({1, 2, 3}, test::fast_config(8), true, test::StorageMode::File);
  ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(1); }, 30)) << cluster.debug();
  cluster.isolate(1);
  const SnapshotMeta meta = snapshot_uncommitted(cluster, 1, "lost");
  const auto other_leader = [&] {
    return cluster.node(2).role() == Role::Leader || cluster.node(3).role() == Role::Leader;
  };
  ASSERT_TRUE(cluster.until(other_leader, 40)) << cluster.debug();
  ASSERT_TRUE(cluster.node(cluster.node(2).role() == Role::Leader ? 2 : 3).write("won").ok());
  cluster.heal();
  ASSERT_TRUE(cluster.until([&] { return cluster.machine(1).data().size() == 1; }, 20))
      << cluster.debug();
  EXPECT_FALSE(cluster.node(1).snapshot_pending(meta));
  EXPECT_FALSE(cluster.node(1).snapshot_meta().has_value());
  EXPECT_FALSE(std::filesystem::exists(cluster.data_directory(1) / "metadata.tmp"));
}

// An id that is no longer the entry at that index must not be snapshotted.
TEST(NodeSnapshot, RejectsAStaleId) {
  test::Cluster cluster({1}, test::fast_config(2), false);
  ASSERT_TRUE(cluster.until([&] { return cluster.node(1).role() == Role::Leader; }, 5));
  ASSERT_TRUE(cluster.node(1).write("a").ok());
  LogId stale = *cluster.node(1).log_id(2);
  --stale.term;
  EXPECT_EQ(cluster.node(1).begin_snapshot(stale).error(), Error::Rejected);
  EXPECT_EQ(cluster.node(1).begin_snapshot(LogId{1, 1, 9}).error(), Error::Rejected);
}

// Within the retained log a follower gets entries; past it, the image.
TEST(NodeSnapshot, RetentionDecidesBetweenLogAndImage) {
  for (const bool within : {true, false}) {
    Config config = test::fast_config(8);
    config.log_retain_bytes = within ? 1 << 20 : 100;
    config.max_snapshot_chunk = 7;
    test::Cluster cluster({1, 2, 3}, config, true, test::StorageMode::File);
    ASSERT_TRUE(cluster.until([&] { return cluster.agreed_on(1); }, 30)) << cluster.debug();
    cluster.isolate(3);
    for (int i = 0; i < 10; ++i) {
      ASSERT_TRUE(cluster.node(1).write("row" + std::to_string(i)).ok());
    }
    ASSERT_TRUE(cluster.until([&] { return cluster.machine(1).data().size() == 10; }, 10));
    ASSERT_TRUE(cluster.snapshot(1).ok()) << cluster.debug();
    if (within) {
      EXPECT_EQ(cluster.node(1).first_available_index(), 1u);
    } else {
      // 48 bytes a row: two of them fit under the 100 retained.
      EXPECT_EQ(cluster.node(1).first_available_index(), cluster.node(1).compacted_index() - 1);
    }
    cluster.heal();
    ASSERT_TRUE(cluster.until([&] { return cluster.machine(3).data() == cluster.machine(1).data(); }, 60))
        << cluster.debug();
    EXPECT_EQ(cluster.node(3).snapshot_meta().has_value(), !within);
    cluster.restart(3);
    ASSERT_TRUE(cluster.until([&] { return cluster.machine(3).data() == cluster.machine(1).data(); }, 60))
        << cluster.debug();
  }
}

// The disk as a crash leaves it at each step of writing, receiving, adopting
// and purging: every one must reopen with all ten rows.
TEST(NodeSnapshot, SurvivesACrashAtEveryStep) {
  Config config = pinned(4);
  MemoryStateMachine full;
  std::vector<LogEntry> log{entry(1, 1, 1, EntryKind::Blank)};
  ASSERT_TRUE(full.apply(log.back()).ok());
  for (LogIndex index = 2; index <= 11; ++index) {
    log.push_back(app(index, "row" + std::to_string(index)));
    ASSERT_TRUE(full.apply(log.back()).ok());
  }
  MemoryStateMachine part;
  for (std::size_t i = 0; i < 6; ++i) {
    ASSERT_TRUE(part.apply(log[i]).ok());
  }
  const std::string newer = full.build_snapshot().value();
  const test::Snapshot older = image_of(log[5].id, Membership{{1}}, part.build_snapshot().value());

  enum Crash { ChildHalfWritten, Received, RenamedNotNamed, AdoptedNotPurged, PurgedHalfway, Count };
  for (int crash = 0; crash < Count; ++crash) {
    TempDir dir;
    const auto path = dir.path();
    {
      FileLogStorage storage(path, 1);
      ASSERT_TRUE(storage.save_membership(Membership{{1}}).ok());
      ASSERT_TRUE(storage.save_vote(Vote{{1, 1}, true}).ok());
      for (const LogEntry& item : log) {
        ASSERT_TRUE(storage.append({item}).ok());
      }
      ASSERT_TRUE(test::save_snapshot(storage, older).ok());
      if (crash == AdoptedNotPurged || crash == PurgedHalfway) {
        ASSERT_TRUE(test::save_snapshot(storage, image_of(log.back().id, Membership{{1}}, newer)).ok());
      }
    }
    switch (crash) {
      case ChildHalfWritten:
        write_bytes(path / "metadata.tmp", newer.substr(0, newer.size() / 2));
        break;
      case Received:
        write_bytes(path / "metadata.recv", newer.substr(0, newer.size() / 2));
        break;
      case RenamedNotNamed:
        write_bytes(path / "metadata.11", newer);
        break;
      case PurgedHalfway:
        for (int i = 1; i <= 7; ++i) {
          std::filesystem::remove(path / ("log." + std::to_string(i)));
        }
        break;
      default:
        break;
    }
    auto storage = std::make_shared<FileLogStorage>(path, 1);
    auto machine = std::make_shared<MemoryStateMachine>();
    RaftNode node(1, config, storage, machine, nullptr);
    ASSERT_TRUE(node.initialized()) << crash;
    for (int i = 0; i < 10; ++i) {
      node.tick();
    }
    EXPECT_EQ(machine->data(), full.data()) << crash;
    EXPECT_FALSE(std::filesystem::exists(path / "metadata.tmp")) << crash;
    EXPECT_FALSE(std::filesystem::exists(path / "metadata.recv")) << crash;
    const bool adopted = crash == AdoptedNotPurged || crash == PurgedHalfway;
    EXPECT_EQ(std::filesystem::exists(path / "metadata.6"), !adopted) << crash;
    EXPECT_EQ(std::filesystem::exists(path / "metadata.11"), adopted) << crash;
    EXPECT_EQ(node.first_available_index(), adopted ? 12u : 7u) << crash;
  }
}

TEST(NodeSnapshot, AMissingImageFailsTheOpen) {
  TempDir dir;
  {
    FileLogStorage storage(dir.path());
    ASSERT_TRUE(test::save_snapshot(storage, image_of(LogId{1, 1, 2}, Membership{{1}}, "state")).ok());
  }
  std::filesystem::resize_file(dir.path() / "metadata.2", 1);
  FileLogStorage storage(dir.path());
  EXPECT_FALSE(storage.load_snapshot().ok());
}

INSTANTIATE_TEST_SUITE_P(
    MemoryAndFile,
    SnapshotCluster,
    ::testing::Values(test::StorageMode::Memory, test::StorageMode::File),
    [](const ::testing::TestParamInfo<test::StorageMode>& param) {
      return param.param == test::StorageMode::Memory ? std::string("Memory") : std::string("File");
    });

}  // namespace
}  // namespace nextfs::raft
