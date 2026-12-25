// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#pragma once

#include "raft/Storage.h"

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace nextfs::raft {

// Durable RaftLogStorage rooted at one directory. Not thread-safe.
//
// A single-group caller passes that directory to the constructor. The files
// below live directly in it. Several groups share a parent directory through
// `open_group`: group `id` is stored at `root/groups/<id>/` and uses this
// same layout. Two group ids never share a log file, and opening a group
// does not write `vote`, `membership`, `log`, or `snapshot` into `root`.
//
// Layout:
//   vote         current vote
//   membership   current voter config and learner set
//   log.<first>  log segments, named after the index of their first record
//   snapshot.meta   which image is current: log id, membership, size, crc32
//   metadata.<i>    the image of applied state through index i
//   metadata.tmp    an image this node is writing
//   metadata.recv   an image being received
//
// `vote`, `membership`, and `snapshot.meta` are replaced crash-safely: write
// `name.tmp`, fsync the file, rename it onto `name`, and fsync the directory.
// Creating the directory also fsyncs each parent that gained a new entry. A
// missing metadata file loads as nullopt. Adopting a snapshot fsyncs the
// image, renames it to `metadata.<i>`, and only then replaces `snapshot.meta`,
// which alone decides which image counts. On open, leftover temporaries and
// images it does not name are deleted, and a missing or mis-sized image makes
// the storage return Error::Storage.
//
// A uniform membership with no learners and a majority quorum is still the
// version-1 record: magic, version 1, voter count, voter ids, crc32. A joint
// membership with no learners and majority quorums is version 2: magic,
// version 2, config count (2), then each config's count and ids, then crc32.
// A membership that records learners, a joint demotion's follow-up learner
// set, or a non-default quorum is version 3: magic, version 3, the byte
// length of `Membership::encode`, those bytes, and crc32. Version 1 and 2
// files load as an empty learner set and majority quorums. `snapshot.meta`
// holds magic "ERSM", version 1, the last included log id, a snapshot id,
// `Membership::encode` bytes, the image size, and a crc32.
//
// A segment starts with magic "ERLG", version 2, its first index, the id of
// the entry before that index, and a crc32. Each record is little-endian
// `uint32 body_len`, `uint32 crc32` of those length bytes, a body, and
// `uint32 crc32(body)`. The body holds index, term, node, kind, data length,
// and data. Kind 0 is blank, 1 is application, and 2 is membership (`data`
// is the membership encoding). A new segment is started once the last one
// reaches `segment_bytes`; its header and directory entry are durable before
// the first record. `append` fsyncs before success. `truncate_from` removes
// later segments newest first and then cuts the one holding the index, and
// `purge_through` removes whole segments oldest first, so a crash leaves a
// contiguous log. The storage keeps no entry in memory.
//
// On open, a torn record is dropped only at the end of the last segment, and
// only when its length checksum still matches and the record is incomplete or
// its body checksum fails. A last segment shorter than its header is removed.
// Any other integrity or I/O failure makes the storage return Error::Storage
// and leaves the files unchanged. A corrupt snapshot is detected before
// torn-tail recovery. The single-file `log` of earlier versions is refused.
class FileLogStorage final : public RaftLogStorage {
 public:
  explicit FileLogStorage(std::filesystem::path directory, std::uint64_t segment_bytes = 64ull << 20);
  ~FileLogStorage() override;

  // `root/groups/<id>`, with `<id>` in decimal. The path is unique per id.
  static std::filesystem::path group_directory(const std::filesystem::path& root, GroupId group);
  // Creates that subdirectory and opens it as one group's storage.
  static std::shared_ptr<FileLogStorage> open_group(std::filesystem::path root, GroupId group);

  FileLogStorage(const FileLogStorage&) = delete;
  FileLogStorage& operator=(const FileLogStorage&) = delete;
  FileLogStorage(FileLogStorage&&) = delete;
  FileLogStorage& operator=(FileLogStorage&&) = delete;

  Result<void> save_vote(const Vote& vote) override;
  Result<std::optional<Vote>> load_vote() override;
  Result<void> save_membership(const Membership& membership) override;
  Result<std::optional<Membership>> load_membership() override;
  Result<UniqueFd> create_snapshot() override;
  Result<UniqueFd> pending_snapshot() override;
  void discard_snapshot() override;
  Result<void> write_snapshot_chunk(std::uint64_t offset, std::string_view data) override;
  Result<void> adopt_snapshot(const SnapshotInfo& info, bool received) override;
  Result<std::optional<SnapshotInfo>> load_snapshot() override;
  Result<UniqueFd> open_snapshot(LogIndex index) override;
  Result<void> purge_through(LogIndex index) override;
  Result<void> reset_log(const LogId& prev) override;
  Result<LogId> log_start() override;
  Result<void> append(const std::vector<LogEntry>& entries) override;
  Result<void> truncate_from(LogIndex index) override;
  Result<std::vector<LogEntry>> read(LogIndex from, LogIndex to) override;

 private:
  bool open_directory(std::filesystem::path directory);
  struct Segment {
    LogIndex first{0};
    LogId prev{};
  };

  std::filesystem::path segment_path(LogIndex first) const;
  bool recover_log();
  bool open_last_segment();
  bool new_segment(const LogId& prev);
  // Unlinks the newest or oldest segment. The caller syncs the directory.
  bool drop_segment(bool newest);
  bool drop_all_segments();
  bool snapshot_acceptable(const SnapshotInfo& info) const;
  std::filesystem::path image_path(LogIndex index) const;
  // Deletes every image but the one `snapshot.meta` names. A crash that
  // loses a deletion is harmless: the next open repeats it.
  bool drop_stale_images(bool background);
  Result<void> write_atomic(const char* name, const std::string& bytes);
  Result<std::optional<std::string>> read_file(const char* name,
                                                std::uint64_t max_bytes) const;

  std::filesystem::path directory_;
  int dir_fd_{-1};
  // The last segment, open for appending. -1 when the log has no segment.
  int log_fd_{-1};
  std::uint64_t segment_bytes_;
  // Set by either thread of a LogWriter: it saves votes on the caller's.
  std::atomic<bool> failed_{false};
  std::optional<SnapshotInfo> snapshot_;
  // Entries at or below this index have been purged.
  LogIndex compacted_through_{0};
  UniqueFd received_;
  std::vector<Segment> segments_;
  // The last record, or `prev` of an empty last segment.
  LogId last_{};
  std::uint64_t end_offset_{0};
};

inline std::filesystem::path FileLogStorage::group_directory(const std::filesystem::path& root,
                                                             GroupId group) {
  return root / "groups" / std::to_string(group);
}

inline std::shared_ptr<FileLogStorage> FileLogStorage::open_group(std::filesystem::path root,
                                                                  GroupId group) {
  return std::make_shared<FileLogStorage>(group_directory(std::move(root), group));
}

}  // namespace nextfs::raft
