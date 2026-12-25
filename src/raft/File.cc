// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#include "raft/File.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <limits>
#include <new>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace nextfs::raft {
namespace {

constexpr std::uint32_t kVoteMagic = 0x54565245u;         // 'ERVT'
constexpr std::uint32_t kMembershipMagic = 0x424D5245u;   // 'ERMB'
constexpr std::uint32_t kLogMagic = 0x474C5245u;          // 'ERLG'
constexpr std::uint32_t kSnapshotMagic = 0x4D535245u;    // 'ERSM'
constexpr std::uint32_t kVersion = 1u;
constexpr std::uint32_t kLogVersion = 2u;
constexpr std::uint64_t kLogHeaderSize = 44;
constexpr std::size_t kVoteBytes = 29;
constexpr std::uint32_t kEntryPrefix = 29u;
constexpr std::uint64_t kRecordFraming = 8;
constexpr std::uint32_t kMaxVoters = 100000u;
constexpr std::uint32_t kMaxSnapshotId = 1024u;
constexpr std::uint64_t kMaxMetaBytes = 1u << 20;
constexpr const char* kVoteName = "vote";
constexpr const char* kMembershipName = "membership";
constexpr const char* kLogName = "log";
constexpr const char* kSegmentPrefix = "log.";
constexpr const char* kSnapshotName = "snapshot.meta";
constexpr const char* kImagePrefix = "metadata.";
constexpr const char* kImageTmpName = "metadata.tmp";
constexpr const char* kImageRecvName = "metadata.recv";

Result<void> storage_error() { return Result<void>::failure(Error::Storage); }

int fsync_retry(int fd) {
  int rc = 0;
  do {
    rc = ::fsync(fd);
  } while (rc < 0 && errno == EINTR);
  return rc;
}

int ftruncate_retry(int fd, off_t size) {
  int rc = 0;
  do {
    rc = ::ftruncate(fd, size);
  } while (rc < 0 && errno == EINTR);
  return rc;
}

bool fsync_directory_at(const std::filesystem::path& path) {
  UniqueFd fd{::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)};
  if (!fd) {
    return false;
  }
  return fsync_retry(fd.get()) == 0;
}

// `existing` is the deepest ancestor that was already present before
// create_directories. Fsync each parent that received a new directory entry.
// When `created` itself already existed, fsync only its immediate parent so a
// previous crash cannot leave that entry unpersisted.
bool fsync_directory_parents(const std::filesystem::path& created,
                             const std::filesystem::path& existing) {
  const std::filesystem::path parent = created.parent_path();
  if (parent.empty() || parent == created) {
    return true;
  }
  std::filesystem::path at = parent;
  while (true) {
    if (!fsync_directory_at(at)) {
      return false;
    }
    if (created == existing || at == existing) {
      return true;
    }
    const std::filesystem::path next = at.parent_path();
    if (next.empty() || next == at) {
      return false;
    }
    at = next;
  }
}

bool write_all(int fd, const void* data, std::size_t size) {
  const auto* bytes = static_cast<const std::uint8_t*>(data);
  std::size_t done = 0;
  while (done < size) {
    const ssize_t wrote = ::write(fd, bytes + done, size - done);
    if (wrote < 0) {
      if (errno == EINTR) {
        continue;
      }
      return false;
    }
    if (wrote == 0) {
      return false;
    }
    done += static_cast<std::size_t>(wrote);
  }
  return true;
}

bool pread_all(int fd, void* data, std::size_t size, std::uint64_t offset) {
  if (size == 0) {
    return true;
  }
  if (offset > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max())) {
    return false;
  }
  auto* bytes = static_cast<std::uint8_t*>(data);
  std::size_t done = 0;
  while (done < size) {
    const std::uint64_t at = offset + static_cast<std::uint64_t>(done);
    if (at > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max())) {
      return false;
    }
    const ssize_t got = ::pread(fd, bytes + done, size - done, static_cast<off_t>(at));
    if (got < 0) {
      if (errno == EINTR) {
        continue;
      }
      return false;
    }
    if (got == 0) {
      return false;
    }
    done += static_cast<std::size_t>(got);
  }
  return true;
}

bool pwrite_all(int fd, const void* data, std::size_t size, std::uint64_t offset) {
  if (size == 0) {
    return true;
  }
  const auto* bytes = static_cast<const std::uint8_t*>(data);
  std::size_t done = 0;
  while (done < size) {
    const std::uint64_t at = offset + static_cast<std::uint64_t>(done);
    if (at > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max())) {
      return false;
    }
    const ssize_t wrote = ::pwrite(fd, bytes + done, size - done, static_cast<off_t>(at));
    if (wrote < 0) {
      if (errno == EINTR) {
        continue;
      }
      return false;
    }
    if (wrote == 0) {
      return false;
    }
    done += static_cast<std::size_t>(wrote);
  }
  return true;
}

void append_u8(std::string& out, std::uint8_t value) { out.push_back(static_cast<char>(value)); }

void append_u32(std::string& out, std::uint32_t value) {
  for (int shift = 0; shift < 32; shift += 8) {
    out.push_back(static_cast<char>((value >> shift) & 0xffu));
  }
}

void append_u64(std::string& out, std::uint64_t value) {
  for (int shift = 0; shift < 64; shift += 8) {
    out.push_back(static_cast<char>((value >> shift) & 0xffu));
  }
}

bool read_u32(const std::uint8_t* data, std::size_t size, std::size_t offset, std::uint32_t& out) {
  if (offset > size || size - offset < 4) {
    return false;
  }
  out = static_cast<std::uint32_t>(data[offset]) |
        (static_cast<std::uint32_t>(data[offset + 1]) << 8) |
        (static_cast<std::uint32_t>(data[offset + 2]) << 16) |
        (static_cast<std::uint32_t>(data[offset + 3]) << 24);
  return true;
}

bool read_u64(const std::uint8_t* data, std::size_t size, std::size_t offset, std::uint64_t& out) {
  if (offset > size || size - offset < 8) {
    return false;
  }
  out = 0;
  for (int i = 0; i < 8; ++i) {
    out |= static_cast<std::uint64_t>(data[offset + static_cast<std::size_t>(i)])
           << (8 * i);
  }
  return true;
}

std::uint32_t crc32(const std::uint8_t* data, std::size_t size) {
  static constexpr auto table = [] {
    std::array<std::uint32_t, 256> out{};
    for (std::uint32_t i = 0; i < 256; ++i) {
      std::uint32_t c = i;
      for (int bit = 0; bit < 8; ++bit) {
        c = (c & 1u) != 0u ? (c >> 1) ^ 0xedb88320u : c >> 1;
      }
      out[i] = c;
    }
    return out;
  }();
  std::uint32_t crc = 0xffffffffu;
  for (std::size_t i = 0; i < size; ++i) {
    crc = table[(crc ^ data[i]) & 0xffu] ^ (crc >> 8);
  }
  return ~crc;
}

std::uint32_t crc32(const std::string& bytes) {
  return crc32(reinterpret_cast<const std::uint8_t*>(bytes.data()), bytes.size());
}

std::string encode_vote(const Vote& vote) {
  std::string out;
  out.reserve(kVoteBytes);
  append_u32(out, kVoteMagic);
  append_u32(out, kVersion);
  append_u64(out, vote.leader.term);
  append_u64(out, vote.leader.node);
  append_u8(out, vote.committed ? 1 : 0);
  const std::uint32_t sum = crc32(out);
  append_u32(out, sum);
  return out;
}

std::optional<Vote> decode_vote(const std::string& bytes) {
  if (bytes.size() != kVoteBytes) {
    return std::nullopt;
  }
  const auto* data = reinterpret_cast<const std::uint8_t*>(bytes.data());
  std::uint32_t magic = 0;
  std::uint32_t version = 0;
  std::uint64_t term = 0;
  std::uint64_t node = 0;
  std::uint32_t stored = 0;
  if (!read_u32(data, bytes.size(), 0, magic) || !read_u32(data, bytes.size(), 4, version) ||
      !read_u64(data, bytes.size(), 8, term) || !read_u64(data, bytes.size(), 16, node) ||
      !read_u32(data, bytes.size(), 25, stored)) {
    return std::nullopt;
  }
  const std::uint8_t committed = data[24];
  if (magic != kVoteMagic || version != kVersion || committed > 1) {
    return std::nullopt;
  }
  if (crc32(data, 25) != stored) {
    return std::nullopt;
  }
  Vote vote;
  vote.leader = LeaderId{term, node};
  vote.committed = committed == 1;
  return vote;
}

std::optional<std::string> encode_uniform_membership(const std::vector<NodeId>& voters) {
  if (voters.size() > kMaxVoters) {
    return std::nullopt;
  }
  std::string out;
  out.reserve(12 + voters.size() * 8 + 4);
  append_u32(out, kMembershipMagic);
  append_u32(out, kVersion);
  append_u32(out, static_cast<std::uint32_t>(voters.size()));
  for (NodeId id : voters) {
    append_u64(out, id);
  }
  const std::uint32_t sum = crc32(out);
  append_u32(out, sum);
  return out;
}

bool membership_lists_fit(const Membership& membership) {
  for (const std::vector<NodeId>& config : membership.configs()) {
    if (config.size() > kMaxVoters) {
      return false;
    }
  }
  if (membership.learners().size() > kMaxVoters) {
    return false;
  }
  if (membership.has_uniform_learner_override() &&
      membership.learners_after_joint().size() > kMaxVoters) {
    return false;
  }
  return true;
}

std::optional<std::string> encode_membership_v3(const Membership& membership) {
  // Membership::decode rejects a list longer than 100,000 ids. load_membership
  // also refuses a file larger than kMaxMetaBytes, and the version-3 framing
  // is 16 bytes around the payload. Both limits are checked before the file
  // is replaced, so a saved membership can be opened again.
  if (!membership_lists_fit(membership)) {
    return std::nullopt;
  }
  const std::string payload = membership.encode();
  constexpr std::uint64_t kFraming = 16;
  if (payload.size() > kMaxMetaBytes - kFraming) {
    return std::nullopt;
  }
  std::string out;
  out.reserve(16 + payload.size());
  append_u32(out, kMembershipMagic);
  append_u32(out, 3u);
  append_u32(out, static_cast<std::uint32_t>(payload.size()));
  out.append(payload);
  append_u32(out, crc32(out));
  return out;
}

std::optional<std::string> encode_membership(const Membership& membership) {
  // Learners, a pending demotion, and a non-default quorum use version 3.
  // Version 1 stays the single sorted voter list so files written before
  // joint consensus still match what a uniform majority config writes now.
  if (!membership.learners().empty() || membership.has_uniform_learner_override() ||
      membership.has_custom_quorum()) {
    return encode_membership_v3(membership);
  }
  if (!membership.is_joint()) {
    return encode_uniform_membership(membership.voters());
  }
  const std::vector<std::vector<NodeId>>& configs = membership.configs();
  if (configs.size() != 2) {
    return std::nullopt;
  }
  std::size_t id_count = 0;
  for (const std::vector<NodeId>& config : configs) {
    if (config.size() > kMaxVoters) {
      return std::nullopt;
    }
    id_count += config.size();
  }
  std::string out;
  out.reserve(16 + id_count * 8 + configs.size() * 4 + 4);
  append_u32(out, kMembershipMagic);
  append_u32(out, 2u);
  append_u32(out, static_cast<std::uint32_t>(configs.size()));
  for (const std::vector<NodeId>& config : configs) {
    append_u32(out, static_cast<std::uint32_t>(config.size()));
    for (NodeId id : config) {
      append_u64(out, id);
    }
  }
  const std::uint32_t sum = crc32(out);
  append_u32(out, sum);
  return out;
}

std::optional<Membership> decode_uniform_membership(const std::uint8_t* data,
                                                    std::size_t size,
                                                    std::uint32_t count) {
  if (count > kMaxVoters) {
    return std::nullopt;
  }
  const std::size_t expect = 12 + static_cast<std::size_t>(count) * 8 + 4;
  if (size != expect) {
    return std::nullopt;
  }
  std::uint32_t stored = 0;
  if (!read_u32(data, size, expect - 4, stored) || crc32(data, expect - 4) != stored) {
    return std::nullopt;
  }
  std::vector<NodeId> voters;
  voters.reserve(count);
  for (std::uint32_t i = 0; i < count; ++i) {
    std::uint64_t id = 0;
    if (!read_u64(data, size, 12 + static_cast<std::size_t>(i) * 8, id)) {
      return std::nullopt;
    }
    voters.push_back(id);
  }
  return Membership{std::move(voters)};
}

std::optional<Membership> decode_membership(const std::string& bytes) {
  if (bytes.size() < 16) {
    return std::nullopt;
  }
  const auto* data = reinterpret_cast<const std::uint8_t*>(bytes.data());
  std::uint32_t magic = 0;
  std::uint32_t version = 0;
  std::uint32_t count = 0;
  if (!read_u32(data, bytes.size(), 0, magic) || !read_u32(data, bytes.size(), 4, version) ||
      !read_u32(data, bytes.size(), 8, count)) {
    return std::nullopt;
  }
  if (magic != kMembershipMagic) {
    return std::nullopt;
  }
  if (version == kVersion) {
    return decode_uniform_membership(data, bytes.size(), count);
  }
  if (version == 3u) {
    if (count > kMaxMetaBytes) {
      return std::nullopt;
    }
    const std::size_t expect = 12 + static_cast<std::size_t>(count) + 4;
    if (bytes.size() != expect) {
      return std::nullopt;
    }
    std::uint32_t stored = 0;
    if (!read_u32(data, bytes.size(), expect - 4, stored) || crc32(data, expect - 4) != stored) {
      return std::nullopt;
    }
    return Membership::decode(std::string_view(bytes.data() + 12, count));
  }
  if (version != 2u || count < 1 || count > 2) {
    return std::nullopt;
  }
  std::size_t offset = 12;
  std::vector<std::vector<NodeId>> configs;
  configs.reserve(count);
  for (std::uint32_t config_index = 0; config_index < count; ++config_index) {
    std::uint32_t voters = 0;
    if (!read_u32(data, bytes.size(), offset, voters) || voters > kMaxVoters) {
      return std::nullopt;
    }
    offset += 4;
    if (bytes.size() - offset < static_cast<std::size_t>(voters) * 8 + 4) {
      return std::nullopt;
    }
    std::vector<NodeId> ids;
    ids.reserve(voters);
    for (std::uint32_t i = 0; i < voters; ++i) {
      std::uint64_t id = 0;
      if (!read_u64(data, bytes.size(), offset, id)) {
        return std::nullopt;
      }
      offset += 8;
      ids.push_back(id);
    }
    configs.push_back(std::move(ids));
  }
  if (bytes.size() != offset + 4) {
    return std::nullopt;
  }
  std::uint32_t stored = 0;
  if (!read_u32(data, bytes.size(), offset, stored) || crc32(data, offset) != stored) {
    return std::nullopt;
  }
  if (configs.size() == 1) {
    return Membership{std::move(configs[0])};
  }
  return Membership::joint_of(std::move(configs[0]), std::move(configs[1]));
}

std::optional<std::string> encode_snapshot(const SnapshotInfo& info) {
  const SnapshotMeta& meta = info.meta;
  if (meta.last_included.index == 0 || meta.snapshot_id.empty() ||
      meta.snapshot_id.size() > kMaxSnapshotId) {
    return std::nullopt;
  }
  const std::string membership = meta.membership.encode();
  if (membership.size() > kMaxMetaBytes / 2) {
    return std::nullopt;
  }
  std::string out;
  append_u32(out, kSnapshotMagic);
  append_u32(out, kVersion);
  append_u64(out, meta.last_included.index);
  append_u64(out, meta.last_included.term);
  append_u64(out, meta.last_included.node);
  append_u32(out, static_cast<std::uint32_t>(meta.snapshot_id.size()));
  out.append(meta.snapshot_id);
  append_u32(out, static_cast<std::uint32_t>(membership.size()));
  out.append(membership);
  append_u64(out, info.size);
  append_u32(out, crc32(out));
  return out;
}

std::optional<SnapshotInfo> decode_snapshot(const std::string& bytes) {
  if (bytes.size() < 48) {
    return std::nullopt;
  }
  const auto* data = reinterpret_cast<const std::uint8_t*>(bytes.data());
  std::uint32_t stored = 0;
  if (!read_u32(data, bytes.size(), bytes.size() - 4, stored) ||
      crc32(data, bytes.size() - 4) != stored) {
    return std::nullopt;
  }
  std::uint32_t magic = 0;
  std::uint32_t version = 0;
  std::uint64_t index = 0;
  std::uint64_t term = 0;
  std::uint64_t node = 0;
  std::uint32_t id_len = 0;
  if (!read_u32(data, bytes.size(), 0, magic) || !read_u32(data, bytes.size(), 4, version) ||
      !read_u64(data, bytes.size(), 8, index) || !read_u64(data, bytes.size(), 16, term) ||
      !read_u64(data, bytes.size(), 24, node) || !read_u32(data, bytes.size(), 32, id_len)) {
    return std::nullopt;
  }
  if (magic != kSnapshotMagic || version != kVersion || index == 0 || id_len == 0 ||
      id_len > kMaxSnapshotId) {
    return std::nullopt;
  }
  std::size_t offset = 36;
  if (bytes.size() - offset < static_cast<std::size_t>(id_len) + 4) {
    return std::nullopt;
  }
  SnapshotInfo info;
  info.meta.last_included = LogId{term, node, index};
  info.meta.snapshot_id.assign(bytes.data() + offset, id_len);
  offset += id_len;
  std::uint32_t membership_len = 0;
  if (!read_u32(data, bytes.size(), offset, membership_len)) {
    return std::nullopt;
  }
  offset += 4;
  if (bytes.size() - offset != static_cast<std::size_t>(membership_len) + 12) {
    return std::nullopt;
  }
  const auto membership = Membership::decode(std::string_view(bytes.data() + offset, membership_len));
  if (!membership) {
    return std::nullopt;
  }
  info.meta.membership = *membership;
  read_u64(data, bytes.size(), offset + membership_len, info.size);
  return info;
}

std::optional<std::string> encode_record(const LogEntry& entry) {
  // body_len is a uint32. Anything larger cannot be framed; this is the same
  // set of payloads MemoryLogStorage will store, short of that format limit.
  if (entry.data.size() >
      static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max() - kEntryPrefix)) {
    return std::nullopt;
  }
  std::uint8_t kind = 0;
  if (entry.kind == EntryKind::Blank) {
    kind = 0;
  } else if (entry.kind == EntryKind::Application) {
    kind = 1;
  } else if (entry.kind == EntryKind::Membership) {
    kind = 2;
  } else {
    return std::nullopt;
  }
  std::string body;
  body.reserve(static_cast<std::size_t>(kEntryPrefix) + entry.data.size());
  append_u64(body, entry.id.index);
  append_u64(body, entry.id.term);
  append_u64(body, entry.id.node);
  append_u8(body, kind);
  append_u32(body, static_cast<std::uint32_t>(entry.data.size()));
  body.append(entry.data);

  std::string out;
  out.reserve(static_cast<std::size_t>(kRecordFraming) + body.size() + 4);
  append_u32(out, static_cast<std::uint32_t>(body.size()));
  // Checksum the length by itself so a flipped length is not mistaken for a
  // torn tail and used to delete every later record.
  const std::uint32_t length_crc =
      crc32(reinterpret_cast<const std::uint8_t*>(out.data()), out.size());
  append_u32(out, length_crc);
  out.append(body);
  append_u32(out, crc32(body));
  return out;
}

bool decode_entry(const std::uint8_t* body, std::uint32_t body_len, LogEntry& entry) {
  if (body_len < kEntryPrefix) {
    return false;
  }
  std::uint64_t index = 0;
  std::uint64_t term = 0;
  std::uint64_t node = 0;
  std::uint32_t data_len = 0;
  if (!read_u64(body, body_len, 0, index) || !read_u64(body, body_len, 8, term) ||
      !read_u64(body, body_len, 16, node) || !read_u32(body, body_len, 25, data_len)) {
    return false;
  }
  const std::uint8_t kind = body[24];
  if (kind > 2) {
    return false;
  }
  if (static_cast<std::uint64_t>(kEntryPrefix) + data_len != body_len) {
    return false;
  }
  entry.id = LogId{term, node, index};
  if (kind == 0) {
    entry.kind = EntryKind::Blank;
  } else if (kind == 1) {
    entry.kind = EntryKind::Application;
  } else {
    entry.kind = EntryKind::Membership;
  }
  entry.data.assign(reinterpret_cast<const char*>(body + kEntryPrefix), data_len);
  return true;
}

// Walks the records of one segment image and returns the end of the last whole
// one. `visit(entry, offset)` returns false to reject the record. Only the last
// segment may end in a torn record.
template <typename Visit>
std::optional<std::uint64_t> scan_segment(const std::string& image, bool last_segment, Visit visit) {
  const auto* data = reinterpret_cast<const std::uint8_t*>(image.data());
  std::uint64_t offset = kLogHeaderSize;
  const auto torn = [&]() -> std::optional<std::uint64_t> {
    return last_segment ? std::optional<std::uint64_t>(offset) : std::nullopt;
  };
  while (offset < image.size()) {
    const std::uint64_t remaining = image.size() - offset;
    if (remaining < kRecordFraming) {
      return torn();
    }
    std::uint32_t body_len = 0;
    std::uint32_t length_crc = 0;
    read_u32(data, image.size(), offset, body_len);
    read_u32(data, image.size(), offset + 4, length_crc);
    // A length that no longer matches its checksum is not a torn append.
    if (crc32(data + offset, 4) != length_crc) {
      return std::nullopt;
    }
    const std::uint64_t need = kRecordFraming + static_cast<std::uint64_t>(body_len) + 4ull;
    if (need > remaining) {
      return torn();
    }
    const std::uint8_t* body = data + offset + kRecordFraming;
    std::uint32_t stored = 0;
    read_u32(data, image.size(), offset + kRecordFraming + body_len, stored);
    if (crc32(body, body_len) != stored) {
      return offset + need == image.size() ? torn() : std::nullopt;
    }
    LogEntry entry;
    if (!decode_entry(body, body_len, entry) || !visit(std::move(entry), offset)) {
      return std::nullopt;
    }
    offset += need;
  }
  return offset;
}

// Freeing the page cache of a large file takes about 300 ms per GiB, which
// would stall the log writer, so replaced images are deleted on their own
// thread. The pages go first: whoever closes the last descriptor pays nothing.
void delete_in_background(std::vector<std::filesystem::path> paths) {
  std::thread([paths = std::move(paths)] {
    for (const std::filesystem::path& path : paths) {
      if (const UniqueFd fd{::open(path.c_str(), O_RDONLY | O_CLOEXEC)}; fd) {
        ::posix_fadvise(fd.get(), 0, 0, POSIX_FADV_DONTNEED);
      }
      ::unlink(path.c_str());
    }
  }).detach();
}

std::optional<std::string> read_whole_file(const std::filesystem::path& path) {
  UniqueFd fd{::open(path.c_str(), O_RDONLY | O_CLOEXEC)};
  struct stat st {};
  if (!fd || ::fstat(fd.get(), &st) != 0 || st.st_size < 0) {
    return std::nullopt;
  }
  std::string bytes(static_cast<std::size_t>(st.st_size), '\0');
  if (!pread_all(fd.get(), bytes.data(), bytes.size(), 0)) {
    return std::nullopt;
  }
  return bytes;
}

}  // namespace

FileLogStorage::FileLogStorage(std::filesystem::path directory, std::uint64_t segment_bytes)
    : segment_bytes_(segment_bytes) {
  if (!open_directory(std::move(directory))) {
    failed_ = true;
    return;
  }
  // Check the snapshot before torn-tail recovery. A corrupt image must not
  // truncate the log on the way to reporting the failure.
  if (!load_snapshot().ok() || !drop_stale_images(false) || !recover_log() || fsync_retry(dir_fd_) != 0) {
    failed_ = true;
  }
}

FileLogStorage::~FileLogStorage() {
  if (log_fd_ >= 0) {
    ::close(log_fd_);
    log_fd_ = -1;
  }
  if (dir_fd_ >= 0) {
    ::close(dir_fd_);
    dir_fd_ = -1;
  }
}

bool FileLogStorage::open_directory(std::filesystem::path directory) {
  if (directory.empty()) {
    return false;
  }
  std::error_code ec;
  directory_ = std::filesystem::absolute(directory, ec);
  if (ec) {
    return false;
  }
  std::filesystem::path existing = directory_;
  while (!existing.empty()) {
    std::error_code exists_ec;
    if (std::filesystem::exists(existing, exists_ec)) {
      break;
    }
    if (exists_ec) {
      return false;
    }
    const std::filesystem::path parent = existing.parent_path();
    if (parent.empty() || parent == existing) {
      return false;
    }
    existing = parent;
  }
  std::filesystem::create_directories(directory_, ec);
  if (ec || !fsync_directory_parents(directory_, existing)) {
    return false;
  }
  dir_fd_ = ::open(directory_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (dir_fd_ < 0) {
    return false;
  }
  ::unlink((directory_ / "vote.tmp").c_str());
  ::unlink((directory_ / "membership.tmp").c_str());
  ::unlink((directory_ / "snapshot.meta.tmp").c_str());
  ::unlink((directory_ / kImageTmpName).c_str());
  ::unlink((directory_ / kImageRecvName).c_str());
  return true;
}

std::filesystem::path FileLogStorage::segment_path(LogIndex first) const {
  return directory_ / (kSegmentPrefix + std::to_string(first));
}

bool FileLogStorage::recover_log() {
  std::error_code ec;
  if (std::filesystem::exists(directory_ / kLogName, ec) || ec) {
    return false;
  }
  std::vector<LogIndex> firsts;
  const std::string prefix = kSegmentPrefix;
  for (std::filesystem::directory_iterator it(directory_, ec), end; !ec && it != end; it.increment(ec)) {
    const std::string name = it->path().filename().string();
    if (!name.starts_with(prefix)) {
      continue;
    }
    LogIndex first = 0;
    const char* from = name.data() + prefix.size();
    const char* to = name.data() + name.size();
    const auto parsed = std::from_chars(from, to, first);
    if (parsed.ec == std::errc() && parsed.ptr == to && first != 0) {
      firsts.push_back(first);
    }
  }
  if (ec) {
    return false;
  }
  std::sort(firsts.begin(), firsts.end());

  std::uint64_t torn_at = 0;
  for (std::size_t i = 0; i < firsts.size(); ++i) {
    const bool last = i + 1 == firsts.size();
    const std::optional<std::string> image = read_whole_file(segment_path(firsts[i]));
    if (!image) {
      return false;
    }
    if (image->size() < kLogHeaderSize) {
      // A crash while creating the segment. It never held a record.
      if (!last || ::unlink(segment_path(firsts[i]).c_str()) != 0) {
        return false;
      }
      break;
    }
    const auto* data = reinterpret_cast<const std::uint8_t*>(image->data());
    std::uint32_t magic = 0;
    std::uint32_t version = 0;
    std::uint32_t stored = 0;
    Segment segment;
    read_u32(data, image->size(), 0, magic);
    read_u32(data, image->size(), 4, version);
    read_u64(data, image->size(), 8, segment.first);
    read_u64(data, image->size(), 16, segment.prev.term);
    read_u64(data, image->size(), 24, segment.prev.node);
    read_u64(data, image->size(), 32, segment.prev.index);
    read_u32(data, image->size(), 40, stored);
    if (magic != kLogMagic || version != kLogVersion || crc32(data, 40) != stored ||
        segment.first != firsts[i] || segment.prev.index + 1 != segment.first ||
        (i != 0 && segment.prev != last_)) {
      return false;
    }
    last_ = segment.prev;
    const auto end = scan_segment(*image, last, [this](LogEntry entry, std::uint64_t) {
      if (entry.id.index != last_.index + 1) {
        return false;
      }
      last_ = entry.id;
      return true;
    });
    if (!end) {
      return false;
    }
    segments_.push_back(segment);
    end_offset_ = *end;
    torn_at = *end < image->size() ? *end : 0;
  }

  if (segments_.empty()) {
    compacted_through_ = snapshot_ ? snapshot_->meta.last_included.index : 0;
    return true;
  }
  compacted_through_ = segments_.front().prev.index;
  if (!open_last_segment()) {
    return false;
  }
  return torn_at == 0 ||
         (ftruncate_retry(log_fd_, static_cast<off_t>(torn_at)) == 0 && fsync_retry(log_fd_) == 0);
}

bool FileLogStorage::open_last_segment() {
  if (log_fd_ >= 0) {
    ::close(log_fd_);
  }
  log_fd_ = ::open(segment_path(segments_.back().first).c_str(), O_RDWR | O_CLOEXEC);
  return log_fd_ >= 0;
}

bool FileLogStorage::new_segment(const LogId& prev) {
  const Segment segment{prev.index + 1, prev};
  std::string header;
  append_u32(header, kLogMagic);
  append_u32(header, kLogVersion);
  append_u64(header, segment.first);
  append_u64(header, prev.term);
  append_u64(header, prev.node);
  append_u64(header, prev.index);
  append_u32(header, crc32(header));
  UniqueFd fd{::open(segment_path(segment.first).c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644)};
  if (!fd || !write_all(fd.get(), header.data(), header.size()) || fsync_retry(fd.get()) != 0 ||
      fsync_retry(dir_fd_) != 0) {
    return false;
  }
  segments_.push_back(segment);
  last_ = prev;
  end_offset_ = header.size();
  return open_last_segment();
}

bool FileLogStorage::drop_segment(bool newest) {
  const std::size_t at = newest ? segments_.size() - 1 : 0;
  if (::unlink(segment_path(segments_[at].first).c_str()) != 0) {
    return false;
  }
  segments_.erase(segments_.begin() + static_cast<std::ptrdiff_t>(at));
  return true;
}

bool FileLogStorage::drop_all_segments() {
  while (!segments_.empty()) {
    if (!drop_segment(true)) {
      return false;
    }
  }
  if (log_fd_ >= 0) {
    ::close(log_fd_);
    log_fd_ = -1;
  }
  end_offset_ = 0;
  return fsync_retry(dir_fd_) == 0;
}

Result<void> FileLogStorage::write_atomic(const char* name, const std::string& bytes) {
  const auto destination = directory_ / name;
  const auto temporary = directory_ / (std::string(name) + ".tmp");
  UniqueFd fd{::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644)};
  if (!fd || !write_all(fd.get(), bytes.data(), bytes.size()) || fsync_retry(fd.get()) != 0) {
    fd.reset();
    ::unlink(temporary.c_str());
    return storage_error();
  }
  fd.reset();
  if (::rename(temporary.c_str(), destination.c_str()) != 0) {
    ::unlink(temporary.c_str());
    return storage_error();
  }
  if (fsync_retry(dir_fd_) != 0) {
    return storage_error();
  }
  return Result<void>::success();
}

Result<std::optional<std::string>> FileLogStorage::read_file(const char* name,
                                                              std::uint64_t max_bytes) const {
  if (failed_ || dir_fd_ < 0) {
    return Result<std::optional<std::string>>::failure(Error::Storage);
  }
  const auto path = directory_ / name;
  UniqueFd fd{::open(path.c_str(), O_RDONLY | O_CLOEXEC)};
  if (!fd) {
    if (errno == ENOENT) {
      return Result<std::optional<std::string>>::success(std::nullopt);
    }
    return Result<std::optional<std::string>>::failure(Error::Storage);
  }
  struct stat st {};
  if (::fstat(fd.get(), &st) != 0 || st.st_size < 0 ||
      static_cast<std::uint64_t>(st.st_size) > max_bytes) {
    return Result<std::optional<std::string>>::failure(Error::Storage);
  }
  std::string bytes(static_cast<std::size_t>(st.st_size), '\0');
  if (!bytes.empty() && !pread_all(fd.get(), bytes.data(), bytes.size(), 0)) {
    return Result<std::optional<std::string>>::failure(Error::Storage);
  }
  return Result<std::optional<std::string>>::success(std::move(bytes));
}

Result<void> FileLogStorage::save_vote(const Vote& vote) {
  if (failed_) {
    return storage_error();
  }
  return write_atomic(kVoteName, encode_vote(vote));
}

Result<std::optional<Vote>> FileLogStorage::load_vote() {
  auto loaded = read_file(kVoteName, kMaxMetaBytes);
  if (!loaded.ok()) {
    return Result<std::optional<Vote>>::failure(loaded.error());
  }
  if (!loaded.value().has_value()) {
    return Result<std::optional<Vote>>::success(std::nullopt);
  }
  auto vote = decode_vote(*loaded.value());
  if (!vote) {
    return Result<std::optional<Vote>>::failure(Error::Storage);
  }
  return Result<std::optional<Vote>>::success(std::move(*vote));
}

Result<void> FileLogStorage::save_membership(const Membership& membership) {
  if (failed_) {
    return storage_error();
  }
  auto encoded = encode_membership(membership);
  if (!encoded) {
    return storage_error();
  }
  return write_atomic(kMembershipName, *encoded);
}

Result<std::optional<Membership>> FileLogStorage::load_membership() {
  auto loaded = read_file(kMembershipName, kMaxMetaBytes);
  if (!loaded.ok()) {
    return Result<std::optional<Membership>>::failure(loaded.error());
  }
  if (!loaded.value().has_value()) {
    return Result<std::optional<Membership>>::success(std::nullopt);
  }
  auto membership = decode_membership(*loaded.value());
  if (!membership) {
    return Result<std::optional<Membership>>::failure(Error::Storage);
  }
  return Result<std::optional<Membership>>::success(std::move(*membership));
}

Result<void> FileLogStorage::append(const std::vector<LogEntry>& entries) {
  if (failed_) {
    return storage_error();
  }
  if (entries.empty()) {
    return Result<void>::success();
  }
  const LogIndex base = (segments_.empty() ? std::max(last_.index, compacted_through_) : last_.index) + 1;
  for (std::size_t i = 0; i < entries.size(); ++i) {
    if (entries[i].id.index != base + static_cast<LogIndex>(i)) {
      return storage_error();
    }
  }

  std::string buffer;
  for (const LogEntry& entry : entries) {
    auto encoded = encode_record(entry);
    if (!encoded) {
      return storage_error();
    }
    buffer.append(*encoded);
  }

  if (segments_.empty() || (end_offset_ >= segment_bytes_ && last_.index >= segments_.back().first)) {
    LogId prev = last_;
    if (prev.index != base - 1) {
      prev = LogId{0, 0, base - 1};
      if (snapshot_ && snapshot_->meta.last_included.index == base - 1) {
        prev = snapshot_->meta.last_included;
      }
    }
    if (!new_segment(prev)) {
      failed_ = true;
      return storage_error();
    }
  }
  // Success means the new records survive a crash.
  if (!pwrite_all(log_fd_, buffer.data(), buffer.size(), end_offset_) || fsync_retry(log_fd_) != 0) {
    if (ftruncate_retry(log_fd_, static_cast<off_t>(end_offset_)) != 0 || fsync_retry(log_fd_) != 0) {
      failed_ = true;
    }
    return storage_error();
  }
  end_offset_ += buffer.size();
  last_ = entries.back().id;
  return Result<void>::success();
}

Result<void> FileLogStorage::truncate_from(LogIndex index) {
  if (failed_) {
    return storage_error();
  }
  // Index 0 drops every log record and leaves the snapshot alone. Any other
  // index must not cut into the committed prefix the snapshot represents.
  const LogIndex covered = snapshot_ ? snapshot_->meta.last_included.index : 0;
  if (index != 0 && index <= std::max(covered, compacted_through_)) {
    return storage_error();
  }
  if (segments_.empty() || index > last_.index) {
    return Result<void>::success();
  }
  // A failure part way through leaves this object's view behind the files.
  const auto fail = [this] {
    failed_ = true;
    return storage_error();
  };
  if (index < segments_.front().first) {
    last_ = {};
    return drop_all_segments() ? Result<void>::success() : fail();
  }
  bool dropped = false;
  while (segments_.back().first > index) {
    if (!drop_segment(true)) {
      return fail();
    }
    dropped = true;
  }
  if (dropped && (fsync_retry(dir_fd_) != 0 || !open_last_segment())) {
    return fail();
  }
  const std::optional<std::string> image = read_whole_file(segment_path(segments_.back().first));
  if (!image) {
    return fail();
  }
  LogId kept = segments_.back().prev;
  std::uint64_t cut = 0;
  const auto end = scan_segment(*image, false, [&](LogEntry entry, std::uint64_t offset) {
    if (entry.id.index < index) {
      kept = entry.id;
    } else if (entry.id.index == index) {
      cut = offset;
    }
    return true;
  });
  if (!end) {
    return fail();
  }
  if (cut == 0) {
    cut = *end;
  }
  if (ftruncate_retry(log_fd_, static_cast<off_t>(cut)) != 0 || fsync_retry(log_fd_) != 0) {
    return fail();
  }
  last_ = kept;
  end_offset_ = cut;
  return Result<void>::success();
}

Result<std::vector<LogEntry>> FileLogStorage::read(LogIndex from, LogIndex to) {
  if (failed_) {
    return Result<std::vector<LogEntry>>::failure(Error::Storage);
  }
  std::vector<LogEntry> out;
  if (from == 0 || from > to) {
    return Result<std::vector<LogEntry>>::success(std::move(out));
  }
  for (std::size_t i = 0; i < segments_.size(); ++i) {
    const bool last = i + 1 == segments_.size();
    if (segments_[i].first > to || (!last && segments_[i + 1].first <= from)) {
      continue;
    }
    const std::optional<std::string> image = read_whole_file(segment_path(segments_[i].first));
    if (!image || !scan_segment(*image, last, [&](LogEntry entry, std::uint64_t) {
          if (entry.id.index >= from && entry.id.index <= to) {
            out.push_back(std::move(entry));
          }
          return true;
        })) {
      return Result<std::vector<LogEntry>>::failure(Error::Storage);
    }
  }
  return Result<std::vector<LogEntry>>::success(std::move(out));
}

bool FileLogStorage::snapshot_acceptable(const SnapshotInfo& info) const {
  if (info.meta.last_included.index == 0 || info.meta.snapshot_id.empty()) {
    return false;
  }
  if (!snapshot_) {
    return true;
  }
  const LogId& current = snapshot_->meta.last_included;
  return info.meta.last_included.index > current.index || info.meta.last_included == current;
}

std::filesystem::path FileLogStorage::image_path(LogIndex index) const {
  return directory_ / (kImagePrefix + std::to_string(index));
}

bool FileLogStorage::drop_stale_images(bool background) {
  const std::filesystem::path current =
      snapshot_ ? image_path(snapshot_->meta.last_included.index) : std::filesystem::path();
  const std::string prefix = kImagePrefix;
  std::error_code ec;
  std::vector<std::filesystem::path> stale;
  for (std::filesystem::directory_iterator it(directory_, ec), end; !ec && it != end; it.increment(ec)) {
    const std::string name = it->path().filename().string();
    if (name.starts_with(prefix) && name != kImageTmpName && name != kImageRecvName &&
        it->path() != current) {
      stale.push_back(it->path());
    }
  }
  if (ec) {
    return false;
  }
  if (background) {
    if (!stale.empty()) {
      delete_in_background(std::move(stale));
    }
    return true;
  }
  for (const std::filesystem::path& path : stale) {
    if (::unlink(path.c_str()) != 0) {
      return false;
    }
  }
  return true;
}

Result<UniqueFd> FileLogStorage::create_snapshot() {
  UniqueFd fd{::open((directory_ / kImageTmpName).c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644)};
  if (failed_ || !fd) {
    return Result<UniqueFd>::failure(Error::Storage);
  }
  return Result<UniqueFd>::success(std::move(fd));
}

Result<UniqueFd> FileLogStorage::pending_snapshot() {
  UniqueFd fd{::open((directory_ / kImageTmpName).c_str(), O_RDONLY | O_CLOEXEC)};
  if (failed_ || !fd) {
    return Result<UniqueFd>::failure(Error::Storage);
  }
  return Result<UniqueFd>::success(std::move(fd));
}

void FileLogStorage::discard_snapshot() { ::unlink((directory_ / kImageTmpName).c_str()); }

Result<void> FileLogStorage::write_snapshot_chunk(std::uint64_t offset, std::string_view data) {
  if (offset == 0) {
    received_ = UniqueFd(
        ::open((directory_ / kImageRecvName).c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644));
  }
  if (failed_ || !received_ || !pwrite_all(received_.get(), data.data(), data.size(), offset)) {
    // adopt_snapshot refuses a transfer that lost a chunk.
    received_.reset();
    return storage_error();
  }
  return Result<void>::success();
}

Result<void> FileLogStorage::adopt_snapshot(const SnapshotInfo& info, bool received) {
  const std::optional<std::string> encoded = encode_snapshot(info);
  if (failed_ || !encoded || !snapshot_acceptable(info)) {
    return storage_error();
  }
  const std::filesystem::path written = directory_ / (received ? kImageRecvName : kImageTmpName);
  if (received) {
    if (!received_) {
      return storage_error();
    }
    received_.reset();
  }
  {
    UniqueFd fd{::open(written.c_str(), O_RDONLY | O_CLOEXEC)};
    struct stat st {};
    if (!fd || ::fstat(fd.get(), &st) != 0 || static_cast<std::uint64_t>(st.st_size) != info.size ||
        fsync_retry(fd.get()) != 0) {
      return storage_error();
    }
  }
  const std::filesystem::path image = image_path(info.meta.last_included.index);
  if (::rename(written.c_str(), image.c_str()) != 0 || fsync_retry(dir_fd_) != 0) {
    return storage_error();
  }
  const Result<void> replaced = write_atomic(kSnapshotName, *encoded);
  if (!replaced.ok()) {
    return replaced;
  }
  snapshot_ = info;
  return drop_stale_images(true) ? Result<void>::success() : storage_error();
}

Result<std::optional<SnapshotInfo>> FileLogStorage::load_snapshot() {
  using Loaded = Result<std::optional<SnapshotInfo>>;
  if (failed_ || dir_fd_ < 0) {
    return Loaded::failure(Error::Storage);
  }
  auto bytes = read_file(kSnapshotName, kMaxMetaBytes);
  if (!bytes.ok()) {
    return Loaded::failure(bytes.error());
  }
  if (!bytes.value().has_value()) {
    return snapshot_ ? Loaded::failure(Error::Storage) : Loaded::success(std::nullopt);
  }
  std::optional<SnapshotInfo> decoded = decode_snapshot(*bytes.value());
  if (!decoded || !snapshot_acceptable(*decoded)) {
    return Loaded::failure(Error::Storage);
  }
  std::error_code ec;
  const auto size = std::filesystem::file_size(image_path(decoded->meta.last_included.index), ec);
  if (ec || size != decoded->size) {
    return Loaded::failure(Error::Storage);
  }
  snapshot_ = std::move(*decoded);
  return Loaded::success(snapshot_);
}

Result<UniqueFd> FileLogStorage::open_snapshot(LogIndex index) {
  UniqueFd fd{::open(image_path(index).c_str(), O_RDONLY | O_CLOEXEC)};
  if (failed_ || !fd) {
    return Result<UniqueFd>::failure(Error::Storage);
  }
  return Result<UniqueFd>::success(std::move(fd));
}

Result<void> FileLogStorage::purge_through(LogIndex index) {
  // The purge point stays inside the snapshot and never moves back.
  if (failed_ || !snapshot_ || index > snapshot_->meta.last_included.index || index < compacted_through_) {
    return storage_error();
  }
  compacted_through_ = std::max(compacted_through_, index);
  if (segments_.empty()) {
    return Result<void>::success();
  }
  if (last_.index <= index) {
    return drop_all_segments() ? Result<void>::success() : storage_error();
  }
  bool dropped = false;
  while (segments_.size() > 1 && segments_[1].first <= index + 1) {
    if (!drop_segment(false)) {
      return storage_error();
    }
    dropped = true;
  }
  if (dropped && fsync_retry(dir_fd_) != 0) {
    return storage_error();
  }
  return Result<void>::success();
}

Result<void> FileLogStorage::reset_log(const LogId& prev) {
  // Newest first: a crash part way leaves a prefix that does not join the
  // snapshot, which recovery discards.
  if (failed_ || !drop_all_segments() || !new_segment(prev)) {
    failed_ = true;
    return storage_error();
  }
  compacted_through_ = prev.index;
  return Result<void>::success();
}

Result<LogId> FileLogStorage::log_start() {
  if (failed_) {
    return Result<LogId>::failure(Error::Storage);
  }
  if (!segments_.empty()) {
    return Result<LogId>::success(segments_.front().prev);
  }
  return Result<LogId>::success(compacted_through_ != 0 && last_.index == compacted_through_ ? last_ : LogId{});
}

}  // namespace nextfs::raft
