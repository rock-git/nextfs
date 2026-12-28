#pragma once

#include <cstdint>
#include <map>
#include <string>

#include "meta/core/Types.h"

// Sessions and their deduplication records (sections 5 and 6 of docs/meta-server-design.md).
namespace nextfs::meta {

// How long a record stays without being acknowledged. Every replica must use the same value, or replay
// diverges; it must also exceed the client's total deadline.
inline constexpr std::uint32_t kDoneTtl = 300;

// The full reply of a successful write; each operation fills its part.
struct OpResult {
  using is_serde_copyable = void;
  std::uint32_t inode{0};
  Attr attr{};
  RmrResult rmr{};

  friend bool operator==(const OpResult &, const OpResult &) = default;
};

struct DoneRequest {
  std::uint32_t ts{0};
  Op op{};
  OpResult result;

  friend bool operator==(const DoneRequest &, const DoneRequest &) = default;
};

struct Session {
  std::uint32_t id{0};
  std::uint32_t root{0};   // inode of the volume root
  std::uint32_t flags{0};  // kReadOnlySession only
  std::string info;        // "host:pid", for diagnostics
  std::uint64_t trimmedTo{0};                 // records up to this request are gone
  std::map<std::uint64_t, DoneRequest> done{};  // by msgid

  // Records a write and drops the records that are acknowledged or too old, judged by what this log line
  // carries, so every replica drops the same ones.
  void remember(const Context &ctx, Op op, const OpResult &result);

  friend bool operator==(const Session &, const Session &) = default;
};

}  // namespace nextfs::meta
