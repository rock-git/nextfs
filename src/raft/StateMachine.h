// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#pragma once

#include "raft/Error.h"
#include "raft/Types.h"

#include <string_view>

namespace nextfs::raft {

// Applies committed log entries in index order. One instance is one group's
// applied state; do not share it across groups. Blank entries are delivered so
// the implementation can advance its applied index; application data is the
// payload clients care about.
//
// `install_snapshot` replaces the state with a snapshot; afterwards
// `last_applied()` is the snapshot's last included index. The bytes are opaque
// to the protocol, and `data` is a read-only mapping that is gone on return.
// Writing an image is the owner's job: see RaftNode::begin_snapshot.
class RaftStateMachine {
 public:
  virtual ~RaftStateMachine() = default;

  virtual Result<void> apply(const LogEntry& entry) = 0;
  virtual LogIndex last_applied() const = 0;
  virtual Result<void> install_snapshot(const SnapshotMeta& meta, std::string_view data) = 0;
};

}  // namespace nextfs::raft
