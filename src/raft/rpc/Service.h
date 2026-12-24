#pragma once

#include "common/serde/Service.h"
#include "raft/Messages.h"
#include "raft/rpc/Wire.h"

namespace nextfs::raft::rpc {

// Prefer the RPC Result over raft::Result, which is found first by enclosing-namespace lookup.
using nextfs::Result;
using nextfs::Void;

struct DeliverAck {
  SERDE_STRUCT_FIELD(ok, true);
};

using EnvelopeMessage = Envelope;

// service id 90: unused by nextfs-rpc (10, 11, 86, 87, 10000) and the echo example.
SERDE_SERVICE(RaftRpc, 90) { SERDE_SERVICE_METHOD(deliver, 1, EnvelopeMessage, DeliverAck); };

}  // namespace nextfs::raft::rpc
