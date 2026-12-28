#pragma once

#include <atomic>
#include <set>

#include "common/serde/CallContext.h"
#include "meta/rpc/Service.h"
#include "meta/server/MetaLoop.h"

namespace nextfs::meta {

// The RPCs of meta_admin (section 10). Each runs on the main loop, whatever the role of this replica.
class MetaAdmin : public serde::ServiceWrapper<MetaAdmin, rpc::MetaAdminRpc> {
 public:
  // `known`: the nodes with an address; only they can join the membership.
  MetaAdmin(MetaLoop &loop, raft::NodeId node, std::set<raft::NodeId> known)
      : loop_(loop),
        node_(node),
        known_(std::move(known)) {}

  void serve() { serving_ = true; }

  CoTryTask<rpc::AdminStatusRsp> status(serde::CallContext &, const rpc::StatusReq &req);
  CoTryTask<rpc::ActionRsp> addLearner(serde::CallContext &, const rpc::NodeReq &req);
  CoTryTask<rpc::ActionRsp> changeMembers(serde::CallContext &, const rpc::MembersReq &req);
  CoTryTask<rpc::ActionRsp> transferLeader(serde::CallContext &, const rpc::NodeReq &req);

 private:
  // The result of `fn(node, core)` on the loop thread; an error when the loop is not running.
  template <class Rsp, class Fn>
  CoTryTask<Rsp> onLoop(Fn fn);

  MetaLoop &loop_;
  raft::NodeId node_;
  std::set<raft::NodeId> known_;
  std::atomic<bool> serving_{false};
};

}  // namespace nextfs::meta
