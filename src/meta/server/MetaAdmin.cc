#include "meta/server/MetaAdmin.h"

#include <folly/futures/Future.h>
#include <memory>

namespace nextfs::meta {
namespace {

rpc::ActionRsp action(const raft::RaftNode &node, const raft::Result<raft::LogIndex> &result) {
  rpc::ActionRsp rsp;
  rsp.error = static_cast<std::uint8_t>(result.error());
  rsp.leader = node.current_leader().value_or(0);
  if (result.ok()) rsp.index = *result;
  return rsp;
}

}  // namespace

template <class Rsp, class Fn>
CoTryTask<Rsp> MetaAdmin::onLoop(Fn fn) {
  if (!serving_) co_return makeError(RPCCode::kRequestRefused, "the replica is still starting");
  auto [promise, future] = folly::makePromiseContract<Rsp>();
  // Destroyed unrun when the loop stops, which breaks the promise.
  auto shared = std::make_shared<folly::Promise<Rsp>>(std::move(promise));
  loop_.post([shared = std::move(shared), fn = std::move(fn)](raft::RaftNode &node, MetaCore &core) {
    shared->setValue(fn(node, core));
  });
  auto result = co_await folly::coro::co_awaitTry(std::move(future));
  if (result.hasException()) co_return makeError(RPCCode::kRequestRefused, "the replica is stopping");
  co_return std::move(*result);
}

CoTryTask<rpc::AdminStatusRsp> MetaAdmin::status(serde::CallContext &, const rpc::StatusReq &req) {
  co_return co_await onLoop<rpc::AdminStatusRsp>(
      [self = node_, checksum = req.checksum](raft::RaftNode &node, MetaCore &core) {
        rpc::AdminStatusRsp rsp;
        rsp.info.node = self;
        rsp.info.role = static_cast<std::uint8_t>(node.role());
        rsp.info.leader = node.current_leader().value_or(0);
        rsp.info.cluster = core.cluster();
        rsp.info.voters = node.membership().voters();
        rsp.info.learners = node.membership().learners();
        rsp.term = node.term();
        rsp.lastLog = node.last_log_index();
        rsp.commit = node.commit_index();
        rsp.applied = node.last_applied();
        rsp.joint = node.membership().configs().size() > 1;
        rsp.sessions = core.sessions().size();
        rsp.transfer = static_cast<std::uint8_t>(node.poll_leader_transfer().error());
        if (checksum) {
          core.updateChecksum(0, false, ~0u);
          rsp.checksum = core.node(kRootInode)->checksum;
        }
        return rsp;
      });
}

CoTryTask<rpc::ActionRsp> MetaAdmin::addLearner(serde::CallContext &, const rpc::NodeReq &req) {
  co_return co_await onLoop<rpc::ActionRsp>(
      [learner = req.node, known = known_.contains(req.node)](raft::RaftNode &node, MetaCore &) {
        if (!known) {
          return action(node, raft::Result<raft::LogIndex>::failure(raft::Error::InvalidMembership));
        }
        return action(node, node.add_learner(learner));
      });
}

CoTryTask<rpc::ActionRsp> MetaAdmin::changeMembers(serde::CallContext &, const rpc::MembersReq &req) {
  bool known = true;
  for (const auto voter : req.voters) known = known && known_.contains(voter);
  co_return co_await onLoop<rpc::ActionRsp>([voters = req.voters, known](raft::RaftNode &node, MetaCore &) {
    if (!known) return action(node, raft::Result<raft::LogIndex>::failure(raft::Error::InvalidMembership));
    return action(node, node.change_membership(voters));
  });
}

CoTryTask<rpc::ActionRsp> MetaAdmin::transferLeader(serde::CallContext &, const rpc::NodeReq &req) {
  co_return co_await onLoop<rpc::ActionRsp>([target = req.node](raft::RaftNode &node, MetaCore &) {
    const auto result = node.transfer_leader(target);
    rpc::ActionRsp rsp;
    rsp.error = static_cast<std::uint8_t>(result.error());
    rsp.leader = node.current_leader().value_or(0);
    return rsp;
  });
}

}  // namespace nextfs::meta
