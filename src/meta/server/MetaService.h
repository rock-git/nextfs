#pragma once

#include <atomic>

#include "common/serde/CallContext.h"
#include "meta/rpc/Service.h"
#include "meta/server/MetaLoop.h"

namespace nextfs::meta {

// The client RPCs. They run on RPC threads and only hand work to the main loop.
class MetaService : public serde::ServiceWrapper<MetaService, rpc::MetaRpc> {
 public:
  MetaService(MetaLoop &loop, raft::NodeId node, bool readCommitted)
      : loop_(loop),
        node_(node),
        readCommitted_(readCommitted) {}

  // Until then only info() is answered: the loop is not running yet.
  void serve() { serving_ = true; }

#define NEXTFS_META_METHOD(name, Req, Rsp) CoTryTask<rpc::Rsp> name(serde::CallContext &, const rpc::Req &req)
  NEXTFS_META_METHOD(info, InfoReq, InfoRsp);
  NEXTFS_META_METHOD(openSession, OpenSessionReq, OpenSessionRsp);
  NEXTFS_META_METHOD(closeSession, SessionReq, StatusRsp);
  NEXTFS_META_METHOD(heartbeat, SessionReq, StatusRsp);
  NEXTFS_META_METHOD(lookup, NameReq, EntryRsp);
  NEXTFS_META_METHOD(getattr, InodeReq, EntryRsp);
  NEXTFS_META_METHOD(access, AccessReq, StatusRsp);
  NEXTFS_META_METHOD(readdir, InodeReq, ReaddirRsp);
  NEXTFS_META_METHOD(readlink, InodeReq, ReadlinkRsp);
  NEXTFS_META_METHOD(setattr, SetattrReq, WriteRsp);
  NEXTFS_META_METHOD(create, CreateReq, WriteRsp);
  NEXTFS_META_METHOD(symlink, SymlinkReq, WriteRsp);
  NEXTFS_META_METHOD(link, LinkReq, WriteRsp);
  NEXTFS_META_METHOD(unlink, NameReq, WriteRsp);
  NEXTFS_META_METHOD(rmdir, NameReq, WriteRsp);
  NEXTFS_META_METHOD(rename, RenameReq, WriteRsp);
  NEXTFS_META_METHOD(rmr, RmrReq, WriteRsp);
#undef NEXTFS_META_METHOD

 private:
  // Runs `fn(core, leases, rsp)` on the main loop and waits until the reply may be sent.
  template <class Rsp, class Fn>
  CoTryTask<Rsp> submit(Fn fn);
  // The fixed steps of section 7.1, then `fn(core, ctx, rsp)`.
  template <class Rsp, class Fn>
  CoTryTask<Rsp> withSession(const rpc::RequestHeader &header, MetaLoop::Release release, Fn fn);
  // Deduplication, then `apply(core, ctx, result)`.
  template <class Fn>
  CoTryTask<rpc::WriteRsp> write(const rpc::RequestHeader &header, Op op, Fn apply);
  MetaLoop::Release readRelease() const {
    return readCommitted_ ? MetaLoop::Release::kCommitted : MetaLoop::Release::kNow;
  }

  MetaLoop &loop_;
  raft::NodeId node_;
  bool readCommitted_;
  std::atomic<bool> serving_{false};
};

}  // namespace nextfs::meta
