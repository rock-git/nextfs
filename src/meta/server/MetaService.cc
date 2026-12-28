#include "meta/server/MetaService.h"

#include <ctime>
#include <folly/coro/Baton.h>

namespace nextfs::meta {
namespace {

using Release = MetaLoop::Release;

std::uint32_t now() { return static_cast<std::uint32_t>(std::time(nullptr)); }
std::uint8_t wire(Status status) { return static_cast<std::uint8_t>(status); }

}  // namespace

template <class Rsp, class Fn>
CoTryTask<Rsp> MetaService::submit(Fn fn) {
  Rsp rsp;
  auto error = raft::Error::NotLeader;
  if (serving_) {
    folly::coro::Baton released;
    // The loop calls `done` exactly once, and until then this frame and what `fn` refers to stay alive.
    loop_.submit([&](MetaCore &core, SessionLeases &leases) { return fn(core, leases, rsp); },
                 [&](raft::Error result) {
                   error = result;
                   released.post();
                 });
    co_await released;
  }
  if (error != raft::Error::Ok) {
    rsp = {};
    rsp.header.status = wire(error == raft::Error::Busy ? kBusy : kNotLeader);
    // A node that just lost its place may still name itself.
    if (const auto leader = loop_.info().leader; leader != node_) rsp.header.leader = leader;
  }
  co_return rsp;
}

template <class Rsp, class Fn>
CoTryTask<Rsp> MetaService::withSession(const rpc::RequestHeader &header, Release release, Fn fn) {
  co_return co_await submit<Rsp>([&](MetaCore &core, SessionLeases &leases, Rsp &rsp) {
    const auto refuse = [&](Status status) {
      rsp.header.status = wire(status);
      return Release::kNow;
    };
    if (header.cluster != core.cluster()) return refuse(kWrongCluster);
    const auto *session = core.session(header.session);
    if (!session) return refuse(kBadSession);
    if (header.gids.empty()) return refuse(kInval);
    Context ctx;
    ctx.ts = now();
    ctx.uid = header.uid;
    ctx.gids = header.gids;
    ctx.rootInode = session->root;
    ctx.sessionId = header.session;
    ctx.msgid = header.msgid;
    ctx.ack = leases.renew(header.session, header.ack);
    ctx.flags = session->flags;
    rsp.header.status = wire(fn(core, ctx, rsp));
    return release;
  });
}

template <class Fn>
CoTryTask<rpc::WriteRsp> MetaService::write(const rpc::RequestHeader &header, Op op, Fn apply) {
  co_return co_await withSession<rpc::WriteRsp>(
      header, Release::kCommitted, [&](MetaCore &core, const Context &ctx, rpc::WriteRsp &rsp) -> Status {
        if (const auto answered = core.findDone(ctx, op, rsp.result)) return *answered;
        return apply(core, ctx, rsp.result);
      });
}

CoTryTask<rpc::InfoRsp> MetaService::info(serde::CallContext &, const rpc::InfoReq &) {
  const auto info = loop_.info();
  rpc::InfoRsp rsp;
  rsp.node = node_;
  rsp.role = static_cast<std::uint8_t>(info.role);
  rsp.leader = info.leader;
  rsp.cluster = info.cluster;
  rsp.voters = info.voters;
  rsp.learners = info.learners;
  co_return rsp;
}

CoTryTask<rpc::OpenSessionRsp> MetaService::openSession(serde::CallContext &, const rpc::OpenSessionReq &req) {
  co_return co_await submit<rpc::OpenSessionRsp>(
      [&](MetaCore &core, SessionLeases &leases, rpc::OpenSessionRsp &rsp) {
        if (req.header.cluster && req.header.cluster != core.cluster()) {
          rsp.header.status = wire(kWrongCluster);
          return Release::kNow;
        }
        Context ctx;
        ctx.ts = now();
        const auto st = core.openSession(ctx, req.volume, req.create, req.readonly ? kReadOnlySession : 0,
                                         req.info, rsp.session);
        rsp.header.status = wire(st);
        rsp.cluster = core.cluster();
        if (st == kOk) leases.renew(rsp.session, 0);
        return Release::kCommitted;
      });
}

CoTryTask<rpc::StatusRsp> MetaService::closeSession(serde::CallContext &, const rpc::SessionReq &req) {
  co_return co_await submit<rpc::StatusRsp>([&](MetaCore &core, SessionLeases &leases, rpc::StatusRsp &rsp) {
    if (req.header.cluster != core.cluster()) {
      rsp.header.status = wire(kWrongCluster);
      return Release::kNow;
    }
    Context ctx;
    ctx.ts = now();
    rsp.header.status = wire(core.closeSession(ctx, req.header.session));
    leases.forget(req.header.session);
    return Release::kCommitted;
  });
}

CoTryTask<rpc::StatusRsp> MetaService::heartbeat(serde::CallContext &, const rpc::SessionReq &req) {
  co_return co_await withSession<rpc::StatusRsp>(
      req.header, Release::kNow, [](MetaCore &, const Context &, rpc::StatusRsp &) { return kOk; });
}

CoTryTask<rpc::EntryRsp> MetaService::lookup(serde::CallContext &, const rpc::NameReq &req) {
  co_return co_await withSession<rpc::EntryRsp>(
      req.header, readRelease(), [&](MetaCore &core, const Context &ctx, rpc::EntryRsp &rsp) {
        return core.lookup(ctx, req.parent, req.name, rsp.entry);
      });
}

CoTryTask<rpc::EntryRsp> MetaService::getattr(serde::CallContext &, const rpc::InodeReq &req) {
  co_return co_await withSession<rpc::EntryRsp>(
      req.header, readRelease(), [&](MetaCore &core, const Context &ctx, rpc::EntryRsp &rsp) {
        rsp.entry.inode = req.inode;
        return core.getattr(ctx, req.inode, req.flag, rsp.entry.attr);
      });
}

CoTryTask<rpc::StatusRsp> MetaService::access(serde::CallContext &, const rpc::AccessReq &req) {
  co_return co_await withSession<rpc::StatusRsp>(
      req.header, readRelease(), [&](MetaCore &core, const Context &ctx, rpc::StatusRsp &) {
        return core.access(ctx, req.inode, req.want);
      });
}

CoTryTask<rpc::ReaddirRsp> MetaService::readdir(serde::CallContext &, const rpc::InodeReq &req) {
  co_return co_await withSession<rpc::ReaddirRsp>(
      req.header, Release::kCommitted, [&](MetaCore &core, const Context &ctx, rpc::ReaddirRsp &rsp) {
        std::vector<DirEntry> entries;
        const auto st = core.readdir(ctx, req.inode, req.flag, entries);
        rsp.entries.reserve(entries.size());
        for (auto &e : entries) {
          auto &out = rsp.entries.emplace_back();
          out.name = std::move(e.name);
          out.inode = e.inode;
          out.attr = e.attr;
        }
        return st;
      });
}

CoTryTask<rpc::ReadlinkRsp> MetaService::readlink(serde::CallContext &, const rpc::InodeReq &req) {
  co_return co_await withSession<rpc::ReadlinkRsp>(
      req.header, Release::kCommitted, [&](MetaCore &core, const Context &ctx, rpc::ReadlinkRsp &rsp) {
        return core.readlink(ctx, req.inode, rsp.target);
      });
}

CoTryTask<rpc::WriteRsp> MetaService::setattr(serde::CallContext &, const rpc::SetattrReq &req) {
  co_return co_await write(req.header, Op::kSetattr, [&](MetaCore &core, const Context &ctx, OpResult &out) {
    return core.setattr(ctx, req.inode, req.opened, req.set, out.attr);
  });
}

CoTryTask<rpc::WriteRsp> MetaService::create(serde::CallContext &, const rpc::CreateReq &req) {
  co_return co_await write(req.header, Op::kCreate, [&](MetaCore &core, const Context &ctx, OpResult &out) {
    Entry entry;
    const auto st = core.create(ctx, req.parent, req.name, req.type, req.mode, req.cumask, req.rdev,
                                req.copysgid, entry);
    out.inode = entry.inode;  // on kExist, the inode that is there
    out.attr = entry.attr;
    return st;
  });
}

CoTryTask<rpc::WriteRsp> MetaService::symlink(serde::CallContext &, const rpc::SymlinkReq &req) {
  co_return co_await write(req.header, Op::kSymlink, [&](MetaCore &core, const Context &ctx, OpResult &out) {
    Entry entry;
    const auto st = core.symlink(ctx, req.parent, req.name, req.target, entry);
    out.inode = entry.inode;
    out.attr = entry.attr;
    return st;
  });
}

CoTryTask<rpc::WriteRsp> MetaService::link(serde::CallContext &, const rpc::LinkReq &req) {
  co_return co_await write(req.header, Op::kLink, [&](MetaCore &core, const Context &ctx, OpResult &out) {
    Entry entry;
    const auto st = core.link(ctx, req.inode, req.parent, req.name, entry);
    out.inode = entry.inode;
    out.attr = entry.attr;
    return st;
  });
}

CoTryTask<rpc::WriteRsp> MetaService::unlink(serde::CallContext &, const rpc::NameReq &req) {
  co_return co_await write(req.header, Op::kUnlink, [&](MetaCore &core, const Context &ctx, OpResult &) {
    return core.unlink(ctx, req.parent, req.name);
  });
}

CoTryTask<rpc::WriteRsp> MetaService::rmdir(serde::CallContext &, const rpc::NameReq &req) {
  co_return co_await write(req.header, Op::kRmdir, [&](MetaCore &core, const Context &ctx, OpResult &) {
    return core.rmdir(ctx, req.parent, req.name);
  });
}

CoTryTask<rpc::WriteRsp> MetaService::rename(serde::CallContext &, const rpc::RenameReq &req) {
  co_return co_await write(req.header, Op::kRename, [&](MetaCore &core, const Context &ctx, OpResult &out) {
    out.inode = req.inode;
    return core.rename(ctx, req.srcParent, req.srcName, req.dstParent, req.dstName, req.flags, out.inode,
                       out.attr);
  });
}

CoTryTask<rpc::WriteRsp> MetaService::rmr(serde::CallContext &, const rpc::RmrReq &req) {
  co_return co_await write(req.header, Op::kRmr, [&](MetaCore &core, const Context &ctx, OpResult &out) {
    return core.rmr(ctx, req.parent, req.name, req.limit, out.rmr);
  });
}

}  // namespace nextfs::meta
