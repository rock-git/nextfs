#include "meta/client/MetaClient.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <folly/ScopeGuard.h>
#include <folly/coro/Sleep.h>
#include <limits>
#include <unistd.h>

namespace nextfs::meta {
namespace {

using namespace std::chrono_literals;

constexpr auto kMaxBackoff = 1000ms;
constexpr auto kMaxDeadline = std::chrono::milliseconds(240s);

int toErrno(Status status) {
  switch (status) {
    case kOk:
      return 0;
    case kPerm:
      return EPERM;
    case kNotDir:
      return ENOTDIR;
    case kNoEnt:
    case kNoEntNoCache:
      return ENOENT;
    case kAccess:
      return EACCES;
    case kExist:
      return EEXIST;
    case kInval:
      return EINVAL;
    case kNotEmpty:
      return ENOTEMPTY;
    case kNameTooLong:
      return ENAMETOOLONG;
    case kIsDir:
      return EISDIR;
    case kNoSpace:
      return ENOSPC;
    case kRofs:
      return EROFS;
    case kNotSup:
      return ENOTSUP;
    case kRange:
      return ERANGE;
    case kAgain:
      return EAGAIN;
    default:
      return EIO;
  }
}

// The number inside zone 0; 0 (never an inode) for another zone.
std::uint32_t local(std::uint64_t ino) {
  return ino > std::numeric_limits<std::uint32_t>::max() ? 0 : static_cast<std::uint32_t>(ino);
}
std::uint64_t global(std::uint32_t ino) { return ino; }  // zone 0 until M6

net::UserRequestOptions attemptOptions(std::chrono::milliseconds timeout) {
  net::UserRequestOptions options;
  options.timeout = Duration{std::max(timeout, 1ms)};
  options.sendRetryTimes = 0;  // one attempt is one copy on the wire; retries are ours
  return options;
}

std::string hostAndPid() {
  char host[64] = {};
  ::gethostname(host, sizeof(host) - 1);
  return fmt::format("{}:{}", host, ::getpid());
}

}  // namespace

MetaClient::MetaClient(Options options)
    : options_(std::move(options)),
      client_(std::make_unique<net::Client>(clientConfig_, "MetaCli")),
      target_(options_.peers.begin()->first) {}

MetaClient::~MetaClient() {
  stopHeartbeats();
  client_->stopAndJoin();
}

CoTryTask<std::unique_ptr<MetaClient>> MetaClient::open(Options options) {
  if (options.peers.empty() || options.deadline > kMaxDeadline) {
    co_return makeError(StatusCode::kInvalidArg, "no peers, or a deadline over 240 s");
  }
  std::unique_ptr<MetaClient> self(new MetaClient(std::move(options)));
  if (auto r = self->client_->start("MetaCli"); r.hasError()) co_return makeError(std::move(r.error()));
  const auto status =
      co_await self->openSession(self->options_.create, Clock::now() + self->options_.deadline);
  if (status != kOk) {
    co_return makeError(StatusCode::kInvalidArg, fmt::format("cannot open volume '{}': {}", self->options_.volume,
                                                             std::strerror(toErrno(status))));
  }
  self->heartbeats_ = co_withExecutor(&self->client_->tpg().procThreadPool().pickNext(),
                                      co_withCancellation(self->cancel_.getToken(), self->heartbeats()))
                          .start();
  co_return std::move(self);
}

void MetaClient::stopHeartbeats() {
  if (!heartbeats_) return;
  cancel_.requestCancellation();
  heartbeats_->wait();
  heartbeats_.reset();
}

CoTask<void> MetaClient::close() {
  {
    std::lock_guard lock(mutex_);
    if (closed_) co_return;
    closed_ = true;
  }
  for (;;) {
    {
      std::lock_guard lock(mutex_);
      if (!calls_) break;
    }
    co_await folly::coro::sleep(10ms);
  }
  stopHeartbeats();
  // A session already gone answers kBadSession, which is as good.
  rpc::SessionReq req;
  rpc::StatusRsp rsp;
  Attempts attempts{.deadline = Clock::now() + options_.deadline};
  co_await send(rpc::MetaRpc<>::closeSession<serde::ClientContext>, req, rsp,
                [this](rpc::SessionReq &r) {
                  r.header.cluster = cluster_;
                  r.header.session = session_;
                },
                options_.rpcTimeout, attempts);
}

void MetaClient::nextTarget(std::uint64_t from) {
  std::lock_guard lock(mutex_);
  if (target_ != from) return;  // another call already moved on
  auto next = options_.peers.upper_bound(from);
  target_ = next == options_.peers.end() ? options_.peers.begin()->first : next->first;
}

bool MetaClient::followLeader(std::uint64_t from, std::uint32_t leader) {
  if (!leader || leader == from || !options_.peers.contains(leader)) {
    nextTarget(from);
    return false;
  }
  std::lock_guard lock(mutex_);
  target_ = leader;
  return true;
}

std::uint64_t MetaClient::ack() const { return inflight_.empty() ? lastMsgid_ : *inflight_.begin() - 1; }

template <class Req, class Rsp>
CoTask<std::optional<Status>> MetaClient::send(Method<Req, Rsp> method, Req &req, Rsp &rsp, auto fill,
                                               std::chrono::milliseconds timeout, Attempts &attempts) {
  for (;;) {
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(attempts.deadline - Clock::now());
    if (left <= 0ms) co_return std::nullopt;
    std::uint64_t node = 0;
    {
      std::lock_guard lock(mutex_);
      node = target_;
      fill(req);
    }
    auto ctx = client_->serdeCtx(options_.peers.at(node));
    const auto options = attemptOptions(std::min(timeout, left));
    auto result = co_await method(ctx, req, &options, nullptr);

    bool wait = true;
    if (result.hasError()) {
      attempts.maybeExecuted = true;
      attempts.redirects = 0;
      nextTarget(node);
    } else {
      rsp = std::move(*result);
      const auto status = static_cast<Status>(rsp.header.status);
      if (status == kNotLeader) {
        attempts.maybeExecuted = true;  // it may have run before the leader lost its place
        // Go to the named leader at once, but not round in circles.
        if (followLeader(node, rsp.header.leader)) {
          wait = ++attempts.redirects >= 2;
        } else {
          attempts.redirects = 0;
        }
      } else if (status == kBusy) {
        attempts.redirects = 0;
      } else {
        std::lock_guard lock(mutex_);
        answered_ = Clock::now();
        co_return status;
      }
    }
    if (wait) {
      const auto jittered = attempts.backoff / 2 + std::chrono::milliseconds(folly::Random::rand32(
                                                       static_cast<std::uint32_t>(attempts.backoff.count() / 2) + 1));
      const auto rest = std::chrono::duration_cast<std::chrono::milliseconds>(attempts.deadline - Clock::now());
      co_await folly::coro::sleep(std::max(0ms, std::min(jittered, rest)));
      attempts.backoff = std::min(attempts.backoff * 2, std::chrono::milliseconds(kMaxBackoff));
    }
  }
}

CoTask<Status> MetaClient::openSession(bool create, Clock::time_point deadline) {
  rpc::OpenSessionReq req;
  req.volume = options_.volume;
  req.create = create;
  req.readonly = options_.readonly;
  req.info = hostAndPid();
  rpc::OpenSessionRsp rsp;
  Attempts attempts{.deadline = deadline};
  const auto status = co_await send(rpc::MetaRpc<>::openSession<serde::ClientContext>, req, rsp,
                                    [this](rpc::OpenSessionReq &r) { r.header.cluster = cluster_; },
                                    options_.rpcTimeout, attempts);
  if (status == kOk) {
    std::lock_guard lock(mutex_);
    session_ = rsp.session;
    cluster_ = rsp.cluster;
  }
  co_return status.value_or(kIo);
}

CoTask<bool> MetaClient::renewSession(std::uint32_t old, Clock::time_point deadline) {
  auto guard = co_await renewing_.co_scoped_lock();
  {
    std::lock_guard lock(mutex_);
    if (session_ != old) co_return true;
  }
  co_return co_await openSession(false, deadline) == kOk;
}

template <class Req, class Rsp>
CoTask<Status> MetaClient::call(Method<Req, Rsp> method, const Caller &caller, Req &req, Rsp &rsp, bool write,
                                std::chrono::milliseconds timeout) {
  std::uint64_t msgid = 0;  // reads have none
  std::uint32_t bound = 0;  // a write stays with the session that may remember it
  {
    std::lock_guard lock(mutex_);
    if (closed_) co_return kIo;
    ++calls_;
    if (write) {
      msgid = ++lastMsgid_;
      inflight_.insert(msgid);
      bound = session_;
    }
  }
  SCOPE_EXIT {
    std::lock_guard lock(mutex_);
    --calls_;
    inflight_.erase(msgid);
  };

  Attempts attempts{.deadline = Clock::now() + options_.deadline};
  const auto fill = [&](Req &r) {
    r.header.cluster = cluster_;
    r.header.session = write ? bound : session_;
    r.header.msgid = msgid;
    r.header.ack = ack();
    r.header.uid = caller.uid;
    r.header.gids = caller.gids;
  };
  for (;;) {
    const auto status = co_await send(method, req, rsp, fill, timeout, attempts);
    if (!status) co_return kIo;
    if (*status == kWrongCluster) co_return kIo;
    if (*status != kBadSession) co_return *status;
    // A write that may have run must not run again in a session that does not know it.
    if (write && attempts.maybeExecuted) co_return kIo;
    if (!co_await renewSession(req.header.session, attempts.deadline)) co_return kIo;
    if (write) {
      std::lock_guard lock(mutex_);
      inflight_.erase(msgid);
      msgid = ++lastMsgid_;
      inflight_.insert(msgid);
      bound = session_;
    }
  }
}

template <class Req>
CoTask<int> MetaClient::write(Method<Req, rpc::WriteRsp> method, const Caller &caller, Req &req, OpResult &out) {
  rpc::WriteRsp rsp;
  const auto status = co_await call(method, caller, req, rsp, true, options_.rpcTimeout);
  out = rsp.result;
  if (options_.onWrite) {
    options_.onWrite([this, method, copy = req]() -> CoTask<void> {
      std::uint64_t node = 0;
      {
        std::lock_guard lock(mutex_);
        node = target_;
      }
      auto ctx = client_->serdeCtx(options_.peers.at(node));
      const auto options = attemptOptions(options_.rpcTimeout);
      (void)co_await method(ctx, copy, &options, nullptr);
    });
  }
  co_return toErrno(status);
}

CoTask<void> MetaClient::heartbeats() {
  for (;;) {
    co_await folly::coro::sleep(std::min(options_.heartbeat, std::chrono::milliseconds(1000ms)));
    rpc::SessionReq req;
    std::uint64_t node = 0;
    {
      std::lock_guard lock(mutex_);
      if (Clock::now() - answered_ < options_.heartbeat) continue;
      node = target_;
      req.header.cluster = cluster_;
      req.header.session = session_;
      req.header.ack = ack();
      req.header.gids = {0};
    }
    // One attempt a round. It has to reach the leader, which alone keeps the lease.
    auto ctx = client_->serdeCtx(options_.peers.at(node));
    const auto options = attemptOptions(options_.rpcTimeout);
    const auto rsp = co_await rpc::MetaRpc<>::heartbeat(ctx, req, &options);
    if (rsp.hasError()) {
      nextTarget(node);
    } else if (static_cast<Status>(rsp->header.status) == kNotLeader) {
      followLeader(node, rsp->header.leader);
    } else {
      std::lock_guard lock(mutex_);
      answered_ = Clock::now();
    }
  }
}

CoTask<int> MetaClient::lookup(const Caller &caller, std::uint64_t parent, std::string_view name, Entry &out) {
  rpc::NameReq req;
  req.parent = local(parent);
  req.name = name;
  rpc::EntryRsp rsp;
  const auto status = co_await call(rpc::MetaRpc<>::lookup<serde::ClientContext>, caller, req, rsp, false,
                                    options_.rpcTimeout);
  out = {global(rsp.entry.inode), rsp.entry.attr, rsp.entry.access};
  co_return toErrno(status);
}

CoTask<int> MetaClient::getattr(const Caller &caller, std::uint64_t ino, Attr &out, bool opened) {
  rpc::InodeReq req;
  req.inode = local(ino);
  req.flag = opened;
  rpc::EntryRsp rsp;
  const auto status = co_await call(rpc::MetaRpc<>::getattr<serde::ClientContext>, caller, req, rsp, false,
                                    options_.rpcTimeout);
  out = rsp.entry.attr;
  co_return toErrno(status);
}

CoTask<int> MetaClient::access(const Caller &caller, std::uint64_t ino, std::uint8_t want) {
  rpc::AccessReq req;
  req.inode = local(ino);
  req.want = want;
  rpc::StatusRsp rsp;
  co_return toErrno(co_await call(rpc::MetaRpc<>::access<serde::ClientContext>, caller, req, rsp, false,
                                  options_.rpcTimeout));
}

CoTask<int> MetaClient::readdir(const Caller &caller, std::uint64_t ino, bool withAttr,
                                std::vector<DirEntry> &out) {
  rpc::InodeReq req;
  req.inode = local(ino);
  req.flag = withAttr;
  rpc::ReaddirRsp rsp;
  const auto status = co_await call(rpc::MetaRpc<>::readdir<serde::ClientContext>, caller, req, rsp, false,
                                    options_.readdirTimeout);
  out.clear();
  out.reserve(rsp.entries.size());
  for (auto &e : rsp.entries) out.push_back({std::move(e.name), global(e.inode), e.attr});
  co_return toErrno(status);
}

CoTask<int> MetaClient::readlink(const Caller &caller, std::uint64_t ino, std::string &out) {
  rpc::InodeReq req;
  req.inode = local(ino);
  rpc::ReadlinkRsp rsp;
  const auto status = co_await call(rpc::MetaRpc<>::readlink<serde::ClientContext>, caller, req, rsp, false,
                                    options_.rpcTimeout);
  out = std::move(rsp.target);
  co_return toErrno(status);
}

CoTask<int> MetaClient::setattr(const Caller &caller, std::uint64_t ino, const SetAttr &set, Attr &out,
                                bool opened) {
  rpc::SetattrReq req;
  req.inode = local(ino);
  req.opened = opened;
  req.set = set;
  OpResult result;
  const auto error = co_await write(rpc::MetaRpc<>::setattr<serde::ClientContext>, caller, req, result);
  out = result.attr;
  co_return error;
}

CoTask<int> MetaClient::create(const Caller &caller, std::uint64_t parent, std::string_view name,
                               std::uint8_t type, std::uint16_t mode, std::uint16_t cumask, std::uint32_t rdev,
                               std::uint8_t copysgid, Entry &out) {
  rpc::CreateReq req;
  req.parent = local(parent);
  req.name = name;
  req.type = type;
  req.mode = mode;
  req.cumask = cumask;
  req.rdev = rdev;
  req.copysgid = copysgid;
  OpResult result;
  const auto error = co_await write(rpc::MetaRpc<>::create<serde::ClientContext>, caller, req, result);
  out = {global(result.inode), result.attr, 0};
  co_return error;
}

CoTask<int> MetaClient::symlink(const Caller &caller, std::uint64_t parent, std::string_view name,
                                std::string_view target, Entry &out) {
  rpc::SymlinkReq req;
  req.parent = local(parent);
  req.name = name;
  req.target = target;
  OpResult result;
  const auto error = co_await write(rpc::MetaRpc<>::symlink<serde::ClientContext>, caller, req, result);
  out = {global(result.inode), result.attr, 0};
  co_return error;
}

CoTask<int> MetaClient::link(const Caller &caller, std::uint64_t ino, std::uint64_t parent, std::string_view name,
                             Entry &out) {
  rpc::LinkReq req;
  req.inode = local(ino);
  req.parent = local(parent);
  req.name = name;
  OpResult result;
  const auto error = co_await write(rpc::MetaRpc<>::link<serde::ClientContext>, caller, req, result);
  out = {global(result.inode), result.attr, 0};
  co_return error;
}

CoTask<int> MetaClient::unlink(const Caller &caller, std::uint64_t parent, std::string_view name) {
  rpc::NameReq req;
  req.parent = local(parent);
  req.name = name;
  OpResult result;
  co_return co_await write(rpc::MetaRpc<>::unlink<serde::ClientContext>, caller, req, result);
}

CoTask<int> MetaClient::rmdir(const Caller &caller, std::uint64_t parent, std::string_view name) {
  rpc::NameReq req;
  req.parent = local(parent);
  req.name = name;
  OpResult result;
  co_return co_await write(rpc::MetaRpc<>::rmdir<serde::ClientContext>, caller, req, result);
}

CoTask<int> MetaClient::rename(const Caller &caller, std::uint64_t srcParent, std::string_view srcName,
                               std::uint64_t dstParent, std::string_view dstName, std::uint32_t flags,
                               std::uint64_t &ino, Attr &attr) {
  rpc::RenameReq req;
  req.srcParent = local(srcParent);
  req.srcName = srcName;
  req.dstParent = local(dstParent);
  req.dstName = dstName;
  req.flags = flags;
  req.inode = local(ino);
  OpResult result;
  const auto error = co_await write(rpc::MetaRpc<>::rename<serde::ClientContext>, caller, req, result);
  ino = global(result.inode);
  attr = result.attr;
  co_return error;
}

CoTask<int> MetaClient::rmr(const Caller &caller, std::uint64_t parent, std::string_view name, std::uint32_t limit,
                            RmrResult &out) {
  rpc::RmrReq req;
  req.parent = local(parent);
  req.name = name;
  req.limit = limit;
  OpResult result;
  const auto error = co_await write(rpc::MetaRpc<>::rmr<serde::ClientContext>, caller, req, result);
  out = result.rmr;
  co_return error;
}

}  // namespace nextfs::meta
