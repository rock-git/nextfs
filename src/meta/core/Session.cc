#include <format>

#include "meta/core/Changelog.h"
#include "meta/core/MetaCore.h"

namespace nextfs::meta {

void Session::remember(const Context &ctx, Op op, const OpResult &result) {
  // Added before trimming: an old record must not push trimmedTo past the one being recorded.
  done.emplace(ctx.msgid, DoneRequest{ctx.ts, op, result});
  while (!done.empty()) {
    const auto it = done.begin();  // the smallest number
    if (it->first > ctx.ack && it->second.ts + kDoneTtl > ctx.ts) break;
    trimmedTo = it->first;
    done.erase(it);
  }
  trimmedTo = std::max(trimmedTo, ctx.ack);
}

const Session *MetaCore::session(std::uint32_t id) const {
  const auto it = sessions_.find(id);
  return it == sessions_.end() ? nullptr : &it->second;
}

void MetaCore::remember(const Context &ctx, Op op, const OpResult &result) {
  if (!ctx.sessionId) return;
  sessions_.at(ctx.sessionId).remember(ctx, op, result);  // gate() checked that it exists
}

std::optional<Status> MetaCore::findDone(const Context &ctx, Op op, OpResult &out) const {
  const auto *found = session(ctx.sessionId);
  if (!found) return kBadSession;
  // The client has given up on this number, or we no longer know whether it was executed.
  if (ctx.msgid <= std::max(found->trimmedTo, ctx.ack)) return kIo;
  const auto it = found->done.find(ctx.msgid);
  if (it == found->done.end()) return std::nullopt;
  if (it->second.op != op) return kIo;
  out = it->second.result;
  return kOk;
}

Status MetaCore::openSession(const Context &ctx,
                             std::string_view volume,
                             bool create,
                             std::uint32_t flags,
                             std::string_view info,
                             std::uint32_t &id) noexcept {
  if (auto st = checkName(volume); st != kOk) return st;
  // The line carries the info, so its length is bounded like a name.
  if (info.size() > kMaxNameLen) return kNameTooLong;
  std::uint32_t root = 0;
  if (const auto *edge = edges_.find(root_, volume)) {
    if (!isDir(*edge->child)) return kNotDir;
    root = edge->child->inode;
  } else {
    if (!create || (flags & kReadOnlySession)) return kNoEnt;
    Context admin;
    admin.ts = ctx.ts;
    Entry entry;
    if (auto st = this->create(admin, kRootInode, volume, kDir, 0777, 0, 0, 0, entry); st != kOk) return st;
    root = entry.inode;
  }
  id = 0;
  return addSession(ctx, root, flags, info, id);
}

// `id` is 0 on the leader, which picks the next free number.
Status MetaCore::addSession(const Context &ctx,
                            std::uint32_t root,
                            std::uint32_t flags,
                            std::string_view info,
                            std::uint32_t &id) {
  if (!isVolumeRoot(root)) return kNoEnt;
  if (ctx.replay()) {
    if (!id || sessions_.contains(id)) return kMismatch;
  } else {
    for (id = nextSession_; !id || sessions_.contains(id); ++id) {
    }
  }
  nextSession_ = id + 1;
  sessions_.emplace(id, Session{.id = id, .root = root, .flags = flags, .info = std::string(info)});
  gen(ctx, [&] { return std::format("SESADD({},{},{}):{}", root, flags, escapeName(info), id); });
  return kOk;
}

Status MetaCore::closeSession(const Context &ctx, std::uint32_t id) noexcept {
  if (!sessions_.erase(id)) return kBadSession;
  gen(ctx, [&] { return std::format("SESDEL({})", id); });
  return kOk;
}

Status MetaCore::setCluster(const Context &ctx, std::uint64_t cluster) noexcept {
  if (!cluster) return kInval;
  if (cluster_) return kExist;
  cluster_ = cluster;
  gen(ctx, [&] { return std::format("CLUSTER({})", cluster); });
  return kOk;
}

bool MetaCore::isVolumeRoot(std::uint32_t ino) const {
  const auto *node = index_.find(ino);
  return node && isDir(*node) && node->parents && node->parents->parent == root_;
}

}  // namespace nextfs::meta
