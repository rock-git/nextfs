// The write operations (section 9). Every error return comes before the first change to memory.

#include <format>

#include "meta/core/Changelog.h"
#include "meta/core/MetaCore.h"

namespace nextfs::meta {
namespace {

constexpr std::size_t kMaxRmrList = 10001;

// The parent is a directory and the name is usable.
Status checkParent(const Node &parent, std::string_view name) {
  return isDir(parent) ? checkName(name) : kNotDir;
}

// Write and search permission, and the attributes that forbid adding (and, when `removing`, deleting).
Status checkModify(const Context &ctx, const Node &parent, bool removing) {
  if (ctx.replay()) return kOk;
  if (!(accessMode(ctx, parent) & 0x08)) return kAccess;
  const auto forbidden = removing ? kWinReadOnly | kWinAppendOnly : kWinReadOnly;
  return (parent.winattr & forbidden) ? kPerm : kOk;
}

// suid and sgid on chown, the six modes of JuiceFS. Clears them in the node and in the requested mode.
void clearSugid(const Context &ctx, Node &node, std::uint16_t &mode, const SetAttr &req) {
  const bool user = ctx.uid != 0;
  std::uint16_t clear = 0;
  switch (req.sugidClearMode) {
    case 0:  // never
      break;
    case 2:  // OSX
      if (user) clear = 06000;
      break;
    case 3:  // BSD
      if (user && (req.mask & kSetGid) && req.gid != node.gid) clear = 06000;
      break;
    case 4:  // EXT
      if (!isDir(node)) clear = (node.mode & 010) ? 06000 : 04000;
      break;
    case 5:  // XFS
      if (!isDir(node))
        clear = (node.mode & 010) ? 06000 : 04000;
      else if (user)
        clear = 06000;
      break;
    default:  // always
      clear = 06000;
  }
  node.mode &= ~clear;
  mode &= ~clear;
}

}  // namespace

Status MetaCore::gate(const Context &ctx, bool removing) const {
  // Before the replay bypass: a line of an unknown session means the replica diverged.
  if (ctx.sessionId && !sessions_.contains(ctx.sessionId)) return kBadSession;
  if (ctx.replay()) return kOk;
  if (config_.readonly || (ctx.flags & kReadOnlySession)) return kRofs;
  if (removing && (ctx.flags & kAppendOnlySession)) return kPerm;
  return kOk;
}

Status MetaCore::setattr(const Context &ctx,
                         std::uint32_t ino,
                         bool opened,
                         const SetAttr &req,
                         Attr &out) noexcept {
  if (auto st = gate(ctx, false); st != kOk) return st;
  auto *node = findNode(ctx, ino, opened);
  if (!node) return kNoEnt;
  if ((node->winattr & (kWinReadOnly | kWinAppendOnly)) && (req.mask & ~kSetWinattr)) return kPerm;

  std::uint16_t mode = req.mode & 07777;
  // What the kernel sends when a file with suid or sgid is written.
  const bool killSugid = req.mask == kSetMode && mode == (node->mode & 01777) && (node->mode & 06000);
  if (ctx.uid != 0 && !killSugid) {
    if ((ctx.flags & kMapAll) && (req.mask & (kSetUid | kSetGid))) return kPerm;
    if (ctx.uid != node->uid && !(node->eattr & kNoOwner)) {
      if (req.mask & (kSetMode | kSetUid | kSetGid | kSetMtime | kSetAtime)) return kPerm;
      if ((req.mask & (kSetMtimeNow | kSetAtimeNow)) && !(accessMode(ctx, *node) & 0x04)) return kAccess;
    }
    if ((req.mask & kSetUid) && req.uid != ctx.uid) return kPerm;
    if ((req.mask & kSetGid) && !(ctx.flags & kIgnoreGid) && req.gid != node->gid && !ctx.inGroup(req.gid)) {
      return kPerm;
    }
  }

  const bool chown = req.mask & (kSetUid | kSetGid);
  if (chown && (req.mask & kSetMode)) mode |= node->mode & 06000;
  const Node before = *node;
  if (chown && (node->mode & 06000)) clearSugid(ctx, *node, mode, req);
  if (req.mask & kSetUid) node->uid = req.uid;
  if (req.mask & kSetGid) node->gid = req.gid;
  if (req.mask & kSetMode) {
    if (ctx.uid != 0 && !ctx.inGroup(node->gid)) mode &= ~02000;
    node->mode = mode;
  }
  if (req.mask & kSetAtime) node->atime = req.atime;
  if (req.mask & kSetMtime) node->mtime = req.mtime;
  if (req.mask & kSetAtimeNow) node->atime = ctx.ts;
  if (req.mask & kSetMtimeNow) node->mtime = ctx.ts;
  if (req.mask & kSetWinattr) node->winattr = req.winattr;

  const bool changed = node->mode != before.mode || node->uid != before.uid || node->gid != before.gid ||
                       node->atime != before.atime || node->mtime != before.mtime ||
                       node->winattr != before.winattr;
  if (changed) {
    node->ctime = ctx.ts;
    invalidate(node);
    gen(ctx, [&] {
      return std::format("ATTR({},{},{},{},{},{},{},{})", ino, node->mode, node->uid, node->gid, node->atime,
                         node->mtime, node->winattr, node->mode);
    });
  }
  fillAttr(ctx, *node, nullptr, out);
  if (changed) remember(ctx, Op::kSetattr, {.attr = out});
  return kOk;
}

// The number a new node gets: the one in the log on replay, otherwise the next free one.
Status MetaCore::pickInode(const Context &ctx, std::uint32_t want, std::uint32_t &ino) {
  if (ctx.replay()) {
    ino = want;
    return want != 0 && want < config_.inodeLimit && !inodes_.used(want) ? kOk : kMismatch;
  }
  ino = inodes_.next();
  return ino ? kOk : kNoSpace;
}

Status MetaCore::create(const Context &ctx,
                        std::uint32_t parent,
                        std::string_view name,
                        std::uint8_t type,
                        std::uint16_t mode,
                        std::uint16_t cumask,
                        std::uint32_t rdev,
                        std::uint8_t copysgid,
                        Entry &out) noexcept {
  return univCreate(ctx, parent, name, type, mode, cumask, rdev, copysgid, 0, out);
}

Status MetaCore::univCreate(const Context &ctx,
                            std::uint32_t parent,
                            std::string_view name,
                            std::uint8_t type,
                            std::uint16_t mode,
                            std::uint16_t cumask,
                            std::uint32_t rdev,
                            std::uint8_t copysgid,
                            std::uint32_t wantIno,
                            Entry &out) {
  out = {};
  if (auto st = gate(ctx, false); st != kOk) return st;
  if (type != kFile && type != kDir && (type < kFifo || type > kSocket)) return kInval;
  auto *node = findNode(ctx, parent);
  if (!node) return kNoEnt;
  if (!ctx.replay() && node->inode == kRootInode && type != kDir) return kPerm;
  if (auto st = checkParent(*node, name); st != kOk) return st;
  auto *dir = asDir(node);
  if (!ctx.replay()) {
    if (!(accessMode(ctx, *dir) & 0x08)) return kAccess;
    const bool special = ctx.uid == 0 && config_.zone == 0 && dir->vid == 1 && dir->inode != kRootInode &&
                         (name == ".backup" || name == ".minio.sys" || name == ".sys");
    if ((dir->winattr & kWinReadOnly) && !special) return kPerm;
  }
  if (const auto *edge = edges_.find(dir, name)) {
    out.inode = edge->child->inode;
    return kExist;
  }
  std::uint32_t ino = 0;
  if (auto st = pickInode(ctx, wantIno, ino); st != kOk) return st;

  auto *child = createNode(ctx, dir, name, type, mode, cumask, copysgid, ino);
  const bool device = type == kBlockDev || type == kCharDev;
  if (device) static_cast<DeviceNode *>(child)->rdev = rdev;
  gen(ctx, [&] {
    // A setgid that was stripped is left out of the line, so replay cannot bring it back (F2).
    const std::uint16_t logged = (child->mode & 02000) ? mode : mode & ~02000;
    return std::format("CREATE({},{},{},{},{},{},{},{},{}):{}", parent, escapeName(name), type, logged, cumask,
                       child->uid, child->gid, device ? rdev : 0, copysgid, ino);
  });
  out = entryOf(ctx, *child, dir);
  remember(ctx, Op::kCreate, {.inode = out.inode, .attr = out.attr});
  return kOk;
}

Status MetaCore::symlink(const Context &ctx,
                         std::uint32_t parent,
                         std::string_view name,
                         std::string_view target,
                         Entry &out) noexcept {
  return univSymlink(ctx, parent, name, target, 0, out);
}

Status MetaCore::univSymlink(const Context &ctx,
                             std::uint32_t parent,
                             std::string_view name,
                             std::string_view target,
                             std::uint32_t wantIno,
                             Entry &out) {
  out = {};
  if (auto st = gate(ctx, false); st != kOk) return st;
  if (target.empty() || target.size() > kMaxSymlinkLen || target.find('\0') != target.npos) return kInval;
  auto *node = findNode(ctx, parent);
  if (!node) return kNoEnt;
  if (auto st = checkParent(*node, name); st != kOk) return st;
  if (auto st = checkModify(ctx, *node, false); st != kOk) return st;
  auto *dir = asDir(node);
  if (const auto *edge = edges_.find(dir, name)) {
    out.inode = edge->child->inode;
    return kExist;
  }
  std::uint32_t ino = 0;
  if (auto st = pickInode(ctx, wantIno, ino); st != kOk) return st;

  auto *child = static_cast<SymlinkNode *>(createNode(ctx, dir, name, kSymlink, 0777, 0, 0, ino));
  child->length = static_cast<std::uint32_t>(target.size());
  child->target = static_cast<char *>(alloc(target.size()));
  target.copy(child->target, target.size());
  gen(ctx, [&] {
    return std::format("SYMLINK({},{},{},{},{}):{}", parent, escapeName(name), escapeName(target), child->uid,
                       child->gid, ino);
  });
  out = entryOf(ctx, *child, dir);
  remember(ctx, Op::kSymlink, {.inode = out.inode, .attr = out.attr});
  return kOk;
}

Status MetaCore::link(const Context &ctx,
                      std::uint32_t ino,
                      std::uint32_t parent,
                      std::string_view name,
                      Entry &out) noexcept {
  out = {};
  if (auto st = gate(ctx, false); st != kOk) return st;
  auto *src = findNode(ctx, ino);
  auto *node = findNode(ctx, parent);
  if (!src || !node) return kNoEnt;
  if (isDir(*src)) return kPerm;
  if (auto st = checkParent(*node, name); st != kOk) return st;
  if (auto st = checkModify(ctx, *node, false); st != kOk) return st;
  auto *dir = asDir(node);
  if (edges_.find(dir, name)) return kExist;

  link(ctx, dir, src, name);
  gen(ctx, [&] { return std::format("LINK({},{},{})", ino, parent, escapeName(name)); });
  out = entryOf(ctx, *src, dir);
  remember(ctx, Op::kLink, {.inode = out.inode, .attr = out.attr});
  return kOk;
}

Status MetaCore::unlink(const Context &ctx, std::uint32_t parent, std::string_view name) noexcept {
  std::uint32_t removed = 0;
  return univUnlink(ctx, parent, name, false, removed);
}

Status MetaCore::rmdir(const Context &ctx, std::uint32_t parent, std::string_view name) noexcept {
  std::uint32_t removed = 0;
  return univUnlink(ctx, parent, name, true, removed);
}

Status MetaCore::univUnlink(const Context &ctx,
                            std::uint32_t parent,
                            std::string_view name,
                            bool rmdir,
                            std::uint32_t &removed) {
  if (auto st = gate(ctx, true); st != kOk) return st;
  auto *node = findNode(ctx, parent);
  if (!node) return kNoEnt;
  if (auto st = checkParent(*node, name); st != kOk) return st;
  if (auto st = checkModify(ctx, *node, true); st != kOk) return st;
  auto *edge = edges_.find(asDir(node), name);
  if (!edge) return kNoEnt;
  auto *child = edge->child;
  const bool empty = !isDir(*child) || !asDir(child)->children;
  if (ctx.replay()) {
    if (!empty) return kNotEmpty;
  } else {
    if (stickyDenied(ctx, *node, *child) || (child->winattr & (kWinReadOnly | kWinAppendOnly))) return kPerm;
    if (!rmdir && isDir(*child)) return kPerm;
    if (rmdir && !isDir(*child)) return kNotDir;
    if (!empty) return kNotEmpty;
  }

  removed = child->inode;
  const auto op = isDir(*child) ? Op::kRmdir : Op::kUnlink;  // UNLINK lines do not say which it was
  unlink0(ctx, edge);
  gen(ctx, [&] {
    const auto mode = ctx.flags & kSkipTrash;
    return std::format("UNLINK({},{}{}):{}", parent, escapeName(name), mode ? "," + std::to_string(mode) : "",
                       removed);
  });
  remember(ctx, op, {});
  return kOk;
}

Status MetaCore::rename(const Context &ctx,
                        std::uint32_t srcParent,
                        std::string_view srcName,
                        std::uint32_t dstParent,
                        std::string_view dstName,
                        std::uint32_t flags,
                        std::uint32_t &ino,
                        Attr &attr) noexcept {
  const bool replay = ctx.replay();
  if (auto st = gate(ctx, false); st != kOk) return st;
  auto *sp = findNode(ctx, srcParent);
  auto *dp = findNode(ctx, dstParent);
  if (!sp || !dp) return kNoEnt;
  if (auto st = checkParent(*sp, srcName); st != kOk) return st;
  if (auto st = checkModify(ctx, *sp, true); st != kOk) return st;
  if (!replay && (dp->winattr & kWinReadOnly)) return kPerm;

  auto *srcEdge = edges_.find(asDir(sp), srcName);
  if (!srcEdge) return kNoEnt;
  auto *src = srcEdge->child;
  if (!replay) {
    if ((flags & kRenameCheckSrc) && ino != src->inode) return kAgain;
    if (stickyDenied(ctx, *sp, *src) || (src->winattr & (kWinReadOnly | kWinAppendOnly))) return kPerm;
  }

  if (auto st = checkParent(*dp, dstName); st != kOk) return st;
  if (!replay && !(accessMode(ctx, *dp) & 0x08)) return kAccess;
  if (isDir(*src) && isAncestor(*src, *dp)) return kInval;
  auto *dstEdge = edges_.find(asDir(dp), dstName);
  auto *dst = dstEdge ? dstEdge->child : nullptr;
  if (flags & ~(7u | kRenamePreflight | kRenameCheckSrc)) return kInval;
  switch (flags & 7) {
    case 0:
      break;
    case kRenameNoReplace:
      if (dst) return kExist;
      break;
    case kRenameExchange:
      if (!dst) return kNoEnt;
      if (isDir(*dst) && isAncestor(*dst, *sp)) return kInval;
      break;
    case 4:
    case 5:  // whiteout
      return kNotSup;
    default:
      return kInval;
  }
  const bool exchange = (flags & 7) == kRenameExchange;
  const auto srcIno = src->inode;
  if (dst == src) {  // two names of one inode: nothing to do, and the leader never logs it
    if (replay) return kMismatch;
    ino = srcIno;
    fillAttr(ctx, *src, nullptr, attr);
    return kOk;
  }
  if (dst && !exchange) {
    if (isDir(*dst) && asDir(dst)->children) return kNotEmpty;
    if (!replay && (ctx.flags & kAppendOnlySession)) return kPerm;
    if (isDir(*dst) && !isDir(*src)) return kIsDir;
    if (!isDir(*dst) && isDir(*src)) return kNotDir;
  }
  if (!replay && dst &&
      (stickyDenied(ctx, *dp, *dst) || (dp->winattr & kWinAppendOnly) ||
       (dst->winattr & (kWinReadOnly | kWinAppendOnly)))) {
    return kPerm;
  }

  ino = srcIno;
  if (flags & kRenamePreflight) {
    fillAttr(ctx, *src, nullptr, attr);
    return kOk;
  }
  // New edges first, old edges last: the source always has a parent. Both old edges were looked up above, so
  // two edges with one name in between do no harm.
  if (dst && !exchange) unlink0(ctx, dstEdge);
  if (exchange) {
    link(ctx, asDir(sp), dst, srcName);
    removeEdge(ctx, dstEdge);
  }
  link(ctx, asDir(dp), src, dstName);
  removeEdge(ctx, srcEdge);
  gen(ctx, [&] {
    const auto mode = flags & ~(kRenamePreflight | kRenameCheckSrc);
    return std::format("MOVE({},{},{},{}{}):{}", srcParent, escapeName(srcName), dstParent, escapeName(dstName),
                       mode > 1 ? "," + std::to_string(mode) : "", srcIno);
  });
  fillAttr(ctx, *src, nullptr, attr);
  remember(ctx, Op::kRename, {.inode = srcIno, .attr = attr});
  return kOk;
}

Status MetaCore::rmr(const Context &ctx,
                     std::uint32_t parent,
                     std::string_view name,
                     std::uint32_t limit,
                     RmrResult &out) noexcept {
  out = {};
  if (auto st = gate(ctx, true); st != kOk) return st;
  auto *node = findNode(ctx, parent);
  if (!node) return kNoEnt;
  if (auto st = checkParent(*node, name); st != kOk) return st;
  if (auto st = checkModify(ctx, *node, true); st != kOk) return st;
  auto *top = edges_.find(asDir(node), name);
  if (!top) return kNoEnt;
  if (!ctx.replay()) {
    auto *child = top->child;
    if (stickyDenied(ctx, *node, *child) || (child->winattr & (kWinReadOnly | kWinAppendOnly))) return kPerm;
    if (limit && isDir(*child)) {
      std::int64_t left = limit;
      for (auto *dir = asDir(child); dir; dir = nextDir(asDir(child), dir)) {
        left -= dir->elements;
        if (left <= 0) return kRange;
      }
    }
  }

  // Inside the subtree permissions are checked on replay too, so both sides must see the same identity: only
  // what the line records, which has one group (F8).
  Context inner = ctx;
  inner.gids = {ctx.gid()};
  std::string removed;
  std::size_t listed = 0;
  const auto remove = [&](Edge *edge) {
    if (listed < kMaxRmrList) {
      removed += ',';
      removed += std::to_string(edge->child->inode);
      ++listed;
    }
    unlink0(inner, edge);
    ++out.deleted;
  };
  // Post-order without recursion: (edge of a directory being emptied, its next child).
  std::vector<std::pair<Edge *, Edge *>> stack;
  const auto visit = [&](Edge *edge) {
    auto *child = edge->child;
    if ((edge->parent->winattr | child->winattr) & (kWinReadOnly | kWinAppendOnly)) return;
    if (!isDir(*child) || !asDir(child)->children) return remove(edge);
    const auto allowed = accessMode(inner, *child);
    if ((allowed & 0x10) && (allowed & 0x08)) stack.emplace_back(edge, asDir(child)->children);
  };
  visit(top);
  while (!stack.empty()) {
    auto [edge, next] = stack.back();
    auto *dir = asDir(edge->child);
    if (next) {
      stack.back().second = next->nextchild;
      if (!stickyDenied(inner, *dir, *next->child)) visit(next);
    } else {
      stack.pop_back();
      if (!dir->children) remove(edge);
    }
  }

  gen(ctx, [&] {
    const auto mode = ctx.flags & (kSkipTrash | kIgnoreGid);
    return std::format("RMR({},{},{},{}{}):{}{}", parent, escapeName(name), inner.uid, inner.gid(),
                       mode ? "," + std::to_string(mode) : "", out.deleted, removed);
  });
  if (const auto *edge = edges_.find(asDir(node), name)) out.remain = statsOf(*edge->child).inodes;
  remember(ctx, Op::kRmr, {.rmr = out});
  return kOk;
}

void MetaCore::freeInodes(std::uint32_t now) noexcept {
  Context ctx;
  ctx.ts = now;
  const auto round = [&](std::uint32_t delay, std::size_t max) {
    const auto freed = inodes_.release(now, delay, max);
    if (freed.empty()) return false;
    gen(ctx, [&] {
      std::string line = "FREEINODES(";
      for (std::size_t i = 0; i < freed.size(); ++i) {
        if (i) line += ',';
        line += std::to_string(freed[i]);
      }
      return line + ";):" + std::to_string(freed.size()) + ",0";
    });
    return true;
  };
  round(config_.inodeReuseDelay, 2048);
  if (const auto delay = inodes_.pressureDelay(config_.inodeReuseDelay); delay != config_.inodeReuseDelay) {
    for (int i = 0; i < 20 && round(delay, 10240); ++i) {
    }
  }
  inodes_.rewindIfDue(now, std::uint64_t{config_.keepFreeInodeDays} * 86400);
}

}  // namespace nextfs::meta
