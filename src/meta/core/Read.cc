// Finding nodes and the read operations (sections 8.2, 9.1 to 9.3).

#include <algorithm>
#include <limits>

#include "meta/core/MetaCore.h"

namespace nextfs::meta {

// Outside the session root nothing exists. The root of the session is 1 to the client; `ino` becomes the real
// number, which is what goes into the log.
Node *MetaCore::findNode(const Context &ctx, std::uint32_t &ino, bool opened) const {
  if (ctx.replay() || ctx.rootInode == kRootInode) return index_.find(ino);
  if (ctx.rootInode == 0) return nullptr;
  auto *root = index_.find(ctx.rootInode);
  if (!root || !isDir(*root)) return nullptr;
  if (ino == kRootInode) {
    ino = root->inode;
    return root;
  }
  auto *node = index_.find(ino);
  if (!node || (!opened && !isAncestor(*root, *node))) return nullptr;
  return node;
}

void MetaCore::fillAttr(const Context &ctx, const Node &node, const Node *parent, Attr &out) const {
  out = {};
  out.cacheFlags = 0x08;  // no xattr or ACL yet
  if (node.eattr & (kNoOwner | kNoACache)) out.cacheFlags |= 0x01;
  if (parent && (parent->eattr & kNoECache)) out.cacheFlags |= 0x02;
  out.cacheFlags |= (node.eattr & kNoDataCache) ? 0x10 : 0x04;
  out.type = node.type;
  out.mode = node.mode;
  out.uid = node.uid;
  out.gid = node.gid;
  if ((node.eattr & kNoOwner) && ctx.uid != 0) {  // everyone is the owner
    out.uid = ctx.uid;
    out.gid = ctx.gid();
    out.mode = (node.mode & 07700) | ((node.mode & 0700) >> 3) | ((node.mode & 0700) >> 6);
  }
  out.atime = node.atime;
  out.mtime = node.mtime;
  out.ctime = node.ctime;
  out.winattr = node.winattr;

  if (isDir(node)) {
    const auto &dir = static_cast<const DirNode &>(node);
    std::uint64_t nlink = std::uint64_t{dir.elements} + 2;
    out.length = 4096;
    if (ctx.flags & kZoneStats) {
      nlink = std::uint64_t{dir.stats.lnodes} + 2;
      out.length = dir.stats.size + 4096;
    } else if (config_.showDirStats && !(ctx.flags & kNoDirStat)) {
      nlink = dir.stats.inodes + 2;
      out.length = dir.stats.size + 4096;
    }
    out.nlink = static_cast<std::uint32_t>(std::min<std::uint64_t>(nlink, std::numeric_limits<std::uint32_t>::max()));
    return;
  }
  for (const Edge *edge = node.parents; edge; edge = edge->nextparent) {
    if (config_.nlinkLimit && out.nlink >= config_.nlinkLimit) break;
    ++out.nlink;
  }
  if (node.type == kFile) out.length = static_cast<const FileNode &>(node).length;
  if (node.type == kSymlink) out.length = static_cast<const SymlinkNode &>(node).length;
  if (node.type == kBlockDev || node.type == kCharDev) out.length = static_cast<const DeviceNode &>(node).rdev;
}

Entry MetaCore::entryOf(const Context &ctx, const Node &node, const Node *parent) const {
  Entry entry{.inode = node.inode == ctx.rootInode ? kRootInode : node.inode};
  fillAttr(ctx, node, parent, entry.attr);
  return entry;
}

Status MetaCore::lookup(const Context &ctx, std::uint32_t parent, std::string_view name, Entry &out) {
  auto *dir = findNode(ctx, parent);
  if (!dir) return kNoEntNoCache;
  if (name.empty()) return kInval;
  // "." and ".." check neither type nor permission.
  if (name == ".") {
    out = entryOf(ctx, *dir, dir);
    return kOk;
  }
  if (name == "..") {
    const Node *up = dir;
    if (dir->inode != ctx.rootInode) {
      up = dir->parents ? dir->parents->parent : index_.find(ctx.rootInode);
      if (!up) up = dir;
    }
    out = entryOf(ctx, *up, dir);
    return kOk;
  }
  if (!isDir(*dir)) return kNotDir;
  if (!(accessMode(ctx, *dir) & 0x02)) return kAccess;
  if (name.size() > kMaxNameLen) return kNameTooLong;
  if (name.find('\0') != name.npos || name.find('/') != name.npos) return kInval;
  const auto *edge = edges_.find(asDir(dir), name);
  if (!edge) return (dir->eattr & kNoECache) ? kNoEntNoCache : kNoEnt;
  out = entryOf(ctx, *edge->child, dir);
  out.access = accessMode(ctx, *edge->child);
  return kOk;
}

Status MetaCore::readdir(const Context &ctx, std::uint32_t ino, bool withAttr, std::vector<DirEntry> &out) {
  auto *node = findNode(ctx, ino);
  if (!node) return kNoEnt;
  if (!isDir(*node)) return kNotDir;
  if (!(accessMode(ctx, *node) & (withAttr ? 0x20 : 0x10))) return kAccess;
  const auto *dir = asDir(node);
  out.clear();
  out.reserve(std::size_t{dir->elements} + 2);
  const auto add = [&](std::string_view name, const Node &child) {
    auto entry = entryOf(ctx, child, dir);
    out.push_back({std::string(name), entry.inode, entry.attr});
  };
  add(".", *dir);
  const bool top = dir->inode == ctx.rootInode || !dir->parents;
  add("..", top ? *dir : *dir->parents->parent);
  for (const Edge *edge = dir->children; edge; edge = edge->nextchild) add(edge->view(), *edge->child);
  return kOk;
}

Status MetaCore::readlink(const Context &ctx, std::uint32_t ino, std::string &out) {
  const auto *node = findNode(ctx, ino);
  if (!node) return kNoEnt;
  if (node->type != kSymlink) return kInval;
  const auto *link = static_cast<const SymlinkNode *>(node);
  out.assign(link->target, link->length);
  return kOk;
}

Status MetaCore::access(const Context &ctx, std::uint32_t ino, std::uint8_t want) {
  if ((want & 2) && (config_.readonly || (ctx.flags & kReadOnlySession))) return kRofs;
  const auto *node = findNode(ctx, ino);
  if (!node) return kNoEnt;
  return (accessMode(ctx, *node) & (1 << (want & 7))) ? kOk : kAccess;
}

Status MetaCore::getattr(const Context &ctx, std::uint32_t ino, bool opened, Attr &out) {
  const auto *node = findNode(ctx, ino, opened);
  if (!node) return kNoEnt;
  fillAttr(ctx, *node, nullptr, out);
  return kOk;
}

}  // namespace nextfs::meta
