#pragma once

#include <cstddef>
#include <cstdlib>
#include <new>
#include <string_view>

#include "meta/core/Types.h"

namespace nextfs::meta {

// A broken invariant or lack of memory ends the process: a half-applied change has no log line (F1).
inline void check(bool ok) {
  if (!ok) [[unlikely]] std::abort();
}

// The only two places that touch the heap for nodes, edges and symlink targets. Freeing passes the size so
// that a size-classed allocator can replace malloc here.
inline void *alloc(std::size_t size) {
  void *ptr = std::calloc(1, size ? size : 1);
  check(ptr);
  return ptr;
}
inline void release(void *ptr, std::size_t /*size*/) { std::free(ptr); }

template <class T>
T *make() {
  return new (alloc(sizeof(T))) T;
}

struct Edge;
struct Quota;

// Attributes shared by every inode. Names, parents and file link counts live on the edges.
struct Node {
  std::uint32_t inode;
  std::uint32_t ctime, mtime, atime;
  std::uint32_t uid, gid;
  std::uint8_t type;
  std::uint8_t iflags;
  std::uint8_t eattr;
  std::uint8_t winattr;
  std::uint16_t mode;       // low 12 bits
  std::uint16_t trashtime;  // hours
  std::uint32_t vid;        // volume: inode of the volume root, 1 for the global root and volume roots
  std::uint32_t checksum;   // of this node and its subtree, 0 when stale
  Edge *parents;            // every name of this inode; a directory has at most one
};

// Sum over the subtree of a directory, the directory itself excluded.
struct StatsRecord {
  std::uint64_t inodes, size, length;
  std::uint32_t dirs, lnodes;

  StatsRecord &operator+=(const StatsRecord &o) {
    inodes += o.inodes, size += o.size, length += o.length, dirs += o.dirs, lnodes += o.lnodes;
    return *this;
  }
  StatsRecord &operator-=(const StatsRecord &o) {
    inodes -= o.inodes, size -= o.size, length -= o.length, dirs -= o.dirs, lnodes -= o.lnodes;
    return *this;
  }
  friend bool operator==(const StatsRecord &, const StatsRecord &) = default;
};

struct FileNode : Node {
  std::uint64_t length;
};

struct DirNode : Node {
  Edge *children;  // newest first
  std::uint32_t nlink, elements;
  Quota *quota;
  StatsRecord stats;
};

struct SymlinkNode : Node {
  char *target;
  std::uint32_t length;
};

struct DeviceNode : Node {
  std::uint32_t rdev;
};

static_assert(sizeof(Node) == 48 && sizeof(StatsRecord) == 32);
static_assert(sizeof(FileNode) == 56 && sizeof(DirNode) == 104 && sizeof(SymlinkNode) == 64 &&
              sizeof(DeviceNode) == 56);

// `parent`/`name` refers to `child`. An edge is on three lists: the children of the parent, the parents of
// the child and a chain of the name hash table. The name is stored inline from offset 62.
struct Edge {
  Node *child;
  DirNode *parent;
  Edge *nextchild;
  Edge *nextparent;
  Edge **prevchild;  // the pointer that points here
  Edge **prevparent;
  Edge *next;  // hash chain
  std::uint32_t hashval;
  std::uint16_t nleng;
  char name[2];

  static std::size_t bytes(std::size_t nameLen);
  const char *data() const { return reinterpret_cast<const char *>(this) + offsetof(Edge, name); }
  char *data() { return reinterpret_cast<char *>(this) + offsetof(Edge, name); }
  std::string_view view() const { return {data(), nleng}; }
};

static_assert(sizeof(Edge) == 64 && offsetof(Edge, name) == 62);

inline std::size_t Edge::bytes(std::size_t nameLen) { return offsetof(Edge, name) + (nameLen < 2 ? 2 : nameLen); }

inline bool isDir(const Node &node) { return node.type == kDir; }
inline DirNode *asDir(Node *node) { return static_cast<DirNode *>(node); }
inline const DirNode *asDir(const Node *node) { return static_cast<const DirNode *>(node); }

inline std::size_t nodeSize(std::uint8_t type) {
  switch (type) {
    case kFile:
      return sizeof(FileNode);
    case kDir:
      return sizeof(DirNode);
    case kSymlink:
      return sizeof(SymlinkNode);
    case kBlockDev:
    case kCharDev:
      return sizeof(DeviceNode);
    default:
      return sizeof(Node);
  }
}

inline Node *newNode(std::uint8_t type) {
  Node *node = nullptr;
  switch (type) {
    case kFile:
      node = make<FileNode>();
      break;
    case kDir:
      node = make<DirNode>();
      break;
    case kSymlink:
      node = make<SymlinkNode>();
      break;
    case kBlockDev:
    case kCharDev:
      node = make<DeviceNode>();
      break;
    default:
      node = make<Node>();
  }
  node->type = type;
  return node;
}

// Frees the node and what it owns. Edges are not touched.
inline void freeNode(Node *node) {
  if (node->type == kSymlink) {
    auto *link = static_cast<SymlinkNode *>(node);
    if (link->target) release(link->target, link->length);
  }
  release(node, nodeSize(node->type));
}

inline std::uint64_t roundedLength(std::uint64_t length) {
  return length == 0 ? 4096 : (length + 4095) / 4096 * 4096;
}

// What the node contributes to the statistics of a directory that names it.
inline StatsRecord statsOf(const Node &node) {
  if (isDir(node)) {
    const auto &s = static_cast<const DirNode &>(node).stats;
    return {s.inodes + 1, s.size + 4096, s.length, s.dirs + 1, s.lnodes + 1};
  }
  if (node.type == kFile) {
    const auto length = static_cast<const FileNode &>(node).length;
    return {1, roundedLength(length), length, 0, 1};
  }
  return {1, 4096, 0, 0, 1};
}

// A stale node has only stale ancestors, so the walk stops at the first one already stale.
inline void invalidate(Node *node) {
  if (!node->checksum) return;
  node->checksum = 0;
  for (const Edge *edge = node->parents; edge; edge = edge->nextparent) {
    for (Node *at = edge->parent; at && at->checksum; at = at->parents ? at->parents->parent : nullptr) {
      at->checksum = 0;
    }
  }
}

// The directory after `at` in a pre-order walk of the subtree under `top`. Depth is unbounded, so subtrees
// are walked without recursion.
inline DirNode *nextDir(const DirNode *top, DirNode *at) {
  const auto firstDir = [](Edge *edge) {
    while (edge && !isDir(*edge->child)) edge = edge->nextchild;
    return edge;
  };
  if (auto *edge = firstDir(at->children)) return asDir(edge->child);
  for (; at != top; at = at->parents->parent) {
    if (auto *edge = firstDir(at->parents->nextchild)) return asDir(edge->child);
  }
  return nullptr;
}

// Whether `node` is `top` or lies under it.
inline bool isAncestor(const Node &top, const Node &node) {
  if (&node == &top || top.inode == node.vid) return true;
  for (const Edge *edge = node.parents; edge; edge = edge->nextparent) {
    for (const Node *at = edge->parent; at;) {
      if (at == &top) return true;
      if (!at->parents) break;
      check(!at->parents->nextparent);
      at = at->parents->parent;
    }
  }
  return false;
}

// Bit k of the result is set when the caller has all the permissions of rwx value k.
inline std::uint8_t accessMode(const Context &ctx, const Node &node) {
  constexpr std::uint8_t kAccTab[8] = {0x01, 0x03, 0x05, 0x0f, 0x11, 0x33, 0x55, 0xff};
  if (ctx.uid == 0) return 0xff;
  unsigned m;
  if (ctx.uid == node.uid || (node.eattr & kNoOwner))
    m = node.mode >> 6;
  else if (ctx.flags & kIgnoreGid)
    m = (node.mode >> 3) | node.mode;
  else if (ctx.inGroup(node.gid))
    m = node.mode >> 3;
  else
    m = node.mode;
  return kAccTab[m & 7];
}

// In a sticky directory only root, its owner or the entry's owner may remove or replace the entry.
inline bool stickyDenied(const Context &ctx, const Node &dir, const Node &child) {
  return ctx.uid != 0 && (dir.mode & 01000) && dir.uid != ctx.uid && child.uid != ctx.uid &&
         !(dir.eattr & kNoOwner) && !(child.eattr & kNoOwner);
}

inline Status checkName(std::string_view name) {
  if (name.empty()) return kInval;
  if (name.size() > kMaxNameLen) return kNameTooLong;
  if (name == "." || name == ".." || name.find('\0') != name.npos || name.find('/') != name.npos) return kInval;
  return kOk;
}

}  // namespace nextfs::meta
