// The primitives: edges, nodes, subtree statistics, volume numbers and checksums (sections 4, 7 and 12).

#include <limits>

#include "meta/core/MetaCore.h"

namespace nextfs::meta {
namespace {

void addStats(Node *dir, const StatsRecord &stats) {
  for (; dir; dir = dir->parents ? dir->parents->parent : nullptr) asDir(dir)->stats += stats;
}

void subStats(Node *dir, const StatsRecord &stats) {
  for (; dir; dir = dir->parents ? dir->parents->parent : nullptr) asDir(dir)->stats -= stats;
}

std::uint32_t childVid(const Node &parent) { return parent.vid == 1 ? parent.inode : parent.vid; }

// djb2 over the little-endian bytes of the values.
struct Djb2 {
  std::uint32_t h{5381};

  void bytes(std::string_view data) {
    for (const unsigned char c : data) h = h * 33 + c;
  }
  void num(std::uint64_t value, int size) {
    for (int i = 0; i < size; ++i) h = h * 33 + static_cast<std::uint8_t>(value >> (8 * i));
  }
};

// Every child of a directory must have a current checksum.
std::uint32_t checksumOf(const Node &node) {
  Djb2 sum;
  sum.num(node.inode, 4);
  sum.num(node.type, 1);
  sum.num(node.mode, 2);
  sum.num(node.uid, 4);
  sum.num(node.gid, 4);
  sum.num(node.atime, 4);
  sum.num(node.mtime, 4);
  sum.num(node.ctime, 4);
  sum.num(node.trashtime, 2);
  sum.num(node.eattr, 1);
  sum.num(node.winattr, 1);
  switch (node.type) {
    case kDir:
      for (const Edge *edge = asDir(&node)->children; edge; edge = edge->nextchild) {
        sum.num(edge->nleng, 2);
        sum.bytes(edge->view());
        sum.num(edge->child->checksum, 4);
      }
      break;
    case kFile:
      sum.num(static_cast<const FileNode &>(node).length, 8);
      break;
    case kSymlink: {
      const auto &link = static_cast<const SymlinkNode &>(node);
      sum.bytes({link.target, link.length});
      break;
    }
    case kBlockDev:
    case kCharDev:
      sum.num(static_cast<const DeviceNode &>(node).rdev, 4);
      break;
    default:
      break;
  }
  return sum.h ? sum.h : 1;
}

}  // namespace

MetaCore::MetaCore(Config config)
    : config_(config),
      inodes_(config.inodeLimit) {
  root_ = asDir(newNode(kDir));
  root_->inode = kRootInode;
  root_->mode = 0777;
  root_->vid = 1;
  root_->nlink = 2;
  index_.insert(kRootInode, root_);
  inodes_.claim(kRootInode, false);
  addNodeStat(*root_);
}

MetaCore::~MetaCore() {
  index_.visit([](std::uint32_t, Node *node) {
    if (isDir(*node)) {
      for (Edge *edge = asDir(node)->children, *next; edge; edge = next) {
        next = edge->nextchild;
        release(edge, Edge::bytes(edge->nleng));
      }
    }
  });
  index_.visit([](std::uint32_t, Node *node) { freeNode(node); });
}

void MetaCore::addNodeStat(const Node &node) {
  ++counters_.nodes;
  counters_.usedspace += 4096;
  if (node.type == kFile) {
    ++counters_.filenodes;
    counters_.usedspace += roundedLength(static_cast<const FileNode &>(node).length);
  }
  if (node.type == kDir) ++counters_.dirnodes;
  if (node.type == kSymlink) ++counters_.symnodes;
}

void MetaCore::removeNodeStat(const Node &node) {
  --counters_.nodes;
  counters_.usedspace -= 4096;
  if (node.type == kFile) {
    --counters_.filenodes;
    counters_.usedspace -= roundedLength(static_cast<const FileNode &>(node).length);
  }
  if (node.type == kDir) --counters_.dirnodes;
  if (node.type == kSymlink) --counters_.symnodes;
}

// The structural half of adding a name: lists, hash table and counts. `slot` is where in the parent's list
// the edge goes.
Edge *MetaCore::attach(DirNode *parent, Node *child, std::string_view name, Edge **slot) {
  if (child->parents) ++counters_.hardlinks;
  auto *edge = new (alloc(Edge::bytes(name.size()))) Edge;
  edge->child = child;
  edge->parent = parent;
  edge->nleng = static_cast<std::uint16_t>(name.size());
  name.copy(edge->data(), name.size());

  edge->nextchild = *slot;
  edge->prevchild = slot;
  if (*slot) (*slot)->prevchild = &edge->nextchild;
  *slot = edge;

  edge->nextparent = child->parents;
  edge->prevparent = &child->parents;
  if (child->parents) child->parents->prevparent = &edge->nextparent;
  child->parents = edge;

  edges_.insert(edge, index_.size());
  ++parent->elements;
  if (isDir(*child)) ++parent->nlink;
  addStats(parent, statsOf(*child));
  return edge;
}

void MetaCore::link(const Context &ctx, DirNode *parent, Node *child, std::string_view name) {
  attach(parent, child, name, &parent->children);
  if (const auto vid = childVid(*parent); child->vid != vid) {
    child->vid = vid;
    if (isDir(*child)) {
      // The move crossed volumes. Pre-order, so a directory has its number before its children get theirs.
      for (auto *dir = asDir(child); dir; dir = nextDir(asDir(child), dir)) {
        for (Edge *edge = dir->children; edge; edge = edge->nextchild) edge->child->vid = childVid(*dir);
      }
    }
  }
  invalidate(parent);
  if (ctx.ts > 0) {
    parent->mtime = parent->ctime = ctx.ts;
    child->ctime = ctx.ts;
  }
  invalidate(child);
}

void MetaCore::removeEdge(const Context &ctx, Edge *edge) {
  auto *parent = edge->parent;
  auto *child = edge->child;
  subStats(parent, statsOf(*child));
  --parent->elements;
  if (isDir(*child)) --parent->nlink;
  invalidate(parent);
  if (ctx.ts > 0) {
    parent->mtime = parent->ctime = ctx.ts;
    child->ctime = ctx.ts;
  }
  invalidate(child);

  *edge->prevchild = edge->nextchild;
  if (edge->nextchild) edge->nextchild->prevchild = edge->prevchild;
  *edge->prevparent = edge->nextparent;
  if (edge->nextparent) edge->nextparent->prevparent = edge->prevparent;
  edges_.erase(edge);
  if (child->parents) --counters_.hardlinks;
  release(edge, Edge::bytes(edge->nleng));
}

// The inode first, then the name.
Node *MetaCore::createNode(const Context &ctx,
                           DirNode *parent,
                           std::string_view name,
                           std::uint8_t type,
                           std::uint16_t mode,
                           std::uint16_t cumask,
                           std::uint8_t copysgid,
                           std::uint32_t ino) {
  inodes_.claim(ino, ctx.replay());
  auto *node = newNode(type);
  node->inode = ino;
  node->atime = node->mtime = node->ctime = ctx.ts;
  node->uid = ctx.uid;
  node->gid = ctx.gid();
  node->mode = mode & ~cumask & 07777;
  if (parent->mode & 02000) {
    node->gid = parent->gid;
    if (copysgid) {
      if (type == kDir) {
        node->mode |= 02000;
      } else if ((node->mode & 02010) == 02010 && ctx.uid != 0 && !ctx.inGroup(parent->gid)) {
        node->mode &= ~02000;
      }
    }
  }
  node->eattr = type == kDir ? parent->eattr : parent->eattr & ~kNoECache;
  node->winattr = parent->winattr & kWinSkipTrash;
  if (parent->inode == kRootInode) node->trashtime = parent->trashtime;
  node->vid = childVid(*parent);
  if (type == kDir) asDir(node)->nlink = 2;
  index_.insert(ino, node);
  addNodeStat(*node);
  link(ctx, parent, node, name);
  return node;
}

void MetaCore::unlink0(const Context &ctx, Edge *edge) {
  auto *node = edge->child;
  removeEdge(ctx, edge);
  if (node->parents) return;
  // With trashtime 0 and no open files the only outcome is to free the node; trash and sustained come in M4.
  removeNode(ctx, node);
}

void MetaCore::removeNode(const Context &ctx, Node *node) {
  index_.erase(node->inode);
  removeNodeStat(*node);
  inodes_.retire(node->inode, ctx.ts);
  freeNode(node);
}

// Post-order over stale nodes only, without recursion. True when the root is current.
bool MetaCore::computeChecksum(std::uint64_t budget) {
  if (root_->checksum) return true;
  std::vector<std::pair<Node *, Edge *>> stack{{root_, root_->children}};
  while (!stack.empty()) {
    auto &[dir, edge] = stack.back();
    while (edge && edge->child->checksum) edge = edge->nextchild;
    if (edge && isDir(*edge->child)) {
      auto *child = asDir(edge->child);
      stack.emplace_back(child, child->children);
      continue;
    }
    if (budget == 0) return false;
    --budget;
    if (edge) {
      edge->child->checksum = checksumOf(*edge->child);
    } else {
      dir->checksum = checksumOf(*dir);
      stack.pop_back();
    }
  }
  return true;
}

void MetaCore::updateChecksum(std::uint32_t now, bool leader, std::uint32_t budget) noexcept {
  if (!computeChecksum(budget) || !leader) return;
  if (version_ == publishedVersion_ || (publishedAt_ && now - publishedAt_ < 600)) return;
  Context ctx;
  ctx.ts = now;
  gen(ctx, [&] { return "CHECKSUM(2,1," + std::to_string(root_->checksum) + ")"; });
  publishedVersion_ = version_;
  publishedAt_ = now;
}

}  // namespace nextfs::meta
