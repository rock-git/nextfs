// The "MFSM 2.1" image (section 11): a 40 B header, the sections SESS, NODE, EDGE and FREE, each followed by
// its CRC32C, and an end marker. Integers are big-endian.

#include <array>

#include "meta/core/MetaCore.h"

namespace nextfs::meta {
namespace {

constexpr std::string_view kMagic = "MFSM 2.1";
constexpr std::string_view kEnd = "[JFS EOF MARKER]";
constexpr std::string_view kSessSection = "SESS 1.0";  // nextfs's own layout
constexpr std::string_view kNodeSection = "NODE 2.0";
constexpr std::string_view kEdgeSection = "EDGE 1.2";
constexpr std::string_view kFreeSection = "FREE 1.1";
constexpr std::size_t kNodeHeader = 42;
constexpr std::size_t kSessionHeader = 26;  // without the info
constexpr std::size_t kDoneSize = 68;

constexpr auto kCrcTable = [] {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t i = 0; i < 256; ++i) {
    auto c = i;
    for (int k = 0; k < 8; ++k) c = (c & 1) ? 0x82F63B78 ^ (c >> 1) : c >> 1;
    table[i] = c;
  }
  return table;
}();

// shortcut: one byte per step, a few hundred MB/s; use slicing-by-8 or SSE4.2 when snapshots reach gigabytes.
std::uint32_t crc32c(std::uint32_t crc, std::string_view data) {
  crc = ~crc;
  for (const unsigned char c : data) crc = kCrcTable[(crc ^ c) & 0xff] ^ (crc >> 8);
  return ~crc;
}

// Buffers on the stack and never allocates. Without a sink it only counts.
class Writer {
 public:
  explicit Writer(SnapshotSink *sink)
      : sink_(sink) {}

  void bytes(std::string_view data) {
    size_ += data.size();
    if (!sink_) return;
    crc_ = crc32c(crc_, data);
    while (!data.empty()) {
      const auto n = data.copy(buf_ + used_, sizeof(buf_) - used_);
      used_ += n;
      data.remove_prefix(n);
      if (used_ == sizeof(buf_)) flush();
    }
  }
  void num(std::uint64_t value, int size) {
    char out[8];
    for (int i = 0; i < size; ++i) out[i] = static_cast<char>(value >> (8 * (size - 1 - i)));
    bytes({out, static_cast<std::size_t>(size)});
  }
  void u8(std::uint8_t v) { num(v, 1); }
  void u16(std::uint16_t v) { num(v, 2); }
  void u32(std::uint32_t v) { num(v, 4); }
  void u64(std::uint64_t v) { num(v, 8); }

  void flush() {
    if (used_) sink_->write({buf_, used_});
    used_ = 0;
  }
  void resetCrc() { crc_ = 0; }
  std::uint32_t crc() const { return crc_; }
  std::uint64_t size() const { return size_; }

 private:
  SnapshotSink *sink_;
  char buf_[4096];
  std::size_t used_{0};
  std::uint64_t size_{0};
  std::uint32_t crc_{0};
};

// The payload is produced twice, first to learn its length, so the sink never has to seek.
void section(Writer &out, std::string_view name, auto &&payload) {
  Writer count(nullptr);
  payload(count);
  out.bytes(name);
  out.u64(count.size() + 4);
  out.resetCrc();
  payload(out);
  out.u32(out.crc());
}

// A short read clears ok and yields zeros.
struct Reader {
  std::string_view in;
  bool ok{true};

  std::string_view bytes(std::size_t n) {
    if (!ok || n > in.size()) {
      ok = false;
      return {};
    }
    const auto out = in.substr(0, n);
    in.remove_prefix(n);
    return out;
  }
  std::uint64_t num(int size) {
    std::uint64_t value = 0;
    for (const unsigned char c : bytes(size)) value = value << 8 | c;
    return value;
  }
  std::uint8_t u8() { return static_cast<std::uint8_t>(num(1)); }
  std::uint16_t u16() { return static_cast<std::uint16_t>(num(2)); }
  std::uint32_t u32() { return static_cast<std::uint32_t>(num(4)); }
  std::uint64_t u64() { return num(8); }
  bool done() const { return ok && in.empty(); }

  // The payload of the next section, verified; false for anything unexpected.
  bool section(std::string_view name, Reader &out) {
    if (bytes(name.size()) != name) return false;
    const auto length = u64();
    if (!ok || length < 4 || length > in.size()) return false;
    out = {bytes(length - 4)};
    const auto crc = u32();
    return ok && crc == crc32c(0, out.in);
  }
};

void writeAttr(Writer &w, const Attr &a) {
  w.u8(a.cacheFlags);
  w.u8(a.type);
  w.u16(a.mode);
  for (auto v : {a.uid, a.gid, a.atime, a.mtime, a.ctime, a.nlink}) w.u32(v);
  w.u64(a.length);
  w.u8(a.winattr);
}

Attr readAttr(Reader &in) {
  Attr a;
  a.cacheFlags = in.u8();
  a.type = in.u8();
  a.mode = in.u16();
  a.uid = in.u32();
  a.gid = in.u32();
  a.atime = in.u32();
  a.mtime = in.u32();
  a.ctime = in.u32();
  a.nlink = in.u32();
  a.length = in.u64();
  a.winattr = in.u8();
  return a;
}

// Whether the session roots are volumes is checked by the caller, once the nodes are there.
bool readSessions(Reader &in, std::uint32_t &next, std::map<std::uint32_t, Session> &out) {
  next = in.u32();
  const auto count = in.u32();
  if (!in.ok || count > in.in.size() / kSessionHeader) return false;
  for (std::uint32_t i = 0; i < count; ++i) {
    Session s;
    s.id = in.u32();
    s.root = in.u32();
    s.flags = in.u32();
    s.info = in.bytes(in.u16());
    s.trimmedTo = in.u64();
    const auto done = in.u32();
    if (!in.ok || !s.id || s.info.size() > kMaxNameLen || done > in.in.size() / kDoneSize) return false;
    for (std::uint32_t k = 0; k < done; ++k) {
      const auto msgid = in.u64();
      DoneRequest r;
      r.ts = in.u32();
      r.op = static_cast<Op>(in.u8());
      r.result.inode = in.u32();
      r.result.attr = readAttr(in);
      r.result.rmr.deleted = in.u64();
      r.result.rmr.remain = in.u64();
      if (!in.ok || !s.done.emplace(msgid, r).second) return false;
    }
    const auto id = s.id;
    if (!out.emplace(id, std::move(s)).second) return false;
  }
  return in.done();
}

}  // namespace

void MetaCore::save(SnapshotSink &sink, std::uint32_t term) const {
  Writer out(&sink);
  out.bytes(kMagic);
  out.u64(version_ + 1);
  out.u64(cluster_);
  out.u32(config_.zone);
  out.u32(term);
  out.u64(0);

  section(out, kSessSection, [&](Writer &w) {
    w.u32(nextSession_);
    w.u32(static_cast<std::uint32_t>(sessions_.size()));
    for (const auto &[id, s] : sessions_) {
      w.u32(id);
      w.u32(s.root);
      w.u32(s.flags);
      w.u16(static_cast<std::uint16_t>(s.info.size()));
      w.bytes(s.info);
      w.u64(s.trimmedTo);
      w.u32(static_cast<std::uint32_t>(s.done.size()));
      for (const auto &[msgid, r] : s.done) {
        w.u64(msgid);
        w.u32(r.ts);
        w.u8(static_cast<std::uint8_t>(r.op));
        w.u32(r.result.inode);
        writeAttr(w, r.result.attr);
        w.u64(r.result.rmr.deleted);
        w.u64(r.result.rmr.remain);
      }
    }
  });

  section(out, kNodeSection, [&](Writer &w) {
    w.u32(inodes_.maxInode());
    w.u32(static_cast<std::uint32_t>(index_.size()));
    index_.visit([&](std::uint32_t, const Node *node) {
      w.u8(node->type);
      w.u32(node->inode);
      w.u8(0);  // persistent flags; no iflags are in use yet
      w.u8(node->eattr);
      w.u8(node->winattr);
      w.u16(node->mode);
      for (auto v : {node->uid, node->gid, node->atime, node->mtime, node->ctime}) w.u32(v);
      w.u32(node->trashtime * 3600u);
      w.u32(node->vid);
      w.u32(node->checksum);
      switch (node->type) {
        case kFile:
          w.u64(static_cast<const FileNode *>(node)->length);
          w.u32(0);  // chunk slots
          break;
        case kSymlink: {
          const auto *link = static_cast<const SymlinkNode *>(node);
          w.u32(link->length);
          w.bytes({link->target, link->length});
          break;
        }
        case kBlockDev:
        case kCharDev:
          w.u32(static_cast<const DeviceNode *>(node)->rdev);
          break;
        default:
          break;
      }
    });
    w.u8(0);
  });

  // Pre-order, so a directory always appears before its entries.
  section(out, kEdgeSection, [&](Writer &w) {
    for (auto *dir = root_; dir; dir = nextDir(root_, dir)) {
      for (const Edge *edge = dir->children; edge; edge = edge->nextchild) {
        w.u32(dir->inode);
        w.u32(edge->child->inode);
        w.u64(0);
        w.u16(edge->nleng);
        w.bytes(edge->view());
      }
    }
    w.num(0, 8);
    w.num(0, 8);
    w.num(0, 2);
  });

  section(out, kFreeSection, [&](Writer &w) {
    w.u32(static_cast<std::uint32_t>(inodes_.queue().size()));
    for (const auto &item : inodes_.queue()) {
      w.u32(item.inode);
      w.u32(item.ftime);
    }
    w.u32(inodes_.searchNext());
    w.u32(inodes_.freed());
    w.u32(inodes_.firstFreedAt());
  });

  out.bytes(kEnd);
  out.flush();
}

// Any failure drops the whole object; a half-loaded state is never returned.
std::unique_ptr<MetaCore> MetaCore::load(std::string_view image, Config config) {
  Reader file{image};
  if (file.bytes(kMagic.size()) != kMagic) return nullptr;
  auto core = std::make_unique<MetaCore>(config);
  const auto nextVersion = file.u64();
  core->cluster_ = file.u64();
  file.u32();  // zone
  core->term_ = file.u32();
  file.u64();
  if (!file.ok || nextVersion == 0) return nullptr;
  core->version_ = nextVersion - 1;

  Reader in{};
  if (!file.section(kSessSection, in) || !readSessions(in, core->nextSession_, core->sessions_)) return nullptr;
  if (!file.section(kNodeSection, in)) return nullptr;
  const auto maxInode = in.u32();
  const auto count = in.u32();
  if (!in.ok || count > in.in.size() / kNodeHeader) return nullptr;
  auto *root = core->root_;
  core->index_.erase(kRootInode);  // resize() wants an empty table
  core->index_.resize(count);
  core->index_.insert(kRootInode, root);
  bool sawRoot = false;
  for (std::uint32_t i = 0; i < count; ++i) {
    const auto type = in.u8();
    const auto ino = in.u32();
    const auto flags = in.u8();
    Node header{};
    header.eattr = in.u8();
    header.winattr = in.u8();
    header.mode = in.u16();
    header.uid = in.u32();
    header.gid = in.u32();
    header.atime = in.u32();
    header.mtime = in.u32();
    header.ctime = in.u32();
    header.trashtime = static_cast<std::uint16_t>((std::uint64_t{in.u32()} + 3599) / 3600);
    header.vid = in.u32();
    header.checksum = in.u32();
    std::uint64_t length = 0;
    std::uint32_t rdev = 0;
    std::string_view target;
    if (type == kFile) {
      length = in.u64();
      if (in.u32() != 0) return nullptr;
    } else if (type == kSymlink) {
      target = in.bytes(in.u32());
      if (target.empty() || target.size() > kMaxSymlinkLen) return nullptr;
    } else if (type == kBlockDev || type == kCharDev) {
      rdev = in.u32();
    }
    if (!in.ok || type < kFile || type > kSocket || flags != 0 || header.vid == 0 || header.mode > 07777) {
      return nullptr;
    }

    Node *node = root;  // the constructor made it
    if (ino == kRootInode) {
      if (type != kDir || std::exchange(sawRoot, true)) return nullptr;
    } else {
      if (!core->inodes_.markUsed(ino)) return nullptr;
      node = newNode(type);
      node->inode = ino;
      if (type == kDir) asDir(node)->nlink = 2;
    }
    header.inode = ino;
    header.type = type;
    header.parents = node->parents;
    static_cast<Node &>(*node) = header;
    if (type == kFile) static_cast<FileNode *>(node)->length = length;
    if (type == kBlockDev || type == kCharDev) static_cast<DeviceNode *>(node)->rdev = rdev;
    if (type == kSymlink) {
      auto *link = static_cast<SymlinkNode *>(node);
      link->length = static_cast<std::uint32_t>(target.size());
      link->target = static_cast<char *>(alloc(target.size()));
      target.copy(link->target, target.size());
    }
    if (node != root) {
      core->index_.insert(ino, node);
      core->addNodeStat(*node);
    }
  }
  if (in.u8() != 0 || !in.done() || !sawRoot) return nullptr;

  if (!file.section(kEdgeSection, in)) return nullptr;
  DirNode *last = nullptr;
  Edge **tail = nullptr;
  for (;;) {
    const auto parentIno = in.u32();
    const auto childIno = in.u32();
    in.u64();
    const auto nameLen = in.u16();
    if (!in.ok) return nullptr;
    if (!parentIno && !childIno && !nameLen) break;
    const auto name = in.bytes(nameLen);
    auto *parent = core->index_.find(parentIno);
    auto *child = core->index_.find(childIno);
    if (!in.ok || !parent || !isDir(*parent) || !child || child == root || checkName(name) != kOk ||
        core->edges_.find(asDir(parent), name)) {
      return nullptr;
    }
    if (isDir(*child)) {  // a second name or a cycle would hang every walk towards the root
      if (child->parents) return nullptr;
      for (const Node *at = parent; at; at = at->parents ? at->parents->parent : nullptr) {
        if (at == child) return nullptr;
      }
    }
    // Append, to keep the order readdir had. Entries of one directory are consecutive.
    if (parent != last) {
      last = asDir(parent);
      for (tail = &last->children; *tail; tail = &(*tail)->nextchild) {
      }
    }
    tail = &core->attach(last, child, name, tail)->nextchild;
  }
  if (!in.done()) return nullptr;
  bool unnamed = false;
  core->index_.visit([&](std::uint32_t, const Node *node) { unnamed |= node != root && !node->parents; });
  if (unnamed) return nullptr;
  for (const auto &[id, s] : core->sessions_) {
    if (!core->isVolumeRoot(s.root)) return nullptr;
  }

  if (!file.section(kFreeSection, in)) return nullptr;
  const auto queued = in.u32();
  if (!in.ok || queued > in.in.size() / 8) return nullptr;
  for (std::uint32_t i = 0; i < queued; ++i) {
    FreeInode item{};
    item.inode = in.u32();
    item.ftime = in.u32();
    if (!core->inodes_.restoreQueued(item)) return nullptr;
  }
  const auto searchNext = in.u32();
  const auto freed = in.u32();
  const auto firstFreedAt = in.u32();
  if (!in.done() || searchNext > config.inodeLimit || maxInode >= config.inodeLimit) return nullptr;
  core->inodes_.restore(maxInode, searchNext, freed, firstFreedAt);

  if (file.bytes(kEnd.size()) != kEnd || !file.done()) return nullptr;
  return core;
}

}  // namespace nextfs::meta
