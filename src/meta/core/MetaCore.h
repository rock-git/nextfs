#pragma once

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "meta/core/Cuckoo.h"
#include "meta/core/EdgeTable.h"
#include "meta/core/InodeAllocator.h"
#include "meta/core/Node.h"
#include "meta/core/Session.h"
#include "meta/core/Types.h"

namespace nextfs::meta {

// Receives a snapshot in order, piece by piece.
class SnapshotSink {
 public:
  virtual void write(std::string_view bytes) = 0;

 protected:
  ~SnapshotSink() = default;
};

// Totals over all nodes of the zone (section 4.5).
struct Counters {
  std::uint64_t nodes, usedspace, filenodes, dirnodes, symnodes, hardlinks;

  friend bool operator==(const Counters &, const Counters &) = default;
};

// The namespace of one zone, entirely in memory. Single-threaded; no network, disk, clock or raft. Even reads
// are not const, because a name lookup advances the rehash of the edge table.
//
// A write does every check first, then changes memory with primitives that cannot fail, then appends one log
// line. The leader and replay() run the same functions; Context::flags & kReplay skips the checks that depend
// on who is asking.
class MetaCore {
 public:
  explicit MetaCore(Config config = {});
  ~MetaCore();
  MetaCore(const MetaCore &) = delete;
  MetaCore &operator=(const MetaCore &) = delete;

  Status lookup(const Context &ctx, std::uint32_t parent, std::string_view name, Entry &out);
  // ".", ".." and every child, newest first. With `withAttr` the caller needs r+x instead of r.
  Status readdir(const Context &ctx, std::uint32_t ino, bool withAttr, std::vector<DirEntry> &out);
  Status readlink(const Context &ctx, std::uint32_t ino, std::string &out);
  Status access(const Context &ctx, std::uint32_t ino, std::uint8_t want);  // want: r=4 w=2 x=1
  // `opened` lets a file that is open be reached outside the session root.
  Status getattr(const Context &ctx, std::uint32_t ino, bool opened, Attr &out);

  Status setattr(const Context &ctx, std::uint32_t ino, bool opened, const SetAttr &req, Attr &out) noexcept;
  // create, mkdir and mknod. On kExist `out.inode` is the existing inode.
  Status create(const Context &ctx, std::uint32_t parent, std::string_view name, std::uint8_t type,
                std::uint16_t mode, std::uint16_t cumask, std::uint32_t rdev, std::uint8_t copysgid,
                Entry &out) noexcept;
  Status symlink(const Context &ctx, std::uint32_t parent, std::string_view name, std::string_view target,
                 Entry &out) noexcept;
  Status link(const Context &ctx, std::uint32_t ino, std::uint32_t parent, std::string_view name,
              Entry &out) noexcept;
  Status unlink(const Context &ctx, std::uint32_t parent, std::string_view name) noexcept;
  Status rmdir(const Context &ctx, std::uint32_t parent, std::string_view name) noexcept;
  // `ino` is the expected source with kRenameCheckSrc, and receives the source inode.
  Status rename(const Context &ctx, std::uint32_t srcParent, std::string_view srcName, std::uint32_t dstParent,
                std::string_view dstName, std::uint32_t flags, std::uint32_t &ino, Attr &attr) noexcept;
  // Removes a subtree with one log line, skipping what the caller may not remove. With `limit` > 0 a subtree
  // of that many entries or more fails with kRange.
  Status rmr(const Context &ctx, std::uint32_t parent, std::string_view name, std::uint32_t limit,
             RmrResult &out) noexcept;

  // Sessions (docs/meta-server-design.md, section 5). Their lines carry no session suffix, so `ctx` needs
  // only `ts`.
  //
  // Finds the volume under the global root, making it with `create`, and adds a session on it.
  Status openSession(const Context &ctx, std::string_view volume, bool create, std::uint32_t flags,
                     std::string_view info, std::uint32_t &id) noexcept;
  Status closeSession(const Context &ctx, std::uint32_t id) noexcept;
  // Once in the life of a cluster.
  Status setCluster(const Context &ctx, std::uint64_t cluster) noexcept;
  std::uint64_t cluster() const { return cluster_; }  // 0 until set
  const Session *session(std::uint32_t id) const;
  const std::map<std::uint32_t, Session> &sessions() const { return sessions_; }
  // Whether the write `ctx.msgid` of `ctx.sessionId` may be executed. nullopt: yes. kOk: it already was,
  // and `out` is its reply. kIo or kBadSession: refuse it.
  std::optional<Status> findDone(const Context &ctx, Op op, OpResult &out) const;

  // Leader, every 10 ms: makes inode numbers whose reuse delay has passed free again.
  void freeInodes(std::uint32_t now) noexcept;
  // Every replica, every 100 ms: recomputes up to `budget` stale checksums. The leader also publishes the
  // root checksum, at most once per 600 s.
  void updateChecksum(std::uint32_t now, bool leader, std::uint32_t budget = 1000) noexcept;

  // The log lines produced since the last call, one per version, the last one being version().
  std::vector<std::string> takeLog() { return std::exchange(log_, {}); }
  std::uint64_t version() const { return version_; }
  // A raft entry of its own (no-op, membership) takes a version too.
  void skip() { ++version_; }
  // Applies a committed line. Anything but kOk means this replica diverged: it must be thrown away.
  [[nodiscard]] Status replay(std::uint64_t version, std::string_view line) noexcept;

  // Allocates nothing once running, so a forked child may call it.
  void save(SnapshotSink &sink, std::uint32_t term) const;
  // nullptr when the image is damaged.
  static std::unique_ptr<MetaCore> load(std::string_view image, Config config = {});
  // As given to the save() that wrote the loaded image.
  std::uint32_t term() const { return term_; }

  // For checking invariants and for diagnostics.
  const Node *node(std::uint32_t ino) const { return index_.find(ino); }
  const Counters &counters() const { return counters_; }

 private:
  Node *findNode(const Context &ctx, std::uint32_t &ino, bool opened = false) const;
  void fillAttr(const Context &ctx, const Node &node, const Node *parent, Attr &out) const;
  Entry entryOf(const Context &ctx, const Node &node, const Node *parent) const;

  Status gate(const Context &ctx, bool removing) const;
  Status univCreate(const Context &ctx, std::uint32_t parent, std::string_view name, std::uint8_t type,
                    std::uint16_t mode, std::uint16_t cumask, std::uint32_t rdev, std::uint8_t copysgid,
                    std::uint32_t wantIno, Entry &out);
  Status univSymlink(const Context &ctx, std::uint32_t parent, std::string_view name, std::string_view target,
                     std::uint32_t wantIno, Entry &out);
  Status univUnlink(const Context &ctx, std::uint32_t parent, std::string_view name, bool rmdir,
                    std::uint32_t &removed);
  Status pickInode(const Context &ctx, std::uint32_t want, std::uint32_t &ino);
  Status addSession(const Context &ctx, std::uint32_t root, std::uint32_t flags, std::string_view info,
                    std::uint32_t &id);
  bool isVolumeRoot(std::uint32_t ino) const;
  void remember(const Context &ctx, Op op, const OpResult &result);

  // The primitives of section 7: no checks, no log, no errors.
  Edge *attach(DirNode *parent, Node *child, std::string_view name, Edge **slot);
  void link(const Context &ctx, DirNode *parent, Node *child, std::string_view name);
  void removeEdge(const Context &ctx, Edge *edge);
  Node *createNode(const Context &ctx, DirNode *parent, std::string_view name, std::uint8_t type,
                   std::uint16_t mode, std::uint16_t cumask, std::uint8_t copysgid, std::uint32_t ino);
  void unlink0(const Context &ctx, Edge *edge);
  void removeNode(const Context &ctx, Node *node);
  void addNodeStat(const Node &node);
  void removeNodeStat(const Node &node);
  bool computeChecksum(std::uint64_t budget);

  // Appends "<ts>|<body>[|(sid,msgid,ack)]" and advances the version; replay only advances it.
  void gen(const Context &ctx, auto &&body);
  void appendLog(const Context &ctx, std::string body);
  Status dispatch(Context &ctx, std::string_view command);

  Config config_;
  Cuckoo<std::uint32_t, Node *> index_;
  EdgeTable edges_;
  InodeAllocator inodes_;
  DirNode *root_{nullptr};
  Counters counters_{};
  std::uint64_t version_{0};
  std::vector<std::string> log_;
  std::uint64_t publishedVersion_{0};  // the version right after the last CHECKSUM line
  std::uint32_t publishedAt_{0};
  std::uint64_t cluster_{0};  // the metaid of the snapshot header
  std::map<std::uint32_t, Session> sessions_;
  std::uint32_t nextSession_{1};
  std::uint32_t term_{0};
};

void MetaCore::gen(const Context &ctx, auto &&body) {
  if (ctx.replay()) {
    ++version_;
  } else {
    appendLog(ctx, body());
  }
}

}  // namespace nextfs::meta
