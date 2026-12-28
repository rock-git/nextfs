#pragma once

#include <algorithm>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

// Section numbers below refer to docs/meta-namespace-design.md.
namespace nextfs::meta {

inline constexpr std::uint32_t kRootInode = 1;
// Numbers from here up are reserved for internal nodes and never allocated.
inline constexpr std::uint32_t kInodeLimit = 0xF0000000;

inline constexpr std::size_t kMaxNameLen = 255;
inline constexpr std::size_t kMaxSymlinkLen = 4096;

// Protocol status bytes; the client turns them into errno.
enum class Status : std::uint8_t {
  kOk = 0,
  kPerm = 1,
  kNotDir = 2,
  kNoEnt = 3,
  kAccess = 4,
  kExist = 5,
  kInval = 6,
  kNotEmpty = 7,
  kNameTooLong = 8,
  kIsDir = 9,
  kBusy = 16,  // the request queue is full; not executed
  kNoSpace = 21,
  kIo = 22,  // outcome unknown; not executed this time
  kMismatch = 32,  // replay: this replica diverged from the leader
  kRofs = 33,
  kBadSession = 35,
  kNotSup = 39,
  kRange = 40,
  kAgain = 45,
  kNoEntNoCache = 48,
  // nextfs's own, outside JuiceFS's 0 to 54.
  kNotLeader = 240,
  kWrongCluster = 241,
};
using enum Status;

enum NodeType : std::uint8_t {
  kFile = 1,
  kDir,
  kSymlink,
  kFifo,
  kBlockDev,
  kCharDev,
  kSocket,
  kTrash,      // M4
  kSustained,  // M4
  kRemote,     // M6
};

// Context::flags, the session and request bits of section 3.
inline constexpr std::uint32_t kReadOnlySession = 0x1;
inline constexpr std::uint32_t kIgnoreGid = 0x4;
inline constexpr std::uint32_t kMapAll = 0x10;
inline constexpr std::uint32_t kAppendOnlySession = 0x40;
inline constexpr std::uint32_t kReplay = 0x800;
inline constexpr std::uint32_t kSkipTrash = 0x8000;
inline constexpr std::uint32_t kZoneStats = 0x80000;
inline constexpr std::uint32_t kNoDirStat = 0x100000;

// Node::eattr
inline constexpr std::uint8_t kNoOwner = 0x01;
inline constexpr std::uint8_t kNoACache = 0x02;
inline constexpr std::uint8_t kNoECache = 0x04;
inline constexpr std::uint8_t kNoDataCache = 0x08;

// Node::winattr
inline constexpr std::uint8_t kWinReadOnly = 0x01;
inline constexpr std::uint8_t kWinAppendOnly = 0x02;
inline constexpr std::uint8_t kWinSkipTrash = 0x04;

// SetAttr::mask
inline constexpr std::uint8_t kSetWinattr = 0x01;
inline constexpr std::uint8_t kSetMode = 0x02;
inline constexpr std::uint8_t kSetUid = 0x04;
inline constexpr std::uint8_t kSetGid = 0x08;
inline constexpr std::uint8_t kSetMtimeNow = 0x10;
inline constexpr std::uint8_t kSetMtime = 0x20;
inline constexpr std::uint8_t kSetAtime = 0x40;
inline constexpr std::uint8_t kSetAtimeNow = 0x80;

// rename flags; the low three bits are those of renameat2.
inline constexpr std::uint32_t kRenameNoReplace = 1;
inline constexpr std::uint32_t kRenameExchange = 2;
inline constexpr std::uint32_t kRenamePreflight = 0x10;
inline constexpr std::uint32_t kRenameCheckSrc = 0x40;

// The kind of write, kept in deduplication records.
enum class Op : std::uint8_t { kSetattr = 1, kCreate, kSymlink, kLink, kUnlink, kRmdir, kRename, kRmr };

// Who is calling and when. The core never reads a clock or a session table.
struct Context {
  std::uint32_t ts{0};  // seconds
  std::uint32_t uid{0};
  std::vector<std::uint32_t> gids{0};  // gids[0] is the primary group
  std::uint32_t rootInode{kRootInode};  // session root, 0 without a session
  std::uint32_t sessionId{0};
  std::uint64_t msgid{0};
  std::uint64_t ack{0};  // the client will not resend this request or any before it
  std::uint32_t flags{0};

  bool replay() const { return flags & kReplay; }
  std::uint32_t gid() const { return gids.empty() ? 0 : gids[0]; }
  bool inGroup(std::uint32_t g) const { return std::find(gids.begin(), gids.end(), g) != gids.end(); }
};

struct Attr {
  using is_serde_copyable = void;
  std::uint8_t cacheFlags{0};
  std::uint8_t type{0};
  std::uint16_t mode{0};
  std::uint32_t uid{0};
  std::uint32_t gid{0};
  std::uint32_t atime{0};
  std::uint32_t mtime{0};
  std::uint32_t ctime{0};
  std::uint32_t nlink{0};
  std::uint64_t length{0};  // file length, directory size, symlink target length or device number
  std::uint8_t winattr{0};

  friend bool operator==(const Attr &, const Attr &) = default;
};

struct Entry {
  using is_serde_copyable = void;
  std::uint32_t inode{0};
  Attr attr{};
  std::uint8_t access{0};  // lookup: the caller's permission mask on the child
};

struct DirEntry {
  std::string name;
  std::uint32_t inode{0};
  Attr attr{};
};

struct SetAttr {
  using is_serde_copyable = void;
  std::uint8_t mask{0};
  std::uint16_t mode{0};
  std::uint32_t uid{0};
  std::uint32_t gid{0};
  std::uint32_t atime{0};
  std::uint32_t mtime{0};
  std::uint8_t winattr{0};
  std::uint8_t sugidClearMode{1};  // how chown clears suid and sgid, 0 to 5
};

struct RmrResult {
  using is_serde_copyable = void;
  std::uint64_t deleted{0};
  std::uint64_t remain{0};  // rough number of inodes left under the name, 0 when it is gone

  friend bool operator==(const RmrResult &, const RmrResult &) = default;
};

struct Config {
  bool readonly{false};                     // FS_READONLY
  std::uint32_t nlinkLimit{32};             // NLINK_LIMIT, 0 means no limit
  bool showDirStats{true};                  // SHOW_DIR_STATS
  std::uint32_t inodeReuseDelay{7 * 86400};  // INODE_REUSE_DELAY, seconds
  std::uint32_t keepFreeInodeDays{90};      // KEEP_FREE_INODE_DAYS
  bool strict{false};                       // a checksum mismatch stops the replica
  std::uint32_t zone{0};
  std::uint32_t inodeLimit{kInodeLimit};  // lowered by tests only
};

}  // namespace nextfs::meta
