// Log lines and their replay (section 10):  <ts>|COMMAND(args)[:result][|(sessionid,msgid,ack)]

#include <charconv>
#include <cstdio>
#include <format>
#include <limits>

#include "meta/core/Changelog.h"
#include "meta/core/MetaCore.h"

namespace nextfs::meta {
namespace {

// The longest body a line may have. RMR and FREEINODES lists stay well below it.
constexpr std::size_t kMaxBody = 199'900;
constexpr char kHex[] = "0123456789ABCDEF";

// Reads a line left to right. A mismatch clears ok and yields zero values.
struct Parser {
  std::string_view in;
  bool ok{true};

  bool take(char c) {
    if (in.empty() || in.front() != c) return false;
    in.remove_prefix(1);
    return true;
  }
  void expect(char c) { ok = take(c) && ok; }

  template <class T = std::uint32_t>
  T num() {
    T value{};
    const auto [end, error] = std::from_chars(in.data(), in.data() + in.size(), value);
    if (error != std::errc()) ok = false;
    else in.remove_prefix(end - in.data());
    return value;
  }
  template <class T = std::uint32_t>
  T next() {
    expect(',');
    return num<T>();
  }

  std::string name() {
    const auto hex = [](char c) { return c >= '0' && c <= '9' ? c - '0' : c >= 'A' && c <= 'F' ? c - 'A' + 10 : -1; };
    std::string out;
    while (!in.empty() && in.front() != ',' && in.front() != ')') {
      if (!take('%')) {
        out += in.front();
        in.remove_prefix(1);
        continue;
      }
      const int high = in.size() < 2 ? -1 : hex(in[0]);
      const int low = in.size() < 2 ? -1 : hex(in[1]);
      if (high < 0 || low < 0) {
        ok = false;
        break;
      }
      out += static_cast<char>(high << 4 | low);
      in.remove_prefix(2);
    }
    return out;
  }

  // Comma-separated numbers, possibly none.
  std::vector<std::uint32_t> list() {
    std::vector<std::uint32_t> out;
    if (in.empty() || in.front() < '0' || in.front() > '9') return out;
    do {
      out.push_back(num());
    } while (ok && take(','));
    return out;
  }

  bool done() const { return ok && in.empty(); }
};

}  // namespace

std::uint64_t clusterOfLine(std::string_view line) {
  Parser p{line};
  p.num();
  if (!p.ok || !p.in.starts_with("|CLUSTER(")) return 0;
  p.in.remove_prefix(9);
  const auto cluster = p.num<std::uint64_t>();
  p.expect(')');
  return p.done() ? cluster : 0;
}

std::string escapeName(std::string_view name) {
  std::string out;
  out.reserve(name.size());
  for (const unsigned char c : name) {
    if (c < 0x20 || c >= 0x7f || std::string_view(",%()\"\\").find(static_cast<char>(c)) != std::string_view::npos) {
      out += '%';
      out += kHex[c >> 4];
      out += kHex[c & 15];
    } else {
      out += static_cast<char>(c);
    }
  }
  return out;
}

void MetaCore::appendLog(const Context &ctx, std::string body) {
  check(body.size() <= kMaxBody);
  auto line = std::format("{}|{}", ctx.ts, body);
  if (ctx.sessionId) line += std::format("|({},{},{})", ctx.sessionId, ctx.msgid, ctx.ack);
  log_.push_back(std::move(line));
  ++version_;
}

Status MetaCore::replay(std::uint64_t version, std::string_view line) noexcept {
  if (version != version_ + 1) return kMismatch;
  Context ctx;
  ctx.rootInode = 0;
  ctx.flags = kReplay;

  Parser head{line};
  ctx.ts = head.num();
  head.expect('|');
  auto command = head.in;
  // Names escape '(' so "|(" can only start the session suffix.
  if (const auto at = command.rfind("|("); at != command.npos) {
    Parser suffix{command.substr(at + 2)};
    ctx.sessionId = suffix.num();
    ctx.msgid = suffix.next<std::uint64_t>();
    ctx.ack = suffix.next<std::uint64_t>();
    suffix.expect(')');
    if (!suffix.done()) return kMismatch;
    command = command.substr(0, at);
  }
  if (!head.ok) return kMismatch;

  if (const auto st = dispatch(ctx, command); st != kOk) return st;
  return version_ == version ? kOk : kMismatch;
}

// Parses the arguments and calls what the leader called.
Status MetaCore::dispatch(Context &ctx, std::string_view command) {
  const auto open = command.find('(');
  if (open == command.npos) return kMismatch;
  const auto op = command.substr(0, open);
  Parser p{command.substr(open + 1)};

  if (op == "CREATE") {
    const auto parent = p.num();
    p.expect(',');
    const auto name = p.name();
    const auto type = p.next<std::uint8_t>();
    const auto mode = p.next<std::uint16_t>();
    const auto cumask = p.next<std::uint16_t>();
    ctx.uid = p.next();
    ctx.gids = {p.next()};
    const auto rdev = p.next();
    const auto copysgid = p.next<std::uint8_t>();
    p.expect(')');
    p.expect(':');
    const auto ino = p.num();
    if (!p.done()) return kMismatch;
    Entry out;
    return univCreate(ctx, parent, name, type, mode, cumask, rdev, copysgid, ino, out);
  }
  if (op == "SYMLINK") {
    const auto parent = p.num();
    p.expect(',');
    const auto name = p.name();
    p.expect(',');
    const auto target = p.name();
    ctx.uid = p.next();
    ctx.gids = {p.next()};
    p.expect(')');
    p.expect(':');
    const auto ino = p.num();
    if (!p.done()) return kMismatch;
    Entry out;
    return univSymlink(ctx, parent, name, target, ino, out);
  }
  if (op == "LINK") {
    const auto ino = p.num();
    const auto parent = p.next();
    p.expect(',');
    const auto name = p.name();
    p.expect(')');
    if (!p.done()) return kMismatch;
    Entry out;
    return link(ctx, ino, parent, name, out);
  }
  if (op == "UNLINK") {
    const auto parent = p.num();
    p.expect(',');
    const auto name = p.name();
    if (p.take(',')) {
      ctx.flags |= p.num() & kSkipTrash;
      if (p.take(',')) p.name();  // the trash path, M4
    }
    p.expect(')');
    p.expect(':');
    const auto ino = p.num();
    if (!p.done()) return kMismatch;
    std::uint32_t removed = 0;
    const auto st = univUnlink(ctx, parent, name, false, removed);
    return st == kOk && removed != ino ? kMismatch : st;
  }
  if (op == "RMR") {
    const auto parent = p.num();
    p.expect(',');
    const auto name = p.name();
    ctx.uid = p.next();
    ctx.gids = {p.next()};
    if (p.take(',')) {
      ctx.flags |= p.num() & (kSkipTrash | kIgnoreGid);
      if (p.take(',')) p.name();  // the trash path, M4
    }
    p.expect(')');
    p.expect(':');
    const auto deleted = p.num<std::uint64_t>();
    if (p.take(',')) p.list();
    if (!p.done()) return kMismatch;
    RmrResult out;
    const auto st = rmr(ctx, parent, name, 0, out);
    return st == kOk && out.deleted != deleted ? kMismatch : st;
  }
  if (op == "MOVE") {
    const auto srcParent = p.num();
    p.expect(',');
    const auto srcName = p.name();
    const auto dstParent = p.next();
    p.expect(',');
    const auto dstName = p.name();
    const std::uint32_t mode = p.take(',') ? p.num() : 0;
    p.expect(')');
    p.expect(':');
    const auto ino = p.num();
    if (!p.done()) return kMismatch;
    std::uint32_t moved = 0;
    Attr attr;
    const auto st = rename(ctx, srcParent, srcName, dstParent, dstName, mode, moved, attr);
    return st == kOk && moved != ino ? kMismatch : st;
  }
  if (op == "ATTR") {
    const auto ino = p.num();
    const auto mode = p.next<std::uint16_t>();
    const auto uid = p.next();
    const auto gid = p.next();
    const auto atime = p.next();
    const auto mtime = p.next();
    const auto winattr = p.next<std::uint8_t>();
    p.next<std::uint16_t>();  // aclmode, M4
    p.expect(')');
    if (!p.done()) return kMismatch;
    // Writes what the leader decided instead of going through setattr.
    if (ctx.sessionId && !sessions_.contains(ctx.sessionId)) return kBadSession;
    auto *node = index_.find(ino);
    if (!node) return kNoEnt;
    node->mode = mode & 07777;
    node->uid = uid;
    node->gid = gid;
    node->atime = atime;
    node->mtime = mtime;
    node->winattr = winattr;
    node->ctime = ctx.ts;
    invalidate(node);
    ++version_;
    Attr attr;
    fillAttr(ctx, *node, nullptr, attr);
    remember(ctx, Op::kSetattr, {.attr = attr});
    return kOk;
  }
  if (op == "SESADD") {
    const auto root = p.num();
    const auto flags = p.next();
    p.expect(',');
    const auto info = p.name();
    p.expect(')');
    p.expect(':');
    auto id = p.num();
    if (!p.done()) return kMismatch;
    return addSession(ctx, root, flags, info, id);
  }
  if (op == "SESDEL") {
    const auto id = p.num();
    p.expect(')');
    if (!p.done()) return kMismatch;
    return closeSession(ctx, id);
  }
  if (op == "CLUSTER") {
    const auto cluster = p.num<std::uint64_t>();
    p.expect(')');
    if (!p.done()) return kMismatch;
    return setCluster(ctx, cluster);
  }
  if (op == "FREEINODES") {
    const auto freed = p.list();
    p.expect(';');
    const auto delayed = p.list();
    p.expect(')');
    p.expect(':');
    p.num();
    p.next();
    if (!p.done() || !inodes_.replayFree(freed, delayed, ctx.ts)) return kMismatch;
    ++version_;
    return kOk;
  }
  if (op == "CHECKSUM") {
    const auto format = p.num();
    const auto ino = p.next();
    const auto sum = p.next();
    p.expect(')');
    if (!p.done() || format != 2 || ino != kRootInode) return kMismatch;
    computeChecksum(std::numeric_limits<std::uint64_t>::max());
    if (root_->checksum != sum) {
      std::fprintf(stderr, "checksum of %llu mismatch: got %u, expected %u\n",
                   static_cast<unsigned long long>(version_), root_->checksum, sum);
      if (config_.strict) return kMismatch;
    }
    ++version_;
    publishedVersion_ = version_;
    publishedAt_ = ctx.ts;
    return kOk;
  }
  return kMismatch;
}

}  // namespace nextfs::meta
