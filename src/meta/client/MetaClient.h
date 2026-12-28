#pragma once

#include <chrono>
#include <folly/Random.h>
#include <folly/coro/Mutex.h>
#include <folly/futures/Future.h>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "common/net/Client.h"
#include "common/utils/Address.h"
#include "common/utils/Coroutine.h"
#include "meta/rpc/Service.h"

namespace nextfs::meta {

// Global inode numbers are zone * kZoneSpan + the number inside the zone.
inline constexpr std::uint64_t kZoneSpan = 10'000'000'000;

struct Caller {
  std::uint32_t uid{0};
  std::vector<std::uint32_t> gids{0};  // gids[0] is the primary group
};

// The client of one volume (section 8 of docs/meta-server-design.md): finds the leader, retries, and keeps a
// session. Methods return 0 or an errno; EIO for a write means it may or may not have taken effect. Safe to
// call from any number of coroutines.
class MetaClient {
 public:
  struct Options {
    std::map<std::uint64_t, net::Address> peers;  // client addresses by node id
    std::string volume;
    bool create{false};  // make the volume when it does not exist
    bool readonly{false};
    // Total time of one call. At most 240 s: the server keeps deduplication records for 300 s.
    std::chrono::milliseconds deadline{std::chrono::seconds(180)};
    // Fixed in production; tests shorten them.
    std::chrono::milliseconds rpcTimeout{5000};
    std::chrono::milliseconds readdirTimeout{30000};
    std::chrono::milliseconds heartbeat{10000};  // after this long without an answer
    // For tests: given every write that concluded, a way to send it again, like a late copy in the network.
    // Must not be called after close().
    std::function<void(std::function<CoTask<void>()>)> onWrite;
  };

  struct Entry {
    std::uint64_t inode{0};
    Attr attr{};
    std::uint8_t access{0};
  };
  struct DirEntry {
    std::string name;
    std::uint64_t inode{0};
    Attr attr{};
  };

  // Returns once a session is registered.
  static CoTryTask<std::unique_ptr<MetaClient>> open(Options options);
  ~MetaClient();
  MetaClient(const MetaClient &) = delete;
  MetaClient &operator=(const MetaClient &) = delete;

  // Waits for the calls in flight, then removes the session. Later calls fail.
  CoTask<void> close();

  CoTask<int> lookup(const Caller &caller, std::uint64_t parent, std::string_view name, Entry &out);
  CoTask<int> getattr(const Caller &caller, std::uint64_t ino, Attr &out, bool opened = false);
  CoTask<int> access(const Caller &caller, std::uint64_t ino, std::uint8_t want);
  CoTask<int> readdir(const Caller &caller, std::uint64_t ino, bool withAttr, std::vector<DirEntry> &out);
  CoTask<int> readlink(const Caller &caller, std::uint64_t ino, std::string &out);
  CoTask<int> setattr(const Caller &caller, std::uint64_t ino, const SetAttr &set, Attr &out, bool opened = false);
  // create, mkdir and mknod. On EEXIST `out.inode` is the existing inode.
  CoTask<int> create(const Caller &caller, std::uint64_t parent, std::string_view name, std::uint8_t type,
                     std::uint16_t mode, std::uint16_t cumask, std::uint32_t rdev, std::uint8_t copysgid,
                     Entry &out);
  CoTask<int> symlink(const Caller &caller, std::uint64_t parent, std::string_view name, std::string_view target,
                      Entry &out);
  CoTask<int> link(const Caller &caller, std::uint64_t ino, std::uint64_t parent, std::string_view name,
                   Entry &out);
  CoTask<int> unlink(const Caller &caller, std::uint64_t parent, std::string_view name);
  CoTask<int> rmdir(const Caller &caller, std::uint64_t parent, std::string_view name);
  // `ino` is the expected source with kRenameCheckSrc, and receives the source inode.
  CoTask<int> rename(const Caller &caller, std::uint64_t srcParent, std::string_view srcName,
                     std::uint64_t dstParent, std::string_view dstName, std::uint32_t flags, std::uint64_t &ino,
                     Attr &attr);
  CoTask<int> rmr(const Caller &caller, std::uint64_t parent, std::string_view name, std::uint32_t limit,
                  RmrResult &out);

 private:
  using Clock = std::chrono::steady_clock;
  template <class Req, class Rsp>
  using Method = CoTryTask<Rsp> (*)(serde::ClientContext &, const Req &, const net::UserRequestOptions *,
                                    serde::Timestamp *);

  // Where one request stands across its attempts.
  struct Attempts {
    Clock::time_point deadline;
    std::chrono::milliseconds backoff{100};
    bool maybeExecuted{false};  // some attempt may have reached a leader
    int redirects{0};
  };

  explicit MetaClient(Options options);

  // Sends until a replica answers with something other than "not the leader" or "busy". `fill` completes the
  // header before every attempt. nullopt at the deadline.
  template <class Req, class Rsp>
  CoTask<std::optional<Status>> send(Method<Req, Rsp> method, Req &req, Rsp &rsp, auto fill,
                                     std::chrono::milliseconds timeout, Attempts &attempts);
  // One call of the caller: request number, session and the outcome (sections 8.2 to 8.4).
  template <class Req, class Rsp>
  CoTask<Status> call(Method<Req, Rsp> method, const Caller &caller, Req &req, Rsp &rsp, bool write,
                      std::chrono::milliseconds timeout);
  template <class Req>
  CoTask<int> write(Method<Req, rpc::WriteRsp> method, const Caller &caller, Req &req, OpResult &out);
  // Registers a session; with `create` a missing volume is made.
  CoTask<Status> openSession(bool create, Clock::time_point deadline);
  // Replaces the session `old` unless another call already has.
  CoTask<bool> renewSession(std::uint32_t old, Clock::time_point deadline);
  CoTask<void> heartbeats();

  // Target of all requests; `from` gave no usable answer.
  void nextTarget(std::uint64_t from);
  bool followLeader(std::uint64_t from, std::uint32_t leader);
  std::uint64_t ack() const;  // with mutex_ held
  void stopHeartbeats();

  Options options_;
  net::Client::Config clientConfig_;
  std::unique_ptr<net::Client> client_;

  mutable std::mutex mutex_;
  std::uint64_t target_;
  std::uint64_t cluster_{0};
  std::uint32_t session_{0};
  std::uint64_t lastMsgid_{0};
  std::set<std::uint64_t> inflight_;  // writes without a conclusion
  std::size_t calls_{0};
  bool closed_{false};
  Clock::time_point answered_{};

  folly::coro::Mutex renewing_;
  CancellationSource cancel_;
  std::optional<folly::SemiFuture<folly::Unit>> heartbeats_;
};

}  // namespace nextfs::meta
