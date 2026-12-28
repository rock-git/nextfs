// Fault tests (section 13.2 of docs/meta-server-design.md): writers keep going while replicas crash, hang and
// are cut off. Every write uses fresh names, so running one twice shows as EEXIST or ENOENT.
//
// CHAOS_ROUNDS sets the number of fault rounds; the full run is 100.

#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <sys/prctl.h>
#include <sys/wait.h>

#include "test/unit/meta_rpc/TestCluster.h"

namespace nextfs::meta::test {
namespace {

using folly::coro::blockingWait;

int rounds(int fallback) {
  const char *value = std::getenv("CHAOS_ROUNDS");
  return value ? std::atoi(value) : fallback;
}

// Clients whose completed writes are now and then sent again, much later.
class Load {
 public:
  static constexpr int kClients = 4, kWriters = 8;

  explicit Load(MetaClient::Options options) {
    for (int i = 0; i < kClients; ++i) {
      auto mine = options;
      mine.onWrite = [this](std::function<CoTask<void>()> resend) {
        std::lock_guard lock(mutex_);
        if (std::uniform_int_distribution<>(0, 9)(rng_) == 0) late_.push_back(std::move(resend));
      };
      clients_.push_back(openClient(std::move(mine)));
    }
  }

  bool ok() const {
    return std::all_of(clients_.begin(), clients_.end(), [](const auto &c) { return c != nullptr; });
  }

  void start() {
    for (int w = 0; w < kWriters; ++w) {
      writers_.push_back(std::make_unique<Writer>(w, *clients_[w % kClients]));
      auto *writer = writers_.back().get();
      ASSERT_EQ(writer->makeDir(), 0);
      threads_.emplace_back([this, writer] {
        while (!stopping_ && writer->step()) {
          if (auto copy = takeLate()) blockingWait(copy());
          ++writes_;
        }
      });
    }
  }

  // Stops the writers and checks that the namespace is what their answers promised.
  void stopAndVerify() {
    stopping_ = true;
    for (auto &thread : threads_) thread.join();
    while (auto copy = takeLate(true)) blockingWait(copy());
    for (auto &writer : writers_) writer->verify();
    for (auto &client : clients_) blockingWait(client->close());
  }

  std::uint64_t writes() const { return writes_; }
  std::uint64_t unknown() const {
    std::uint64_t n = 0;
    for (const auto &w : writers_) n += w->uncertain.size();
    return n;
  }

 private:
  struct Writer {
    struct Name {
      std::uint64_t inode;
      bool dir;
    };
    // An EIO: `from` or `to` may hold `inode`, or for a create or remove `from` alone may.
    struct Unknown {
      std::string from, to;
      std::uint64_t inode;  // 0: a create
    };

    Writer(int id, MetaClient &client)
        : id(id),
          client(client),
          rng(id) {}

    int makeDir() {
      MetaClient::Entry entry;
      const int error =
          blockingWait(client.create({}, 1, "w" + std::to_string(id), kDir, 0755, 0, 0, 0, entry));
      dir = entry.inode;
      return error;
    }
    std::string fresh() { return fmt::format("{}-{}", id, ++count); }

    // One mkdir or create, rename, or remove. False after an answer that should not be possible.
    bool step() {
      const auto choice = std::uniform_int_distribution<>(0, 3)(rng);
      if (present.empty() || choice < 2) {
        const auto name = fresh();
        const bool isDir = choice == 0;
        MetaClient::Entry entry;
        const int error =
            blockingWait(client.create({}, dir, name, isDir ? kDir : kFile, 0755, 0, 0, 0, entry));
        if (error == 0) present[name] = {entry.inode, isDir};
        else if (error == EIO) uncertain.push_back({name, "", 0});
        else return fail("create", name, error);
        return true;
      }
      auto it = present.lower_bound(fmt::format("{}-{}", id, std::uniform_int_distribution<>(1, count)(rng)));
      if (it == present.end()) it = present.begin();
      const auto [name, what] = *it;
      present.erase(it);
      if (choice == 2) {
        const auto to = fresh();
        std::uint64_t moved = 0;
        Attr attr;
        const int error = blockingWait(client.rename({}, dir, name, dir, to, 0, moved, attr));
        if (error == 0) present[to] = what, absent.push_back(name);
        else if (error == EIO) uncertain.push_back({name, to, what.inode});
        else return fail("rename", name, error);
      } else {
        const int error = what.dir ? blockingWait(client.rmdir({}, dir, name))
                                   : blockingWait(client.unlink({}, dir, name));
        if (error == 0) absent.push_back(name);
        else if (error == EIO) uncertain.push_back({name, "", what.inode});
        else return fail("remove", name, error);
      }
      return true;
    }
    bool fail(const char *op, const std::string &name, int error) {
      ADD_FAILURE() << op << " " << name << ": " << std::strerror(error);
      return false;
    }

    void verify() {
      std::vector<MetaClient::DirEntry> entries;
      ASSERT_EQ(blockingWait(client.readdir({}, dir, false, entries)), 0);
      std::map<std::string, std::uint64_t> actual;
      for (const auto &e : entries) {
        if (e.name != "." && e.name != "..") actual[e.name] = e.inode;
      }
      // Whatever an answer promised is there.
      for (const auto &[name, what] : present) {
        EXPECT_EQ(actual.contains(name) ? actual[name] : 0, what.inode) << "lost " << name;
        actual.erase(name);
      }
      for (const auto &name : absent) EXPECT_FALSE(actual.contains(name)) << "came back: " << name;
      // What has no answer happened entirely or not at all.
      for (const auto &u : uncertain) {
        if (!u.to.empty()) {
          EXPECT_EQ(actual.contains(u.from) + actual.contains(u.to), 1) << "half a rename of " << u.from;
        }
        actual.erase(u.from);
        actual.erase(u.to);
      }
      EXPECT_TRUE(actual.empty()) << actual.size() << " unexpected names, one is " << actual.begin()->first;
    }

    int id;
    MetaClient &client;
    std::mt19937 rng;
    std::uint64_t dir{0};
    int count{0};
    std::map<std::string, Name> present;
    std::vector<std::string> absent;
    std::vector<Unknown> uncertain;
  };

  std::function<CoTask<void>()> takeLate(bool any = false) {
    std::lock_guard lock(mutex_);
    if (late_.empty() || (!any && std::uniform_int_distribution<>(0, 4)(rng_) != 0)) return {};
    const auto at = std::uniform_int_distribution<std::size_t>(0, late_.size() - 1)(rng_);
    auto out = std::move(late_[at]);
    late_.erase(late_.begin() + at);
    return out;
  }

  std::mutex mutex_;
  std::mt19937 rng_{1};
  std::vector<std::function<CoTask<void>()>> late_;
  std::vector<std::unique_ptr<MetaClient>> clients_;
  std::vector<std::unique_ptr<Writer>> writers_;
  std::vector<std::thread> threads_;
  std::atomic<bool> stopping_{false};
  std::atomic<std::uint64_t> writes_{0};
};

// All three replicas applied the same log and hold the same namespace and sessions.
template <class Status>
bool converged(Status status) {
  return eventually([&] {
    const auto first = status(1);
    if (!first.info.node || first.sessions != 0) return false;
    for (raft::NodeId id : {2, 3}) {
      const auto now = status(id);
      if (now.applied != first.applied || now.checksum != first.checksum || now.sessions != 0) return false;
    }
    return true;
  });
}

// The only way to cut the network without privileges: replicas in this process, dropping raft messages.
TEST(Chaos, IsolationAndRestartsInProcess) {
  Cluster cluster;
  cluster.bootstrap();
  auto options = cluster.clientOptions();
  options.rpcTimeout = 1s;
  Load load(options);
  ASSERT_TRUE(load.ok());
  load.start();
  std::mt19937 rng(7);
  int conflicts = 0;
  for (int round = 0; round < rounds(10) && !::testing::Test::HasFailure(); ++round) {
    const auto leader = cluster.leader();
    const raft::NodeId other = 1 + rng() % 3;
    switch (round % 3) {
      case 0:  // the leader goes on executing writes nobody else gets
        if (leader) cluster.cut(leader);
        break;
      case 1:
        cluster.cut(other);
        break;
      default:
        ASSERT_EQ(cluster.stop(other), 0);
        cluster.start(other);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300 + rng() % 700));
    cluster.heal();
    std::this_thread::sleep_for(500ms);
    conflicts += cluster.revive();
    ASSERT_TRUE(eventually([&] { return cluster.leader() != 0; }));
  }
  cluster.heal();
  ASSERT_TRUE(eventually([&] {
    conflicts += cluster.revive();
    return cluster.leader() != 0;
  }));
  load.stopAndVerify();
  conflicts += cluster.revive();
  EXPECT_TRUE(converged([&](raft::NodeId id) { return cluster.status(id, true); }));
  EXPECT_GT(conflicts, 0) << "no deposed leader had to be rebuilt: that path went untested";
  std::printf("%llu writes, %llu without an answer, %d rebuilt after a conflict\n",
              static_cast<unsigned long long>(load.writes()), static_cast<unsigned long long>(load.unknown()),
              conflicts);
}

// Three real meta processes.
class Processes {
 public:
  Processes()
      : layout(3) {
    for (raft::NodeId id : {1, 2, 3}) writeConfig(id);
    EXPECT_TRUE(client_.start("ChaosAdm").hasValue());
    for (raft::NodeId id : {1, 2, 3}) start(id, "--bootstrap");
  }
  ~Processes() {
    for (const auto &[id, pid] : pids_) {
      ::kill(pid, SIGKILL);
      ::waitpid(pid, nullptr, 0);
    }
    client_.stopAndJoin();
    if (::testing::Test::HasFailure()) {
      std::printf("logs and data kept in %s\n", layout.root.c_str());
      layout.root.clear();
    }
  }

  void start(raft::NodeId id, const char *flag = nullptr) {
    const auto config = (layout.root / fmt::format("meta{}.toml", id)).string();
    const auto log = (layout.root / fmt::format("meta{}.log", id)).string();
    const pid_t pid = ::fork();
    if (pid == 0) {
      ::prctl(PR_SET_PDEATHSIG, SIGKILL);
      const int fd = ::open(log.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
      ::dup2(fd, 1);
      ::dup2(fd, 2);
      ::execl(META_BINARY, META_BINARY, "--config", config.c_str(), flag, static_cast<char *>(nullptr));
      ::_exit(127);
    }
    pids_[id] = pid;
  }
  void crash(raft::NodeId id) {
    ::kill(pids_.at(id), SIGKILL);
    ::waitpid(pids_.at(id), nullptr, 0);
    pids_.erase(id);
  }
  void pause(raft::NodeId id) {
    paused_.insert(id);
    ::kill(pids_.at(id), SIGSTOP);
  }
  void resume(raft::NodeId id) {
    paused_.erase(id);
    ::kill(pids_.at(id), SIGCONT);
  }
  // Restarts replicas that exited with 1, as a supervisor would. Returns how many.
  int revive() {
    int revived = 0;
    for (auto &[id, pid] : pids_) {
      int status = 0;
      if (::waitpid(pid, &status, WNOHANG) != pid) continue;
      EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 1) << "node " << id << " died: " << status;
      start(id);
      ++revived;
    }
    return revived;
  }
  rpc::AdminStatusRsp status(raft::NodeId id, bool checksum = false) {
    if (!id) return {};
    return adminStatus(client_, layout.admin.at(id), checksum);
  }
  raft::NodeId leader(raft::NodeId excluded = 0) {
    for (const auto &[id, pid] : pids_) {
      if (id == excluded || paused_.contains(id)) continue;
      if (status(id).info.role == static_cast<std::uint8_t>(raft::Role::Leader)) return id;
    }
    return 0;
  }

  Layout layout;

 private:
  void writeConfig(raft::NodeId id) {
    const auto peers = [](const std::map<raft::NodeId, net::Address> &addresses) {
      std::string out;
      for (const auto &[node, address] : addresses) {
        out += fmt::format("{} = \"127.0.0.1:{}\"\n", node, address.port);
      }
      return out;
    };
    const auto text = fmt::format(
        "node = {}\ndata = \"{}\"\nraft_listen = {}\nclient_listen = {}\nnetwork_type = \"LOCAL\"\n"
        "[raft_peers]\n{}[client_peers]\n{}[admin]\nlisten = {}\n",
        id, (layout.root / std::to_string(id)).string(), layout.raft.at(id).port, layout.client.at(id).port,
        peers(layout.raft), peers(layout.client), layout.admin.at(id).port);
    FILE *file = std::fopen((layout.root / fmt::format("meta{}.toml", id)).c_str(), "w");
    std::fputs(text.c_str(), file);
    std::fclose(file);
  }

  net::Client::Config clientConfig_;
  net::Client client_{clientConfig_, "ChaosAdm"};
  std::map<raft::NodeId, pid_t> pids_;
  std::set<raft::NodeId> paused_;
};

TEST(Chaos, CrashesAndHangsOfProcesses) {
  Processes cluster;
  ASSERT_TRUE(eventually([&] { return cluster.leader() != 0 && cluster.status(cluster.leader()).info.cluster; }, 60s));
  MetaClient::Options options;
  options.peers = cluster.layout.client;
  options.volume = "v";
  options.create = true;
  Load load(options);
  ASSERT_TRUE(load.ok());
  load.start();
  std::mt19937 rng(11);
  int conflicts = 0;
  const auto elected = [&](raft::NodeId excluded = 0) {
    return eventually([&] { return cluster.leader(excluded) != 0; }, 60s);
  };
  for (int round = 0; round < rounds(3) && !::testing::Test::HasFailure(); ++round) {
    conflicts += cluster.revive();
    ASSERT_TRUE(elected());
    const auto leader = cluster.leader();
    switch (round % 3) {
      case 0: {  // the followers die, the leader runs writes they never get, then it hangs
        std::vector<raft::NodeId> followers;
        for (raft::NodeId id : {1, 2, 3}) {
          if (id != leader) followers.push_back(id);
        }
        for (const auto id : followers) cluster.crash(id);
        std::this_thread::sleep_for(500ms);
        cluster.pause(leader);
        for (const auto id : followers) cluster.start(id);
        ASSERT_TRUE(elected(leader));
        std::this_thread::sleep_for(1s);
        cluster.resume(leader);
        break;
      }
      case 1:  // crash
        cluster.crash(leader);
        std::this_thread::sleep_for(std::chrono::milliseconds(rng() % 2000));
        cluster.start(leader);
        break;
      default:  // hang for longer than an election
        cluster.pause(leader);
        std::this_thread::sleep_for(std::chrono::seconds(11 + rng() % 4));
        cluster.resume(leader);
    }
    std::this_thread::sleep_for(3s);
  }
  ASSERT_TRUE(eventually(
      [&] {
        conflicts += cluster.revive();
        return cluster.leader() != 0;
      },
      60s));
  load.stopAndVerify();
  conflicts += cluster.revive();
  EXPECT_TRUE(converged([&](raft::NodeId id) { return cluster.status(id, true); }));
  EXPECT_GT(conflicts, 0) << "no deposed leader had to be rebuilt: that path went untested";
  std::printf("%llu writes, %llu without an answer, %d rebuilt after a conflict\n",
              static_cast<unsigned long long>(load.writes()), static_cast<unsigned long long>(load.unknown()),
              conflicts);
}

}  // namespace
}  // namespace nextfs::meta::test
