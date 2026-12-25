#include "meta/server/SnapshotSaver.h"

#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <memory>

#include <fcntl.h>
#include <sys/prctl.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

namespace nextfs::meta {
namespace {

constexpr auto kStall = std::chrono::seconds(300);
constexpr auto kRetry = std::chrono::seconds(60);
constexpr std::size_t kBufferSize = 1 << 20;
constexpr auto kSlowFork = std::chrono::seconds(1);

long long millis(SnapshotSaver::Clock::duration d) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(d).count();
}

// Lives in the forked child: nothing here may allocate, lock or log. Every error ends the process.
class FileSink final : public SnapshotSink {
 public:
  FileSink(int fd, char *buffer)
      : fd_(fd),
        buffer_(buffer) {}

  void write(std::string_view bytes) override {
    while (!bytes.empty()) {
      const auto n = bytes.copy(buffer_ + used_, kBufferSize - used_);
      used_ += n;
      bytes.remove_prefix(n);
      if (used_ == kBufferSize) flush();
    }
  }

  // Syncing every block keeps the writeback from building up and stalling the parent's log fsync (8.4).
  void flush() {
    std::size_t done = 0;
    while (done < used_) {
      const auto n = ::write(fd_, buffer_ + done, used_ - done);
      if (n > 0) {
        done += static_cast<std::size_t>(n);
      } else if (n == 0 || errno != EINTR) {
        ::_exit(1);
      }
    }
    used_ = 0;
    if (::fdatasync(fd_) != 0) ::_exit(1);
  }

 private:
  int fd_;
  char *buffer_;
  std::size_t used_{0};
};

[[noreturn]] void runChild(const MetaCore &core, std::uint32_t term, int fd, char *buffer, pid_t parent) {
  // Die with the parent; it may have gone before the request took effect.
  if (::prctl(PR_SET_PDEATHSIG, SIGKILL) != 0 || ::getppid() != parent) ::_exit(1);
  // Under memory pressure the child is the one to kill.
  if (const int score = ::open("/proc/self/oom_score_adj", O_WRONLY); score >= 0) {
    [[maybe_unused]] const auto n = ::write(score, "1000", 4);
    ::close(score);
  }
  // Holding the parent's sockets would keep its closed connections open.
  const auto out = static_cast<unsigned>(fd);
  if (out > 0) ::syscall(SYS_close_range, 0u, out - 1, 0u);
  ::syscall(SYS_close_range, out + 1, ~0u, 0u);

  FileSink sink(fd, buffer);
  core.save(sink, core.metaid(), term);
  sink.flush();
  ::_exit(::fsync(fd) == 0 ? 0 : 1);
}

// True when MemAvailable is under `percent` of this process's resident size.
bool memoryLow(unsigned percent) {
  unsigned long long available = 0, pages = 0;
  if (FILE *file = std::fopen("/proc/meminfo", "r")) {
    char line[128];
    while (std::fgets(line, sizeof(line), file) && std::sscanf(line, "MemAvailable: %llu kB", &available) != 1) {
    }
    std::fclose(file);
  }
  if (FILE *file = std::fopen("/proc/self/statm", "r")) {
    if (std::fscanf(file, "%*u %llu", &pages) != 1) pages = 0;
    std::fclose(file);
  }
  const auto resident = pages * static_cast<unsigned long long>(::sysconf(_SC_PAGESIZE));
  return available != 0 && available * 1024 < resident / 100 * percent;
}

}  // namespace

SnapshotSaver::SnapshotSaver(Options options, std::uint64_t lastSize, std::uint64_t seed)
    : options_(options),
      factor_(1.0 + static_cast<double>(seed % 1000) / 2000.0),
      lastSize_(lastSize),
      lastTime_(Clock::now()) {}

SnapshotSaver::~SnapshotSaver() { killChild(); }

void SnapshotSaver::killChild() {
  if (child_ <= 0) return;
  ::kill(child_, SIGKILL);
  while (::waitpid(child_, nullptr, 0) < 0 && errno == EINTR) {
  }
  child_ = -1;
  file_.reset();
}

void SnapshotSaver::poll(raft::RaftNode &node, MetaStateMachine &machine) {
  if (child_ > 0) {
    reap(node);
  } else if (!node.failed()) {
    start(node, machine);
  }
}

void SnapshotSaver::reap(raft::RaftNode &node) {
  // A newer image was installed, or the entry it covers was replaced.
  if (!node.snapshot_pending(meta_)) {
    killChild();
    return;
  }
  int status = 0;
  const auto done = ::waitpid(child_, &status, WNOHANG);
  const auto now = Clock::now();
  struct stat st {};
  const std::uint64_t size = ::fstat(file_.get(), &st) == 0 ? static_cast<std::uint64_t>(st.st_size) : 0;
  if (done == 0) {
    if (size != seenSize_) {
      seenSize_ = size;
      grewAt_ = now;
    } else if (now - grewAt_ > kStall) {
      std::fprintf(stderr, "meta: snapshot child made no progress, killing it\n");
      ::kill(child_, SIGKILL);  // reaped, and counted as a failure, on a later round
    }
    return;
  }
  child_ = -1;
  file_.reset();
  if (done > 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0 && node.finish_snapshot(meta_).ok()) {
    lastSize_ = size;
    std::fprintf(stderr, "meta: snapshot at %llu written, %llu bytes in %lld ms, fork %lld ms\n",
                 static_cast<unsigned long long>(meta_.last_included.index), static_cast<unsigned long long>(size),
                 millis(now - started_), millis(forkTook_));
  } else {
    std::fprintf(stderr, "meta: snapshot failed, status %d\n", status);
    node.abort_snapshot();
    retryAt_ = now + kRetry;
  }
}

void SnapshotSaver::start(raft::RaftNode &node, MetaStateMachine &machine) {
  const auto now = Clock::now();
  if (now < retryAt_) return;
  const auto fresh = machine.appliedBytes() - bytesAtLast_;
  const auto threshold = static_cast<double>(std::max(options_.minLogBytes, lastSize_ / 5)) * factor_;
  if (fresh == 0 || (static_cast<double>(fresh) <= threshold && now - lastTime_ < options_.interval)) return;

  const auto id = machine.lastExecuted(node);
  if (!id || id->index <= node.compacted_index()) return;
  if (memoryLow(options_.minFreeMemoryPercent)) {
    std::fprintf(stderr, "meta: too little free memory to fork a snapshot\n");
    retryAt_ = now + kRetry;
    return;
  }
  auto snapshot = node.begin_snapshot(*id);
  if (!snapshot.ok()) return;  // one is still waiting for its commit
  auto buffer = std::make_unique<char[]>(kBufferSize);
  const auto parent = ::getpid();
  const auto before = Clock::now();
  const auto pid = ::fork();
  if (pid == 0) {
    runChild(machine.core(), static_cast<std::uint32_t>(node.term()), snapshot.value().file.get(), buffer.get(),
             parent);
  }
  if (pid < 0) {
    std::fprintf(stderr, "meta: fork failed: %s\n", std::strerror(errno));
    node.abort_snapshot();
    retryAt_ = now + kRetry;
    return;
  }
  started_ = Clock::now();
  forkTook_ = started_ - before;
  if (forkTook_ > kSlowFork) {
    std::fprintf(stderr, "meta: slow fork: %lld ms\n", millis(forkTook_));
  }
  child_ = pid;
  meta_ = snapshot.value().meta;
  file_ = std::move(snapshot.value().file);
  seenSize_ = 0;
  grewAt_ = started_;
  bytesAtLast_ = machine.appliedBytes();
  lastTime_ = started_;
}

}  // namespace nextfs::meta
