// Measures create and lookup against a running cluster (section 13.3 of docs/meta-server-design.md).
//
//   meta_bench --peers 1=127.0.0.1:9901,2=127.0.0.1:9911,3=127.0.0.1:9921

#include <algorithm>
#include <chrono>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/init/Init.h>
#include <folly/logging/LoggerDB.h>
#include <gflags/gflags.h>
#include <iostream>
#include <sstream>

#include "meta/client/MetaClient.h"

DEFINE_string(peers, "", "client addresses: id=host:port,...");
DEFINE_string(volume, "bench", "volume to use; made if missing");
DEFINE_uint32(ops, 20000, "operations per run");
DEFINE_string(concurrency, "1,32,256", "calls in flight");

using namespace nextfs;
using namespace nextfs::meta;

namespace {

using Clock = std::chrono::steady_clock;

constexpr std::uint8_t kFileType = 1, kDirType = 2;

// Runs `op(i)` for i in [0, ops) with `width` calls in flight and prints throughput and latency.
template <class Op>
CoTask<bool> measure(const char *name, std::uint32_t width, Op op) {
  std::vector<std::vector<double>> latencies(width);
  std::atomic<bool> failed{false};
  const auto worker = [&](std::uint32_t w) -> CoTask<void> {
    for (std::uint32_t i = w; i < FLAGS_ops && !failed; i += width) {
      const auto start = Clock::now();
      if (const int error = co_await op(i); error != 0) {
        std::cerr << name << " " << i << ": " << std::strerror(error) << std::endl;
        failed = true;
      }
      latencies[w].push_back(std::chrono::duration<double, std::micro>(Clock::now() - start).count());
    }
  };
  auto *executor = co_await folly::coro::co_current_executor;
  std::vector<folly::coro::TaskWithExecutor<void>> tasks;
  for (std::uint32_t w = 0; w < width; ++w) tasks.push_back(co_withExecutor(executor, worker(w)));
  const auto start = Clock::now();
  co_await folly::coro::collectAllRange(std::move(tasks));
  const auto seconds = std::chrono::duration<double>(Clock::now() - start).count();

  std::vector<double> all;
  for (const auto &v : latencies) all.insert(all.end(), v.begin(), v.end());
  std::sort(all.begin(), all.end());
  if (!all.empty()) {
    fmt::print("{:<7} concurrency {:>4}  {:>9.0f} ops/s  p50 {:>8.0f} us  p99 {:>8.0f} us\n", name, width,
               all.size() / seconds, all[all.size() / 2], all[all.size() * 99 / 100]);
  }
  co_return !failed;
}

CoTask<int> bench(MetaClient::Options options) {
  auto opened = co_await MetaClient::open(std::move(options));
  if (opened.hasError()) {
    std::cerr << opened.error().describe() << std::endl;
    co_return 1;
  }
  auto client = std::move(*opened);
  const Caller caller;
  const auto stamp = std::chrono::system_clock::now().time_since_epoch().count();
  std::istringstream widths(FLAGS_concurrency);
  int code = 0;
  for (std::string text; code == 0 && std::getline(widths, text, ',');) {
    const auto width = static_cast<std::uint32_t>(std::stoul(text));
    MetaClient::Entry dir;
    if (co_await client->create(caller, 1, fmt::format("bench-{}-{}", stamp, width), kDirType, 0755, 0, 0, 0,
                                dir) != 0) {
      std::cerr << "cannot make the directory" << std::endl;
      code = 1;
      break;
    }
    const bool ok =
        co_await measure("create", width,
                         [&](std::uint32_t i) -> CoTask<int> {
                           MetaClient::Entry entry;
                           co_return co_await client->create(caller, dir.inode, fmt::format("f{}", i), kFileType,
                                                             0644, 0, 0, 0, entry);
                         }) &&
        co_await measure("lookup", width, [&](std::uint32_t i) -> CoTask<int> {
          MetaClient::Entry entry;
          co_return co_await client->lookup(caller, dir.inode, fmt::format("f{}", i), entry);
        });
    RmrResult removed;
    co_await client->rmr(caller, 1, fmt::format("bench-{}-{}", stamp, width), 0, removed);
    if (!ok) code = 1;
  }
  co_await client->close();
  co_return code;
}

}  // namespace

int main(int argc, char *argv[]) {
  // folly is built without gflags, so it cannot parse ours.
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  folly::Init init(&argc, &argv, folly::InitOptions{}.useGFlags(false));
  folly::LoggerDB::get().setLevel("", folly::LogLevel::ERR);
  MetaClient::Options options;
  options.volume = FLAGS_volume;
  options.create = true;
  std::istringstream peers(FLAGS_peers);
  for (std::string part; std::getline(peers, part, ',');) {
    const auto at = part.find('=');
    const auto address = at == std::string::npos ? net::Address{} : net::Address::fromString(part.substr(at + 1));
    if (!address) {
      std::cerr << "bad peer: " << part << std::endl;
      return 2;
    }
    options.peers[std::stoull(part.substr(0, at))] = address;
  }
  if (options.peers.empty()) {
    std::cerr << "usage: meta_bench --peers id=host:port,... [--ops N] [--concurrency 1,32,256]" << std::endl;
    return 2;
  }
  folly::CPUThreadPoolExecutor executor(4);
  return folly::coro::blockingWait(co_withExecutor(&executor, bench(std::move(options))));
}
