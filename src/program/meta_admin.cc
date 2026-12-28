// Administration of a metadata cluster (section 10 of docs/meta-server-design.md). The admin port listens on
// loopback by default, so run it on the machine of the replica.
//
//   meta_admin --address 127.0.0.1:9902 status [--checksum]
//   meta_admin --address ... add-learner 4
//   meta_admin --address ... change-members 1,3,4
//   meta_admin --address ... transfer-leader 3

#include <algorithm>
#include <chrono>
#include <folly/coro/BlockingWait.h>
#include <folly/init/Init.h>
#include <folly/logging/LoggerDB.h>
#include <gflags/gflags.h>
#include <iostream>
#include <sstream>
#include <thread>

#include "common/net/Client.h"
#include "meta/rpc/Service.h"
#include "raft/Error.h"
#include "raft/Types.h"

DEFINE_string(address, "127.0.0.1:9902", "admin address of a replica");
DEFINE_bool(checksum, false, "status: also the root checksum, which holds up the replica's main loop");
DEFINE_uint32(wait, 600, "seconds to wait for a membership change or a transfer");

using namespace nextfs;
using namespace nextfs::meta;
using namespace std::chrono_literals;

namespace {

constexpr const char *kUsage =
    "usage: meta_admin [--address host:port] status [--checksum] | add-learner N | change-members N,... | "
    "transfer-leader N";

std::string join(const std::vector<std::uint64_t> &ids) { return fmt::format("{}", fmt::join(ids, ",")); }

std::vector<std::uint64_t> ids(const std::string &text) {
  std::vector<std::uint64_t> out;
  std::istringstream in(text);
  for (std::string part; std::getline(in, part, ',');) {
    std::size_t used = 0;
    const auto id = std::stoull(part, &used);
    if (used != part.size() || !id) throw std::invalid_argument("bad node id: " + part);
    out.push_back(id);
  }
  if (out.empty()) throw std::invalid_argument("no node id");
  std::sort(out.begin(), out.end());
  return out;
}

template <class T>
T unwrap(Result<T> result) {
  if (result.hasError()) throw std::runtime_error(result.error().describe());
  return std::move(*result);
}

void print(const rpc::AdminStatusRsp &s) {
  std::cout << "node:     " << s.info.node << "\n"
            << "role:     " << static_cast<raft::Role>(s.info.role) << "\n"
            << "term:     " << s.term << "\n"
            << "leader:   " << s.info.leader << "\n"
            << "cluster:  " << s.info.cluster << "\n"
            << "voters:   " << join(s.info.voters) << (s.joint ? " (changing)" : "") << "\n"
            << "learners: " << join(s.info.learners) << "\n"
            << "log:      " << s.lastLog << ", committed " << s.commit << ", applied " << s.applied << "\n"
            << "sessions: " << s.sessions << std::endl;
  if (FLAGS_checksum) std::cout << "checksum: " << s.checksum << std::endl;
}

int run(serde::ClientContext ctx, const std::string &command, const std::string &argument) {
  net::UserRequestOptions options;
  options.timeout = Duration{30s};
  const auto status = [&](bool checksum) {
    rpc::StatusReq req;
    req.checksum = checksum;
    return unwrap(folly::coro::blockingWait(rpc::MetaAdminRpc<>::status(ctx, req, &options)));
  };
  if (command == "status") {
    print(status(FLAGS_checksum));
    return 0;
  }

  // Accepted or not comes back at once; then wait for it to finish.
  rpc::ActionRsp rsp;
  std::vector<std::uint64_t> target = ids(argument);
  if (command == "add-learner" && target.size() == 1) {
    rpc::NodeReq req;
    req.node = target[0];
    rsp = unwrap(folly::coro::blockingWait(rpc::MetaAdminRpc<>::addLearner(ctx, req, &options)));
  } else if (command == "change-members") {
    rpc::MembersReq req;
    req.voters = target;
    rsp = unwrap(folly::coro::blockingWait(rpc::MetaAdminRpc<>::changeMembers(ctx, req, &options)));
  } else if (command == "transfer-leader" && target.size() == 1) {
    rpc::NodeReq req;
    req.node = target[0];
    rsp = unwrap(folly::coro::blockingWait(rpc::MetaAdminRpc<>::transferLeader(ctx, req, &options)));
  } else {
    std::cerr << kUsage << std::endl;
    return 2;
  }
  if (const auto error = static_cast<raft::Error>(rsp.error); error != raft::Error::Ok) {
    std::cerr << "refused: " << raft::to_string(error);
    if (error == raft::Error::NotLeader && rsp.leader) std::cerr << "; the leader is node " << rsp.leader;
    std::cerr << std::endl;
    return 1;
  }

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(FLAGS_wait);
  while (std::chrono::steady_clock::now() < deadline) {
    const auto now = status(false);
    bool done = false;
    if (command == "add-learner") {
      done = now.commit >= rsp.index &&
             std::find(now.info.learners.begin(), now.info.learners.end(), target[0]) != now.info.learners.end();
    } else if (command == "change-members") {
      done = !now.joint && now.commit >= rsp.index && now.info.voters == target;
    } else {
      done = now.info.leader == target[0];
      if (!done && static_cast<raft::Error>(now.transfer) == raft::Error::TransferFailed) {
        std::cerr << "the transfer failed" << std::endl;
        return 1;
      }
    }
    if (done) {
      std::cout << "done" << std::endl;
      return 0;
    }
    std::this_thread::sleep_for(200ms);
  }
  std::cerr << "not finished after " << FLAGS_wait << " s; check status" << std::endl;
  return 1;
}

}  // namespace

int main(int argc, char *argv[]) {
  // folly is built without gflags, so it cannot parse ours.
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  folly::Init init(&argc, &argv, folly::InitOptions{}.useGFlags(false));
  folly::LoggerDB::get().setLevel("", folly::LogLevel::ERR);
  const std::string command = argc > 1 ? argv[1] : "";
  const bool isStatus = command == "status";
  if (argc != (isStatus ? 2 : 3)) {
    std::cerr << kUsage << std::endl;
    return 2;
  }
  const auto address = net::Address::fromString(FLAGS_address);
  if (!address) {
    std::cerr << "bad address: " << FLAGS_address << std::endl;
    return 2;
  }
  net::Client::Config config;
  net::Client client{config, "Admin"};
  if (auto r = client.start("Admin"); r.hasError()) {
    std::cerr << r.error().describe() << std::endl;
    return 1;
  }
  int code = 1;
  try {
    code = run(client.serdeCtx(address), command, isStatus ? "1" : argv[2]);
  } catch (const std::exception &e) {
    std::cerr << e.what() << std::endl;
  }
  client.stopAndJoin();
  return code;
}
