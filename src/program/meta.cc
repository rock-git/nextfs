// The metadata server of one replica: meta --config meta.toml [--bootstrap | --join].
// Exit status: 0 after SIGTERM or SIGINT, 1 when it has to be restarted, 2 when it cannot start.

#include <csignal>
#include <folly/init/Init.h>
#include <gflags/gflags.h>
#include <iostream>
#include <thread>

#include "common/net/ib/IBDevice.h"
#include "common/utils/SysResource.h"
#include "common/utils/Toml.hpp"
#include "meta/server/MetaServer.h"

DEFINE_string(config, "", "path of meta.toml");
DEFINE_bool(bootstrap, false, "first start of a new cluster, once on every initial replica");
DEFINE_bool(join, false, "join an existing cluster under a new node id");

using namespace nextfs;
using meta::MetaServer;

namespace {

// Throws on anything wrong: a server must not run on a guessed setting.
template <class T>
T require(const toml::table &table, std::string_view key) {
  const auto value = table[key].value<T>();
  if (!value) throw std::runtime_error(fmt::format("missing or invalid '{}'", key));
  return *value;
}

template <class T>
T number(const toml::table &table, std::string_view key, std::int64_t min, std::int64_t max) {
  const auto value = require<std::int64_t>(table, key);
  if (value < min || value > max) throw std::runtime_error(fmt::format("'{}' is out of range", key));
  return static_cast<T>(value);
}

net::Address::Type networkType(std::string_view name) {
  if (name == "TCP") return net::Address::TCP;
  if (name == "RDMA") return net::Address::RDMA;
  if (name == "IPoIB") return net::Address::IPoIB;
  if (name == "LOCAL") return net::Address::LOCAL;
  throw std::runtime_error(fmt::format("unknown network_type '{}'", name));
}

std::map<raft::NodeId, net::Address> peers(const toml::table &table, std::string_view key, net::Address::Type type) {
  const auto *section = table[key].as_table();
  if (!section) throw std::runtime_error(fmt::format("missing [{}]", key));
  // LOCAL only picks the interface to listen on; the addresses are plain TCP.
  if (type == net::Address::LOCAL) type = net::Address::TCP;
  std::map<raft::NodeId, net::Address> out;
  for (const auto &[name, value] : *section) {
    std::size_t used = 0;
    auto id = std::stoul(std::string(name.str()), &used);
    if (used != name.str().size() || id > UINT32_MAX) id = 0;
    const auto text = value.value<std::string>();
    const auto address = text ? net::Address::fromString(*text, type) : net::Address{};
    if (!id || !address.ip || !address.port) {
      throw std::runtime_error(fmt::format("invalid address in [{}]: {}", key, name.str()));
    }
    out[static_cast<raft::NodeId>(id)] = address;
  }
  return out;
}

MetaServer::Options load(const std::string &path) {
  const toml::table table = toml::parse_file(path);
  MetaServer::Options options;
  options.node = number<raft::NodeId>(table, "node", 1, UINT32_MAX);
  options.data = require<std::string>(table, "data");
  options.networkType = networkType(table["network_type"].value_or(std::string_view("TCP")));
  options.raftPeers = peers(table, "raft_peers", options.networkType);
  options.clientPeers = peers(table, "client_peers", options.networkType);
  options.readCommitted = table["read_committed"].value_or(false);
  // The ports must agree with what the others are told to connect to.
  for (const auto &[key, map] : {std::pair{"raft_listen", &options.raftPeers},
                                 std::pair{"client_listen", &options.clientPeers}}) {
    const auto port = number<std::uint16_t>(table, key, 1, 65535);
    if (!map->contains(options.node) || map->at(options.node).port != port) {
      throw std::runtime_error(fmt::format("'{}' differs from the port of this node in the peers", key));
    }
  }
  if (table.contains("session_lease")) {
    // Shorter than the record lifetime of 300 s, a client still retrying would find its session gone.
    options.loop.sessionLease = std::chrono::seconds(number<int>(table, "session_lease", 300, 86400));
  }
  if (const auto *admin = table["admin"].as_table()) {
    if (admin->contains("listen")) options.adminPort = number<std::uint16_t>(*admin, "listen", 1, 65535);
    options.adminNetworkType = networkType((*admin)["network_type"].value_or(std::string_view("LOCAL")));
  }
  return options;
}

}  // namespace

int main(int argc, char *argv[]) {
  // Blocked before any thread starts, so that only the waiting thread gets them.
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGTERM);
  sigaddset(&signals, SIGINT);
  pthread_sigmask(SIG_BLOCK, &signals, nullptr);
  // folly is built without gflags, so it cannot parse ours.
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  folly::Init init(&argc, &argv, folly::InitOptions{}.useGFlags(false));

  if (FLAGS_config.empty() || (FLAGS_bootstrap && FLAGS_join) || argc != 1) {
    std::cerr << "usage: meta --config meta.toml [--bootstrap | --join]" << std::endl;
    return 2;
  }
  MetaServer::Options options;
  try {
    options = load(FLAGS_config);
  } catch (const std::exception &e) {
    std::cerr << FLAGS_config << ": " << e.what() << std::endl;
    return 2;
  }
  if (auto r = SysResource::increaseProcessFDLimit(524288); r.hasError()) {
    std::cerr << "cannot raise the file limit: " << r.error().describe() << std::endl;
  }
  if (options.networkType == net::Address::RDMA || options.adminNetworkType == net::Address::RDMA) {
    if (auto r = net::IBManager::start(net::IBConfig{}); r.hasError()) {
      std::cerr << "cannot start RDMA: " << r.error().describe() << std::endl;
      return 2;
    }
  }

  // Never destroyed before the process ends: the signal thread refers to it.
  static MetaServer *server = new MetaServer(std::move(options));
  std::thread([signals] {
    int signal = 0;
    if (sigwait(&signals, &signal) == 0) server->stop();
  }).detach();

  const auto start = FLAGS_bootstrap ? MetaServer::Start::kBootstrap
                     : FLAGS_join    ? MetaServer::Start::kJoin
                                     : MetaServer::Start::kNormal;
  const auto code = server->run(start);
  if (code.hasError()) {
    std::cerr << "meta: " << code.error().describe() << std::endl;
    return 2;
  }
  net::IBManager::stop();
  return *code;
}
