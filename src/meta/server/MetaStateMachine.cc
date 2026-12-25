#include "meta/server/MetaStateMachine.h"

#include <cstdio>
#include <cstdlib>
#include <sstream>

namespace nextfs::meta {
namespace {

std::string str(const raft::LogId &id) {
  std::ostringstream out;
  out << id.term << '/' << id.node << '@' << id.index;
  return out.str();
}

raft::Result<void> diverged() { return raft::Result<void>::failure(raft::Error::Storage); }

}  // namespace

MetaStateMachine::MetaStateMachine(Config config)
    : config_(config),
      core_(std::make_unique<MetaCore>(config)) {}

raft::Result<void> MetaStateMachine::apply(const raft::LogEntry &entry) {
  const auto index = entry.id.index;
  if (index > core_->version()) {
    if (entry.kind != raft::EntryKind::Application) {
      core_->skip();
    } else if (const auto st = core_->replay(index, entry.data); st != kOk) {
      std::fprintf(stderr, "meta: replay of %s failed with status %d\n", str(entry.id).c_str(),
                   static_cast<int>(st));
      return diverged();
    }
  } else if (!executed_.empty() && executed_.front() == entry.id) {
    executed_.pop_front();
  } else {
    std::fprintf(stderr, "meta: memory holds %s where %s committed\n",
                 executed_.empty() ? "an unknown entry" : str(executed_.front()).c_str(), str(entry.id).c_str());
    return diverged();
  }
  applied_ = index;
  appliedBytes_ += entry.data.size();
  return raft::Result<void>::success();
}

raft::Result<void> MetaStateMachine::install_snapshot(const raft::SnapshotMeta &meta, std::string_view data) {
  // Free the old namespace first, so the two are never held at once.
  core_.reset();
  executed_.clear();
  core_ = MetaCore::load(data, config_);
  if (!core_ || core_->version() != meta.last_included.index) {
    std::fprintf(stderr, "meta: cannot load the snapshot at %s\n", str(meta.last_included).c_str());
    core_ = std::make_unique<MetaCore>(config_);
    return diverged();
  }
  applied_ = meta.last_included.index;
  return raft::Result<void>::success();
}

void MetaStateMachine::syncVersion(const raft::RaftNode &node) {
  while (core_->version() < node.last_log_index()) {
    const auto id = node.log_id(core_->version() + 1);
    if (!id) std::abort();  // entries this leader has not applied are all in the log
    core_->skip();
    executed_.push_back(*id);
  }
}

std::optional<raft::LogId> MetaStateMachine::lastExecuted(const raft::RaftNode &node) const {
  // On a deposed leader the log may already hold another entry at that index, so memory is asked first.
  if (!executed_.empty()) return executed_.back();
  return node.log_id(core_->version());
}

}  // namespace nextfs::meta
