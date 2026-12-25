// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright 2026 easyraft contributors

#pragma once

#include "raft/Raft.h"

#include <atomic>
#include <deque>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <utility>
#include <vector>

#include <unistd.h>

namespace nextfs::raft {
namespace test {

enum class StorageMode {
  Memory,
  File,
};

// What the owner of a node does to take a snapshot: write the applied state
// and hand it over. `Rejected` when nothing new has been applied.
template <typename Node>
Result<void> take_snapshot(Node& node, const MemoryStateMachine& machine) {
  const std::optional<LogId> applied = node.log_id(machine.last_applied());
  if (!applied) {
    return Result<void>::failure(Error::Rejected);
  }
  Result<SnapshotFile> file = node.begin_snapshot(*applied);
  if (!file.ok()) {
    return Result<void>::failure(file.error());
  }
  const std::string bytes = machine.build_snapshot().value();
  if (::write(file.value().file.get(), bytes.data(), bytes.size()) != static_cast<ssize_t>(bytes.size())) {
    node.abort_snapshot();
    return Result<void>::failure(Error::Storage);
  }
  return node.finish_snapshot(file.value().meta);
}

// A snapshot with its bytes in memory, for tests that look at both.
struct Snapshot {
  SnapshotMeta meta{};
  std::string data;
};

// Writes the image the way this node would and adopts it.
inline Result<void> save_snapshot(RaftLogStorage& storage, const Snapshot& snapshot) {
  const Result<UniqueFd> file = storage.create_snapshot();
  if (!file.ok() || ::write(file.value().get(), snapshot.data.data(), snapshot.data.size()) !=
                        static_cast<ssize_t>(snapshot.data.size())) {
    return Result<void>::failure(Error::Storage);
  }
  return storage.adopt_snapshot({snapshot.meta, snapshot.data.size()}, false);
}

inline Result<std::optional<Snapshot>> load_snapshot(RaftLogStorage& storage) {
  using Loaded = Result<std::optional<Snapshot>>;
  const auto info = storage.load_snapshot();
  if (!info.ok()) {
    return Loaded::failure(info.error());
  }
  if (!info.value()) {
    return Loaded::success(std::nullopt);
  }
  const Result<UniqueFd> file = storage.open_snapshot(info.value()->meta.last_included.index);
  Snapshot snapshot{info.value()->meta, std::string(info.value()->size, '\0')};
  if (!file.ok() || ::pread(file.value().get(), snapshot.data.data(), snapshot.data.size(), 0) !=
                        static_cast<ssize_t>(snapshot.data.size())) {
    return Loaded::failure(Error::Storage);
  }
  return Loaded::success(std::move(snapshot));
}

// Forwards to a memory storage, for tests that override a few calls.
class ForwardingStorage : public RaftLogStorage {
 public:
  Result<void> save_vote(const Vote& vote) override { return inner_.save_vote(vote); }
  Result<std::optional<Vote>> load_vote() override { return inner_.load_vote(); }
  Result<void> save_membership(const Membership& membership) override {
    return inner_.save_membership(membership);
  }
  Result<std::optional<Membership>> load_membership() override { return inner_.load_membership(); }
  Result<UniqueFd> create_snapshot() override { return inner_.create_snapshot(); }
  Result<UniqueFd> pending_snapshot() override { return inner_.pending_snapshot(); }
  void discard_snapshot() override { inner_.discard_snapshot(); }
  Result<void> write_snapshot_chunk(std::uint64_t offset, std::string_view data) override {
    return inner_.write_snapshot_chunk(offset, data);
  }
  Result<void> adopt_snapshot(const SnapshotInfo& info, bool received) override {
    return inner_.adopt_snapshot(info, received);
  }
  Result<std::optional<SnapshotInfo>> load_snapshot() override { return inner_.load_snapshot(); }
  Result<UniqueFd> open_snapshot(LogIndex index) override { return inner_.open_snapshot(index); }
  Result<void> purge_through(LogIndex index) override { return inner_.purge_through(index); }
  Result<void> reset_log(const LogId& prev) override { return inner_.reset_log(prev); }
  Result<LogId> log_start() override { return inner_.log_start(); }
  Result<void> append(const std::vector<LogEntry>& entries) override { return inner_.append(entries); }
  Result<void> truncate_from(LogIndex index) override { return inner_.truncate_from(index); }
  Result<std::vector<LogEntry>> read(LogIndex from, LogIndex to) override { return inner_.read(from, to); }

  const std::vector<LogEntry>& persisted_log() const { return inner_.persisted_log(); }

 protected:
  MemoryLogStorage inner_;
};

// Deterministic in-process network. send() only queues; Cluster::tick() drains
// in FIFO order after every node has observed the same tick.
class Cluster {
 public:
  Cluster(std::vector<NodeId> ids,
          Config config,
          bool stagger_timeouts,
          StorageMode storage_mode = StorageMode::Memory,
          std::vector<NodeId> learners = {},
          Quorum quorum = {})
      : ids_(std::move(ids)), storage_mode_(storage_mode) {
    if (ids_.empty()) {
      throw std::invalid_argument("cluster needs at least one node");
    }
    if (storage_mode_ == StorageMode::File) {
      static std::atomic<std::uint64_t> seq{0};
      root_ = std::filesystem::temp_directory_path() /
              ("raft-" + std::to_string(::getpid()) + "-" + std::to_string(seq.fetch_add(1)));
      std::filesystem::create_directories(root_);
    }
    for (std::size_t i = 0; i < ids_.size(); ++i) {
      const NodeId id = ids_[i];
      Config node_config = config.normalized();
      if (stagger_timeouts) {
        const int timeout = node_config.election_timeout_min + static_cast<int>(i) * 4;
        node_config.election_timeout_min = timeout;
        node_config.election_timeout_max = timeout;
      }
      configs_.emplace(id, node_config);
      if (storage_mode_ == StorageMode::File) {
        const std::filesystem::path dir = root_ / std::to_string(id);
        data_dirs_.emplace(id, dir);
        stores_.emplace(id, std::make_shared<FileLogStorage>(dir));
      } else {
        stores_.emplace(id, std::make_shared<MemoryLogStorage>());
      }
      machines_.emplace(id, std::make_shared<MemoryStateMachine>());
      running_.emplace(id, true);
      nodes_.emplace(id, std::make_unique<RaftNode>(id, node_config, stores_.at(id), machines_.at(id), &bus_));
      bus_.bind(id, [this, id](const Envelope& message) {
        if (!running_.at(id)) {
          return;
        }
        nodes_.at(id)->on_message(message);
      });
    }
    const Membership membership{ids_, std::move(learners), quorum};
    for (NodeId id : ids_) {
      const Result<void> started = nodes_.at(id)->initialize(membership);
      if (!started.ok()) {
        throw std::runtime_error("initialize failed");
      }
    }
  }

  ~Cluster() {
    nodes_.clear();
    stores_.clear();
    if (!root_.empty()) {
      std::error_code ec;
      std::filesystem::remove_all(root_, ec);
    }
  }

  void tick() {
    for (NodeId id : ids_) {
      if (running_.at(id)) {
        nodes_.at(id)->tick();
      }
    }
    bus_.drain([this](const Envelope& message) { return allow(message); });
  }

  void tick_n(int ticks) {
    for (int i = 0; i < ticks; ++i) {
      tick();
    }
  }

  template <typename Pred>
  bool until(Pred pred, int max_ticks) {
    if (pred()) {
      return true;
    }
    for (int i = 0; i < max_ticks; ++i) {
      tick();
      if (pred()) {
        return true;
      }
    }
    return false;
  }

  void isolate(NodeId id) {
    std::set<NodeId> alone{id};
    std::set<NodeId> rest;
    for (NodeId other : ids_) {
      if (other != id) {
        rest.insert(other);
      }
    }
    groups_ = {std::move(alone), std::move(rest)};
  }

  void partition(std::vector<std::set<NodeId>> groups) { groups_ = std::move(groups); }

  void heal() { groups_.clear(); }

  // Start a process that is not yet a voter. It is initialized with the first
  // config of an existing node so it can accept the log prefix, and it does
  // not campaign until a membership entry adds it.
  void add_node(NodeId id) {
    if (id == 0 || nodes_.find(id) != nodes_.end()) {
      throw std::invalid_argument("cannot add node");
    }
    Config node_config = configs_.at(ids_.front());
    node_config.election_timeout_min = 40;
    node_config.election_timeout_max = 40;
    node_config = node_config.normalized();
    const Membership& current = nodes_.at(ids_.front())->membership();
    if (current.configs().empty()) {
      throw std::logic_error("cluster has no membership");
    }
    const Membership seed{current.configs().front(), current.learners(), current.config_quorum(0)};

    configs_.emplace(id, node_config);
    if (storage_mode_ == StorageMode::File) {
      const std::filesystem::path dir = root_ / std::to_string(id);
      std::filesystem::create_directories(dir);
      data_dirs_.emplace(id, dir);
      stores_.emplace(id, std::make_shared<FileLogStorage>(dir));
    } else {
      stores_.emplace(id, std::make_shared<MemoryLogStorage>());
    }
    machines_.emplace(id, std::make_shared<MemoryStateMachine>());
    running_.emplace(id, true);
    nodes_.emplace(
        id, std::make_unique<RaftNode>(id, node_config, stores_.at(id), machines_.at(id), &bus_));
    bus_.bind(id, [this, id](const Envelope& message) {
      if (!running_.at(id)) {
        return;
      }
      nodes_.at(id)->on_message(message);
    });
    const Result<void> started = nodes_.at(id)->initialize(seed);
    if (!started.ok()) {
      throw std::runtime_error("add_node initialize failed");
    }
    ids_.push_back(id);
  }

  std::size_t entries_sent() const { return bus_.entries_sent(); }

  void drop_append_responses(bool drop) { drop_append_responses_ = drop; }

  // Park AppendEntries responses instead of delivering them. `release` puts
  // the parked responses at the front of the queue in reverse arrival order,
  // so the next tick handles them before anything queued afterward.
  void hold_append_responses(bool hold) { bus_.hold_append_responses(hold); }
  void release_held_append_responses_reversed() { bus_.release_held_reversed(); }

  void stop(NodeId id) { running_.at(id) = false; }

  void start(NodeId id) { running_.at(id) = true; }

  void restart(NodeId id) {
    bus_.discard(id);
    nodes_.at(id).reset();
    machines_.at(id) = std::make_shared<MemoryStateMachine>();
    if (storage_mode_ == StorageMode::File) {
      // Close the previous files, then load the same directory again.
      stores_.at(id).reset();
      stores_.at(id) = std::make_shared<FileLogStorage>(data_dirs_.at(id));
    }
    nodes_.at(id) =
        std::make_unique<RaftNode>(id, configs_.at(id), stores_.at(id), machines_.at(id), &bus_);
    running_.at(id) = true;
  }

  Result<void> snapshot(NodeId id) { return take_snapshot(node(id), machine(id)); }

  RaftNode& node(NodeId id) { return *nodes_.at(id); }
  const RaftNode& node(NodeId id) const { return *nodes_.at(id); }
  MemoryLogStorage& storage(NodeId id) {
    auto* memory = dynamic_cast<MemoryLogStorage*>(stores_.at(id).get());
    if (memory == nullptr) {
      throw std::logic_error("cluster is not using memory storage");
    }
    return *memory;
  }
  const std::filesystem::path& data_directory(NodeId id) const { return data_dirs_.at(id); }
  MemoryStateMachine& machine(NodeId id) { return *machines_.at(id); }

  std::vector<NodeId> leaders() const {
    std::vector<NodeId> found;
    for (NodeId id : ids_) {
      if (running_.at(id) && nodes_.at(id)->role() == Role::Leader) {
        found.push_back(id);
      }
    }
    return found;
  }

  bool agreed_on(NodeId leader) const {
    if (!running_.at(leader) || nodes_.at(leader)->role() != Role::Leader) {
      return false;
    }
    const Term term = nodes_.at(leader)->term();
    for (NodeId id : ids_) {
      if (!running_.at(id)) {
        continue;
      }
      const RaftNode& current = *nodes_.at(id);
      if (current.term() != term) {
        return false;
      }
      if (id == leader) {
        continue;
      }
      if (current.role() == Role::Leader || current.current_leader() != leader) {
        return false;
      }
    }
    return true;
  }

  bool log_contains(NodeId id, const std::string& data) const {
    for (const LogEntry& entry : nodes_.at(id)->log()) {
      if (entry.kind == EntryKind::Application && entry.data == data) {
        return true;
      }
    }
    return false;
  }

  std::string debug() const {
    std::ostringstream out;
    out << "leaders:";
    for (NodeId id : leaders()) {
      out << " " << id;
    }
    out << "\n";
    for (NodeId id : ids_) {
      out << nodes_.at(id)->debug();
      out << " applied=[";
      const auto& rows = machines_.at(id)->data();
      for (std::size_t i = 0; i < rows.size(); ++i) {
        if (i != 0) {
          out << ", ";
        }
        out << rows[i];
      }
      out << "] running=" << running_.at(id) << "\n";
    }
    return out.str();
  }

 private:
  class Bus final : public MessageBus {
   public:
    void bind(NodeId id, std::function<void(const Envelope&)> handler) { handlers_[id] = std::move(handler); }

    void send(const Envelope& message) override {
      if (const auto* append = std::get_if<AppendEntriesRequest>(&message.payload)) {
        entries_sent_ += append->entries.size();
      }
      Envelope loaded = message;
      if (load_chunk(loaded)) {
        queue_.push_back(std::move(loaded));
      }
    }

    std::size_t entries_sent() const { return entries_sent_; }

    void discard(NodeId id) {
      auto keep = [id](const Envelope& message) {
        return message.from != id && message.to != id;
      };
      std::deque<Envelope> kept;
      for (auto& message : queue_) {
        if (keep(message)) {
          kept.push_back(std::move(message));
        }
      }
      queue_ = std::move(kept);
      std::deque<Envelope> held_kept;
      for (auto& message : held_) {
        if (keep(message)) {
          held_kept.push_back(std::move(message));
        }
      }
      held_ = std::move(held_kept);
    }

    void hold_append_responses(bool hold) { hold_append_responses_ = hold; }

    void release_held_reversed() {
      while (!held_.empty()) {
        queue_.push_front(std::move(held_.back()));
        held_.pop_back();
      }
    }

    template <typename Allow>
    void drain(Allow allow) {
      int steps = 0;
      while (!queue_.empty()) {
        if (++steps > 100000) {
          throw std::runtime_error("in-process network did not quiesce");
        }
        Envelope message = std::move(queue_.front());
        queue_.pop_front();
        if (!allow(message)) {
          continue;
        }
        if (hold_append_responses_ &&
            std::holds_alternative<AppendEntriesResponse>(message.payload)) {
          held_.push_back(std::move(message));
          continue;
        }
        const auto handler = handlers_.find(message.to);
        if (handler == handlers_.end()) {
          continue;
        }
        handler->second(message);
      }
    }

   private:
    std::deque<Envelope> queue_;
    std::deque<Envelope> held_;
    std::size_t entries_sent_{0};
    bool hold_append_responses_{false};
    std::map<NodeId, std::function<void(const Envelope&)>> handlers_;
  };

  bool allow(const Envelope& message) const {
    if (drop_append_responses_ && std::holds_alternative<AppendEntriesResponse>(message.payload)) {
      return false;
    }
    if (groups_.empty()) {
      return true;
    }
    for (const std::set<NodeId>& group : groups_) {
      if (group.count(message.from) != 0 && group.count(message.to) != 0) {
        return true;
      }
    }
    return false;
  }

  Bus bus_;
  std::vector<NodeId> ids_;
  std::map<NodeId, Config> configs_;
  std::filesystem::path root_;
  StorageMode storage_mode_{StorageMode::Memory};
  std::map<NodeId, std::filesystem::path> data_dirs_;
  std::map<NodeId, std::shared_ptr<RaftLogStorage>> stores_;
  std::map<NodeId, std::shared_ptr<MemoryStateMachine>> machines_;
  std::map<NodeId, bool> running_;
  std::map<NodeId, std::unique_ptr<RaftNode>> nodes_;
  std::vector<std::set<NodeId>> groups_;
  bool drop_append_responses_{false};
};

inline Config fast_config(int timeout) {
  Config config;
  config.heartbeat_interval = 1;
  config.election_timeout_min = timeout;
  config.election_timeout_max = timeout;
  config.enable_pre_vote = true;
  // Compaction right up to the snapshot, so a follower behind it needs the image.
  config.log_retain_bytes = 0;
  return config;
}

}  // namespace test
}  // namespace nextfs::raft
