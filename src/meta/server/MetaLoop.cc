#include "meta/server/MetaLoop.h"

#include <cstdio>
#include <ctime>
#include <random>
#include <utility>

#include <unistd.h>

#include "meta/core/Changelog.h"

namespace nextfs::meta {
namespace {

constexpr auto kSlowRound = std::chrono::milliseconds(500);
constexpr std::size_t kExpiryBatch = 1000;

std::uint64_t ticksIn(std::chrono::milliseconds span, std::chrono::milliseconds tick) {
  return std::max<std::uint64_t>(1, span / tick);
}

}  // namespace

MetaLoop::MetaLoop(raft::NodeId id, Options options, std::shared_ptr<raft::RaftLogStorage> storage,
                   raft::MessageBus *bus, Flush flush)
    : id_(id),
      options_(std::move(options)),
      flush_(std::move(flush)),
      machine_(std::make_shared<MetaStateMachine>(options_.core)),
      leases_(ticksIn(options_.sessionLease, options_.tick)) {
  writer_ = std::make_shared<raft::LogWriter>(
      std::move(storage), [this](std::uint64_t epoch, raft::LogIndex index) { push(Durable{epoch, index}); },
      [this](bool received, bool ok) { push(Adopted{received, ok}); });
  const auto snapshot = writer_->load_snapshot();
  const std::uint64_t size = snapshot.ok() && snapshot.value() ? snapshot.value()->size : 0;
  node_ = std::make_unique<raft::RaftNode>(id_, options_.raft, writer_, machine_, bus);
  node_->set_manual_apply();
  saver_ = std::make_unique<SnapshotSaver>(options_.snapshot, size,
                                           id_ * 2654435761u + static_cast<std::uint64_t>(::getpid()));
  publish();  // peers may ask before the loop runs
}

raft::Result<void> MetaLoop::initialize(raft::Membership membership) {
  return node_->initialize(std::move(membership));
}

void MetaLoop::push(Event event) {
  {
    std::lock_guard lock(mutex_);
    events_.push_back(std::move(event));
  }
  wake_.notify_one();
}

bool MetaLoop::deliver(raft::Envelope message) {
  {
    std::lock_guard lock(mutex_);
    if (events_.size() >= kPeerQueue) return false;
    events_.push_back(std::move(message));
  }
  wake_.notify_one();
  return true;
}

void MetaLoop::post(Post fn) {
  {
    std::lock_guard lock(mutex_);
    if (stopping_) return;
    events_.push_back(std::move(fn));
  }
  wake_.notify_one();
}

MetaLoop::Info MetaLoop::info() const {
  std::lock_guard lock(mutex_);
  return info_;
}

void MetaLoop::submit(Request request, Done done) {
  raft::Error refused = raft::Error::Busy;
  {
    std::lock_guard lock(mutex_);
    if (stopping_) {
      refused = raft::Error::NotLeader;
    } else if (clients_.size() < options_.clientQueue) {
      clients_.push_back({std::move(request), std::move(done)});
      refused = raft::Error::Ok;
    }
  }
  if (refused == raft::Error::Ok) {
    wake_.notify_one();
  } else {
    done(refused);
  }
}

void MetaLoop::stop() {
  {
    std::lock_guard lock(mutex_);
    stopping_ = true;
  }
  wake_.notify_one();
}

bool MetaLoop::mayServe() const {
  // Past the uncommitted limit reads stop too: the leader has most likely lost its followers.
  return node_->ready() && !node_->leader_transfer_active() &&
         node_->uncommitted_bytes() <= options_.maxUncommittedBytes && machine_->core().cluster() != 0;
}

int MetaLoop::run() {
  nextTick_ = std::chrono::steady_clock::now() + options_.tick;
  for (;;) {
    {
      std::unique_lock lock(mutex_);
      const bool follower = node_->role() != raft::Role::Leader;
      const bool serving = mayServe();
      if (!replayBehind_) {
        wake_.wait_until(lock, nextTick_, [&] {
          return stopping_ || !events_.empty() || (!clients_.empty() && (follower || serving));
        });
      }
      if (stopping_) break;
    }
    round();
    if (broken_ || node_->failed()) break;
  }

  const int code = broken_ || node_->failed() ? 1 : 0;
  std::deque<Client> clients;
  std::deque<Event> events;  // destroyed unrun, which tells whoever posted them
  {
    std::lock_guard lock(mutex_);
    stopping_ = true;
    clients.swap(clients_);
    events.swap(events_);
  }
  for (auto &client : clients) client.done(raft::Error::NotLeader);
  for (auto &waiting : waiting_) waiting.done(raft::Error::NotLeader);
  waiting_.clear();
  return code;
}

void MetaLoop::round() {
  const auto started = std::chrono::steady_clock::now();
  // Raft messages go first; a client request runs only when there are none.
  do {
    std::unique_lock lock(mutex_);
    if (!events_.empty()) {
      Event event = std::move(events_.front());
      events_.pop_front();
      lock.unlock();
      handle(std::move(event));
    } else if (!clients_.empty() && (node_->role() != raft::Role::Leader || mayServe())) {
      Client client = std::move(clients_.front());
      clients_.pop_front();
      lock.unlock();
      serve(std::move(client));
    } else {
      break;
    }
    settle();
  } while (!broken_ && !node_->failed() && std::chrono::steady_clock::now() - started < options_.roundBudget);
  if (broken_ || node_->failed()) return;

  // A missed tick is not made up, so a stall does not turn into an election.
  if (const auto now = std::chrono::steady_clock::now(); now >= nextTick_) {
    nextTick_ = now + options_.tick;
    tick();
  }
  replayBehind_ = node_->apply_committed(std::chrono::steady_clock::now() + options_.roundBudget);
  settle();
  saver_->poll(*node_, *machine_);
  if (flush_) flush_();
  publish();

  if (const auto took = std::chrono::steady_clock::now() - started; took > kSlowRound) {
    std::fprintf(stderr, "meta: slow loop round: %lld ms\n",
                 static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(took).count()));
  }
}

void MetaLoop::handle(Event event) {
  if (auto *message = std::get_if<raft::Envelope>(&event)) {
    node_->on_message(*message);
  } else if (const auto *durable = std::get_if<Durable>(&event)) {
    node_->on_durable(durable->epoch, durable->index);
  } else if (const auto *adopted = std::get_if<Adopted>(&event)) {
    node_->on_snapshot_adopted(adopted->received, adopted->ok);
  } else {
    std::get<Post>(event)(*node_, machine_->core());
  }
}

void MetaLoop::execute(const std::function<void(MetaCore &)> &change) {
  machine_->syncVersion(*node_);
  MetaCore &core = machine_->core();
  change(core);
  auto lines = core.takeLog();
  raft::LogIndex index = core.version() - lines.size();
  for (auto &line : lines) {
    machine_->executed({node_->term(), id_, ++index});
    const auto written = node_->write(std::move(line));
    if (!written.ok() || *written != index) {
      std::fprintf(stderr, "meta: executed entry %llu could not be logged\n",
                   static_cast<unsigned long long>(index));
      broken_ = true;
      return;
    }
  }
}

void MetaLoop::followTerm() {
  if (node_->term() == leasesTerm_) return;
  leases_.clear();
  leasesTerm_ = node_->term();
}

void MetaLoop::serve(Client client) {
  if (node_->role() != raft::Role::Leader) {
    client.done(raft::Error::NotLeader);
    return;
  }
  followTerm();
  Release release = Release::kNow;
  execute([&](MetaCore &core) { release = client.request(core, leases_); });
  if (broken_) {
    client.done(raft::Error::NotLeader);
  } else if (release == Release::kNow) {
    client.done(raft::Error::Ok);
  } else {
    waiting_.push_back({node_->last_log_index(), node_->term(), std::move(client.done)});
  }
}

void MetaLoop::tick() {
  node_->tick();
  if (node_->failed()) return;
  // The namespace's own periodic work. A leader's share goes into the log like any write.
  Context ctx;
  ctx.ts = static_cast<std::uint32_t>(std::time(nullptr));
  if (mayServe()) {
    followTerm();
    leases_.tick();
    const bool sweep = ++ticksSinceExpiry_ >= ticksIn(std::chrono::seconds(1), options_.tick);
    if (sweep) ticksSinceExpiry_ = 0;
    execute([&](MetaCore &core) {
      core.freeInodes(ctx.ts);
      core.updateChecksum(ctx.ts, true);
      if (!sweep) return;
      for (const auto id : leases_.expired(core.sessions(), kExpiryBatch)) {
        (void)core.closeSession(ctx, id);
        leases_.forget(id);
      }
    });
    return;
  }
  machine_->core().updateChecksum(ctx.ts, false);
  // The first leader names the cluster, once it has seen every voter (section 9.2).
  if (node_->ready() && machine_->core().cluster() == 0 && node_->voters_matched(node_->last_log_index())) {
    std::random_device random;
    const auto cluster = (std::uint64_t{random()} << 32 | random()) | 1;
    execute([&](MetaCore &core) { (void)core.setCluster(ctx, cluster); });
  }
}

std::uint64_t MetaLoop::knownCluster() const {
  if (const auto cluster = machine_->core().cluster()) return cluster;
  if (info_.cluster) return info_.cluster;  // seen once is enough; only this thread writes info_
  // Until there is a cluster the log holds next to nothing, so looking through it every round is cheap.
  for (const auto &entry : node_->log()) {
    if (const auto cluster = clusterOfLine(entry.data)) return cluster;
  }
  return 0;
}

void MetaLoop::publish() {
  const auto &membership = node_->membership();
  Info info{node_->role(),  node_->term(),       node_->current_leader().value_or(0),
            knownCluster(), membership.voters(), membership.learners()};
  std::lock_guard lock(mutex_);
  if (info_ != info) info_ = std::move(info);
}

void MetaLoop::settle() {
  const bool leader = node_->role() == raft::Role::Leader;
  while (!waiting_.empty()) {
    Waiting &front = waiting_.front();
    raft::Error result = raft::Error::NotLeader;
    if (leader && front.term == node_->term()) {
      if (front.index > node_->last_applied()) return;
      result = raft::Error::Ok;
    }
    front.done(result);
    waiting_.pop_front();
  }
}

}  // namespace nextfs::meta
