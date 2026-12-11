#pragma once

#include "durable-log.h"
#include "loop-mailbox.h"

namespace coworkerd {

// The control loop's end of the durable log (docs/durable-log-loop.md). The log will run on an event loop of its own.
// Until then both ends run on the control loop, but whatever passes here is already handled in a later turn: neither
// side may rely on an effect or an answer at once.
class DurableLogPort final: private kj::TaskSet::ErrorHandler {
public:
  // What the log reports to the node, each in a turn of the control loop.
  struct Events {
    // The log found the lease of `epoch` ended and has refused every record that waited under it.
    std::function<void(uint64_t epoch)> leaseEnded;
    // The log learned that another node owns the shard. Nothing of its epochs up to `through` is confirmed any more.
    std::function<void(const std::string& namespaceId, uint32_t shard, uint64_t through)> shardLost;
  };

  DurableLogPort(DurableLog::Settings settings, const ObjectStoreConfig& store, kj::Network& network, kj::Timer& timer,
      kj::LowLevelAsyncIoProvider& lowLevel, const MembershipView& membership, std::shared_ptr<NodeLease> lease,
      DurableLog::Hooks hooks, Events events);
  // From here on nothing is delivered in either direction. What is still sent is dropped with what it holds.
  ~DurableLogPort() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(DurableLogPort);

  // What is not yet behind this boundary.
  DurableLog& log() { return durableLog; }

  // Reads this node's own log and judges its files, before anything is served. The epoch is the one the node is
  // registered with.
  kj::Promise<void> start(uint64_t nodeEpoch);
  // The log's own tasks. Ends only when the log cannot go on, and the node must then end too.
  kj::Promise<void> run();
  // The node has registered a newer epoch. The log learns of it in the order of what it is told: after the shards that
  // went with the epoch before, and before anything is asked under this one.
  void setNodeEpoch(uint64_t epoch);

  // The node holds the shard no longer; `shardEpoch` is the epoch that ended (DurableLog::shardGone). Before anybody
  // else can see it, the log has to refuse already: by the lease, by its own fence or because it has stopped.
  void shardGone(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch, const std::string& reason,
      uint32_t droppedAlarms);

  // A heartbeat of the current epoch settled: confirmations that waited for it are judged again.
  void leaseSettled() { heartbeatSettled.raise(); }

private:
  void taskFailed(kj::Exception&& error) override;

  const std::string nodeId;
  std::shared_ptr<LoopMailbox> toControl, toLog;
  Events events;
  DurableLog durableLog;
  // What the commands started on the log's side.
  kj::TaskSet commands;
  MailboxSignal heartbeatSettled;
  // Why the log cannot go on.
  kj::PromiseFulfillerPair<void> failed = kj::newPromiseAndFulfiller<void>();
};

}  // namespace coworkerd
