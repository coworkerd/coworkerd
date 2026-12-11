#include "durable-log-port.h"

#include "support.h"

#include <iostream>

namespace coworkerd {

DurableLogPort::DurableLogPort(DurableLog::Settings settings, const ObjectStoreConfig& store, kj::Network& network,
    kj::Timer& timer, kj::LowLevelAsyncIoProvider& lowLevel, const MembershipView& membership,
    std::shared_ptr<NodeLease> lease, DurableLog::Hooks hooks, Events eventsParam)
    : nodeId(settings.nodeId), timer(timer),
      toControl(std::make_shared<LoopMailbox>(timer, static_cast<kj::TaskSet::ErrorHandler&>(*this))),
      toLog(std::make_shared<LoopMailbox>(timer, static_cast<kj::TaskSet::ErrorHandler&>(*this))),
      events(std::move(eventsParam)),
      durableLog(std::move(settings), store, network, timer, lowLevel, membership, std::move(hooks)),
      commands(*this),
      heartbeatSettled(toLog, [this]() { durableLog.leaseSettled(); }),
      table(toLog, [this](MemberTable&& members) { durableLog.setMembers(std::move(members)); }),
      catalog(toLog, [this](DurableLog::Catalog&& applied) { durableLog.setCatalog(std::move(applied)); }) {
  durableLog.setLease(std::move(lease), [this](uint64_t epoch) {
    toControl->send([this, epoch]() { events.leaseEnded(epoch); });
  });
  durableLog.setOwnerFenceHook([this](const std::string& namespaceId, uint32_t shard, uint64_t through) {
    toControl->send([this, namespaceId, shard, through]() { events.shardLost(namespaceId, shard, through); });
  });
}

DurableLogPort::~DurableLogPort() noexcept(false) {
  toLog->close();
  toControl->close();
}

kj::Promise<void> DurableLogPort::start(uint64_t nodeEpoch) {
  return askThrough<void>(toLog, toControl, [this, nodeEpoch]() -> kj::Promise<void> {
    co_await durableLog.setNodeEpoch(nodeEpoch);
    co_await durableLog.start();
  });
}

kj::Promise<void> DurableLogPort::run() { return durableLog.run().exclusiveJoin(kj::mv(failed.promise)); }

kj::Promise<bool> DurableLogPort::stop(double sealUntilMs) {
  const auto limit = std::max(0.0, sealUntilMs - monotonicTimeMs()) + FLUSH_LIMIT_MS;
  return askThrough<void>(toLog, toControl, [this, sealUntilMs]() {
    auto& stop = stopping.emplace(durableLog.stop(sealUntilMs).fork());
    commands.add(stop.addBranch());  // A failure is reported also when nobody waits for the answer any more.
    return stop.addBranch();
  }).then([]() { return true; }).exclusiveJoin(timer.afterDelay(uint64_t(limit) * kj::MILLISECONDS).then([]() { return false; }));
}

void DurableLogPort::setNodeEpoch(uint64_t epoch) {
  toLog->send([this, epoch]() {
    commands.add(durableLog.setNodeEpoch(epoch).catch_([this](kj::Exception&& error) {
      toControl->send([this, error = kj::mv(error)]() mutable { failed.fulfiller->reject(kj::mv(error)); });
    }));
  });
}

void DurableLogPort::shardEpochLearned(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch) {
  toLog->send([this, namespaceId, shard, shardEpoch]() {
    durableLog.shardEpochLearned(namespaceId, shard, shardEpoch);
  });
}

void DurableLogPort::shardGone(const std::string& namespaceId, uint32_t shard, uint64_t shardEpoch,
    const std::string& reason, uint32_t droppedAlarms) {
  toLog->send([this, namespaceId, shard, shardEpoch, reason, droppedAlarms]() {
    durableLog.shardGone(namespaceId, shard, shardEpoch, reason, droppedAlarms);
  });
}

void DurableLogPort::taskFailed(kj::Exception&& error) {
  std::cerr << "[do-log] {\"event\":\"delivery-failed\",\"nodeId\":\"" << jsonEscape(nodeId) << "\",\"reason\":\""
            << jsonEscape(error.getDescription().cStr()) << "\"}" << std::endl;
}

}  // namespace coworkerd
