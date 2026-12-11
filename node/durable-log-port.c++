#include "durable-log-port.h"

#include "support.h"

#include <iostream>

namespace coworkerd {

DurableLogPort::DurableLogPort(DurableLog::Settings settings, const ObjectStoreConfig& store, kj::Network& network,
    kj::Timer& timer, kj::LowLevelAsyncIoProvider& lowLevel, const MembershipView& membership,
    std::shared_ptr<NodeLease> lease, DurableLog::Hooks hooks)
    : nodeId(settings.nodeId), timer(timer),
      toControl(std::make_shared<LoopMailbox>(timer, static_cast<kj::TaskSet::ErrorHandler&>(*this))),
      toLog(std::make_shared<LoopMailbox>(timer, static_cast<kj::TaskSet::ErrorHandler&>(*this))),
      durableLog(std::move(settings), store, network, timer, lowLevel, membership, asked(std::move(hooks))),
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
  durableLog.setNodeEpochHook([this](uint64_t epoch) {
    toControl->send([this, epoch]() { events.epochWritten(epoch); });
  });
  using Object = DurableLog::ObjectIdentity;
  durableLog.setAlarmReportedHook([this](const Object& object, uint64_t at) { newsOf(object).alarmAtUnixMs = at; });
  durableLog.setObjectLocalHook([this](const Object& object, bool local) { newsOf(object).local = local; });
  durableLog.setActorResetHook([this](const Object& object, std::string_view code) { newsOf(object).reset = code; });
  durableLog.setFacetDeletedHook([this](const Object& object, uint32_t facet) {
    newsOf(object).deletedFacets.insert(facet);
  });
}

DurableLog::Hooks DurableLogPort::asked(DurableLog::Hooks hooks) {
  if (hooks.closeObjects) {
    hooks.closeObjects = [this, closeObjects = std::move(hooks.closeObjects)](std::string reason) {
      return askThrough<void>(toControl, toLog, [closeObjects, reason = std::move(reason)]() mutable {
        return closeObjects(std::move(reason));
      });
    };
  }
  return hooks;
}

DurableLogPort::~DurableLogPort() noexcept(false) {
  toLog->close();
  toControl->close();
}

DurableLogPort::ObjectNews& DurableLogPort::newsOf(const DurableLog::ObjectIdentity& object) {
  const auto [entry, added] = news.try_emplace(
      std::tuple(object.namespaceId, object.objectId, object.dataEpoch, object.shardEpoch), ObjectNews{object});
  if (added) toControl->send([this, key = entry->first]() { events.objectChanged(news.extract(key).mapped()); });
  return entry->second;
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

void DurableLogPort::channelOpened(const std::string& processId, uint64_t generation, kj::OwnFd nodeEnd) {
  toLog->send([this, processId, generation, nodeEnd = kj::mv(nodeEnd)]() mutable {
    durableLog.openChannel(processId, generation, kj::mv(nodeEnd));
  });
}

kj::Promise<void> DurableLogPort::processEnded(const std::string& processId) {
  return askThrough<void>(toLog, toControl, [this, processId]() { return durableLog.processEnded(processId); });
}

kj::Promise<void> DurableLogPort::drainChannel(const std::string& processId) {
  return askThrough<void>(toLog, toControl, [this, processId]() { return durableLog.drainChannel(processId); });
}

void DurableLogPort::taskFailed(kj::Exception&& error) {
  std::cerr << "[do-log] {\"event\":\"delivery-failed\",\"nodeId\":\"" << jsonEscape(nodeId) << "\",\"reason\":\""
            << jsonEscape(error.getDescription().cStr()) << "\"}" << std::endl;
}

}  // namespace coworkerd
