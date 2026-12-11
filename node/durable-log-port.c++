#include "durable-log-port.h"

#include "support.h"

#include <iostream>

namespace coworkerd {

DurableLogPort::DurableLogPort(DurableLog::Settings settings, const ObjectStoreConfig& store, kj::Network& network,
    kj::Timer& timer, kj::LowLevelAsyncIoProvider& lowLevel, const MembershipView& membership,
    std::shared_ptr<NodeLease> lease, DurableLog::Hooks hooks, Events eventsParam)
    : nodeId(settings.nodeId),
      toControl(std::make_shared<LoopMailbox>(timer, static_cast<kj::TaskSet::ErrorHandler&>(*this))),
      toLog(std::make_shared<LoopMailbox>(timer, static_cast<kj::TaskSet::ErrorHandler&>(*this))),
      events(std::move(eventsParam)),
      durableLog(std::move(settings), store, network, timer, lowLevel, membership, std::move(hooks)),
      heartbeatSettled(toLog, [this]() { durableLog.leaseSettled(); }) {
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
