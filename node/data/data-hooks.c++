#include "data-hooks.h"
#include "node-grant.h"
#include "../durable-log-port.h"
#include "../durable-shards.h"

namespace coworkerd::data {

void bindDataHooks(DurableShards& shards, DurableLogPort& port, AlarmSchedule& alarms, DataHooks hooks) {
  KJ_REQUIRE(!port.started && !port.dataControl && shards.dataControl.expired(),
      "data inputs must be installed once before startup");
  KJ_REQUIRE(bool(port.dataLease) && port.nodeId == shards.settings.nodeId, "unrelated shard and log registrations");
  auto held = [lease = port.dataLease](uint64_t epoch) {
    return lease->judge(epoch).verdict == LeaseTracker::Verdict::HELD;
  };
  port.dataControl.reset(new NodeControl{
    {port.nodeId, std::move(hooks.expected), std::move(hooks.checkMarker), std::move(held)},
    hooks.dispatch, hooks.tenants, alarms
  });
  shards.dataControl = port.dataControl;
}

}  // namespace coworkerd::data

namespace coworkerd {

kj::Promise<std::unique_ptr<data::NodeGrant>> DurableShards::dataGrant(data::Shard shard) {
  KJ_REQUIRE(eligible(), "shard service unavailable");
  auto epoch = ownEpoch();
  return data::NodeGrant::resolve(dataControl.lock(), std::move(shard), {settings.nodeId, epoch},
      *store, [this, epoch] { return eligible() && ownEpoch() == epoch; });
}

}  // namespace coworkerd
