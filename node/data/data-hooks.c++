#include "data-hooks.h"
#include "node-grant.h"
#include "replay-job.h"
#include "owner-files.h"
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
    hooks.dispatch, hooks.tenants, alarms, port
  });
  shards.dataControl = port.dataControl;
}

}  // namespace coworkerd::data

namespace coworkerd {

// The only shared resources in this exchange are immutable captures,
// weak lifetime tokens and an unlinked file descriptor.
template <> inline constexpr bool crossesLoops<data::ReplayJob> = plainStruct<data::ReplayJob>;
template <> inline constexpr bool crossesLoops<data::ReplayResult> = plainStruct<data::ReplayResult>;

template <> inline constexpr bool crossesLoops<data::OwnerFileJob> = plainStruct<data::OwnerFileJob>;
template <> inline constexpr bool crossesLoops<data::OwnerEvidence> = plainStruct<data::OwnerEvidence>;

kj::Promise<std::shared_ptr<const data::OwnerEvidence>> DurableLogPort::ownerFiles(
    std::shared_ptr<const data::OwnerFileJob> job) {
  KJ_REQUIRE(bool(dataControl) && job && !job->registration.expired() && dataControl->peers.ready(job->owner));
  auto answer = co_await end.ask<std::shared_ptr<const data::OwnerEvidence>>(shared.toLog,
      [](LogSide& side, std::shared_ptr<const data::OwnerFileJob> job) {
    return side.log.ownerFiles(std::move(job));
  }, job);
  KJ_REQUIRE(!job->registration.expired() && dataControl->peers.ready(job->owner) && answer,
      "expired owner file response");
  answer->requireStream(job->db, job->term);
  co_return answer;
}

kj::Promise<std::shared_ptr<const data::ReplayResult>> DurableLogPort::stageDatabase(
    std::shared_ptr<const data::ReplayJob> job) {
  KJ_REQUIRE(bool(dataControl) && job && job->current() && dataControl->peers.ready(job->owner));
  auto image = co_await end.ask<std::shared_ptr<const data::ReplayResult>>(shared.toLog,
      [](LogSide& side, std::shared_ptr<const data::ReplayJob> job) {
    return side.log.stageDatabase(std::move(job));
  }, job);
  KJ_REQUIRE(job->current() && dataControl->peers.ready(job->owner), "expired recovery answer");
  co_return image;
}

kj::Promise<std::unique_ptr<data::NodeGrant>> DurableShards::dataGrant(data::Shard shard) {
  KJ_REQUIRE(eligible(), "shard service unavailable");
  auto epoch = ownEpoch();
  return data::NodeGrant::resolve(dataControl.lock(), std::move(shard), {settings.nodeId, epoch},
      *store, [this, epoch] { return eligible() && ownEpoch() == epoch; });
}

}  // namespace coworkerd
