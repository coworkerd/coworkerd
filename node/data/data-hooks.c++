#include "data-hooks.h"
#include "node-grant.h"
#include "node-sessions.h"
#include "local-partner.h"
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
    hooks.dispatch, hooks.tenants, alarms, port, hooks.recovery
  });
  shards.dataControl = port.dataControl;
}

}  // namespace coworkerd::data

namespace coworkerd {

// The only shared resources in this exchange are immutable captures,
// weak lifetime tokens and descriptors for staging and page delivery.
template <> inline constexpr bool crossesLoops<data::ReplayJob> = plainStruct<data::ReplayJob>;
template <> inline constexpr bool crossesLoops<data::ReplayReply> = plainStruct<data::ReplayReply>;

template <> inline constexpr bool crossesLoops<data::OwnerFileJob> = plainStruct<data::OwnerFileJob>;
template <> inline constexpr bool crossesLoops<data::OwnerFileReply> = plainStruct<data::OwnerFileReply>;

template <> inline constexpr bool crossesLoops<data::OwnerInventory> = plainStruct<data::OwnerInventory>;

template <> inline constexpr bool crossesLoops<data::OwnerTransfer> = plainStruct<data::OwnerTransfer>;
template <> inline constexpr bool crossesLoops<data::FinishTransfer> = plainStruct<data::FinishTransfer>;
template <> inline constexpr bool crossesLoops<data::FinishReply> = plainStruct<data::FinishReply>;
template <> inline constexpr bool crossesLoops<data::TransferGate> = plainStruct<data::TransferGate>;
template <> inline constexpr bool crossesLoops<data::TransferReply> = plainStruct<data::TransferReply>;

bool DurableLog::holdsDataEpoch(uint64_t epoch) const {
  return enabled() && !stopped && epoch == nodeEpoch && registeredAt(epoch) && lease &&
      lease->judge(epoch).verdict == LeaseTracker::Verdict::HELD;
}

kj::Promise<data::TransferReply> DurableLogPort::transfer(std::shared_ptr<const data::OwnerTransfer> request) {
  KJ_REQUIRE(bool(dataControl) && request);
  const auto& local = request->owner.owner;
  auto attempt = std::make_shared<const uint8_t>(0);
  data::TransferGate gate{dataControl->peers.ticket(local),
      registrations.pair(local.nodeId, request->target.registration.memberId), attempt};
  KJ_REQUIRE(gate.current(), "unregistered delivery");
  auto reply = co_await end.ask<data::TransferReply>(shared.toLog,
      [](LogSide& side, std::shared_ptr<const data::OwnerTransfer> input, data::TransferGate gate) {
    KJ_REQUIRE(bool(side.dataSessions), "no log session binding");
    auto held = [&side, epoch = input->owner.owner.nodeEpoch] {
      return side.requestedEpoch == epoch && side.log.holdsDataEpoch(epoch);
    };
    return side.dataSessions->transfer(std::move(input), std::move(gate), std::move(held));
  }, request, gate);
  KJ_REQUIRE(gate.current() && dataControl->peers.ready(local) && reply.current(), "expired delivery");
  co_return reply;
}

kj::Promise<data::FinishReply> DurableLogPort::finishPage(std::shared_ptr<const data::FinishTransfer> request) {
  KJ_REQUIRE(bool(dataControl) && request);
  const auto& local = request->successor.owner;
  auto attempt = std::make_shared<const uint8_t>(0);
  data::TransferGate gate{dataControl->peers.ticket(local),
      registrations.pair(local.nodeId, request->target.registration.memberId), attempt};
  KJ_REQUIRE(gate.current(), "unregistered finish destination");
  auto reply = co_await end.ask<data::FinishReply>(shared.toLog,
      [](LogSide& side, std::shared_ptr<const data::FinishTransfer> input, data::TransferGate gate) {
    KJ_REQUIRE(bool(side.dataSessions), "no log session binding");
    auto held = [&side, epoch = input->successor.owner.nodeEpoch] {
      return side.requestedEpoch == epoch && side.log.holdsDataEpoch(epoch);
    };
    return side.dataSessions->finish(std::move(input), std::move(gate), std::move(held));
  }, request, gate);
  KJ_REQUIRE(gate.current() && dataControl->peers.ready(local) && reply.link.current(), "expired finish page");
  co_return reply;
}

template <> inline constexpr bool crossesLoops<data::PartnerAuthority> = plainStruct<data::PartnerAuthority>;
template <> inline constexpr bool crossesLoops<data::LocalFinish> = plainStruct<data::LocalFinish>;
template <> inline constexpr bool crossesLoops<data::PartnerPage> = plainStruct<data::PartnerPage>;

kj::Promise<void> DurableLogPort::LogSide::checkPartner(data::PartnerAuthority auth) {
  return end.ask<void>(shared.toControl, [](DurableLogPort& port, data::PartnerAuthority auth)
      -> kj::Promise<void> {
    auto& control = *port.dataControl;
    auto& registration = auth.registration;
    auto& id = registration.namespaceId;
    auto current = [&] {
      return control.peers.owns(auth.start) && control.peers.ready(auth.start.local) &&
          !auth.revocations->isNamespaceDeleted(id);
    };
    KJ_REQUIRE(current(), "expired partner registration");
    co_await control.peers.check(auth.start.local);
    KJ_REQUIRE(current(), "obsolete partner marker");
    auto& reader = control.dispatch.checkedReader();
    auto found = co_await reader.registration(id);
    KJ_REQUIRE(current() && found == registration, "unverified partner namespace");
    auto deleted = co_await reader.deleted(id);
    KJ_REQUIRE(!deleted && current(), "withdrawn partner namespace");
  }, std::move(auth));
}

kj::Promise<data::PartnerPage> DurableLogPort::finishLocal(data::LocalFinish job) {
  auto& start = job.authority.start;
  KJ_REQUIRE(bool(dataControl) && dataControl->peers.owns(start) && dataControl->peers.ready(start.local),
      "inactive local partner");
  auto attempt = std::make_shared<const uint8_t>(0);
  job.attempt = attempt;
  auto page = co_await end.ask<data::PartnerPage>(shared.toLog, [](LogSide& side, data::LocalFinish job) {
    auto& start = job.authority.start;
    KJ_REQUIRE(side.dataBound && start.current() && side.requestedEpoch == start.local.nodeEpoch &&
        side.log.holdsDataEpoch(start.local.nodeEpoch), "inactive partner log");
    if (!side.localPartner) {
      side.localPartner = std::make_unique<data::LocalPartner>(side.log, side.commands,
          [&side](data::PartnerAuthority auth) { return side.checkPartner(std::move(auth)); });
    }
    return side.localPartner->finish(std::move(job));
  }, job);
  KJ_REQUIRE(start.current() && dataControl->peers.ready(start.local) &&
      !job.authority.revocations->isNamespaceDeleted(job.shard.namespaceId), "obsolete local partner reply");
  co_return page;
}

kj::Promise<void> DurableLogPort::LogSide::restoreOwners(data::SessionStart start) {
  auto inventory = co_await log.restoreJournals();
  KJ_REQUIRE(start.current() && requestedEpoch == start.local.nodeEpoch, "expired startup inventory");
  co_await end.ask<void>(shared.toControl, [](DurableLogPort& port, data::SessionStart start,
      std::shared_ptr<const data::OwnerInventory> inventory) {
    auto& control = port.dataControl;
    KJ_REQUIRE(bool(control) && start.current() && inventory && !control->uploads,
        "obsolete owner recovery");
    auto budget = data::makeNodeUploadBudget();
    inventory->restore(*budget);
    std::set<std::string> pending;
    for (auto& stream: inventory->streams) {
      if (!stream.bytes.empty()) pending.insert(data::databasePrefix(stream.evidence.database));
    }
    control->pendingSizes = std::move(pending);
    control->retained = std::move(inventory);
    control->uploads = std::move(budget);
  }, start, std::move(inventory));
}

kj::Promise<std::shared_ptr<const data::OwnerFileReply>> DurableLogPort::ownerFiles(
    std::shared_ptr<const data::OwnerFileJob> job) {
  KJ_REQUIRE(bool(dataControl) && job && !job->registration.expired() && dataControl->peers.ready(job->owner));
  auto answer = co_await end.ask<std::shared_ptr<const data::OwnerFileReply>>(shared.toLog,
      [](LogSide& side, std::shared_ptr<const data::OwnerFileJob> job) {
    return side.log.ownerFiles(std::move(job));
  }, job);
  KJ_REQUIRE(!job->registration.expired() && dataControl->peers.ready(job->owner) && answer,
      "expired owner file response");
  job->verify(*answer);
  co_return answer;
}

kj::Promise<std::shared_ptr<const data::ReplayReply>> DurableLogPort::stageDatabase(
    std::shared_ptr<const data::ReplayJob> job) {
  KJ_REQUIRE(bool(dataControl) && job && job->current() && dataControl->peers.ready(job->owner));
  auto image = co_await end.ask<std::shared_ptr<const data::ReplayReply>>(shared.toLog,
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
