#include "data-hooks.h"
#include "serving-opens.h"
#include "writer-quota.h"
#include "node-grant.h"
#include "partner-grant.h"
#include "node-sessions.h"
#include "node-inbound.h"
#include "local-partner.h"
#include "replay-job.h"
#include "owner-files.h"
#include "departure-store.h"
#include "shard-routes.h"
#include "owner-handover.h"
#include "facet-marker.h"
#include "../durable-log-port.h"
#include "../durable-shards.h"

namespace coworkerd::data {

NodeFinishReceiver::NodeFinishReceiver(DurableLogPort& port, DurableShards& shards,
    std::string localInstance, std::shared_ptr<NamespaceRevocations> registry, DataConnection connection)
    : FinishReceiver(std::move(connection)), shards(shards), instance(std::move(localInstance)),
      registry(std::move(registry)) {
  const auto& local = binding.local;
  auto peer = remote();
  const auto& table = port.registrations;
  KJ_REQUIRE(bool(port.dataControl) && this->registry == port.dataControl->revocations &&
      port.dataControl->peers.bucket() == binding.expected &&
      port.dataPeer(peer.nodeId) == binding.remote &&
      table.matches(local.nodeId, local.nodeEpoch, instance, binding.generations.local) &&
      table.matches(peer.nodeId, peer.nodeEpoch, binding.instance, binding.generations.peer),
      "unregistered partner connection");
  start = {binding.expected, local, port.dataControl->peers.ticket(local)};
  registrations = table.pair(local.nodeId, peer.nodeId);
  binding.current = [epoch = start, pair = registrations, live = std::move(binding.current),
      identity = binding.remote, weak = std::weak_ptr<NodeControl>(port.dataControl)] {
    auto node = weak.lock();
    return node && pair.current() && live() && node->peers.owns(epoch) && node->peers.ready(epoch.local) &&
        node->port.dataPeer(identity.registration.memberId) == identity;
  };
  KJ_REQUIRE(current(), "inactive partner connection");
}

kj::Promise<PartnerPage> NodeFinishReceiver::readPage(FinishRequest request, std::string cursor, uint32_t limit) {
  return verify(shards, registry, {start, instance, binding.remote, registrations, connection(),
      std::move(request), std::move(cursor), limit}, [this] { return current(); });
}

kj::Promise<PartnerPage> NodeFinishReceiver::relay(DurableLogPort& port, IncomingPage input) {
  auto& control = port.dataControl;
  KJ_REQUIRE(bool(control) && control->revocations && control->peers.owns(input.start),
      "missing inbound partner authority");
  return verify(control->shards, control->revocations, std::move(input), [] { return true; });
}

kj::Promise<PartnerPage> NodeFinishReceiver::verify(DurableShards& shards,
    std::shared_ptr<NamespaceRevocations> registry, IncomingPage input, std::function<bool()> connected) {
  auto& start = input.start;
  auto& request = input.request;
  auto live = [&] {
    return connected() && !input.socket.expired() && start.current() && input.registrations.current();
  };
  KJ_REQUIRE(live() && request.partner == start.local.nodeId &&
      input.remote.matches(start.expected, request.sender.nodeId) && input.remote.epoch == request.sender.nodeEpoch);
  // P2 authorizes settlement on this session independently of ownership admission.
  auto grant = co_await shards.registeredGrant(request.shard);
  auto& node = *grant->node;
  auto current = [&] {
    return live() && node.peers.owns(start) && node.port.dataPeer(request.sender.nodeId) == input.remote;
  };
  KJ_REQUIRE(current(), "unrelated partner registration");
  TermChecks checks;
  checks.live = [&] { return current() && !registry->isNamespaceDeleted(request.shard.namespaceId); };
  auto store = grant->terms(std::move(checks));
  KJ_REQUIRE((co_await request.verify(store)) && current(), "unverified finish candidate");
  // A partner binds this particular registration and journal. It does
  // not adopt the successor's shard or pin the tenant on its behalf.
  LocalFinish job{{start, grant->record, registry, input.remote}, input.instance, request.shard, request.previous,
      request.previous + 1, std::move(input.cursor), input.limit, {},
      LocalFinish::Origin{input.registrations, input.socket}};
  auto page = co_await node.port.finishLocal(std::move(job));
  KJ_REQUIRE(current() && grant->live(), "expired partner connection");
  co_return page;
}

kj::Promise<void> NodeFinishReceiver::stopping(DurableLogPort& port, IncomingStop input) {
  auto& id = input.sender.registration.memberId;
  KJ_REQUIRE(!input.socket.expired() && input.registrations.current() && port.dataPeer(id) == input.sender,
      "withdrawn stopping peer");
  // Installing a required stop closes the foreground gate in this
  // turn. Give already dispatched requests time to finish while this
  // partner can still answer their appends.
  port.dataControl->peers.stopping(input.start, {id, input.sender.epoch}, input.restartBy);
  return port.quiesceWriters(nullptr, id);
}

bool NodeFinishReceiver::admitted(DurableLogPort& port, const IncomingWrite& input) {
  auto& node = port.dataControl;
  return node && node->revocations && node->peers.owns(input.start) && node->peers.ready(input.start.local) &&
      !node->retirements.seen(input.start.local.nodeId) &&
      (input.notice || !node->routes || !node->routes->departure || node->routes->departure->mayAcceptPartnerAppend()) &&
      input.registrations.current() && !input.socket.expired() &&
      port.dataPeer(input.sender.registration.memberId) == input.sender &&
      !node->revocations->isNamespaceDeleted(input.position.database.object.namespaceId);
}

struct NodeFinishReceiver::VerifiedWrite {
  PartnerAuthority authority;
  TermRecord term;
  std::optional<catalog::TenantAccess::Identity> tenant;
};

kj::Promise<PartnerAuthority> NodeFinishReceiver::authorizeWrite(DurableLogPort& port, IncomingWrite input) {
  auto node = port.dataControl;
  // A coverage notice skips the check of the tip. It proves less than an
  // append and can neither use nor make a grant.
  if (!node || !node->grants || input.notice) co_return (co_await verifyWrite(port, std::move(input))).authority;
  // A renewal of the grant outlives this call.
  auto write = std::make_shared<const IncomingWrite>(std::move(input));
  const auto& pos = write->position;
  // Keep equal to the check in verifyWrite. It runs for every append, also
  // for one under a grant, and again before a grant is made.
  auto current = [&port, node, write] {
    return admitted(port, *write) && node->shards.registeredForData() &&
        node->shards.ownEpoch() == write->start.local.nodeEpoch;
  };
  KJ_REQUIRE(current() && validTerm(pos.term) && pos.through, "inactive partner delivery");
  auto registration = co_await node->grants->admit(
      {write->start, write->sender, write->instance, {pos.database.object.namespaceId, pos.shard}, pos.term},
      pos.database.object.objectId, current, [&port, write]() -> kj::Promise<PartnerGrants::Proof> {
    auto found = co_await verifyWrite(port, *write);
    co_return PartnerGrants::Proof{std::move(found.authority.registration), std::move(found.term),
        std::move(found.tenant)};
  });
  co_return PartnerAuthority{write->start, std::move(registration), node->revocations};
}

kj::Promise<NodeFinishReceiver::VerifiedWrite> NodeFinishReceiver::verifyWrite(DurableLogPort& port,
    IncomingWrite input) {
  auto node = port.dataControl;
  const auto& pos = input.position;
  const auto& id = input.sender.registration.memberId;
  const auto& local = input.start.local;
  Shard shard{pos.database.object.namespaceId, pos.shard};
  // Maintenance excludes new ownership immediately. The old term's
  // partner must still be able to finish a write until admission is
  // actually closed. This grant never leaves the append check.
  KJ_REQUIRE(bool(node), "withdrawn partner registration");
  auto& shards = node->shards;
  auto current = [&] {
    return admitted(port, input) && shards.registeredForData() && shards.ownEpoch() == local.nodeEpoch;
  };
  KJ_REQUIRE(current() && validTerm(pos.term) && pos.through,
      "inactive partner delivery");
  auto grant = co_await NodeGrant::resolve(node, shard, local, *shards.store, current);
  KJ_REQUIRE(current() && grant->node == node && shardOf(pos.database.object.objectId,
      grant->registration().shards) == shard.number, "misplaced partner delivery");
  TermChecks checks;
  checks.live = current;
  checks.ask = true;  // what a grant rests on is read in full
  auto store = grant->terms(std::move(checks));
  co_await store.checkMarker();
  // A coverage notice is bound to its original immutable term. Only
  // appends need to prove that the term is still current.
  auto term = co_await store.record(shard, pos.term);
  co_await authorizePartnerTerm(store, term, {id, input.sender.epoch},
      input.instance, local.nodeId, input.notice);
  KJ_REQUIRE(current() && grant->live(), "expired partner delivery");
  co_return VerifiedWrite{{input.start, grant->registration(), node->revocations}, std::move(term), grant->tenant()};
}

kj::Promise<Handover> NodeGrant::handover(TermRecord previous, HandoverMode mode,
    std::string departureInstance) const {
  KJ_REQUIRE(live() && previous.shard == shard && previous.owner.nodeId == local.nodeId,
      "foreign owner handover");
  auto ticket = node->peers.ticket(local);
  auto current = [control = node, local = local, ticket, eligible = eligible] {
    return control->peers.owns({control->peers.bucket(), local, ticket}) &&
        control->peers.ready(local) && eligible();
  };
  OwnerIndexJob request{local, ticket, record, previous, {}, node->peers.bucket().format};
  if (mode == HandoverMode::DEPARTURE) {
    // NodeDeparture requests this page only after settleAndFreeze.
    // Earlier epochs still require positive evidence in the directory.
    KJ_REQUIRE(!node->departure.expired(), "departure inventory outside drain");
    request.afterDepartureFreeze(departureInstance);
  } else if (mode == HandoverMode::DROPPED) {
    auto stopped = [&] {
      return current() && previous.owner == local && !node->openings.contains({shard.namespaceId, shard.number}) &&
          node->revocations->isRevoked(shard, previous.number);
    };
    KJ_REQUIRE(stopped(), "unfenced dropped owner");
    co_await node->port.settleFencedWriters({node->peers.bucket(), local, ticket},
        std::make_shared<const TermRecord>(previous));
    KJ_REQUIRE(stopped(), "expired dropped owner");
    request.frozenHere = true;
  }
  auto frozen = co_await node->port.ownerIndex(std::make_shared<const OwnerIndexJob>(request));
  KJ_REQUIRE(current(), "obsolete owner inventory");
  auto index = frozen->index;
  co_return Handover{record.shards,
    [index, current](TermRecord term, size_t offset) -> kj::Promise<std::optional<Handover::Page>> {
      KJ_REQUIRE(current(), "obsolete owner page");
      return std::optional{index->page(term, offset)};
    },
    [control = node, request, index, current](Database db, Term term) -> kj::Promise<OwnerEvidence> {
      KJ_REQUIRE(current(), "obsolete owner proof");
      auto job = request;
      job.read = OwnerIndexJob::Read{index, std::move(db), term};
      auto reply = co_await control->port.ownerIndex(std::make_shared<const OwnerIndexJob>(std::move(job)));
      KJ_REQUIRE(current(), "expired owner proof");
      co_return *reply->evidence;
    },
    [store = &objects, current](std::string name) -> kj::Promise<bool> {
      KJ_REQUIRE(current(), "obsolete facet check");
      auto marked = co_await facetMarkerPresent(*store, std::move(name));
      KJ_REQUIRE(current(), "expired facet check");
      co_return marked;
    },
    [control = node, request, current](FacetKey mark, Term term) -> kj::Promise<OwnerEvidence> {
      KJ_REQUIRE(current() && term == request.previous.number, "obsolete facet settlement");
      auto job = std::make_shared<const OwnerFileJob>(OwnerFileJob{request.owner, request.registration,
          request.space, mark.database, term, request.previous.shard.number, mark});
      auto reply = co_await control->port.ownerFiles(job);
      KJ_REQUIRE(current(), "expired facet settlement");
      co_return reply->evidence;
    }};
}

void bindDataHooks(DurableShards& shards, DurableLogPort& port, AlarmSchedule& alarms, DataHooks hooks) {
  KJ_REQUIRE(!port.started && !port.dataControl && shards.dataControl.expired(),
      "data inputs must be installed once before startup");
  KJ_REQUIRE(bool(port.dataLease) && port.nodeId == shards.settings.nodeId, "unrelated shard and log registrations");
  auto held = [lease = port.dataLease](uint64_t epoch) {
    return lease->judge(epoch).verdict == LeaseTracker::Verdict::HELD;
  };
  auto mine = [lease = port.dataLease](uint64_t epoch) { return lease->mine(epoch); };
  port.dataControl.reset(new NodeControl{
    {port.nodeId, std::move(hooks.expected), std::move(hooks.checkMarker), std::move(held), std::move(mine)},
    hooks.dispatch, hooks.tenants, alarms, port, hooks.recovery, std::move(hooks.lookup),
    shards, hooks.dispatch.alarmRegistry(), std::move(hooks.routes)
  });
  port.dataControl->rounds = hooks.rounds;
  if (hooks.rounds) {
    // A takeover counts a retired partner instead of its answer. That one
    // has written no refusal, so it has to learn of its retirement itself.
    hooks.rounds->readOwnRetirement = [weak = std::weak_ptr(port.dataControl), id = port.nodeId]() -> kj::Promise<void> {
      auto node = weak.lock();
      if (!node) co_return;
      if (!node->retirements.seen(id)) {
        auto record = co_await readRetirement(*node->shards.store, id, node->peers.bucket().format);
        if (!node->retirements.observe(id, record.has_value())) co_return;
      }
      // Retired and still running. LOG does not see that view. End the
      // registration as a lost lease does: no answer as a partner, and
      // nothing more sent or confirmed for the shards this node owns.
      if (auto epoch = node->peers.epoch()) {
        node->ended(epoch);
        node->shards.dropAll("retired");
      }
    };
  }
  if (hooks.rounds && hooks.catalogRunning && port.config.partnerGrants) {
    port.dataControl->grants = std::make_shared<PartnerGrants>(PartnerGrants::Environment{
        port.dataControl->revocations, std::move(hooks.rounds), port.dataControl->retirements, hooks.tenants,
        std::move(hooks.catalogRunning),
        [&port](kj::Promise<void> renewal) { port.renewals.add(kj::mv(renewal)); }});
    hooks.dispatch.onTenantChange = [weak = std::weak_ptr(port.dataControl)](const std::string& id) {
      if (auto node = weak.lock()) node->grants->tenantChanged(id);
    };
  }
  port.dataControl->quotas = std::make_shared<WriterQuotas>(hooks.tenants);
  port.dataControl->serving = std::make_shared<ServingOpens>(hooks.tenants, port.servingOpens, port.timer);
  shards.dataControl = port.dataControl;
  hooks.dispatch.onDeletion = [weak = shards.dataControl](const std::string& id) {
    if (auto node = weak.lock()) {
      if (node->grants) node->grants->endNamespace(id);
      node->serving->deleted(id);
      node->port.shared.toLog->send([](DurableLogPort::LogSide& side, std::string id) {
        side.namespaceDeleted(std::move(id));
      }, id);
    }
  };
}

}  // namespace coworkerd::data

namespace coworkerd {

// The only shared resources in this exchange are immutable captures,
// weak lifetime tokens and descriptors for staging and page delivery.
template <> inline constexpr bool crossesLoops<data::ReplayJob> = plainStruct<data::ReplayJob>;
template <> inline constexpr bool crossesLoops<data::ReplayReply> = plainStruct<data::ReplayReply>;

template <> inline constexpr bool crossesLoops<data::OwnerFileJob> = plainStruct<data::OwnerFileJob>;
template <> inline constexpr bool crossesLoops<data::OwnerFileReply> = plainStruct<data::OwnerFileReply>;

template <> inline constexpr bool crossesLoops<data::OwnerIndexJob> = plainStruct<data::OwnerIndexJob>;
template <> inline constexpr bool crossesLoops<data::OwnerIndexReply> = plainStruct<data::OwnerIndexReply>;
template <> inline constexpr bool crossesLoops<data::OwnerInventory> = plainStruct<data::OwnerInventory>;
template <> inline constexpr bool crossesLoops<data::DepartureInventory> = plainStruct<data::DepartureInventory>;

template <> inline constexpr bool crossesLoops<data::OwnerTransfer> = plainStruct<data::OwnerTransfer>;
template <> inline constexpr bool crossesLoops<data::FinishTransfer> = plainStruct<data::FinishTransfer>;
template <> inline constexpr bool crossesLoops<data::FinishReply> = plainStruct<data::FinishReply>;
template <> inline constexpr bool crossesLoops<data::TransferGate> = plainStruct<data::TransferGate>;
template <> inline constexpr bool crossesLoops<data::TransferReply> = plainStruct<data::TransferReply>;

bool DurableLog::holdsDataEpoch(uint64_t epoch) const {
  return enabled() && !stopped && epoch == nodeEpoch && registeredAt(epoch) && lease &&
      lease->judge(epoch).verdict == LeaseTracker::Verdict::HELD;
}

bool DurableLog::keepsDataEpoch(uint64_t epoch) const {
  return enabled() && !stopped && epoch == nodeEpoch && registeredAt(epoch) && lease && lease->mine(epoch);
}

std::optional<data::PeerIdentity> DurableLogPort::dataPeer(const std::string& id) const {
  if (!dataControl || !dataControl->lookup || id == nodeId) return std::nullopt;
  auto key = registrations.key(id);
  auto pair = registrations.pair(nodeId, id);
  if (!key || !pair.current()) return std::nullopt;
  auto admitted = dataControl->lookup(*key);
  if (!admitted || !pair.current()) return std::nullopt;
  data::PeerIdentity peer{std::move(*admitted), key->epoch};
  if (!peer.matches(dataControl->peers.bucket(), id)) return std::nullopt;
  return peer;
}

void DurableLogPort::refreshDataPeers() {
  if (!writerChannels || !dataControl) return;
  auto& shards = dataControl->shards;
  data::Member local{nodeId, shards.ownEpoch()};
  if (!shards.eligible() || !dataControl->peers.ready(local)) {
    contacting.clear();
    return;
  }
  if (shards.routes) shards.routes->membersChanged();
  auto needed = dataControl->missingPeers(local, shards.membership);
  std::erase_if(contacting, [&](const auto& entry) { return !needed.contains(entry.first); });
  for (auto& id: needed) {
    if (!contacting.contains(id))
      contacting.emplace(id, contactDataPeer(local, id).eagerlyEvaluate(nullptr));
  }
}

namespace {
struct Contact {
  data::Member local;
  data::PeerIdentity peer;
  data::TransferGate gate;
};
struct StopTarget {
  data::Member local, owner;
  data::PeerIdentity peer;
  data::TransferGate gate;
  std::optional<uint64_t> restartBy;
};
}  // namespace
template <> inline constexpr bool crossesLoops<StopTarget> = plainStruct<StopTarget>;
template <> inline constexpr bool crossesLoops<Contact> = plainStruct<Contact>;

// CONTROL owns one attempt per missing peer, shared across serving shards.
// Only the session pool's ordered up/down events change reachability.
kj::Promise<void> DurableLogPort::contactDataPeer(data::Member local, std::string id) {
  auto ticket = dataControl->peers.ticket(local);
  while (!ticket.expired() && dataControl->peers.ready(local)) {
    try {
      if (auto peer = dataPeer(id)) {
        auto attempt = std::make_shared<const uint8_t>(0);
        data::TransferGate gate{ticket, registrations.pair(local.nodeId, id), attempt};
        co_await end.ask<void>(shared.toLog, [](LogSide& side, Contact target) -> kj::Promise<void> {
          KJ_REQUIRE(target.gate.current() && side.dataSessions && side.dataStart.local == target.local &&
              side.log.holdsDataEpoch(target.local.nodeEpoch), "expired peer dial");
          auto session = co_await side.dataSessions->connect(std::move(target.peer));
          KJ_REQUIRE(target.gate.current() && session.current());
        }, Contact{local, std::move(*peer), gate});
      }
    } catch (const kj::Exception&) {
      // A dial failure grants no authority. A later attempt must look
      // up the current registration again, even for the same node id.
    }
    co_await timer.afterDelay(kj::SECONDS);
  }
}

kj::Promise<void> DurableLogPort::notifyOwner(
    data::Member local, data::Member owner, std::optional<uint64_t> restartBy) {
  auto peer = dataPeer(owner.nodeId);
  KJ_REQUIRE(peer.has_value() && peer->epoch == owner.nodeEpoch && (!restartBy || *restartBy));
  auto attempt = std::make_shared<const uint8_t>(0);
  data::TransferGate gate{dataControl->peers.ticket(local), registrations.pair(local.nodeId, owner.nodeId), attempt};
  co_await end.ask<void>(shared.toLog, [](LogSide& side, StopTarget target) -> kj::Promise<void> {
    KJ_REQUIRE(target.gate.current() && side.dataSessions && side.dataStart.local == target.local &&
        side.log.holdsDataEpoch(target.local.nodeEpoch), "expired stopping registration");
    capnp::MallocMessageBuilder message;
    auto notice = message.initRoot<data::rpc::Stopping>();
    if (target.restartBy) notice.setRestarting(*target.restartBy);
    else notice.setLeaving();
    co_await side.dataSessions->notify(target.owner, std::move(target.peer), notice);
    KJ_REQUIRE(target.gate.current() && side.log.holdsDataEpoch(target.local.nodeEpoch));
  }, StopTarget{local, owner, *peer, gate, restartBy});
  KJ_REQUIRE(gate.current() && dataControl->peers.ready(local) && dataPeer(owner.nodeId) == *peer,
      "expired stopping response");
}

kj::Promise<data::TransferReply> DurableLogPort::transfer(std::shared_ptr<const data::OwnerTransfer> request) {
  KJ_REQUIRE(bool(dataControl) && request);
  const auto& local = request->owner.owner;
  auto attempt = std::make_shared<const uint8_t>(0);
  data::TransferGate gate{dataControl->peers.ticket(local),
      registrations.pair(local.nodeId, request->target.registration.memberId), attempt};
  auto& id = request->target.registration.memberId;
  KJ_REQUIRE(gate.current() && dataPeer(id) == request->target, "unregistered delivery");
  auto reply = co_await end.ask<data::TransferReply>(shared.toLog,
      [](LogSide& side, std::shared_ptr<const data::OwnerTransfer> input, data::TransferGate gate) {
    KJ_REQUIRE(bool(side.dataSessions), "no log session binding");
    auto held = [&side, epoch = input->owner.owner.nodeEpoch] {
      return side.requestedEpoch == epoch && side.log.holdsDataEpoch(epoch);
    };
    kj::Own<void> charge;
    if (auto append = std::get_if<data::OwnerTransfer::Append>(&input->message)) {
      KJ_REQUIRE(bool(append->record), "missing outgoing commit");
      charge = side.peers->holdDataSend(append->record->payload.frames.size());
    }
    return side.dataSessions->transfer(std::move(input), std::move(gate), std::move(held)).attach(kj::mv(charge));
  }, request, gate);
  KJ_REQUIRE(gate.current() && dataControl->peers.ready(local) && dataPeer(id) == request->target &&
      reply.current(), "expired delivery");
  co_return reply;
}

kj::Promise<data::FinishReply> DurableLogPort::finishPage(std::shared_ptr<const data::FinishTransfer> request) {
  KJ_REQUIRE(bool(dataControl) && request);
  const auto& local = request->successor.owner;
  auto attempt = std::make_shared<const uint8_t>(0);
  data::TransferGate gate{dataControl->peers.ticket(local),
      registrations.pair(local.nodeId, request->target.registration.memberId), attempt};
  auto& id = request->target.registration.memberId;
  KJ_REQUIRE(gate.current() && dataPeer(id) == request->target, "unregistered finish destination");
  auto reply = co_await end.ask<data::FinishReply>(shared.toLog,
      [](LogSide& side, std::shared_ptr<const data::FinishTransfer> input, data::TransferGate gate) {
    KJ_REQUIRE(bool(side.dataSessions), "no log session binding");
    auto held = [&side, epoch = input->successor.owner.nodeEpoch] {
      return side.requestedEpoch == epoch && side.log.holdsDataEpoch(epoch);
    };
    return side.dataSessions->finish(std::move(input), std::move(gate), std::move(held));
  }, request, gate);
  KJ_REQUIRE(gate.current() && dataControl->peers.ready(local) && dataPeer(id) == request->target &&
      reply.link.current(), "expired finish page");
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
          !control.retirements.seen(auth.start.local.nodeId) &&
          !auth.revocations->isNamespaceDeleted(id);
    };
    KJ_REQUIRE(current(), "expired partner registration");
    bool known = false;
    if (co_await control.inform(auth.start.local)) {
      KJ_REQUIRE(current(), "obsolete partner marker");
      // A registration that the node keeps hears of the deletion by itself.
      auto kept = co_await control.dispatch.resolve(id);
      auto owner = std::get_if<catalog::NamespaceOwner>(&kept);
      known = owner && owner->registration == registration;
    }
    KJ_REQUIRE(current(), "withdrawn partner namespace");
    if (!known) {
      auto& reader = control.dispatch.checkedReader();
      auto found = co_await reader.registration(id);
      KJ_REQUIRE(current() && found == registration, "unverified partner namespace");
      auto deleted = co_await reader.deleted(id);
      KJ_REQUIRE(!deleted && current(), "withdrawn partner namespace");
    }
    if (auth.requester) {
      KJ_REQUIRE(port.dataPeer(auth.requester->registration.memberId) == auth.requester,
          "withdrawn partner admission");
    }
  }, std::move(auth));
}

template <> inline constexpr bool crossesLoops<data::PartnerRegistration> = plainStruct<data::PartnerRegistration>;

kj::Promise<data::PartnerRegistration> DurableLogPort::LogSide::partnerRegistration(
    data::SessionStart start, std::string id) {
  return end.ask<data::PartnerRegistration>(shared.toControl, [](DurableLogPort& port,
      data::SessionStart start, std::string id) -> kj::Promise<data::PartnerRegistration> {
    auto& control = *port.dataControl;
    auto current = [&] {
      return control.peers.owns(start) && control.peers.ready(start.local) &&
          !control.retirements.seen(start.local.nodeId);
    };
    KJ_REQUIRE(current() && control.revocations, "inactive partner inventory");
    auto watch = control.revocations->watch(id);
    co_await control.inform(start.local);
    KJ_REQUIRE(current());
    auto& reader = control.dispatch.checkedReader();
    auto found = co_await reader.registration(id);
    KJ_REQUIRE(current());
    if (found) {
      KJ_REQUIRE(found->namespaceId == id, "different partner namespace");
      (void)state::encodeRegistration(*found);
      if (co_await reader.deleted(id)) found.reset();
    }
    KJ_REQUIRE(current());
    // Only a previously admitted append or coverage notice can
    // leave this durable row. An inconclusive exact GET throws.
    if (!found) control.dispatch.noticeDeletion(id);
    co_return data::PartnerRegistration{control.revocations, std::move(found), std::move(watch)};
  }, std::move(start), std::move(id));
}

kj::Promise<void> DurableLogPort::departPartner(data::Member local, data::PartnerDeparture phase) {
  KJ_REQUIRE(bool(dataControl) && dataControl->routes && dataControl->routes->departure,
      "missing durable departure state");
  auto& control = *dataControl;
  auto& intent = *control.routes->departure;
  data::SessionStart start{control.peers.bucket(), local, control.peers.ticket(local)};
  auto current = [&] {
    return control.peers.owns(start) && control.peers.ready(local) && !control.retirements.seen(local.nodeId) &&
        intent.recovered() && intent.state().departureIntentPersisted && intent.state().partnerAppendsClosed &&
        !intent.state().retirementDispatched;
  };
  KJ_REQUIRE(current(), "partner departure without permanent intent");
  co_await end.ask<void>(shared.toLog, [](LogSide& side, data::SessionStart start, data::PartnerDeparture phase) {
    KJ_REQUIRE(side.dataBound && start.current() && side.requestedEpoch == start.local.nodeEpoch &&
        side.log.holdsDataEpoch(start.local.nodeEpoch), "expired partner departure");
    auto& partner = side.partner();
    switch (phase) {
      case data::PartnerDeparture::CLOSE: return partner.journal().closeForDeparture();
      case data::PartnerDeparture::SETTLE: return partner.journal().settleForDeparture();
      case data::PartnerDeparture::UPLOAD:
        return partner.drainForDeparture(std::move(start), [&side](data::SessionStart input, std::string id) {
          return side.partnerRegistration(std::move(input), std::move(id));
        });
    }
    KJ_UNREACHABLE;
  }, start, phase);
  KJ_REQUIRE(current(), "expired partner departure reply");
}

kj::Promise<void> DurableLogPort::LogSide::partnerClock() {
  auto& local = partner();
  for (;;) {
    co_await timer.afterDelay(local.intervalMs() * kj::MILLISECONDS);
    if (stopping != kj::none) co_return;
    if (!dataStart.current() || dataStart.local.nodeEpoch != requestedEpoch || !log.holdsDataEpoch(requestedEpoch))
      continue;
    local.pulse(dataStart, [this](data::SessionStart start, std::string id) {
      return partnerRegistration(std::move(start), std::move(id));
    });
  }
}

data::LocalPartner& DurableLogPort::LogSide::partner() {
  if (!localPartner) {
    localPartner = std::make_unique<data::LocalPartner>(log, commands,
        [this](data::PartnerAuthority auth) { return checkPartner(std::move(auth)); },
        [this](const data::Shard& shard, data::Term term) {
      // The journal can close a term without a finish. Its own refusal
      // needs no help. This keeps later appends from passing a grant.
      shared.toControl->send([](DurableLogPort& port, std::string id, uint32_t number, data::Term term) {
        if (port.dataControl && port.dataControl->grants) port.dataControl->grants->endThrough({id, number}, term);
      }, shard.namespaceId, shard.number, term);
    });
  }
  return *localPartner;
}

kj::Promise<data::PartnerPage> DurableLogPort::finishLocal(data::LocalFinish job) {
  auto& start = job.authority.start;
  // Every verified finish, of a remote successor or of this node, ends the
  // grants of its term here, before it reaches LOG.
  if (dataControl && dataControl->grants) dataControl->grants->endThrough(job.shard, job.previous);
  KJ_REQUIRE(bool(dataControl) && dataControl->peers.owns(start) && dataControl->peers.ready(start.local),
      "inactive local partner");
  auto attempt = std::make_shared<const uint8_t>(0);
  job.attempt = attempt;
  auto page = co_await end.ask<data::PartnerPage>(shared.toLog, [](LogSide& side, data::LocalFinish job) {
    auto& start = job.authority.start;
    KJ_REQUIRE(side.dataBound && start.current() && side.requestedEpoch == start.local.nodeEpoch &&
        side.log.holdsDataEpoch(start.local.nodeEpoch), "inactive partner log");
    return side.partner().finish(std::move(job));
  }, job);
  KJ_REQUIRE(start.current() && dataControl->peers.ready(start.local) &&
      !job.authority.revocations->isNamespaceDeleted(job.shard.namespaceId), "obsolete local partner reply");
  co_return page;
}

// The owner inventory, the node upload account and the registration they
// belong to are built here only, from the journals on disk, with no writer
// of an earlier registration left in this daemon. A later registration of
// the same daemon first ends every such writer (WriterHost::endRegistration)
// and discards the previous account, so it reaches exactly the state a
// daemon start gives it, and every retained charge is counted once.
kj::Promise<bool> DurableLogPort::LogSide::restoreOwners(data::SessionStart start, bool again) {
  auto current = [this, start] { return start.current() && requestedEpoch == start.local.nodeEpoch; };
  std::shared_ptr<const data::OwnerInventory> inventory;
  if (!again) {
    inventory = co_await log.restoreJournals();
  } else {
    if (!co_await endWriters(current)) co_return false;
    if (!current()) co_return false;
    log.dropDatabases();  // This registration takes every shard anew.
    inventory = co_await log.rescanOwners();
  }
  if (!current()) co_return false;
  co_return co_await end.ask<bool>(shared.toControl, [](DurableLogPort& port, data::SessionStart start,
      std::shared_ptr<const data::OwnerInventory> inventory, bool again) {
    auto& control = port.dataControl;
    if (again && !start.current()) return false;
    // A lost registration released every opening, and none can open
    // again before this registration is installed.
    KJ_REQUIRE(bool(control) && start.current() && inventory &&
        (again ? control->openings.empty() : !control->uploads), "obsolete owner recovery");
    auto budget = data::makeNodeUploadBudget();
    inventory->restore(*budget);
    decltype(control->pendingSizes) pending;
    for (size_t i = 0; i < inventory->streams.size(); ++i) {
      auto& stream = inventory->streams[i];
      if (!stream.bytes.empty()) pending[data::databasePrefix(stream.evidence.database)].push_back(i);
    }
    control->pendingSizes = std::move(pending);
    control->retained = std::move(inventory);
    control->restoredAt = start.epoch;
    control->uploads = std::move(budget);
    return true;
  }, start, std::move(inventory), again);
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

kj::Promise<std::shared_ptr<const data::OwnerIndexReply>> DurableLogPort::ownerIndex(
    std::shared_ptr<const data::OwnerIndexJob> job) {
  auto current = [&] {
    if (!dataControl || !job || !dataControl->peers.ready(job->owner)) return false;
    return dataControl->peers.owns({dataControl->peers.bucket(), job->owner, job->registration});
  };
  KJ_REQUIRE(current(), "inactive inventory registration");
  auto answer = co_await end.ask<std::shared_ptr<const data::OwnerIndexReply>>(shared.toLog,
      [](LogSide& side, std::shared_ptr<const data::OwnerIndexJob> job) {
    return side.log.ownerIndex(std::move(job));
  }, job);
  KJ_REQUIRE(current() && answer && bool(answer->index) == (job->action == data::OwnerIndexJob::INDEX) &&
      bool(job->read) == bool(answer->evidence),
      "expired owner inventory reply");
  if (job->read) {
    KJ_REQUIRE(answer->index == job->read->index, "different frozen inventory");
    answer->evidence->requireStream(job->read->database, job->read->term);
  }
  co_return answer;
}

kj::Promise<data::DepartureInventory> DurableLogPort::departureInventory(data::Member owner) {
  KJ_REQUIRE(bool(dataControl), "departure before registration");
  auto& peers = dataControl->peers;
  data::SessionStart start{peers.bucket(), owner, peers.ticket(owner)};
  auto reply = co_await end.ask<data::DepartureInventory>(shared.toLog,
      [](LogSide& side, data::SessionStart start) {
    return side.log.departureInventory(std::move(start));
  }, start);
  KJ_REQUIRE(peers.owns(start) && peers.ready(owner), "expired departure inventory reply");
  co_return std::move(reply);
}

kj::Promise<void> DurableLogPort::reclaimOwners(data::Member local, std::string id) {
  auto& control = *dataControl;
  auto& reader = control.dispatch.checkedReader();
  data::SessionStart start{control.peers.bucket(), local, control.peers.ticket(local)};
  auto current = [&] {
    return control.peers.owns(start) && control.peers.ready(local) && !control.departure.expired() &&
        !control.retirements.seen(local.nodeId) && control.revocations->isNamespaceDeleted(id);
  };
  KJ_REQUIRE(current(), "live namespace at departure");
  co_await control.peers.check(local);
  auto record = co_await reader.registration(id);
  if (record) {
    KJ_REQUIRE(record->namespaceId == id && co_await reader.deleted(id), "unconfirmed namespace deletion");
  }
  KJ_REQUIRE(current(), "expired namespace reader");
  auto basis = record ? data::DeletionBasis::NAMESPACE : data::DeletionBasis::REGISTRATION_GONE;
  co_await end.ask<void>(shared.toLog, [](LogSide& side, data::SessionStart start,
      std::string id, data::DeletionBasis basis) {
    return side.log.reclaimOwners(std::move(start), std::move(id), basis);
  }, start, id, basis);
  KJ_REQUIRE(current(), "expired owner reclamation");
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

kj::Promise<std::unique_ptr<data::NodeGrant>> DurableShards::registeredGrant(data::Shard shard) {
  KJ_REQUIRE(registeredForData(), "shard service unavailable");
  auto epoch = ownEpoch();
  return data::NodeGrant::resolve(dataControl.lock(), std::move(shard), {settings.nodeId, epoch},
      *store, [this, epoch] { return registeredForData() && ownEpoch() == epoch; });
}

kj::Promise<std::unique_ptr<data::NodeGrant>> DurableShards::dataGrant(data::Shard shard, uint64_t serving) {
  KJ_REQUIRE(registeredForData(), "shard service unavailable");
  auto epoch = ownEpoch();
  auto live = [this, epoch, shard, serving] {
    if (ownEpoch() != epoch) return false;
    // A writer may finish an existing OPEN. A selection or a partner
    // change never gets this exception, even when the node owns the shard.
    return eligible() || (serving && heldShardEpoch(shard.namespaceId, shard.number) == serving);
  };
  return data::NodeGrant::resolve(dataControl.lock(), std::move(shard), {settings.nodeId, epoch},
      *store, std::move(live));
}

}  // namespace coworkerd
