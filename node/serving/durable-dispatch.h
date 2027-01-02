#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"
#include "serving/server-core.h"
#include "serving/rejection.h"
#include "serving/websocket-relay.h"
#include "serving/peer-forwarder.h"
#include "serving/peer-server.h"
#include "serving/binding-dispatch.h"

#include "caller-lease.h"
#include "catalog/gateway-ingress.h"
#include "data/active-root.h"
#include "data/restore-point.h"
#include "data/node-opening.h"
#include "invocation-contract.h"
#include "invocation-leases.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "sql-http-cancellation.h"
#include "durable-log.h"
#include "durable-log-port.h"
#include "alarm-schedule.h"
#include "durable-shards.h"
#include "managed-websocket-delivery.h"
#include "object-response.h"
#include "platform-definition.h"
#include "deployment.h"
#include "object-store.h"
#include "process-pool.h"
#include "json.h"
#include "peer-execution.h"
#include "request-lease.h"
#include "tenancy.h"
#include "catalog/availability.h"
#include "catalog/live-catalog.h"
#include "catalog/namespace-owner.h"
#include "catalog/runtime-consumers.h"
#include "catalog/tenant-catalog.h"
#include "catalog/worker-source.h"
#include "data/keys.h"
#include "data/restore-source.h"
#include "invocation-rejection.h"
#include "managed-websocket-upload.h"
#include "peer-capabilities.h"
#include "state/manifest.h"

#include <capnp/compat/http-over-capnp.h>
#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/function.h>
#include <kj/memory.h>
#include <kj/string.h>
#include <kj/time.h>
#include <kj/timer.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <variant>

namespace {

// A request to a Durable Object (docs/compatibility.md, section 7): from a stateless Worker's namespace Binding, or from
// an object's. In this release the owner of every object is this node: the request runs on the object's durable process
// (ProcessPool::selectDurable: d0, ... by the object's id), which dispatches it to the object's home -- the active
// version of the Worker, its class declared and its namespace active. A durable process being replaced or restarted is
// waited for, at most DURABLE_WAIT_MS within the request's lease. One [do] line per request, with its outcome.
class DurableDispatch final {
public:
  static constexpr double DURABLE_WAIT_MS = 5000;
  DurableDispatch(ServerCore& server, PeerForwarder& peerForwarder, coworkerd::DurableShards& shards,
      coworkerd::DurableLogPort& logPort, coworkerd::AlarmSchedule& alarmSchedule, capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable, kj::Timer& timer,
      coworkerd::catalog::LiveCatalog<coworkerd::ObjectStore>* catalog, std::filesystem::path restoreScratch)
      : server(server), peerForwarder(peerForwarder), shards(shards), logPort(logPort),
        alarmSchedule(alarmSchedule), factory(factory), headerTable(headerTable), timer(timer),
        namespaces(catalog ? &catalog->dispatch() : nullptr), catalog(catalog),
        restoreScratch(std::move(restoreScratch)) {}

  // A disconnected peer may have left a conditional upload in flight.
  // The owner keeps it and the destination exclusion until settlement.
  kj::Promise<std::optional<int64_t>> copyDatabase(std::string tenant, std::string name,
      std::string id, std::string operation) {
    KJ_REQUIRE(catalog);
    auto& source = catalog->restoreSource();
    // The preview may have loaded the tenant before the reservation
    // was published. Bring that resident through normal catalog admission
    // to at least the published revision. The owner verifies the full
    // reservation again at the term and publication boundaries.
    {
      auto latest = co_await source.read(tenant);
      KJ_REQUIRE(latest.has_value() && latest->tenantId == tenant && latest->status == "active",
          "restore tenant unavailable");
      auto loaded = co_await catalog->restoreBase(tenant, latest->revision);
      auto ticket = std::get_if<coworkerd::catalog::Tenant>(&loaded);
      KJ_REQUIRE(ticket && *ticket && (*ticket)->manifest.revision >= latest->revision &&
          catalog->tenants().isCurrent(*ticket), "restore revision unavailable");
    }
    auto copy = shards.restoreDatabase(source, restorePool(), std::move(tenant),
        std::move(name), std::move(id), std::move(operation)).fork();
    restoreJobs.add(copy.addBranch().ignoreResult());
    co_return co_await copy.addBranch();
  }

  // A preview and a subsequent copy use the same D1 retention policy
  // and worker budget. Neither needs to open the live SQLite database.
  coworkerd::data::RestoreWorkers& restorePool() {
    namespace data = coworkerd::data;
    if (!restoreWorkers) {
      const auto& config = server.placementConfig();
      // With the default four recovery slots two databases can be
      // inspected for one tenant while a second tenant is copying.
      using Workers = data::RestoreWorkers;
      auto slots = config.durableLog.recoverParallelism;
      auto perTenant = (slots + 1) / 2;
      auto bytes = std::min<uint64_t>(config.durableLog.objectBytes, uint64_t(UINT32_MAX) * 65536) +
          Workers::WINDOW_BYTES;
      restoreWorkers.emplace(slots, Workers::Limits{slots, perTenant, slots * bytes, perTenant * bytes},
          config.desiredState.objectStore, restoreScratch, data::D1_RETENTION_MS);
    }
    return *restoreWorkers;
  }

  kj::Promise<coworkerd::data::RestoreSelection> selectRestorePoint(std::string tenant, std::string name,
      coworkerd::data::Database source, coworkerd::data::RestoreAddress address) {
    namespace data = coworkerd::data;
    namespace catalog = coworkerd::catalog;
    KJ_REQUIRE(namespaces != nullptr);
    auto& id = source.object.namespaceId;
    auto binding = [&]() -> kj::Promise<catalog::NamespaceOwner> {
      auto result = co_await namespaces->resolve(id);
      auto owner = std::get_if<catalog::NamespaceOwner>(&result);
      KJ_REQUIRE(owner && owner->database() && owner->registration.tenantId == tenant &&
          owner->classOrDatabase == name, "inactive restore source");
      co_return std::move(*owner);
    };
    auto owner = co_await binding();
    auto& space = owner.registration;
    auto& reader = namespaces->checkedReader();
    KJ_REQUIRE(co_await reader.confirm(id, tenant, {}, space), "restore source removed");
    auto first = owner.tenant->manifest.databases.at(name).restoredAtUnixMs;
    if (data::beforeFirstFile(address, first)) co_return nullptr;
    auto lookup = restorePool().schedule(tenant);
    auto selected = co_await lookup(source, address);
    KJ_REQUIRE(co_await reader.confirm(id, tenant, {}, space), "restore source removed");
    auto current = co_await binding();
    KJ_REQUIRE(current.registration == space &&
        current.tenant->manifest.databases.at(name).restoredAtUnixMs == first, "restore binding changed");
    if (selected) {
      auto& request = selected->request;
      KJ_REQUIRE(request.sourceNamespaceId == id && request.requested == address &&
          request.resolved.database == source, "wrong restore source");
    }
    co_return selected;
  }

  using RemoteOpen = std::function<kj::Promise<InvocationAttempt>(
      std::string, ObjectInvocationData, std::string, double, const VersionDefinition&)>;

  struct Request {
    std::string workerId;
    DurableTarget target;
    // A stateless Worker's call: its child allocation in the caller's call tree. None: an object or node's call.
    std::optional<ChildAllocation> allocation;
    SharedPathTiming timing;
    // An object's call: the calling object. Both empty for a node's SQL or alarm request.
    std::string callerNamespaceId, callerObjectId;
    std::optional<PeerSocketHandoffOffer> peerSocketHandoff;
    BindingDispatch::LocalOpen localOpen;
    RemoteOpen remoteOpen;
    std::optional<coworkerd::catalog::NamespaceOwner> selectedOwner;
    // Node events start their own tree and have no caller allocation.
    std::shared_ptr<const WorkerSource> eventSource;
    SharedVersionPins eventPins;

    const std::shared_ptr<const WorkerSource>& source() const {
      return allocation ? allocation->workerSource : eventSource;
    }
  };

  // A request from a caller on this node -- a stateless Worker's Binding call, or an object's call. The object's shard
  // decides where it runs (durable-shards.h): here when this node holds the shard or takes it now, else on the shard's
  // owner through the peer session, with the shard's epoch this node expects the owner to hold. An open refused or
  // lost before dispatch can refresh the shard route once. Transport failure after dispatch is RESULT_UNCERTAIN.
  kj::Promise<BindingDispatch::Dispatched> dispatch(Request request) {
    const auto started = monotonicTimeMs();
    if (request.target.isDatabase() && !request.target.alarmAtUnixMs && !request.target.sqlDeadline)
      request.target.sqlDeadline = started + coworkerd::SQL_DEADLINE_MS;
    const auto deadline = request.allocation ? request.allocation->expiresAtMonotonicMs : server.rootDeadline();
    const auto workerId = request.workerId;
    Line line{workerId, {}, request.allocation ? "worker" :
        request.callerNamespaceId.empty() && request.callerObjectId.empty() ? "node" : "object", "local", {}};
    auto refused = [&](const InvocationRejection& refusal) {
      server.observeLocalRefusal(refusal, "durableObject");
      log(line, request.target, nullptr, refusal.status, refusal.code, started);
      return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, refusal, deadline)};
    };
    if (request.target.isDatabase() && server.catalogIngress()) {
      if (auto error = co_await resolveDatabase(request)) co_return refused(*error);
    }
    std::string code, reason;
    auto version = checked(request, line, code, reason);
    if (!version) co_return refused(server.refusal(code, reason, code == "DO_HOP_LIMIT" ? 508 : code == "DO_NAMESPACE_UNAVAILABLE" ? 409 : 503));
    if (server.usesDisposableDurableStorage()) {
      if (request.target.isDatabase() || request.target.alarmAtUnixMs) {
        co_return refused(server.refusal("NOT_SUPPORTED", "the durable test role supports object events", 501));
      }
      request.target.shardEpoch = 1;
      request.target.dataEpoch = 1;
      auto ran = co_await runHere(std::move(request), std::move(version), line, started, deadline);
      if (ran.refusal) co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, *ran.refusal, deadline)};
      co_return kj::mv(ran.dispatched);
    }
    auto route = co_await shards.route(request.target.namespaceId, request.target.shard);
    // An owner looked up in the store gets one more attempt. A kept one can be out of date: its refusal costs neither.
    uint32_t attempts = 2;
    for (uint32_t attempt = 1;; ++attempt) {
      if (route.kind == coworkerd::ShardRoute::Kind::REFUSE) {
        shards.countRefusal(route.code);
        shardRefused(request.target, route.code, route.reason, 0, {}, "caller", started);
        co_return refused(server.refusal(route.code, route.reason, route.status));
      }
      if (route.kind == coworkerd::ShardRoute::Kind::LOCAL) {
        request.target.shardEpoch = route.epoch;
        request.target.dataEpoch = route.dataEpoch;
        line.route = "local";
        line.node.clear();
        auto ran = co_await runHere(std::move(request), std::move(version), line, started, deadline);
        if (ran.refusal) co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, *ran.refusal, deadline)};
        co_return kj::mv(ran.dispatched);
      }
      // The owner, or the shard's default owner asked to take it (epoch 0).
      line.route = "forwarded";
      line.node = route.nodeId;
      request.target.shardEpoch = route.epoch;
      request.target.dataEpoch = route.dataEpoch;
      auto makeInvocation = [&]() {
        return ObjectInvocationData{workerId, request.target, route.epoch, route.nodeEpoch,
            request.allocation, request.callerNamespaceId, request.callerObjectId};
      };
      // The parent is already running. Check only the unsent subcall, including
      // a fallback after a stale directory lookup and each refreshed route.
      bool refusedHere = false;
      auto open = [&](bool onLoop) -> kj::Promise<InvocationAttempt> {
        if (auto refusal = server.nodeMemoryRefusal(ServerCore::MemoryWork::OBJECT)) {
          refusedHere = true;
          return InvocationAttempt{nullptr, std::move(refusal)};
        }
        if (onLoop) return request.remoteOpen(route.nodeId, makeInvocation(), route.address, deadline, *version);
        return peerForwarder.tryOpenObject(route.nodeId, makeInvocation(), *version, route.address);
      };
      auto result = request.remoteOpen && request.target.alarmAtUnixMs == 0
          ? co_await coworkerd::retryStaleDurablePeerOpen(open(true), [&]() { return open(false); })
          : co_await open(false);
      if (refusedHere) co_return refused(*result.failure);
      if (!result.failure) {
        shards.forwarded(request.target.namespaceId, request.target.shard, route, "accepted");
        // The owner writes the request's own line, with its answer.
        log(line, request.target, nullptr, 0, "", started);
        co_return BindingDispatch::Dispatched{kj::mv(result.dispatcher)};
      }
      const auto failure = *result.failure;
      shards.forwarded(request.target.namespaceId, request.target.shard, route, failure.code);
      if (!result.retryable || failure.code == "LEASE_EXPIRED" || attempt >= attempts) co_return refused(failure);
      // Refused before it ran, or never sent: its own line, then the owner looked for once more.
      server.observeLocalRefusal(failure, "durableObject");
      log(line, request.target, nullptr, failure.status, failure.code, started);
      line.attempt = attempt + 1;
      const auto previous = route;
      route = co_await shards.route(request.target.namespaceId, request.target.shard);
      if (previous.kept && !route.kept) ++attempts;
      // Refresh ownership once, but do not spend a second peer timeout on the same unavailable owner instance.
      // A new owner or epoch can still take the request, since no event has been sent. The term of a kept owner can be
      // older than the one in the store.
      if (failure.code == "PEER_UNAVAILABLE" && route.kind == coworkerd::ShardRoute::Kind::FORWARD &&
          route.nodeId == previous.nodeId && route.nodeEpoch == previous.nodeEpoch &&
          (previous.kept || route.epoch == previous.epoch))
        co_return refused(failure);
    }
  }

  struct LocalEventResult {
    std::optional<InvocationRejection> refusal;
    BindingDispatch::Dispatched dispatched{nullptr};
  };

  // Node events never move to another home during admission. Preserve the
  // refusal as data so a socket owner never needs to send a rejected frame.
  kj::Promise<LocalEventResult> prepareLocalEvent(Request request, uint32_t shard, double deadline,
      const coworkerd::DurableAlarm* alarm = nullptr) {
    Line line{request.workerId, {}, "node", "local", {}};
    std::string code, reason;
    auto version = checked(request, line, code, reason);
    if (!version || request.target.shard != shard ||
        shards.heldShardEpoch(request.target.namespaceId, shard) != request.target.shardEpoch) {
      co_return LocalEventResult{version ? server.refusal("DO_SHARD_EPOCH_MISMATCH", "the event shard changed", 409)
                            : server.refusal(code, reason, 409)};
    }
    co_return co_await runHere(std::move(request), std::move(version), line, monotonicTimeMs(), deadline, alarm);
  }

  kj::Promise<coworkerd::AlarmNamespace> resolveAlarm(Request& request, const coworkerd::DurableAlarm& alarm) {
    KJ_REQUIRE(namespaces != nullptr);
    auto lookup = co_await namespaces->resolve(alarm.namespaceId);
    auto space = coworkerd::catalog::alarmNamespace(lookup);
    if (space.status != coworkerd::AlarmNamespace::Status::ACTIVE) co_return space;
    auto& owner = std::get<coworkerd::catalog::NamespaceOwner>(lookup);
    if (!namespaces->alarm(owner, {alarm.namespaceId, alarm.shard},
        alarm.shardEpoch, {alarm.namespaceId, alarm.objectId}, alarm.tenant))
      co_return coworkerd::AlarmNamespace{coworkerd::AlarmNamespace::Status::UNKNOWN, {}};
    request.selectedOwner = std::move(owner);
    co_return space;
  }

  kj::Promise<BindingDispatch::Dispatched> dispatchLocalAlarm(Request request, const coworkerd::DurableAlarm& alarm) {
    const auto deadline = server.rootDeadline();
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    if (request.selectedOwner && !request.target.isDatabase()) {
      if (auto failure = co_await admitOwner(request, placement, deadline))
        co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, *failure, deadline)};
    }
    auto ran = co_await prepareLocalEvent(std::move(request), alarm.shard, deadline, &alarm);
    if (ran.refusal)
      co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, *ran.refusal, deadline)};
    co_return kj::mv(ran.dispatched);
  }

  kj::Promise<LocalEventResult> dispatchLocalSocket(DurableSocketEvent event, BindingDispatch::LocalOpen open) {
    auto& object = event.object;
    const auto deadline = server.rootDeadline();
    // Join a switch already in progress, exactly as a matching forward
    // would. Never send a pending socket event to a replacement home.
    auto route = co_await shards.acceptHome(object.namespaceId, object.shard, object.dataEpoch);
    if (route.kind != coworkerd::ShardRoute::Kind::LOCAL || route.dataEpoch != object.dataEpoch)
      co_return LocalEventResult{server.refusal("DO_SHARD_EPOCH_MISMATCH", "the socket home has changed", 409)};
    object.shardEpoch = route.epoch;
    Request request;
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    if (namespaces) {
      auto lookup = co_await namespaces->resolve(object.namespaceId);
      auto owner = std::get_if<coworkerd::catalog::NamespaceOwner>(&lookup);
      if (!owner || !event.pin || !namespaces->socket(*owner, {object.namespaceId, object.shard},
          object.shardEpoch, {object.namespaceId, object.objectId},
          object.tenant, *event.pin))
        co_return LocalEventResult{server.refusal("DO_NAMESPACE_UNAVAILABLE", "the socket binding is unavailable", 409)};
      request.workerId = owner->worker;
      request.target.className = owner->classOrDatabase;
      request.selectedOwner = std::move(*owner);
      if (auto failure = co_await admitOwner(request, placement, deadline))
        co_return LocalEventResult{std::move(*failure)};
    } else {
      auto owner = server.namespaceOwner(object.namespaceId);
      if (!owner || !owner->active() || owner->isDatabase() || owner->tenant != object.tenant)
        co_return LocalEventResult{server.refusal("DO_NAMESPACE_UNAVAILABLE", "the socket namespace is unavailable", 409)};
      request.workerId = owner->workerId;
      request.target.className = owner->className;
    }
    request.target.namespaceId = object.namespaceId;
    request.target.objectId = object.objectId;
    request.target.tenant = object.tenant;
    request.target.dataEpoch = object.dataEpoch;
    request.target.shardEpoch = object.shardEpoch;
    request.target.socket = std::move(event.socket);
    request.localOpen = std::move(open);
    co_return co_await prepareLocalEvent(std::move(request), object.shard, deadline);
  }

  struct SocketOpen {
    coworkerd::DurableLog::ObjectIdentity object;
    coworkerd::DurableLog::SocketOpenAuthority authority;
  };
  // To be used in the turn in which the answer arrives.
  kj::Promise<std::optional<SocketOpen>> authorizeSocketOpen(rpc::ThreadedSocketOpen::Reader open) {
    const std::string ns = open.getNamespaceId().cStr();
    const std::string id = open.getObjectId().cStr();
    const auto homeEpoch = open.getShardEpoch();
    std::optional<coworkerd::catalog::NamespaceOwner> selected;
    if (namespaces) {
      auto lookup = co_await namespaces->resolve(ns);
      auto owner = std::get_if<coworkerd::catalog::NamespaceOwner>(&lookup);
      if (!owner || !owner->version || owner->database()) co_return std::nullopt;
      selected = std::move(*owner);
    }
    const auto held = [&]() -> std::optional<coworkerd::DurableLog::ObjectIdentity> {
      const auto owner = selected ? std::optional{selected->deployment()} : server.namespaceOwner(ns);
      if (!owner || !owner->active() || owner->isDatabase()) return std::nullopt;
      const auto shard = coworkerd::durableShardOf(id, owner->shards);
      const auto shardEpoch = shards.heldHomeTerm(ns, shard, open.getDataEpoch(), homeEpoch);
      if (!shardEpoch) return std::nullopt;
      if (selected && !namespaces->alarm(*selected, {ns, shard}, shardEpoch,
          {ns, id}, owner->tenant)) return std::nullopt;
      return coworkerd::DurableLog::ObjectIdentity{ns, id, owner->tenant, open.getDataEpoch(), shardEpoch, shard};
    };
    auto object = held();
    if (!object) co_return std::nullopt;
    auto authority = co_await logPort.authorizeSocketOpen(*object, open.getGeneration(), open.getWalOpenId());
    // The shard or the selected view can have left in the meantime.
    auto current = held();
    if (!authority || !current || current->shardEpoch != object->shardEpoch) co_return std::nullopt;
    co_return SocketOpen{std::move(*object), std::move(*authority)};
  }

  // A request another node sent here (PeerServer.openObjectInvocation), expecting this node to hold the object's shard at
  // `expectedEpoch` (0: asking it to take the shard): checked, then run as dispatch() runs one of this node's own. It is
  // never sent on. A refusal comes back as one (nothing ran), the dispatcher otherwise.
  struct Received {
    std::optional<InvocationRejection> refusal;
    kj::Function<kj::Promise<BindingDispatch::Dispatched>()> open;
  };
  kj::Promise<Received> receive(Request request, uint32_t shard, uint64_t expectedEpoch, std::string from) {
    if (server.usesDisposableDurableStorage()) {
      co_return Received{server.refusal("NOT_SUPPORTED", "the durable test role only accepts local dispatch", 501)};
    }
    const auto started = monotonicTimeMs();
    const auto deadline = request.allocation ? request.allocation->expiresAtMonotonicMs : server.rootDeadline();
    Line line{request.workerId, {}, request.allocation ? "worker" :
        request.callerNamespaceId.empty() && request.callerObjectId.empty() ? "node" : "object", "received", from};
    auto refused = [&](const InvocationRejection& refusal) {
      server.observeRefusal(refusal, "peerDurableObject");
      log(line, request.target, nullptr, refusal.status, refusal.code, started);
      return Received{refusal};
    };
    if (!coworkerd::acceptsForwardedAlarm(request.target.alarmAtUnixMs)) {
      co_return refused(server.refusal("NOT_SUPPORTED", "the threaded durable role only accepts local alarm dispatch", 501));
    }
    // The owner admits the namespace for either form of forwarded
    // call, including an actor starting a new tree on a cold node.
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    if (server.catalogIngress() && (request.allocation || !request.callerObjectId.empty()) &&
        !request.target.isDatabase() && request.target.hops <= MAX_DURABLE_HOPS) {
      KJ_REQUIRE(namespaces != nullptr);
      auto lookup = co_await namespaces->resolve(request.target.namespaceId);
      if (auto error = std::get_if<coworkerd::catalog::LookupError>(&lookup);
          error && *error != coworkerd::catalog::LookupError::NOT_FOUND)
        co_return refused(server.refusal("STORAGE_UNAVAILABLE", "cannot verify the object namespace"));
      if (auto owner = std::get_if<coworkerd::catalog::NamespaceOwner>(&lookup))
        request.selectedOwner = std::move(*owner);
      if (auto failure = co_await admitOwner(request, placement, deadline)) co_return refused(*failure);
      if (request.allocation && requestLeaseEnded(request.allocation->requestLease))
        co_return refused(server.refusal("LEASE_EXPIRED", "lease expired during object lookup", 410));
    }
    if (request.target.isDatabase() && server.catalogIngress()) {
      if (auto error = co_await resolveDatabase(request)) co_return refused(*error);
    }
    std::string code, reason;
    auto version = checked(request, line, code, reason);
    if (!version) co_return refused(server.refusal(code, reason, code == "DO_HOP_LIMIT" ? 508 : code == "DO_NAMESPACE_UNAVAILABLE" ? 409 : 503));
    if (request.target.shard != shard)
      co_return refused(server.refusal("DO_SHARD_EPOCH_MISMATCH", "the request names shard " + std::to_string(shard) +
          " of the object, which this node counts in shard " + std::to_string(request.target.shard), 409));
    auto pendingRoute = shards.accept(request.target.namespaceId, shard, expectedEpoch).fork();
    // A restart can be reclaiming this shard for the proactive healer. Keep
    // immediate route refusals in open(), but do not spend its two-second RPC
    // budget waiting for a slow epoch create. The accepted capability starts
    // no object event until the first dispatcher operation below.
    auto immediate = co_await pendingRoute.addBranch().then([](coworkerd::ShardRoute route) {
      return std::optional<coworkerd::ShardRoute>(std::move(route));
    }).exclusiveJoin(timer.afterDelay(50 * kj::MILLISECONDS).then([]() {
      return std::optional<coworkerd::ShardRoute>{};
    }));
    if (immediate && immediate->kind != coworkerd::ShardRoute::Kind::LOCAL) {
      shards.countRefusal(immediate->code);
      shardRefused(request.target, immediate->code, immediate->reason, expectedEpoch, from, "owner", started);
      co_return refused(server.refusal(immediate->code, immediate->reason, immediate->status));
    }
    auto open = [this, request = std::move(request), version = std::move(version), line, started, deadline,
            placement = std::move(placement), pendingRoute = kj::mv(pendingRoute), shard, expectedEpoch,
            from = std::move(from)]() mutable
            -> kj::Promise<BindingDispatch::Dispatched> {
      auto route = co_await pendingRoute.addBranch().catch_([](kj::Exception&& error) {
        return coworkerd::ShardRoute::refuse(503, "STORAGE_UNAVAILABLE",
            "the shard could not be reclaimed before object dispatch: " + std::string(error.getDescription().cStr()));
      });
      if (route.kind != coworkerd::ShardRoute::Kind::LOCAL) {
        shards.countRefusal(route.code);
        shardRefused(request.target, route.code, route.reason, expectedEpoch, from, "owner", started);
        auto refusal = server.refusal(route.code, route.reason, route.status);
        server.observeRefusal(refusal, "peerDurableObject");
        log(line, request.target, nullptr, refusal.status, refusal.code, started);
        co_return BindingDispatch::Dispatched{rejectedDispatcher(factory, headerTable, refusal, deadline)};
      }
      request.target.shardEpoch = route.epoch;request.target.dataEpoch = route.dataEpoch;
      auto ran = co_await runHere(std::move(request), std::move(version), line, started, deadline);
      if (ran.refusal) co_return BindingDispatch::Dispatched{
          rejectedDispatcher(factory, headerTable, *ran.refusal, deadline)};
      co_return kj::mv(ran.dispatched);
    };
    co_return Received{std::nullopt, kj::mv(open)};
  }

private:
  // What the request's [do] line says besides the target: the caller's Worker and version, who called ("worker" or
  // "object" or "node"), where it ran ("local": here, for a caller here; "forwarded": sent to the owner `node`; "received": sent here
  // by `node`).
  struct Line {
    std::string workerId, versionId, caller, route, node;
    uint32_t attempt = 1;
    // How long the object's rebuild from its replicated history took, when this request waited for one.
    double recovered = 0;
    bool retriedOpen = false;
    bool moved = false;  // to the term of a partner change that began after the route
  };
  // The checks before the shard: the hop limit, the version and its class's namespace, the tenant; the object's shard.
  kj::Promise<std::optional<InvocationRejection>> resolveDatabase(Request& request) {
    KJ_REQUIRE(namespaces != nullptr);
    auto& target = request.target;
    auto lookup = co_await namespaces->resolve(target.namespaceId);
    if (auto error = std::get_if<coworkerd::catalog::LookupError>(&lookup);
        error && *error != coworkerd::catalog::LookupError::NOT_FOUND)
      co_return server.refusal("STORAGE_UNAVAILABLE", "cannot verify the database namespace");
    auto owner = std::get_if<coworkerd::catalog::NamespaceOwner>(&lookup);
    if (!owner || !owner->database() || owner->registration.tenantId != target.tenant ||
        owner->classOrDatabase != target.database ||
        (request.source() && !coworkerd::data::bindsDatabase(*request.source(),
            target.tenant, target.database, target.namespaceId)))
      co_return server.refusal("DO_NAMESPACE_UNAVAILABLE", "the database binding is unavailable", 409);
    request.selectedOwner = std::move(*owner);
    co_return std::nullopt;
  }

  // Forwarded calls, alarms and socket events need the owner's active
  // version and service bindings. Keep the placement until local admission.
  kj::Promise<std::optional<InvocationRejection>> admitOwner(Request& request,
      std::unique_ptr<coworkerd::catalog::PendingPlacement>& placement, double deadline) {
    auto* catalog = server.catalogIngress();
    KJ_REQUIRE(catalog != nullptr);
    auto pins = request.selectedOwner ? coworkerd::data::forwardedRootPins(catalog->installedRuntime(),
        *request.selectedOwner, request.workerId, request.target.className) : nullptr;
    if (!pins) co_return server.refusal("DO_NAMESPACE_UNAVAILABLE",
        "the Worker is not active for this Durable Object namespace", 409);
    auto prepared = co_await catalog->receiveUntil(request.workerId, pins, timer, deadline);
    if (auto error = std::get_if<coworkerd::catalog::Refusal>(&prepared)) {
      auto failure = server.refusal(error->code, error->reason, error->status);
      failure.retryable = error->retryable;
      co_return failure;
    }
    auto& admitted = std::get<coworkerd::catalog::ReceivedWorker>(prepared);
    placement = std::move(admitted.placement);
    if (request.allocation) {
      request.allocation->workerSource = std::move(admitted.source);
      request.allocation->pins = std::move(pins);
    } else {
      request.eventSource = std::move(admitted.source);
      request.eventPins = std::move(pins);
    }
    co_return std::nullopt;
  }

  std::shared_ptr<const VersionDefinition> checked(Request& request, Line& line, std::string& code,
      std::string& reason) {
    auto& target = request.target;
    if (target.hops > MAX_DURABLE_HOPS) {
      code = "DO_HOP_LIMIT";
      reason = "more than " + std::to_string(MAX_DURABLE_HOPS) + " Durable Object calls in a row (an object calling an object, ...)";
      return nullptr;
    }
    std::shared_ptr<const VersionDefinition> version;
    uint32_t shardCount = 0;
    if (target.isDatabase()) {
      const auto owner = server.databaseNamespace(target);
      if (!owner || owner->tenant != coworkerd::tenantOf(request.workerId)) {
        code = "DO_NAMESPACE_UNAVAILABLE";
        reason = "the database namespace is unavailable";
        return nullptr;
      }
      target.platformClass = owner->platformClass;
      shardCount = server.catalogIngress() ? owner->shards : 1;
      version = server.databaseVersion(owner->tenant);
    } else if (server.catalogIngress()) {
      auto source = request.source();
      auto owner = source ? server.catalogClass(*source, request.workerId, target) : std::nullopt;
      if (!owner) {
        code = "DO_NAMESPACE_UNAVAILABLE";
        reason = "the admitted Worker is not active for this Durable Object namespace";
        return nullptr;
      }
      shardCount = owner->shards;
      target.platformClass = owner->platformClass;
      version = std::shared_ptr<const VersionDefinition>(source, &source->version());
    } else {
      version = server.durableVersion(request.workerId, target, code, reason);
      target.platformClass = server.platformClassFor(request.workerId, target);
      shardCount = server.durableShardCount(request.workerId, target.className);
    }
    if (!version) return nullptr;
    line.workerId = version->workerId;
    line.versionId = version->versionId;
    if (const auto unavailable = server.tenantUnavailable(coworkerd::tenantOf(version->workerId)); !unavailable.empty()) {
      code = "TENANT_UNAVAILABLE";
      reason = unavailable;
      return nullptr;
    }
    // A database has one root. Its registration determines that root's shard.
    target.shard = coworkerd::durableShardOf(target.objectId, shardCount);
    return version;
  }

  // The request on this node's durable process for the object (the shard is this node's).
  kj::Promise<LocalEventResult> runHere(Request request, std::shared_ptr<const VersionDefinition> version, Line line, double started,
      double deadline, const coworkerd::DurableAlarm* alarm = nullptr,
      std::shared_ptr<coworkerd::ProcessCall> retired = {}) {
    const auto target = request.target;
    const bool disposable = server.usesDisposableDurableStorage();
    const auto requestedVersion = version;
    const auto nodeEpoch = std::strtoull(server.epoch().c_str(), nullptr, 10);
    auto refused = [&](const InvocationRejection& refusal) {
      server.observeLocalRefusal(refusal, "durableObject");
      log(line, target, nullptr, refusal.status, refusal.code, started);
      return LocalEventResult{refusal};
    };
    // The owner can change the shard's partners between the route and the start of the call. Nothing was sent, and the
    // shard is still here. So the call waits for the change and goes on under the new term.
    auto resume = [&](InvocationRejection refusal) -> kj::Promise<LocalEventResult> {
      if (refusal.code != "DO_SHARD_EPOCH_MISMATCH" || alarm != nullptr || target.socket || disposable || line.moved ||
          remainingLeaseMs(deadline) <= 0 ||
          (request.allocation && requestLeaseEnded(request.allocation->requestLease))) co_return refused(refusal);
      auto route = co_await shards.accept(target.namespaceId, target.shard, target.shardEpoch);
      if (route.kind != coworkerd::ShardRoute::Kind::LOCAL) co_return refused(refusal);
      line.moved = true;
      ++line.attempt;
      request.target.shardEpoch = route.epoch;
      request.target.dataEpoch = route.dataEpoch;
      co_return co_await runHere(std::move(request), requestedVersion, std::move(line), started, deadline);
    };
    if (target.platformClass) {
      const auto* definition = server.platformDefinition(target.platformClass->definition);
      if (definition == nullptr)
        co_return refused(server.refusal("DO_NAMESPACE_UNAVAILABLE", "the platform definition is unavailable", 409));
      auto platformVersion = definition->version(coworkerd::tenantOf(version->workerId));
      // The owner selected the database's accounting identity. The platform supplies its code and copy fingerprint.
      if (target.isDatabase()) platformVersion.workerId = version->workerId;
      version = std::make_shared<const VersionDefinition>(std::move(platformVersion));
      line.workerId = version->workerId;
      line.versionId = version->versionId;
    }
    if (alarm == nullptr && !coworkerd::acceptsForwardedAlarm(target.alarmAtUnixMs)) {
      co_return refused(server.refusal("NOT_SUPPORTED", "the threaded durable role only accepts local alarm dispatch", 501));
    }
    const auto objectKey = target.key();
    const coworkerd::DurableLog::ObjectIdentity object{target.namespaceId, target.objectId,
        coworkerd::tenantOf(version->workerId), target.dataEpoch, target.shardEpoch, target.shard};
    if (auto recovering = server.durableCloseRecoveryRefusal(objectKey)) co_return refused(*recovering);
    // This machine's files for the object are brought up to date with its replicated history first: a shard taken
    // over from another node, or an object whose write was not confirmed, is rebuilt before it serves anything
    // (node/durable-log.h). The object's data is its log, not this machine's files.
    // Recovery brings files up to date; the selected dispatch writes its open marker only after catalog checks.
    if (target.alarmAtUnixMs) {
      if (auto capacity = server.admission(version->workerId, false, deadline,
              false, false, &target)) co_return refused(*capacity);
    }
    const bool ordinary = namespaces && request.source() && !target.platformClass && !target.socket &&
        !alarm && !target.alarmAtUnixMs && !target.isDatabase();
    if (!disposable) {
      // A peer already selected the namespace. Local bindings obtain it
      // from the same verified opening instead of dispatching without a
      // selection. Both revalidate against their own original version.
      auto* selection = ordinary && !request.selectedOwner ? &request.selectedOwner.emplace() : nullptr;
      auto ready = co_await logPort.openObject(object, nodeEpoch, selection);
      if (!ready.ready) {
        line.recovered = ready.elapsedMs;
        co_return co_await resume(server.refusal(ready.code, ready.reason, ready.status));
      }
      if (ready.rebuilt) line.recovered = ready.elapsedMs;
    }
    if (target.platformClass && target.sqlDeadline && monotonicTimeMs() >= *target.sqlDeadline)
      co_return refused(server.refusal("SQL_LIMIT_EXCEEDED", coworkerd::SQL_DEADLINE_REASON));
    // Recovery may close the durable process to discard refused local frames. Wait for its replacement after
    // rebuilding as well as after an independent restart, before admission or opening the event.
    const auto waitUntil = std::min(deadline, monotonicTimeMs() + DURABLE_WAIT_MS);
    while (!target.alarmAtUnixMs && !server.durableReady(objectKey) && monotonicTimeMs() < waitUntil) {
      if (auto pressure = server.nodeMemoryRefusal(ServerCore::MemoryWork::OBJECT)) co_return refused(*pressure);
      if (auto recovering = server.durableCloseRecoveryRefusal(objectKey)) co_return refused(*recovering);
      co_await server.clock().afterDelay(10 * kj::MILLISECONDS);
    }
    auto admitted = co_await server.admit(version->workerId, false, deadline, false, false,
        &target);
    if (admitted.refused) co_return refused(*admitted.refused);
    auto slot = std::move(admitted.slot);
    slot->durable = true;
    slot->durableObject = object;
    if (!disposable) slot->durableLog = &logPort;
    slot->timing = request.timing;
    // The admitting daemon serves platform packages directly to the durable kernel.
    if (!target.isDatabase() && !target.platformClass) {
      auto unavailable = co_await (server.catalogIngress()
          ? server.prepareWorkerCode(*version, deadline, *slot, request.source())
          : server.ensureCode(*version, deadline, true));
      if (!unavailable.empty()) {
        server.rejectVersionUnavailable(unavailable);
        co_return refused(server.refusal("VERSION_UNAVAILABLE", unavailable, 409));
      }
      if (auto missing = server.secretRefusal(*version, false, true, slot->workerSource.get()))
        co_return refused(*missing);
    }
    // A call another node sent carries no lock table: its lease names the object's version here.
    if (request.allocation && !request.allocation->pins)
      request.allocation->pins = std::make_shared<const VersionPins>(VersionPins{{version->workerId, coworkerd::versionPin(*version)}});
    auto current = co_await server.admit(version->workerId, false,
        deadline, false, false, &target, slot);
    if (current.refused) co_return refused(*current.refused);
    if (request.selectedOwner && !co_await coworkerd::data::reselectRoot(*namespaces, *request.selectedOwner))
      co_return refused(server.refusal("DO_NAMESPACE_UNAVAILABLE", "the object binding changed during admission", 409));
    // What the node alone knows. The log cannot judge it, so it is compared again in the turn of the log's last answer.
    auto lost = [&]() -> std::optional<InvocationRejection> {
      const bool held = disposable || shards.heldShardEpoch(target.namespaceId, target.shard) == target.shardEpoch;
      if (alarm && (!held || !alarmSchedule.alarmFireIsCurrent(*alarm)))
        return server.refusal("DO_ALARM_STALE", "the alarm lost its dispatch authority", 409);
      if (!held) return server.refusal("DO_SHARD_EPOCH_MISMATCH", "the object's shard changed before dispatch", 409);
      if (request.selectedOwner && !namespaces->forwarded(*request.selectedOwner,
          {target.namespaceId, target.shard}, target.shardEpoch,
          {target.namespaceId, target.objectId},
          {object.tenant, requestedVersion->workerId, target.className, target.database, "active",
              request.selectedOwner->registration.shards, target.isDatabase() ? target.platformClass : std::nullopt},
          target.isDatabase() ? nullptr : &request.source()->bound().pin))
        return server.refusal("DO_NAMESPACE_UNAVAILABLE", "the object binding changed before dispatch", 409);
      if (request.allocation && requestLeaseEnded(request.allocation->requestLease)) {
        server.rejectExpiredLease("lease expired before object execution");
        return server.refusal("LEASE_EXPIRED", "lease expired before object execution", 410);
      }
      if (target.platformClass && target.sqlDeadline && monotonicTimeMs() >= *target.sqlDeadline)
        return server.refusal("SQL_LIMIT_EXCEEDED", coworkerd::SQL_DEADLINE_REASON);
      return std::nullopt;
    };
    if (auto refusal = lost()) {
      slot->finish();
      co_return co_await resume(std::move(*refusal));
    }
    if (target.alarmAtUnixMs) alarmSchedule.alarmCapacityAvailable(server.durableProcessFor(target.key()));
    // A request that was not sent may be prepared once more, while its caller still waits.
    auto mayRetry = [&]() {
      return !line.retriedOpen && (!request.allocation || !requestLeaseEnded(request.allocation->requestLease)) &&
          remainingLeaseMs(deadline) > 0;
    };
    std::optional<InvocationRejection> changed;
    try {
      if (target.isDatabase()) {
        if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
          const auto gate = fs::path(test) / "hold-durable-process-selection";
          std::error_code error;
          if (fs::exists(gate, error)) {
            std::cout << "[durable-process-test] selection held" << std::endl;
            auto& timer = server.clock();
            co_await timer.timeoutAfter(8 * kj::SECONDS, waitForSocketTestGate(timer, gate));
          }
        }
      }
      auto prepared = server.prepareDurable(*version, target, *slot, retired.get(),
          target.platformClass && !target.isDatabase() ? request.source() : nullptr);
      coworkerd::DurableLogPort::ObjectReservation place;
      if (!prepared.process->threadedDurableTestRole()) {
        if (ordinary && request.selectedOwner) {
          place.hold = logPort.claimActiveRoot(object, nodeEpoch, prepared.process->processId,
              prepared.process->generation, slot->durableDefinition, *request.selectedOwner);
        }
        if (!place.hold.activated()) {
          place = co_await logPort.reserveObject(object, nodeEpoch, prepared.process->processId,
              prepared.process->generation, slot->durableDefinition);
        }
        // Outside of this block, without the reservation: the change waits for that.
        if (auto refusal = lost()) throw DurableDispatchRefused{{false, refusal->status, refusal->code, refusal->reason}};
      }
      auto preparation = server.prepareDurableExecution(version, target, request.allocation, slot, std::move(prepared), kj::mv(place),
          retired.get(), bool(request.localOpen), request.eventPins);
      // A granted operation may enter the actor before the native receipt
      // returns. Nested bindings must already see this parent in objectHops().
      // The slot owns the matching objectEnd(), including refusals and drops.
      slot->beginObjectActivity(target.key(), target.hops);
      auto opened = request.localOpen ? co_await request.localOpen(kj::mv(preparation), slot)
          : server.startExecutionPreparation(kj::mv(preparation));
      slot->outcome = [this, line, target, process = slot->process, started](uint status, const std::string& code) {
        log(line, target, process.get(), status, code, started);
      };
      if (slot->process->threadedDurableRole()) {
        // The child can confirm refusal in the raw admission reply or before issuing the event dispatcher.
        const auto reason = co_await kj::mv(opened.preExecutionRefusal);
        if (reason != coworkerd::PreExecutionRefusal::NONE) {
          slot->outcome = {};
          slot->decide(false);
          auto refusal = server.durableStartRefusal(reason);
          server.observeLocalRefusal(refusal, "durableObject");
          slot->report(refusal.status, refusal.code);
          log(line, target, slot->process.get(), refusal.status, refusal.code, started);
          if (refusal.code == "LOAD_FAILED") {
            server.loadFailed(*version, refusal, server.placementConfig().serverId, "durableObject", false);
          }
          const bool retryWal = reason == coworkerd::PreExecutionRefusal::WAL_UNAVAILABLE &&
              line.attempt == 1 && request.allocation && request.allocation->requestLease;
          if ((retryWal || reason == coworkerd::PreExecutionRefusal::RETIRING) && mayRetry()) {
            auto previous = retryWal ? nullptr : slot->process;
            slot->finish();
            line.retriedOpen = true;
            ++line.attempt;
            co_return co_await runHere(std::move(request), requestedVersion, std::move(line),
                started, deadline, alarm, std::move(previous));
          }
          if (target.socket) co_return LocalEventResult{std::move(refusal)};
          co_return LocalEventResult{std::nullopt, {rejectedDispatcher(factory, headerTable, refusal, deadline, target.isDatabase())}};
        }
        slot->decide(true);
      }
      // A pre-dispatch retry can still use the original peer offer. Once a
      // native attempt can serve the request, only its response may take it.
      if (request.peerSocketHandoff) {
        slot->peerSocketHandoff = std::move(request.peerSocketHandoff);
      } else if (request.allocation && request.callerObjectId.empty()) {
        slot->socketHandoffParent = server.socketHandoffParent(*request.allocation);
      }
      co_return LocalEventResult{std::nullopt, BindingDispatch::Dispatched{std::move(opened.dispatcher), std::move(opened.ready)}};
    } catch (const coworkerd::DurableAttemptMemoryRefused&) {
      co_return refused(server.durableStartRefusal(
          coworkerd::PreExecutionRefusal::CAPACITY, "node attempt memory"));
    } catch (const DurableDispatchRefused& failure) {
      if (!failure.result.notReady || !mayRetry())
        changed = server.refusal(failure.result.code, failure.result.reason, failure.result.status);
    } catch (const ProcessUnavailable& error) {
      // Nothing was sent: the durable process is not ready, or the secret dictionary could not take the values.
      const auto contract = coworkerd::durablePreparationRefusal(error.completionMemory, error.secretDictionary,
          error.reason, server.durableProcessFor(target.key()));
      auto result = server.refusal(contract.code, contract.reason, contract.status);
      result.notExecuted = contract.notExecuted; result.retryable = contract.retryable;
      co_return refused(result);
    }
    slot->finish();
    if (changed) co_return co_await resume(std::move(*changed));
    // Between the two questions to the log the object or its process stopped being ready.
    line.retriedOpen = true;
    ++line.attempt;
    co_return co_await runHere(std::move(request), requestedVersion, std::move(line), started, deadline, alarm);
  }

  // [do-shard] refused: a request to an object of the shard turned away for its ownership -- at the caller's node (no owner
  // could be had, or this node's own state forbids it) or at the node it was sent to (`from`, with the epoch it expected).
  void shardRefused(const DurableTarget& target, const std::string& code, const std::string& reason, uint64_t expectedEpoch,
      const std::string& from, const char* side, double started) {
    std::cout << std::setprecision(6) << "[do-shard] {\"nodeId\":\"" << jsonEscape(server.placementConfig().serverId)
              << "\",\"event\":\"refused\",\"namespaceId\":\"" << target.namespaceId.substr(0, 12) << "\",\"shard\":" << target.shard
              << ",\"side\":\"" << side << "\",\"code\":\"" << jsonEscape(code) << "\",\"expectedEpoch\":\"" << expectedEpoch
              << "\",\"from\":\"" << jsonEscape(from) << "\",\"reason\":\"" << jsonEscape(cleanReason(reason)) << "\",\"elapsedMs\":"
              << monotonicTimeMs() - started << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }

  // [do]: the object's class and the first 12 hexadecimal digits of its namespace and id, its shard and the shard's epoch,
  // how many calls led to it, where it ran (the route and the other node), its process, and the outcome -- the response's
  // status, the code of a refusal or of the limit that ended it; a request sent to its owner has status 0 here and its own
  // line on the owner.
  void log(const Line& line, const DurableTarget& target, const coworkerd::ProcessCall* process, uint status, const std::string& code,
      double started) {
    if (process != nullptr && process->preExecutionRefusal == coworkerd::PreExecutionRefusal::NONE &&
        !process->threadedDurableTestRole() && status >= 500)
      logPort.objectFailed(target.namespaceId, target.objectId, target.shardEpoch, "request",
          code.empty() ? "HTTP " + std::to_string(status) : code);
    std::cout << std::setprecision(17) << "[do] {\"nodeId\":\"" << jsonEscape(server.placementConfig().serverId) << "\",\"workerId\":\""
              << jsonEscape(line.workerId) << "\",\"versionId\":\"" << jsonEscape(line.versionId) << "\",\"className\":\""
              << jsonEscape(target.className) << "\",\"namespaceId\":\"" << target.namespaceId.substr(0, 12) << "\",\"objectId\":\""
              << target.objectId.substr(0, 12) << "\",\"shard\":" << target.shard << ",\"shardEpoch\":\"" << target.shardEpoch
              << "\",\"hops\":" << target.hops << ",\"caller\":\"" << line.caller << "\",\"route\":\"" << line.route << "\",\"node\":\""
              << jsonEscape(line.node) << "\",\"attempt\":" << line.attempt << ",\"recoveredMs\":" << line.recovered
              << ",\"invocationId\":\""
              << (process ? jsonEscape(process->invocationId) : std::string())
              << "\",\"processId\":\"" << (process ? process->processId : std::string()) << "\",\"processGeneration\":"
              << (process ? process->generation : 0) << ",\"status\":" << status
              << ",\"code\":" << (code.empty() ? std::string("null") : "\"" + jsonEscape(code) + "\"") << ",\"elapsedMs\":"
              << monotonicTimeMs() - started << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
  ServerCore& server;
  PeerForwarder& peerForwarder;
  coworkerd::DurableShards& shards;
  coworkerd::DurableLogPort& logPort;
  coworkerd::AlarmSchedule& alarmSchedule;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  kj::Timer& timer;
  coworkerd::catalog::NamespaceDispatch* namespaces;
  coworkerd::catalog::LiveCatalog<coworkerd::ObjectStore>* catalog;
  std::filesystem::path restoreScratch;
  std::optional<coworkerd::data::RestoreWorkers> restoreWorkers;
  struct RestoreErrors final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&& e) override { KJ_LOG(WARNING, "database restore incomplete", e); }
  } restoreErrors;
  kj::TaskSet restoreJobs{restoreErrors};
};

kj::Promise<void> PeerRpcService::restoreDatabase(std::string tenant, std::string name,
    std::string id, std::string operation, Response& response) {
  std::optional<int64_t> first;
  bool failed = false;
  try {
    first = co_await durable.copyDatabase(std::move(tenant), std::move(name), id, operation);
  } catch (const kj::Exception&) {
    failed = true;
  }
  if (failed) co_return co_await sendJson(response, 503, "Service Unavailable",
      R"({"code":"STORAGE_UNAVAILABLE","retryable":true,"reason":"cannot verify restore copy"})");
  if (!first) co_return co_await sendJson(response, 409, "Conflict", R"({"code":"RESTORE_NOT_OWNER"})");
  co_await sendJson(response, 200, "OK", R"({"namespaceId":)" + coworkerd::json::quote(id) +
      R"(,"operationId":)" + coworkerd::json::quote(operation) +
      R"(,"firstFileUnixMs":)" + coworkerd::json::quote(std::to_string(*first)) + "}");
}

kj::Promise<void> PeerRpcService::restorePoint(std::string tenant, std::string name,
    std::string id, std::string input, Response& response) {
  namespace data = coworkerd::data;
  data::Database source{{id, coworkerd::state::databaseRootId(id)}, 0};
  auto address = data::restoreAddress(source, input);
  data::RestoreSelection selected;
  bool failed = false;
  try {
    selected = co_await durable.selectRestorePoint(std::move(tenant), std::move(name),
        std::move(source), std::move(address));
  } catch (const kj::Exception&) {
    failed = true;
  }
  if (failed) co_return co_await sendJson(response, 503, "Service Unavailable",
      R"({"code":"STORAGE_UNAVAILABLE","retryable":true,"reason":"cannot verify restore source"})");
  if (!selected) co_return co_await sendJson(response, 404, "Not Found",
      R"({"code":"RESTORE_POINT_NOT_FOUND"})");
  co_await sendJson(response, 200, "OK", data::restorePointJson(*selected));
}

// One request the node makes of an object itself, through the ordinary dispatch: the shard's owner runs it, which
// may be another node. There is no caller's call tree, so it opens one of its own, as an object's call does.
kj::Promise<CollectedResponse> collectObjectResponse(BindingDispatch::Dispatched dispatched,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, kj::StringPtr path, std::string body) {
  auto ready = kj::mv(dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {});
  auto getHttp = dispatched.dispatcher.getHttpServiceRequest().send();
  auto service = factory.capnpToKj(getHttp.getHttp());
  co_return co_await coworkerd::postToObject(*service, headerTable, path,
      kj::arrayPtr(body.data(), body.size()).asBytes(), "application/json");
}

kj::Promise<CollectedResponse> askObject(DurableDispatch& durable, capnp::HttpOverCapnpFactory& factory,
    const kj::HttpHeaderTable& headerTable, DurableDispatch::Request request, kj::StringPtr path, std::string body) {
  co_return co_await collectObjectResponse(co_await durable.dispatch(std::move(request)), factory, headerTable,
      path, std::move(body));
}

// The path the runtime answers for an alarm, and for one SQL statement on a database's object.
// Absolute: the runtime remakes the request for the object's facet, and a Request is made from a full URL.
constexpr const char* DURABLE_ALARM_PATH = "http://coworkerd-node/__coworkerd/durable-alarm";
// The object answers D1's own protocol, so a statement from the control plane goes to /query like one from a
// d1_databases Binding does (src/cloudflare/internal/d1-api.ts).

// Fires one object's alarm. The firing is a request to the object like any other: its Worker's active version and
// class, admission, the CPU topped up for the event, a lease of its own, its lines kept and one [do] line. The
// answer says what the object's own database held -- that is the truth, so a schedule that has fallen behind it
// fires nothing and is corrected instead.
coworkerd::AlarmNamespace alarmNamespaceStatus(ServerCore& server, const std::string& ns) {
  using Status = coworkerd::AlarmNamespace::Status;auto owner = server.namespaceOwner(ns);
  if (!owner) return {Status::UNKNOWN, {}};
  if (owner->status == "deleting" || owner->status == "deleted") return {Status::DELETED, owner->tenant};
  if (!owner->active()) return {Status::PAUSED, owner->tenant};
  if (!owner->isDatabase()) {
    DurableTarget target;target.namespaceId = ns;target.className = owner->className;
    std::string code, reason;
    if (!server.durableVersion(owner->workerId, target, code, reason)) return {Status::PAUSED, owner->tenant};
  }
  return {Status::ACTIVE, owner->tenant};
}
bool alarmCapacityRefusal(const std::string& code, const std::string& reason) {
  return code == "OVERLOADED" || code == "PROCESS_UNAVAILABLE" ||
      (code == "DO_UNAVAILABLE" && reason.starts_with("the durable process of this object ("));
}
kj::Promise<coworkerd::AlarmResult> fireDurableAlarm(DurableDispatch& durable, ServerCore& server,
    coworkerd::DurableShards& shards, coworkerd::DurableLogPort& logPort, coworkerd::AlarmSchedule& alarmSchedule,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, coworkerd::DurableAlarm alarm) {
  DurableDispatch::Request request;
  const auto space = server.catalogIngress() ? co_await durable.resolveAlarm(request, alarm)
      : alarmNamespaceStatus(server, alarm.namespaceId);
  if (space.status != coworkerd::AlarmNamespace::Status::ACTIVE)
    co_return coworkerd::AlarmResult{space.status == coworkerd::AlarmNamespace::Status::DELETED
        ? coworkerd::AlarmOutcome::DELETED : coworkerd::AlarmOutcome::NAMESPACE_WAIT, 0, "alarm namespace is not active yet"};
  auto owner = request.selectedOwner ? std::optional(request.selectedOwner->deployment())
      : server.namespaceOwner(alarm.namespaceId);
  KJ_REQUIRE(owner.has_value());
  request.workerId = owner->isDatabase()
      ? owner->tenant + "/" + coworkerd::DATABASE_WORKER_NAME
      : owner->workerId;
  request.target.namespaceId = alarm.namespaceId;
  request.target.objectId = alarm.objectId;
  request.target.className = owner->className;
  request.target.tenant = owner->tenant;
  request.target.database = owner->database;
  request.target.alarmAtUnixMs = alarm.atUnixMs;
  request.target.alarmRetryCount = alarm.retryCount;
  request.target.alarmFacetId = alarm.facetId;
  request.target.clearAlarm = alarm.clear;
  const auto destination = server.durableProcessFor(request.target.key());
  auto capacityResult = [&destination](std::string code, std::string reason) {
    coworkerd::AlarmResult result{coworkerd::AlarmOutcome::DEFERRED, 0, std::move(reason)};
    result.capacityKey = code == "OVERLOADED" ? "node" : "process:" + destination;
    result.capacityObservedMs = monotonicTimeMs();return result;
  };
  if (auto capacity = server.admission(request.workerId, false, server.rootDeadline(), false, false, &request.target)) {
    if (alarmCapacityRefusal(capacity->code, capacity->reason)) co_return capacityResult(capacity->code, capacity->reason);
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0, capacity->reason};
  }
  alarmSchedule.alarmCapacityAvailable(destination);
  auto route = co_await shards.route(alarm.namespaceId, alarm.shard);
  if (route.kind != coworkerd::ShardRoute::Kind::LOCAL || route.epoch != alarm.shardEpoch ||
      (alarm.dataEpoch && route.dataEpoch != alarm.dataEpoch))
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0, "the alarm is no longer held locally"};
  coworkerd::DurableLog::ObjectIdentity identity{alarm.namespaceId, alarm.objectId, owner->tenant,
      route.dataEpoch, route.epoch, alarm.shard};
  alarmSchedule.alarmOpening(identity);
  auto ready = co_await logPort.openObject(identity, std::strtoull(server.epoch().c_str(), nullptr, 10));
  if (!ready.ready) {
    if (ready.code == "DO_ALARM_REBUILDING") {
      coworkerd::AlarmResult result{coworkerd::AlarmOutcome::REBUILDING};
      result.resume = logPort.waitForAlarmRebuild(identity);co_return kj::mv(result);
    }
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0, ready.reason};
  }
  alarmSchedule.objectLocal(identity, true);
  CollectedResponse answer;
  try {
    request.target.shardEpoch = route.epoch;
    request.target.dataEpoch = route.dataEpoch;
    auto dispatched = co_await durable.dispatchLocalAlarm(std::move(request), alarm);
    answer = co_await collectObjectResponse(kj::mv(dispatched), factory, headerTable, DURABLE_ALARM_PATH, "{}");
  } catch (const kj::Exception& error) {
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0,
        std::string(error.getDescription().cStr())};
  }
  if (answer.overflowed)
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0, CollectedResponse::OVERFLOW_REASON};
  // Tenant code that cannot load is a handler failure too; platform refusals count against nothing.
  std::string outcome, reason, code, category;
  uint64_t atUnixMs = 0;
  try {
    capnp::MallocMessageBuilder message;
    auto value = message.initRoot<capnp::JsonValue>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(answer.body.data(), answer.body.size()), value);
    auto reader = value.asReader();
    if (auto field = coworkerd::json::field(reader, "outcome"); field.isString()) outcome = field.getString().cStr();
    if (auto field = coworkerd::json::field(reader, "reason"); field.isString()) reason = field.getString().cStr();
    if (auto field = coworkerd::json::field(reader, "code"); field.isString()) code = field.getString().cStr();
    if (auto field = coworkerd::json::field(reader, "category"); field.isString()) category = field.getString().cStr();
    if (auto field = coworkerd::json::field(reader, "atUnixMs"); field.isNumber() && field.getNumber() > 0)
      atUnixMs = uint64_t(field.getNumber());
  } catch (const kj::Exception&) {
    outcome.clear();
  }
  if (outcome == "fired") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::FIRED, 0, {}};
  if (outcome == "cleared") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::CLEARED, 0, {}};
  if (outcome == "stop") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::STOP, 0, {}};
  if (outcome == "notDue") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::NOT_DUE, atUnixMs, {}};
  if (outcome == "failed") co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::FAILED, 0, reason};
  if (code == "DO_ALARM_REBUILDING") {
    coworkerd::AlarmResult result{coworkerd::AlarmOutcome::REBUILDING};
    result.resume = logPort.waitForAlarmRebuild(identity);co_return kj::mv(result);
  }
  if (alarmCapacityRefusal(code, reason)) co_return capacityResult(code, reason);
  if (coworkerd::alarmAnswerFailed(answer.status, code, category))
    co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::FAILED, 0, reason};
  co_return coworkerd::AlarmResult{coworkerd::AlarmOutcome::UNAVAILABLE, 0,
      reason.empty() ? "the object answered " + std::to_string(answer.status) : reason};
}

// Admission needs the object, delivery position and frame metadata only. In
// particular it cannot retain the decoder buffer or release its byte credit.
kj::Promise<DurableDispatch::LocalEventResult> prepareDurableSocket(
    DurableDispatch& durable, ServerCore& server, coworkerd::ManagedWebSocketDelivery frame,
    BindingDispatch::LocalOpen open, kj::Own<WebSocketRelay::SocketDelivery>* completion = nullptr) {
  auto event = [&]() -> std::optional<DurableSocketEvent> {
    auto* relay = dynamic_cast<WebSocketRelay*>(server.webSockets().managedSocket(frame.id));
    if (!relay) return std::nullopt;
    auto claimed = relay->beginDelivery(frame);
    if (claimed && completion) *completion = relay->holdDelivery(frame);
    return claimed;
  }();
  if (!event)
    co_return DurableDispatch::LocalEventResult{server.refusal("DO_UNAVAILABLE", "the socket frame is no longer pending", 409)};
  co_return co_await durable.dispatchLocalSocket(std::move(*event), std::move(open));
}

kj::Promise<DurableSocketResult> deliverDurableSocket(
    kj::Promise<DurableDispatch::LocalEventResult> preparation,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers,
    kj::Own<coworkerd::ManagedWebSocketUpload> upload) {
  auto opened = co_await preparation;
  if (opened.refusal) co_return coworkerd::managedSocketRefusal(opened.refusal->code);
  auto ready = kj::mv(opened.dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {});
  auto getHttp = opened.dispatched.dispatcher.getHttpServiceRequest().send();
  co_return co_await coworkerd::deliverManagedWebSocketFrame(getHttp.getHttp(), factory, headers, kj::mv(upload));
}

// One SQL statement on a database's object (POST /v1/tenants/{t}/databases/{d}/query, forwarded by the control
// plane to any node, which sends it on to the shard's owner).
kj::Promise<CollectedResponse> queryDatabase(DurableDispatch& durable,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, std::string tenant,
    std::string database, std::string namespaceId, std::string body, std::string resultsFormat, double sqlDeadline) {
  // The dispatcher checks this exact root against the active tenant and
  // database. Resolving the name again could redirect a delayed statement.
  DurableDispatch::Request request;
  request.workerId = tenant + "/" + coworkerd::DATABASE_WORKER_NAME;
  request.target.namespaceId = std::move(namespaceId);
  request.target.objectId = coworkerd::durableObjectIdFromName(request.target.namespaceId, coworkerd::DATABASE_OBJECT_NAME);
  request.target.className = coworkerd::DATABASE_CLASS_NAME;
  request.target.tenant = tenant;
  request.target.database = database;
  request.target.sqlDeadline = sqlDeadline;
  const auto path = "http://coworkerd-node/query?resultsFormat=" + resultsFormat;
  co_return co_await askObject(durable, factory, headerTable, std::move(request), path.c_str(), std::move(body));
}

// A request to an object whose shard this node is expected to own (or to take): the fields checked as an invocation
// from another node is, the caller's call tree rebuilt from what it carries, then DurableDispatch::receive.
kj::Promise<DurableDispatch::Received> receivePeerObject(ServerCore& server, DurableDispatch& durable,
    rpc::ObjectInvocation::Reader remote, double receivedAtMonotonicMs, bool authenticated,
    coworkerd::PeerCapabilities peerCapabilities, coworkerd::CallerLeaseSnapshot callerState,
    BindingDispatch::LocalOpen localOpen = {},
    std::shared_ptr<coworkerd::RequestLease> callerLeaseOverride = {}) {
  const auto remainingMs = remote.getRemainingMs();
  KJ_REQUIRE(std::isfinite(remainingMs) && remainingMs >= 0 && std::isfinite(receivedAtMonotonicMs + remainingMs),
      "remote lease remainingMs is invalid");
  DurableDispatch::Request request;
  request.workerId = remote.getWorkerId().cStr();
  request.localOpen = std::move(localOpen);
  request.target = {remote.getNamespaceId().cStr(), remote.getObjectId().cStr(), remote.getClassName().cStr(), remote.getHops()};
  request.target.database = remote.getDatabase().cStr();
  request.target.alarmAtUnixMs = remote.getAlarmAtUnixMs();
  request.target.alarmRetryCount = remote.getAlarmRetryCount();
  request.target.alarmFacetId = remote.getAlarmFacetId();
  // The shard owner's catalog selects the class. This build can serve peers that send older class hints.
  if (!request.target.database.empty()) {
    request.target.tenant = coworkerd::tenantOf(request.workerId);
    KJ_REQUIRE(coworkerd::apiName(request.target.database) &&
            request.target.className == coworkerd::DATABASE_CLASS_NAME,
        "invalid remote database call: the database's name or class");
    if (request.target.alarmAtUnixMs == 0) {
      const auto sqlRemaining = remote.getSqlRemainingMs();
      KJ_REQUIRE(sqlRemaining == -1 || (sqlRemaining >= 0 && sqlRemaining <= coworkerd::SQL_DEADLINE_MS),
          "invalid SQL wall time from peer");
      request.target.sqlDeadline = receivedAtMonotonicMs +
          (sqlRemaining == -1 ? coworkerd::SQL_DEADLINE_MS : sqlRemaining);
    }
  }
  const std::string origin = remote.getOriginServerId().cStr(), treeId = remote.getTreeId().cStr();
  KJ_REQUIRE(coworkerd::workerFullName(request.workerId), "invalid remote Durable Object call: workerId");
  KJ_REQUIRE(validSha256(request.target.namespaceId) && validSha256(request.target.objectId) &&
      coworkerd::environmentName(request.target.className), "invalid remote Durable Object call: namespace, object id or class");
  if (remote.hasActorName()) request.target.actorName = coworkerd::checkedDurableObjectName(
      request.target.namespaceId, request.target.objectId, remote.getActorName());
  KJ_REQUIRE(safeName(origin), "invalid remote originServerId");
  server.observePeerOrigin(origin);
  // The epoch the sender addressed: this process must have held it (a node that started again holds only its new one).
  const std::string destinationEpoch = remote.getDestinationEpoch().cStr();
  if (!destinationEpoch.empty() && !server.holdsEpoch(destinationEpoch)) {
    co_return DurableDispatch::Received{server.refusal("PEER_UNAVAILABLE", "target epoch changed before execution")};
  }
  if (!treeId.empty()) {
    const std::string parent = remote.getParentInvocationId().cStr(), ingress = remote.getIngressServerId().cStr();
    KJ_REQUIRE(safeName(treeId) && safeName(parent) && (ingress.empty() || safeName(ingress)),
        "invalid remote Durable Object call: the caller's call tree");
    KJ_REQUIRE(remote.getCallerObjectId().size() == 0, "invalid remote Durable Object call: both a call tree and an object");
    // The object inherits the caller's deadline and starts its own budget when dispatched.
    ChildAllocation allocation{treeId, parent, remote.getCallSequence(), remote.getOrderSequence(), 0, 0,
        remote.getDepth(), receivedAtMonotonicMs + remainingMs, nullptr, false, ingress};
    if (callerLeaseOverride) {
      allocation.requestLease = std::move(callerLeaseOverride);
    } else if (remote.hasCallerLease()) {
      allocation.requestLease = watchCallerLease(server.clock(), remote.getCallerLease(), callerState);
    }
    request.allocation = std::move(allocation);
    const auto nonce = remote.getSocketHandoffNonce();
    if (authenticated && (peerCapabilities & coworkerd::PEER_SOCKET_HANDOFF) && remote.getDepth() == 1 &&
        !request.target.isDatabase() && !request.target.alarmAtUnixMs && remote.hasSocketHandoff() &&
        validSocketHandoffNonce(std::string_view(nonce.begin(), nonce.size()))) {
      request.peerSocketHandoff.emplace(PeerSocketHandoffOffer{nonce.cStr(), remote.getSocketHandoff()});
    }
  } else {
    request.callerNamespaceId = remote.getCallerNamespaceId().cStr();
    request.callerObjectId = remote.getCallerObjectId().cStr();
    if (request.callerNamespaceId.empty() && request.callerObjectId.empty()) {
      // The trusted peer node originates HTTP SQL and alarms without a calling object or call tree.
      KJ_REQUIRE(request.target.hops == 0 &&
          (!request.target.database.empty() || request.target.alarmAtUnixMs != 0),
          "invalid remote Durable Object call: the calling node");
    } else {
      KJ_REQUIRE(validSha256(request.callerNamespaceId) && validSha256(request.callerObjectId),
          "invalid remote Durable Object call: the calling object");
    }
  }
  std::cout << "[peer-open] {\"nodeId\":\"" << server.placementConfig().serverId << "\",\"durableObject\":true,\"treeId\":\""
            << treeId << "\",\"remainingMs\":" << remainingMs << ",\"shard\":" << remote.getShard() << ",\"shardEpoch\":\""
            << remote.getShardEpoch() << "\",\"from\":\"" << jsonEscape(origin) << "\",\"observedAtUnixMs\":" << wallTimeMsForTest()
            << "}" << std::endl;
  co_return co_await durable.receive(std::move(request), remote.getShard(), remote.getShardEpoch(), origin);
}

kj::Promise<void> PeerBootstrap::openObjectInvocation(OpenObjectInvocationContext context) {
  auto remote = context.getParams().getInvocation();
  auto received = co_await receivePeerObject(server, durable, remote, monotonicTimeMs(), authenticated,
      peerCapabilities, coworkerd::readCallerLeaseState(server.clock(), remote.getCallerLeaseState()));
  auto result = context.initResults().initResult();
  if (received.refusal) writeRefusal(result, *received.refusal);
  else result.setAccepted(kj::heap<DeferredObjectDispatcher>(kj::mv(received.open)));
}

}  // namespace
