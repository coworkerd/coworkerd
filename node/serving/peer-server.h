#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/server-core.h"
#include "serving/rejection.h"
#include "serving/admission-http.h"
#include "serving/peer-forwarder.h"

#include "caller-lease.h"
#include "catalog/gateway-ingress.h"
#include "data/restore-point.h"
#include "rpc-clock.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "sql-http-cancellation.h"
#include "durable-log-port.h"
#include "object-response.h"
#include "deployment.h"
#include "process-pool.h"
#include "async-log.h"
#include "peer-auth.h"
#include "peer-execution.h"
#include "peer-liveness.h"
#include "peer-session-budget.h"
#include "tenancy.h"
#include "catalog/availability.h"
#include "catalog/runtime-consumers.h"
#include "catalog/worker-source.h"
#include "peer-capabilities.h"

#include <capnp/compat/http-over-capnp.h>
#include <kj/async-io.h>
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
#include <charconv>
#include <cmath>
#include <cstdint>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <variant>

namespace {

class DurableDispatch;

struct RemoteInvocationAdmission {
  enum class Outcome { ADMITTED, REJECTED, NEEDS_RELAY };
  Outcome outcome = Outcome::REJECTED;
  std::optional<InvocationRejection> rejection;
  std::shared_ptr<const VersionDefinition> version;
  std::shared_ptr<AdmissionSlot> slot;
  LoadCheck check;
  std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
};

// Shared validation and admission sequence for peer invocations, called by both
// PeerBootstrap::openInvocation (CONTROL/legacy) and PeerControlServer::preparePeerInvocation
// (forwarding loops) so both paths enforce identical checks in identical order.
kj::Promise<RemoteInvocationAdmission> admitRemoteInvocation(
    ServerCore& server,
    const RemoteInvocationData& invocation,
    const std::string& destinationEpoch,
    double remainingMs,
    bool handleRelayHere,
    std::function<bool()> callerGone) {
  KJ_REQUIRE(coworkerd::workerFullName(invocation.workerId), "invalid remote workerId");
  KJ_REQUIRE(safeName(invocation.versionId), "invalid remote versionId");
  KJ_REQUIRE(validSha256(invocation.contentHash), "invalid remote contentHash");
  KJ_REQUIRE(safeName(invocation.treeId), "invalid remote treeId");
  KJ_REQUIRE((invocation.ingressRoot ? invocation.parentInvocationId.empty() : safeName(invocation.parentInvocationId)),
      "invalid remote parentInvocationId");
  KJ_REQUIRE(!invocation.ingressRoot || (invocation.depth == 0 && invocation.alreadyPlaced &&
      safeName(invocation.ingressServerId)), "invalid forwarded root identity");
  KJ_REQUIRE(!invocation.webSocketUpgrade || invocation.ingressRoot,
      "WebSocket upgrade intent is only valid on a peer ingress root");
  KJ_REQUIRE(safeName(invocation.originServerId), "invalid remote originServerId");
  KJ_REQUIRE(invocation.expiresAtMonotonicMs > 0, "missing remote lease deadline");

  const auto& config = server.placementConfig();
  const auto alreadyPlaced = invocation.alreadyPlaced && !config.disableAlreadyPlacedForTest;
  // When forwarding loops ask CONTROL to prepare a peer call that needs a relay,
  // hand it back before emitting [peer-open] or consuming admission so legacyPeer
  // runs the relay once with the caller's real CallerLease capability.
  if (!handleRelayHere && !invocation.ingressRoot &&
      server.shouldForward(invocation.workerId, alreadyPlaced)) {
    co_return RemoteInvocationAdmission{RemoteInvocationAdmission::Outcome::NEEDS_RELAY};
  }

  server.observePeerOrigin(invocation.originServerId);
  std::cout << "[peer-open] {\"nodeId\":\"" << config.serverId
            << "\",\"treeId\":\"" << invocation.treeId << "\",\"remainingMs\":" << remainingMs
            << ",\"expiresAtMonotonicMs\":" << std::setprecision(17) << invocation.expiresAtMonotonicMs
            << ",\"depth\":" << invocation.depth
            << ",\"ingressRoot\":" << (invocation.ingressRoot ? "true" : "false")
            << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;

  auto reject = [](InvocationRejection refusal) {
    return RemoteInvocationAdmission{RemoteInvocationAdmission::Outcome::REJECTED, std::move(refusal)};
  };
  if (server.draining()) {
    // An invocation from another Server after the announcement: explicitly refused,
    // nothing executed; the sender reroutes as for any refusal.
    server.countDrainRefusal(invocation.ingressRoot ? "peerIngress" : "peerBinding");
    co_return reject(server.drainingRefusal(invocation.ingressRoot));
  }
  // (objectStore) A node whose epoch expired by its own clock still serves the stateless calls addressed to any epoch
  // it held (held epochs accumulate): a store outage longer than the TTL fails no call. Refusal after expiry is
  // ownership work's (0.5).
  if (!destinationEpoch.empty() && !server.holdsEpoch(destinationEpoch)) {
    co_return reject(server.refusal("PEER_UNAVAILABLE", "target epoch changed before execution"));
  }
  if (!server.pinMatches(invocation.pins, {invocation.workerId, invocation.versionId,
      invocation.contentHash, invocation.definitionHash})) {
    auto reason = "RemoteInvocation version fields disagree with version pins";
    server.rejectPinMismatch(reason);
    co_return reject(server.refusal("VERSION_PIN_MISMATCH", reason, 409));
  }
  std::string unavailable;
  std::shared_ptr<const VersionDefinition> version;
  coworkerd::catalog::ReceivedWorker received;
  if (auto* catalog = server.catalogIngress()) {
    auto result = co_await catalog->receiveUntil(invocation.workerId, invocation.pins,
        server.clock(), invocation.expiresAtMonotonicMs);
    if (auto error = std::get_if<coworkerd::catalog::Refusal>(&result)) {
      if (error->code == "VERSION_UNAVAILABLE") server.rejectVersionUnavailable(error->reason);
      if (error->code == "LEASE_EXPIRED") server.rejectExpiredLease(error->reason);
      auto failure = server.refusal(error->code, error->reason, error->status);
      failure.notExecuted = true;
      failure.retryable = error->retryable;
      co_return reject(std::move(failure));
    }
    received = std::get<coworkerd::catalog::ReceivedWorker>(std::move(result));
    KJ_REQUIRE(received.placement != nullptr && received.source &&
        coworkerd::versionPin(received.source->version()) == invocation.pins->at(invocation.workerId),
        "peer lost its admitted Worker");
    // A private pinned definition may be absent from the resident index.
    version = std::shared_ptr<const VersionDefinition>(received.source, &received.source->version());
  } else {
    version = co_await server.availableVersion(invocation.workerId, invocation.pins, unavailable,
        invocation.expiresAtMonotonicMs);
  }
  if (version == nullptr) {
    server.rejectVersionUnavailable(unavailable);
    co_return reject(server.refusal("VERSION_UNAVAILABLE", unavailable, 409));
  }
  if (!handleRelayHere && invocation.webSocketUpgrade && !invocation.ingressRoot && version->hasDurableObjects()) {
    co_return RemoteInvocationAdmission{RemoteInvocationAdmission::Outcome::NEEDS_RELAY,
        std::nullopt, std::move(version), {}, {}, std::move(received.placement)};
  }
  if (!invocation.ingressRoot && server.shouldForward(invocation.workerId, alreadyPlaced)) {
    co_return RemoteInvocationAdmission{RemoteInvocationAdmission::Outcome::NEEDS_RELAY,
        std::nullopt, std::move(version), {}, {}, std::move(received.placement)};
  }
  if (invocation.webSocketUpgrade) {
    if (auto refusal = server.nodeDaemonMemoryRefusal(true, true)) co_return reject(*refusal);
  }
  if (auto refusal = server.admission(version->workerId, invocation.ingressRoot,
      invocation.expiresAtMonotonicMs, false, invocation.ingressRoot, nullptr, true, invocation.preferIdle)) {
    co_return reject(*refusal);
  }
  auto reserved = server.reserve(invocation.ingressRoot, version->workerId);
  if (reserved.refused) co_return reject(*reserved.refused);
  auto slot = std::move(reserved.slot);
  slot->entrypoint = invocation.entrypoint;
  if (invocation.ingressRoot) slot->peerIngressUpgrade = invocation.webSocketUpgrade;
  unavailable = co_await server.prepareWorkerCode(*version, invocation.expiresAtMonotonicMs, *slot, received.source);
  if (!unavailable.empty()) {
    server.rejectVersionUnavailable(unavailable);
    co_return reject(server.refusal("VERSION_UNAVAILABLE", unavailable, 409));
  }
  if (remainingLeaseMs(invocation.expiresAtMonotonicMs) == 0) {
    server.rejectExpiredLease("lease expired before remote execution");
    co_return reject(server.refusal("LEASE_EXPIRED", "lease expired before remote execution", 410));
  }
  if (auto missing = server.secretRefusal(*version, invocation.ingressRoot, false, received.source.get()))
    co_return reject(*missing);
  auto current = co_await server.admit(version->workerId, invocation.ingressRoot,
      invocation.expiresAtMonotonicMs, false, invocation.ingressRoot, nullptr, slot, invocation.preferIdle);
  if (current.refused) co_return reject(*current.refused);
  // The load check: a version that does not load here is refused before acceptance; the sender
  // decides whether another candidate follows (only for a package this Server lacks).
  auto check = co_await server.loadCheck(version, invocation.entrypoint, invocation.expiresAtMonotonicMs,
      invocation.ingressRoot, {}, received.source);
  if (check.refusal) co_return reject(*check.refusal);
  current = co_await server.admit(version->workerId, invocation.ingressRoot,
      invocation.expiresAtMonotonicMs, false, invocation.ingressRoot, nullptr, slot, invocation.preferIdle);
  if (current.refused) co_return reject(*current.refused);
  if (callerGone && callerGone()) {
    server.rejectExpiredLease("the direct caller is gone");
    co_return reject(server.refusal("LEASE_EXPIRED", "the direct caller is gone", 410, invocation.ingressRoot));
  }
  co_return RemoteInvocationAdmission{
      RemoteInvocationAdmission::Outcome::ADMITTED, std::nullopt,
      std::move(version), std::move(slot), std::move(check), std::move(received.placement)};
}

class PeerBootstrap final: public rpc::PeerServer::Server {
public:
  PeerBootstrap(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      DurableDispatch& durable,
      coworkerd::DurableLogPort& logPort,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable,
      std::shared_ptr<coworkerd::PeerReceiveLiveness> liveness, bool authenticated,
      coworkerd::PeerCapabilities peerCapabilities)
      : server(server),
        peerForwarder(peerForwarder),
        durable(durable),
        logPort(logPort),
        factory(factory),
        headerTable(headerTable), liveness(std::move(liveness)), authenticated(authenticated),
        peerCapabilities(peerCapabilities) {}

  kj::Promise<void> keepAlive(KeepAliveContext) override {
    liveness->receivedPing();
    return kj::READY_NOW;
  }

  // A request to a Durable Object whose shard this node is expected to own (DurableDispatch::receive).
  kj::Promise<void> openObjectInvocation(OpenObjectInvocationContext context) override;

  kj::Promise<void> openInvocation(OpenInvocationContext context) override {
    auto remote = context.getParams().getInvocation();
    const auto remainingMs = remote.getRemainingMs();
    const auto receivedAtMonotonicMs = monotonicTimeMs();
    KJ_REQUIRE(
        std::isfinite(remainingMs) && remainingMs >= 0,
        "remote lease remainingMs is invalid");
    KJ_REQUIRE(
        std::isfinite(receivedAtMonotonicMs + remainingMs),
        "remote lease deadline overflow");
    // The destination starts its local deadline when the request arrives. This leaves up to
    // one one-way network delay of extra lease time, which is an accepted tradeoff.
    const auto expiresAtMonotonicMs = receivedAtMonotonicMs + remainingMs;
    auto pins = std::make_shared<VersionPins>();
    KJ_REQUIRE(remote.getVersionPins().size() > 0 &&
        remote.getVersionPins().size() <= coworkerd::MAX_DEPLOYMENT_CLOSURE, "invalid remote version pin count");
    for (auto pin : remote.getVersionPins()) {
      VersionPin value{pin.getWorkerId().cStr(), pin.getVersionId().cStr(),
          pin.getContentHash().cStr(), pin.getDefinitionHash().cStr()};
      KJ_REQUIRE(coworkerd::workerFullName(value.workerId) && safeName(value.versionId) &&
          validSha256(value.contentHash) && validSha256(value.definitionHash), "invalid remote version pin");
      KJ_REQUIRE(pins->emplace(value.workerId, value).second, "duplicate remote version pin");
    }
    RemoteInvocationData invocation{
      remote.getWorkerId().cStr(),
      remote.getVersionId().cStr(),
      remote.getContentHash().cStr(),
      remote.getTreeId().cStr(),
      remote.getParentInvocationId().cStr(),
      expiresAtMonotonicMs,
      remote.getDepth(),
      remote.getPlacementHops(),
      remote.getAlreadyPlaced(),
      remote.getOriginServerId().cStr(),
      remote.getCallSequence(),
      remote.getOrderSequence(),
      pins,
      remote.getDefinitionHash().cStr(),
      remote.getIngressRoot(),
      remote.getIngressServerId().cStr(),
      remote.getEntrypoint().cStr(),
      copyNativeProps(remote.getCoworkerdProps()),
      remote.getPreferIdle(),
      {},
      remote.getWebSocketUpgrade(),
    };
    if (remote.hasCallerLease()) invocation.requestLease = watchCallerLease(server.clock(), remote.getCallerLease(),
        coworkerd::readCallerLeaseState(server.clock(), remote.getCallerLeaseState()));
    auto reject = [&](InvocationRejection refusal) {
      server.observeRefusal(refusal, invocation.ingressRoot ? "peerIngress" : "peerBinding");
      std::cout << "[refusal] {\"treeId\":\"" << invocation.treeId << "\",\"parentInvocationId\":\""
                << invocation.parentInvocationId << "\",\"target\":\"" << invocation.workerId << "@" << invocation.versionId
                << "\",\"source\":\"" << (invocation.ingressRoot ? "peerIngress" : "peerBinding")
                << "\",\"nodeId\":\"" << server.placementConfig().serverId << "\",\"observedAtUnixMs\":"
                << wallTimeMsForTest() << ",\"failure\":" << refusal.json() << "}" << std::endl;
      writeRefusal(context.initResults().initResult(), refusal);
    };
    const auto destinationEpoch = std::string(remote.getDestinationEpoch().cStr());
    auto admitted = co_await admitRemoteInvocation(
        server, invocation, destinationEpoch, remainingMs, /*handleRelayHere=*/true,
        [&]() { return requestLeaseEnded(invocation.requestLease); });
    if (admitted.outcome == RemoteInvocationAdmission::Outcome::REJECTED) {
      reject(*admitted.rejection);
      co_return;
    }
    if (admitted.outcome == RemoteInvocationAdmission::Outcome::NEEDS_RELAY) {
      const auto& config = server.placementConfig();
      if (invocation.placementHops == 0) {
        auto reason = "placement hops exhausted target=" + invocation.workerId + "@" + invocation.versionId + " node=" + config.serverId;
        server.rejectPlacementHops(reason);
        reject(server.refusal("PLACEMENT_HOPS_EXHAUSTED", reason, 508));
        co_return;
      }
      auto target = server.targetServer(invocation.workerId);
      server.recordRelay(invocation.treeId, invocation.parentInvocationId, admitted.version->key(), target,
          invocation.depth, invocation.expiresAtMonotonicMs);
      --invocation.placementHops; invocation.alreadyPlaced = true;
      auto result = co_await peerForwarder.tryOpen(target, invocation);
      if (result.failure && result.retryable) reject(*result.failure);
      else if (result.failure) context.initResults().initResult().setAccepted(
          rejectedDispatcher(factory, headerTable, *result.failure, invocation.expiresAtMonotonicMs));
      else context.initResults().initResult().setAccepted(result.dispatcher);
      co_return;
    }
    auto slot = std::move(admitted.slot);
    slot->nativeProps = invocation.nativeProps;
    try {
      auto opened = server.openForwarded(std::move(admitted.version), invocation.treeId, invocation.parentInvocationId,
          invocation.depth, invocation.expiresAtMonotonicMs, invocation.callSequence,
          invocation.orderSequence, invocation.pins, slot, invocation.ingressRoot, invocation.ingressServerId,
          admitted.check, invocation.requestLease);
      // A refused owner never received RPC bytes. Propagate that proof on the
      // peer open before exporting a dispatcher and committing this placement.
      co_await kj::mv(opened.ready);
      context.initResults().initResult().setAccepted(kj::mv(opened.dispatcher));
      co_return;
    } catch (const ProcessUnavailable& error) {
      reject(server.processRefusal(error));
    } catch (const kj::Exception& error) {
      reject(server.ordinaryOpenFailure(*slot, error));
    }
  }

private:
  ServerCore& server;
  PeerForwarder& peerForwarder;
  DurableDispatch& durable;
  coworkerd::DurableLogPort& logPort;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  std::shared_ptr<coworkerd::PeerReceiveLiveness> liveness;
  bool authenticated;
  const coworkerd::PeerCapabilities peerCapabilities;  // negotiated for this incoming session
};

// GET /__coworkerd/logs?worker=<id>[&after=<seq>][&since=<unixMs>][&limit=<n>], on the ingress and the
// peer listener (the control plane reads every member at its advertised address): one Worker's lines as
// this Server's workerd output reader keeps them (WorkerdOutput::workerLogs), with this Server's id.
// After the cursor `after`, oldest first; else the newest `limit` (default 200) from `since` on.
class WorkerLogsEndpoint final {
public:
  WorkerLogsEndpoint(std::string serverId, kj::LowLevelAsyncIoProvider& provider, kj::Timer& timer,
      const kj::HttpHeaderTable& headerTable)
      : serverId(std::move(serverId)), provider(provider), timer(timer), headerTable(headerTable) {}

  static bool matches(kj::StringPtr url) {
    std::string_view path(url.cStr());
    return path == "/__coworkerd/logs" || path.starts_with("/__coworkerd/logs?");
  }

  kj::Promise<void> serve(kj::HttpMethod method, kj::StringPtr url, kj::HttpService::Response& response) {
    if (method != kj::HttpMethod::GET) {
      co_return co_await send(response, 405, "Method Not Allowed",
          "{\"code\":\"METHOD_NOT_ALLOWED\",\"reason\":\"GET /__coworkerd/logs?worker=<id>\"}");
    }
    std::string worker;
    uint64_t after = UINT64_MAX, since = 0, limit = 200;
    bool valid = true;
    std::string query(url.cStr());
    query = query.find('?') == std::string::npos ? std::string() : query.substr(query.find('?') + 1);
    auto number = [&](const std::string& text, uint64_t& out) {
      valid = valid && !text.empty() && text.size() <= 19 && std::all_of(text.begin(), text.end(), [](char c) { return c >= '0' && c <= '9'; });
      if (valid) out = std::stoull(text);
    };
    std::istringstream fields(query);
    for (std::string field; std::getline(fields, field, '&');) {
      const auto equals = field.find('=');
      const auto key = field.substr(0, equals), value = equals == std::string::npos ? std::string() : field.substr(equals + 1);
      if (key == "worker") worker = value;
      else if (key == "after") number(value, after);
      else if (key == "since") number(value, since);
      else if (key == "limit") number(value, limit);
      else if (!field.empty()) valid = false;
    }
    if (!valid || !coworkerd::workerFullName(worker) || limit == 0 || limit > 10000) {
      co_return co_await send(response, 400, "Bad Request", "{\"code\":\"INVALID_LOG_QUERY\",\"reason\":\"worker=<tenant>/<worker> "
          "(required), after=<seq>, since=<unix ms>, limit=1..10000\"}");
    }
    std::string answer, failure;
    try {
      answer = co_await timer.timeoutAfter(2 * kj::SECONDS,
          coworkerd::WorkerdOutput::workerLogs(provider, worker, after, since, static_cast<uint32_t>(limit)));
    } catch (const kj::Exception& error) {
      failure = error.getDescription().cStr();
    }
    if (!answer.starts_with("{\"epoch\":")) {
      co_return co_await send(response, 503, "Service Unavailable", "{\"code\":\"LOGS_UNAVAILABLE\",\"reason\":\"" +
          jsonEscape(cleanReason(failure.empty() ? "the workerd output reader gave no answer" : failure)) + "\"}");
    }
    while (!answer.empty() && answer.back() == '\n') answer.pop_back();
    co_return co_await send(response, 200, "OK", "{\"nodeId\":\"" + jsonEscape(serverId) + "\"," + answer.substr(1));
  }

private:
  kj::Promise<void> send(kj::HttpService::Response& response, uint status, kj::StringPtr text, std::string body) {
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto stream = response.send(status, text, headers, body.size());
    co_await stream->write(kj::arrayPtr(body.data(), body.size()).asBytes());
  }

  const std::string serverId;
  kj::LowLevelAsyncIoProvider& provider;
  kj::Timer& timer;
  const kj::HttpHeaderTable& headerTable;
};

// One SQL statement on a tenant's database, defined with the other requests the node makes of an object (below).
kj::Promise<CollectedResponse> queryDatabase(DurableDispatch& durable,
    capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headerTable, std::string tenant,
    std::string database, std::string namespaceId, std::string body, std::string resultsFormat, double sqlDeadline);

class PeerRpcService final: public kj::HttpService {
public:
  PeerRpcService(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      DurableDispatch& durable,
      coworkerd::DurableLogPort& logPort,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable,
      kj::Function<kj::Promise<void>(kj::HttpMethod, const kj::HttpHeaders&, kj::AsyncInputStream&, Response&)> trial,
      WorkerLogsEndpoint& logs, kj::Function<kj::Promise<std::string>()> state, coworkerd::PeerAuth& peerAuth,
      std::shared_ptr<coworkerd::PeerInboundSessionBudget> inboundBudget = {})
      : server(server), headerTable(headerTable),
        trial(kj::mv(trial)), logs(logs), state(kj::mv(state)), peerAuth(peerAuth),
        durable(durable), factory(factory), peerForwarder(peerForwarder), logPort(logPort),
        inboundBudget(std::move(inboundBudget)) {}

  // Besides the Cap'n Proto CONNECT, the peer listener (the address a member
  // advertises) answers the deployment tool's trial loads, and the control
  // plane's reads of the state and the Workers' logs, with the management token
  // when one is set. A handler's failure is answered as JSON, its reason
  // cleaned: 400, or 413 for a body over its limit.
  kj::Promise<void> request(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body,
      Response& response) override {
    auto tracked = kj::heap<TrackingHttpResponse>(response);
    auto answered = kj::evalNow([&]() { return route(method, url, headers, body, *tracked); });
    return answered.catch_([this, ptr = tracked.get()](kj::Exception&& error) -> kj::Promise<void> {
      if (ptr->hasStarted()) return kj::mv(error);
      const auto reason = cleanReason(error.getDescription().cStr());
      std::cerr << "[server] peer request failed: " << reason << std::endl;
      return sendJson(*ptr, 400, "Bad Request", "{\"code\":\"INVALID_REQUEST\",\"reason\":\"" + jsonEscape(reason) + "\"}");
    }).attach(kj::mv(tracked));
  }

  kj::Promise<void> sendJson(Response& response, uint status, kj::StringPtr statusText, std::string text) {
    auto body = kj::heap<std::string>(std::move(text));
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
    auto stream = response.send(status, statusText, headers, body->size());
    auto write = stream->write(kj::arrayPtr(body->data(), body->size()).asBytes());
    return write.attach(kj::mv(stream), kj::mv(body));
  }

  kj::Promise<void> route(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body,
      Response& response) {
    if (auto refused = server.managementRefusal(url, headers); !refused.empty()) {
      server.managementRefused("peer", method, url, refused);
      return sendUnauthorized(response, headerTable);
    }
    if (url == "/__coworkerd/trial-load") return trial(method, headers, body, response);
    if (WorkerLogsEndpoint::matches(url)) return logs.serve(method, url, response);
    // One SQL statement on a tenant's database, as the control plane forwards it (POST
    // /v1/tenants/{t}/databases/{d}/query): sent on to the shard's owner like any request to an object.
    if (std::string_view(url.cStr()).starts_with("/__coworkerd/databases/") && method == kj::HttpMethod::POST) {
      return sqlQuery(url, headers, body, response);
    }
    if (url == "/__coworkerd/state" && method == kj::HttpMethod::GET) {
      return state().then([this, &response](std::string result) {
        auto text = kj::heap<std::string>(std::move(result));
        kj::HttpHeaders headers(headerTable);
        headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, "application/json");
        auto stream = response.send(200, "OK", headers, text->size());
        auto write = stream->write(kj::arrayPtr(text->data(), text->size()).asBytes());
        return write.attach(kj::mv(stream), kj::mv(text));
      });
    }
    return response.sendError(404, "Cap'n Proto CONNECT required", headerTable);
  }

  kj::Promise<void> restorePoint(std::string tenant, std::string name, std::string id,
      std::string input, Response& response);
  kj::Promise<void> restoreDatabase(std::string tenant, std::string name, std::string id,
      std::string operation, Response& response);

  // POST /__coworkerd/databases/<tenant>/<database>/<namespaceId>/query, with the management token: the statement's body goes to
  // the database's object (the control plane has already checked the caller's credential and the tenant).
  kj::Promise<void> sqlQuery(kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) {
    const auto started = monotonicTimeMs();
    uint32_t remaining = coworkerd::SQL_DEADLINE_MS;
    bool malformedDeadline = false;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (strcasecmp(name.cStr(), coworkerd::SQL_REMAINING_HEADER) != 0) return;
      const auto parsed = std::from_chars(value.begin(), value.end(), remaining);
      malformedDeadline = parsed.ec != std::errc{} || parsed.ptr != value.end() ||
          remaining > coworkerd::SQL_DEADLINE_MS;
    });
    if (malformedDeadline)
      co_return co_await sendJson(response, 400, "Bad Request",
          "{\"code\":\"INVALID_REQUEST\",\"reason\":\"invalid SQL forwarding deadline\"}");
    const auto sqlDeadline = started + remaining;
    constexpr uint64_t LIMIT = 1u << 20;
    std::string path(url.cStr());
    std::string resultsFormat = "ARRAY_OF_OBJECTS";
    if (auto query = path.find('?'); query != std::string::npos) {
      const auto parameters = path.substr(query + 1);
      path.resize(query);
      if (!path.ends_with("/query"))
        co_return co_await sendJson(response, 400, "Bad Request",
            R"({"code":"INVALID_REQUEST","reason":"unexpected restore parameters"})");
      if (parameters == "resultsFormat=ROWS_AND_COLUMNS") resultsFormat = "ROWS_AND_COLUMNS";
      else if (parameters != "resultsFormat=ARRAY_OF_OBJECTS") {
        co_await sendJson(response, 400, "Bad Request",
            "{\"code\":\"INVALID_REQUEST\",\"reason\":\"resultsFormat is ARRAY_OF_OBJECTS or ROWS_AND_COLUMNS\"}");
        co_return;
      }
    }
    path = path.substr(std::string("/__coworkerd/databases/").size());
    const auto first = path.find('/');
    const auto second = first == path.npos ? path.npos : path.find('/', first + 1);
    const auto third = second == path.npos ? path.npos : path.find('/', second + 1);
    if (third == path.npos && path.ends_with("/query"))
      co_return co_await sendJson(response, 400, "Bad Request",
          R"({"code":"INVALID_REQUEST","reason":"missing SQL namespace ID"})");
    const auto action = third == path.npos ? std::string() : path.substr(third);
    const bool point = action == "/restore-point";
    if (!point && action != "/query" && !action.starts_with("/restore/")) {
      co_await sendJson(response, 404, "Not Found",
          "{\"code\":\"NOT_FOUND\",\"reason\":\"POST /__coworkerd/databases/<tenant>/<database>/<namespaceId>/query\"}");
      co_return;
    }
    const auto tenant = path.substr(0, first), database = path.substr(first + 1, second - first - 1);
    const auto namespaceId = path.substr(second + 1, third - second - 1);
    if (!coworkerd::tenantName(tenant) || !coworkerd::apiName(database) || !validSha256(namespaceId))
      co_return co_await sendJson(response, 400, "Bad Request",
          R"({"code":"INVALID_REQUEST","reason":"invalid SQL target"})");
    kj::Maybe<kj::String> text;
    try { text = co_await body.readAllText(LIMIT + 1); } catch (const kj::Exception&) {}
    if (text == kj::none || KJ_ASSERT_NONNULL(text).size() > LIMIT) {
      co_await sendJson(response, 413, "Payload Too Large",
          "{\"code\":\"REQUEST_TOO_LARGE\",\"reason\":\"a statement is at most 1 MiB\"}");
      co_return;
    }
    std::string input(KJ_ASSERT_NONNULL(text).cStr(), KJ_ASSERT_NONNULL(text).size());
    if (point) co_return co_await restorePoint(tenant, database, namespaceId, std::move(input), response);
    if (action != "/query") {
      auto operation = coworkerd::data::restoreOperation(action, input);
      if (!operation)
        co_return co_await sendJson(response, 400, "Bad Request",
            R"({"code":"INVALID_REQUEST","reason":"invalid restore copy request"})");
      co_return co_await restoreDatabase(tenant, database, namespaceId, std::move(*operation), response);
    }
    auto answer = co_await queryDatabase(durable, factory, headerTable, tenant, database, namespaceId,
        std::move(input), resultsFormat, sqlDeadline);
    co_await sendJson(response, answer.status ? answer.status : 503,
        answer.status == 200 ? "OK" : "Error",
        answer.body.empty() ? std::string("{\"code\":\"STORAGE_UNAVAILABLE\",\"reason\":\"the database answered nothing\"}")
                            : std::move(answer.body));
  }

  kj::Promise<void> connectWithSlot(
      kj::StringPtr host,
      const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings,
      std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> slot) {
    KJ_REQUIRE(host == "coworkerd-peer", "invalid peer Cap'n Proto CONNECT host");
    // A peer session only with the cluster key's signature (peer-auth.h); refused, nothing of the session exists.
    auto verdict = peerAuth.verify(headers, "CONNECT", host);
    if (!verdict.refusal.empty()) {
      peerAuth.refused("peer", "CONNECT", verdict);
      response.reject(401, "Unauthorized", kj::HttpHeaders(headerTable), uint64_t(0));
      return kj::READY_NOW;
    }
    if (headerValue(headers, "x-coworkerd-peer-protocol") != "2") {
      response.reject(409, "Incompatible peer protocol", kj::HttpHeaders(headerTable), uint64_t(0));
      return kj::READY_NOW;
    }
    if (slot) slot->promote();
    kj::HttpHeaders accepted(headerTable);
    accepted.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
    accepted.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
    const auto local = peerForwarder.localPeerCapabilities();
    const auto remote = peerAuth.verifyConnectCapabilities(
        headers, verdict.connect, coworkerd::PeerAuth::ConnectDirection::REQUEST);
    peerAuth.addConnectCapabilities(accepted, verdict.connect, coworkerd::PeerAuth::ConnectDirection::RESPONSE, local);
    response.accept(200, "OK", accepted);
    auto liveness = std::make_shared<coworkerd::PeerReceiveLiveness>(peerForwarder.livenessClock());
    coworkerd::CoarseTwoPartyServer rpcServer(rpc::PeerServer::Client(kj::heap<PeerBootstrap>(
        server, peerForwarder, durable, logPort, factory, headerTable, liveness, !verdict.keyTag.empty(),
        local & remote)));
    auto session = rpcServer.accept(connection, &peerForwarder.messageCounts()).exclusiveJoin(liveness->whenExpired());
    if (verdict.keyTag.empty()) return kj::mv(session).attach(std::move(liveness), std::move(slot));
    // A session accepted with a key that later leaves the key file ends windowMs after it left.
    return kj::mv(session).exclusiveJoin(peerAuth.retired(verdict.keyTag).then(
        [this, tag = verdict.keyTag]() { peerAuth.sessionRetired(tag); })).attach(std::move(liveness), std::move(slot));
  }

  kj::Promise<void> connect(
      kj::StringPtr host,
      const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings settings) override {
    std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> slot;
    if (inboundBudget) {
      slot = inboundBudget->tryAcquirePending();
      if (!slot) {
        response.reject(503, "Service Unavailable", kj::HttpHeaders(headerTable), uint64_t(0));
        return kj::READY_NOW;
      }
    }
    return connectWithSlot(host, headers, connection, response, settings, std::move(slot));
  }

private:
  ServerCore& server;
  const kj::HttpHeaderTable& headerTable;
  kj::Function<kj::Promise<void>(kj::HttpMethod, const kj::HttpHeaders&, kj::AsyncInputStream&, Response&)> trial;
  WorkerLogsEndpoint& logs;
  kj::Function<kj::Promise<std::string>()> state;
  coworkerd::PeerAuth& peerAuth;
  DurableDispatch& durable;
  capnp::HttpOverCapnpFactory& factory;
  PeerForwarder& peerForwarder;
  coworkerd::DurableLogPort& logPort;
  std::shared_ptr<coworkerd::PeerInboundSessionBudget> inboundBudget;
};

}  // namespace
