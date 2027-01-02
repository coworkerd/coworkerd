#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"
#include "serving/server-core.h"
#include "serving/rejection.h"
#include "serving/admission-http.h"
#include "serving/peer-forwarder.h"
#include "serving/peer-server.h"
#include "serving/http-forwarder.h"
#include "serving/trial-service.h"
#include "serving/ingress-policy.h"

#include "asset-layer.h"
#include "catalog/gateway-ingress.h"
#include "event-loop.h"
#include "forwarding-loop.h"
#include "reasons.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "native-resource-plan.h"
#include "membership.h"
#include "platform-definition.h"
#include "deployment.h"
#include "process-pool.h"
#include "peer-execution.h"
#include "request-lease.h"
#include "tenancy.h"
#include "catalog/runtime-consumers.h"
#include "selected-ingress.h"

#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/one-of.h>
#include <kj/string.h>
#include <kj/time.h>

#include <algorithm>
#include <array>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace {

class GatewayService final: public coworkerd::SelectedIngressOwner {
public:
  GatewayService(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      HttpForwarder& forwarder,
      TrialService& trials,
      WorkerLogsEndpoint& logs,
      const kj::HttpHeaderTable& headerTable, coworkerd::catalog::GatewayIngress* tenantIngress)
      : server(server), peerForwarder(peerForwarder), forwarder(forwarder), trials(trials), logs(logs),
        headerTable(headerTable), assets(server.assetLayer(headerTable)), tenantIngress(tenantIngress) {
    if (tenantIngress) server.useCatalogSources(*tenantIngress);
  }

  kj::Promise<void> request(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      Response& response) override {
    return requestSelected({}, method, url, headers, requestBody, response);
  }

  bool usesNativeIngressPreparation() const override { return true; }
  bool selectsIngressOnControl() const override { return tenantIngress != nullptr; }

  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareSelected(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected) override {
    return prepareIngress(std::move(selected), nullptr);
  }
  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareSelectedWithTransport(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      coworkerd::IngressAttemptOpener& opener) override {
    return prepareIngress(std::move(selected), &opener);
  }
  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareIngress(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      coworkerd::IngressAttemptOpener* opener) {
    KJ_REQUIRE(selected != nullptr && selected->http.has_value());
    // Decide compatibility before any admission side effects. The catalog
    // only knows whether it needs a placement callback after selection.
    const bool needsSocketHandoff = selected->http->webSocket && !selected->socketReports;
    if (tenantIngress) {
      if (needsSocketHandoff || selected->path.starts_with("/__coworkerd/") ||
          (!opener && server.placementConfig().ingressPlacement))
        co_return tenantIngress->prepare(*this, std::move(selected));
      tenantIngress->checkRequest(*this, selected);
    } else {
      const auto& selection = selected->selection;
      if (selection.kind != coworkerd::DeploymentState::Selection::Kind::SELECTED ||
          (selection.version->assets && !selected->assetRouteDeadline) || selected->path.starts_with("/__coworkerd/") ||
          (!opener && server.placementConfig().ingressPlacement &&
              !server.placementConfig().hasPlacement(selection.version->workerId)) ||
          needsSocketHandoff)
        co_return std::nullopt;
    }
    auto life = std::make_shared<PreparedIngressLifetime>(server);
    selected->http->wait.finish();
    life->releasedAtNanos = selected->releasedAtNanos;
    try {
      // Once the receiving loop has committed a native grant, its execution
      // policy owns the cutoff. Never race that execution with a second HTTP
      // response from the placement coroutine.
      using Result = std::optional<coworkerd::PreparedIngressResult>;
      auto cutoff = server.ingressCutoff().then([]() -> kj::Promise<Result> {
        KJ_FAIL_REQUIRE("drain cutoff resolved without rejection");
      }, [attempts = selected->attempts](kj::Exception&& error) -> kj::Promise<Result> {
        if (!attempts->endPlacement()) return kj::NEVER_DONE;
        return kj::mv(error);
      });
      co_return co_await prepareLocalIngress(std::move(selected), life, opener).exclusiveJoin(kj::mv(cutoff));
    } catch (const kj::Exception& error) {
      if (ServerCore::drainCut(error)) {
        server.countCutIngress();
        co_return preparedResponse(503, rejectionJson("RESULT_UNCERTAIN", "request cut at the Server's drain deadline", 0), life);
      }
      std::cerr << "[server] ingress preparation failed: " << cleanReason(error.getDescription().cStr()) << std::endl;
      co_return preparedResponse(500, rejectionJson("RESULT_UNCERTAIN", "Coworkerd execution failed", 0), life);
    }
  }

  void observeForwardingRefusals(uint64_t count) override {
    InvocationRejection refusal{503, "OVERLOADED", ""};
    server.observeLocalRefusal(refusal, "localIngress", count);
  }

  void observePeerForwardingRefusals(uint64_t ingressCount, uint64_t bindingCount) override {
    if (ingressCount != 0) {
      server.observeRefusal(server.nodeResourceRefusal("node peer invocation memory", true),
          "peerIngress", ingressCount);
    }
    if (bindingCount != 0) {
      server.observeRefusal(server.nodeResourceRefusal("node peer invocation memory", false),
          "peerBinding", bindingCount);
    }
  }

  kj::Promise<void> requestSelected(std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody, Response& response) override {
    auto tracked = kj::heap<TrackingHttpResponse>(response);
    auto request = kj::evalNow([&]() {
      return routeRequest(method, url, headers, requestBody, *tracked, std::move(selected));
    });
    // A request (not a management endpoint) still in flight at the drain deadline is cut.
    if (!std::string_view(url.cStr()).starts_with("/__coworkerd/")) request = request.exclusiveJoin(server.ingressCutoff());
    return request.catch_([this, ptr = tracked.get()](kj::Exception&& error) -> kj::Promise<void> {
      return requestFailure(*ptr, kj::mv(error));
    }).attach(std::move(tracked));
  }

private:
  kj::Promise<void> requestFailure(TrackingHttpResponse& response, kj::Exception error) {
    if (ServerCore::drainCut(error)) {
      server.countCutIngress();
      std::cerr << "[server] RESULT_UNCERTAIN: ingress request cut at the drain deadline" << std::endl;
      if (response.hasStarted()) return std::move(error);
      return sendText(response, 503, "Service Unavailable",
          rejectionJson("RESULT_UNCERTAIN", "request cut at the Server's drain deadline", 0), "application/json");
    }
    std::cerr << "[server] request failed: " << cleanReason(error.getDescription().cStr()) << std::endl;
    if (response.hasStarted()) return std::move(error);
    return response.sendError(500, "Coworkerd execution failed", headerTable);
  }

  struct LocalRootFailure { uint status; std::string body; };
  struct LocalRootExecution {
    ServerCore::RootPreparation preparation;
    std::shared_ptr<AdmissionSlot> slot;
    std::string targetKey;
  };
  using LocalRootPreparation = kj::OneOf<LocalRootFailure, LocalRootExecution>;

  LocalRootFailure localFailure(const InvocationRejection& failure, double deadline) {
    return {failure.status, refusalBody(failure, deadline)};
  }

  // Control-only local preparation, after live route/tenant, resource, asset,
  // upgrade and placement checks in routeRequest. No client body or response
  // enters this coroutine and it does not open the native execution transport.
  // Re-admission after each asynchronous preparation retains the same slot.
  kj::Promise<LocalRootPreparation> prepareLocalRoot(coworkerd::DeploymentState::Selection selected,
      double deadline, std::shared_ptr<coworkerd::RequestLease> requestLease, SharedPathTiming timing, bool mailbox = false,
      std::shared_ptr<const WorkerSource> source = {}) {
    auto admitted = co_await server.admit(selected.version->workerId, true, deadline);
    pathMark(timing, "admission-end");
    if (admitted.refused) co_return localFailure(*admitted.refused, deadline);
    auto slot = std::move(admitted.slot);
    slot->timing = timing;
    pathMark(timing, "code-start");
    auto unavailable = co_await server.prepareWorkerCode(*selected.version, deadline, *slot, source);
    pathMark(timing, "code-end");
    if (!unavailable.empty()) {
      server.rejectVersionUnavailable(unavailable);
      server.observeLocalRefusal(server.refusal("VERSION_UNAVAILABLE", unavailable, 409, true), "localIngress");
      co_return LocalRootFailure{409, rejectionJson("VERSION_UNAVAILABLE", unavailable, deadline)};
    }
    if (remainingLeaseMs(deadline) == 0) {
      auto failure = server.refusal("LEASE_EXPIRED", "lease expired before root execution", 410, true);
      server.observeLocalRefusal(failure, "localIngress");
      co_return localFailure(failure, deadline);
    }
    if (auto missing = server.secretRefusal(*selected.version, true, false, source.get())) {
      server.observeLocalRefusal(*missing, "localIngress");
      co_return LocalRootFailure{missing->status, rejectionJson(missing->code, missing->reason, deadline)};
    }
    auto current = co_await server.admit(selected.version->workerId, true,
        deadline, true, false, nullptr, slot);
    if (current.refused) co_return localFailure(*current.refused, deadline);
    auto check = co_await server.loadCheck(selected.version, "", deadline, true, {}, source);
    if (check.refusal) {
      server.observeLocalRefusal(*check.refusal, "localIngress");
      if (check.refusal->code == "LOAD_FAILED")
        server.loadFailed(*selected.version, *check.refusal, server.placementConfig().serverId, "ingress", false);
      co_return localFailure(*check.refusal, deadline);
    }
    current = co_await server.admit(selected.version->workerId, true,
        deadline, true, false, nullptr, slot);
    if (current.refused) co_return localFailure(*current.refused, deadline);
    try {
      auto targetKey = selected.version->key();
      auto execution = server.prepareRequest(std::move(selected.version), "ingress", std::move(selected.pins),
          deadline, slot, check, std::move(requestLease), mailbox);
      co_return LocalRootExecution{kj::mv(execution), std::move(slot), std::move(targetKey)};
    } catch (const ProcessUnavailable& error) {
      auto failure = server.processRefusal(error, true);
      server.observeLocalRefusal(failure, "localIngress");
      co_return localFailure(failure, deadline);
    }
  }

  coworkerd::PreparedIngressResult preparedResponse(uint status, std::string body,
      std::shared_ptr<PreparedIngressLifetime> life) {
    return coworkerd::PreparedIngressHttp{kj::heap<PreparedIngressResponseService>(
        kj::heap<LeaseRejectionHttpService>(headerTable, status, statusText(status), std::move(body)), std::move(life))};
  }

  class PreparedLocalHttp final: public kj::HttpService {
  public:
    PreparedLocalHttp(GatewayService& owner, LocalRootExecution local,
        std::shared_ptr<PreparedIngressLifetime> life, std::string host)
        : owner(owner), local(kj::mv(local)), life(std::move(life)), host(std::move(host)) {}
    ~PreparedLocalHttp() noexcept(false) {
      life->releaseLegacyLease();
    }
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      auto tracked = kj::heap<TrackingHttpResponse>(response);
      auto exchange = run(method, url, headers, body, *tracked).exclusiveJoin(owner.server.ingressCutoff());
      return exchange.catch_([this, ptr = tracked.get()](kj::Exception&& error) {
        return owner.requestFailure(*ptr, kj::mv(error));
      }).attach(kj::mv(tracked), kj::defer([life = life] { life->end(); }));
    }
  private:
    kj::Promise<void> run(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) {
      OpenEvent opened{nullptr, kj::READY_NOW};
      std::optional<InvocationRejection> processFailure;
      try { opened = owner.server.startExecutionPreparation(kj::mv(local.preparation)); }
      catch (const ProcessUnavailable& error) { processFailure = owner.server.processRefusal(error, true); }
      if (processFailure) {
        owner.server.observeLocalRefusal(*processFailure, "localIngress");
        co_return co_await owner.sendText(response, processFailure->status, statusText(processFailure->status),
            refusalBody(*processFailure, local.slot->deadline), "application/json");
      }

      auto release = std::move(opened.requestReleased); opened.requestReleased = {};
      KJ_DEFER(if (release) release((owner.server.clock().now() - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS));
      kj::Maybe<kj::Exception> failed;
      try { co_await kj::mv(opened.ready); }
      catch (const kj::Exception& error) { failed = error.clone(); }
      KJ_IF_SOME(error, failed) {
        const auto failure = owner.server.ordinaryOpenFailure(*local.slot, error);
        owner.server.observeLocalRefusal(failure, "localIngress");
        co_return co_await owner.sendText(response, failure.status, statusText(failure.status),
            refusalBody(failure, local.slot->deadline), "application/json");
      }
      opened.ready = kj::READY_NOW;
      co_await owner.forwarder.forward(std::move(opened), method, kj::str("http://", host.c_str(), url),
          headers.clone(), body, response, life->lease, life->timing, local.targetKey, std::move(life->socket));
    }
  private:
    GatewayService& owner;
    LocalRootExecution local;
    std::shared_ptr<PreparedIngressLifetime> life;
    std::string host;
  };

  class PreparedPlacedHttp final: public kj::HttpService {
  public:
    PreparedPlacedHttp(GatewayService& owner, rpc::EventDispatcher::Client dispatcher,
        std::shared_ptr<PreparedIngressLifetime> life, std::string host, std::string target, bool proxy)
        : owner(owner), dispatcher(std::move(dispatcher)), life(std::move(life)), host(std::move(host)),
          target(std::move(target)), proxy(proxy) {
      if (proxy) owner.server.proxyIngress(true);
    }
    ~PreparedPlacedHttp() noexcept(false) {
      life->releaseLegacyLease();
      if (proxy) owner.server.proxyIngress(false);
    }
    kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
        kj::AsyncInputStream& body, Response& response) override {
      KJ_REQUIRE(!used, "prepared placement already consumed"); used = true;
      auto tracked = kj::heap<TrackingHttpResponse>(response);
      auto exchange = owner.forwarder.forward({std::move(dispatcher), kj::READY_NOW}, method,
          kj::str("http://", host.c_str(), url), headers.clone(), body, *tracked, life->lease,
          life->timing, target, std::move(life->socket)).exclusiveJoin(owner.server.ingressCutoff());
      return exchange.catch_([this, ptr = tracked.get()](kj::Exception&& error) {
        return owner.requestFailure(*ptr, kj::mv(error));
      }).attach(kj::mv(tracked), kj::defer([life = life] { life->end(); }));
    }
  private:
    GatewayService& owner;
    rpc::EventDispatcher::Client dispatcher;
    std::shared_ptr<PreparedIngressLifetime> life;
    std::string host, target;
    bool proxy, used = false;
  };

  InvocationRejection drainingIngressRefusal() {
    // Both local entry paths reject a new root before dispatch. A connected
    // call cut at the drain deadline has no such retry guarantee.
    server.countDrainRefusal("localIngress");
    auto refusal = server.drainingRefusal(true);
    refusal.notExecuted = refusal.retryable = true;
    return refusal;
  }

  kj::Promise<std::optional<coworkerd::PreparedIngressResult>> prepareLocalIngress(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      std::shared_ptr<PreparedIngressLifetime> life, coworkerd::IngressAttemptOpener* opener) {
    const auto deadline = selected->assetRouteDeadline.value_or(server.rootDeadline());
    const auto reject = [&](const InvocationRejection& failure) {
      server.observeLocalRefusal(failure, "localIngress");
      return preparedResponse(failure.status, refusalBody(failure, deadline), life);
    };
    if (server.draining()) co_return reject(drainingIngressRefusal());
    auto selection = selected->selection;
    if (!tenantIngress) {
      server.noteSelectedRoute(selection);
      if (auto unavailable = server.selectedIngressRefusal(selection); !unavailable.first.empty())
        co_return reject(server.refusal(unavailable.first, unavailable.second, 503, true));
      if (auto unavailable = server.tenantUnavailable(coworkerd::tenantOf(selection.version->workerId)); !unavailable.empty())
        co_return reject(server.refusal("TENANT_UNAVAILABLE", unavailable, 503, true));
    }
    if (server.requestDescriptorsOverBudget())
      co_return reject(server.nodeResourceRefusal("node descriptors", true));
    std::unique_ptr<coworkerd::catalog::PendingPlacement> placement;
    std::string getAuthority;
    if (tenantIngress) {
      kj::HttpHeaders headers(headerTable);
      for (const auto& [name, value]: selected->http->headers) headers.addPtrPtr(name.c_str(), value.c_str());
      if (server.httpAdmission) {
        KJ_IF_SOME(host, headers.get(kj::HttpHeaderId::HOST)) { getAuthority.assign(host.cStr(), host.size()); }
      }
      auto resolved = co_await tenantIngress->resolve(
          selected->http->method, selected->http->url.c_str(), headers, deadline);
      using Reply = kj::Own<coworkerd::PreparedHttpReply>;
      if (resolved.is<Reply>()) {
        co_return coworkerd::PreparedIngressHttp{kj::heap<PreparedIngressResponseService>(
            kj::mv(resolved.get<Reply>()), life, true)};
      }
      // The request views outlive placement. Only the grant crosses loops.
      auto& admitted = resolved.get<coworkerd::catalog::AdmittedIngress>();
      life->source = admitted.takeSource();
      life->request.emplace(std::move(admitted.request));
      selection = std::move(admitted.selection);
      placement = std::move(admitted.placement);
    }
    life->coldRoute = server.beginThreadedColdRoute(*selection.version, life->source.get());
    if (!life->coldRoute.empty()) {
      pathMark(life->timing, "cold-yield-start");
      co_await coworkerd::yieldForIngress(server.clock());
      pathMark(life->timing, "cold-yield-end");
    }
    if (life->timing) life->timing->target = selection.version->key();
    pathMark(life->timing, "route");
    const bool upgrade = selected->socketReports != nullptr;
    const auto tenant = coworkerd::tenantOf(selection.version->workerId);
    if (auto refused = server.nodeMemoryRefusal(ServerCore::MemoryWork::FORWARD)) {
      if (upgrade) server.webSockets().noteRefusal(tenant);
      co_return reject(*refused);
    }
    if (upgrade) {
      auto& sockets = server.webSockets();
      life->attempts = selected->attempts;
      life->socket = std::make_unique<IngressWebSocket>(sockets, tenant);
      if (!life->socket->reserved) {
        auto refused = server.refusal("WEBSOCKET_NODE_CAPACITY", sockets.fullReason(), 503, true);
        refused.inFlight = sockets.inUse();
        refused.limit = sockets.limit();
        refused.notExecuted = refused.retryable = true;
        co_return reject(refused);
      }
      life->socket->workerId = selection.version->workerId;
      life->socket->versionId = selection.version->versionId;
    }
    life->lease = std::make_shared<coworkerd::RequestLease>(server.clock());
    // Both placement and pinned-local execution release a grant. Publish
    // only the selected self version. Object placement stays per operation.
    auto publishHttp = [&](coworkerd::ExecutionGrant& grant) {
      if (!tenantIngress || !server.httpAdmission || upgrade || !life->request || !life->source ||
          selected->http->method != kj::HttpMethod::GET || getAuthority.empty() || !selection.version ||
          !selection.pins || selection.pins->size() != 1) return;
      const auto& version = *selection.version;
      const auto& source = *life->source;
      if (version.assets || !version.secrets.empty() || !version.bindings.empty() ||
          source.attached() || source.needsPolicy() || !server.pinMatches(selection.pins, source.bound().pin) ||
          source.bound().pin != coworkerd::versionPin(version)) return;
      if (!version.durableObjects.empty() || !version.declaredClasses.empty()) {
        if (server.placementConfig().ingressPlacement || version.durableObjects.empty()) return;
        for (const auto& binding: version.durableObjects)
          if (!binding.database.empty() || source.namespaceId(binding.className).empty()) return;
      }
      if (auto load = std::get_if<coworkerd::OrdinaryLoad>(&grant.load); load && load->secrets.empty()) {
        const auto budget = server.invocationBudget(version, &source);
        load->httpAdmission = server.httpAdmission;
        load->httpWorker = version.workerId;
        tenantIngress->publishGet(life->request->views().source, getAuthority, selected->path,
            load->route, budget.subrequestLimit, static_cast<uint64_t>(server.assetTtlMs()), life->source);
      }
    };
    if (server.placementConfig().ingressPlacement && !server.placementConfig().hasPlacement(selection.version->workerId)) {
      KJ_REQUIRE(opener != nullptr);
      auto allocation = server.allocateRoot(selection.pins, deadline);
      allocation.workerSource = life->source;
      allocation.webSocketUpgrade = upgrade;
      allocation.requestLease = life->lease; allocation.timing = life->timing;
      if (life->socket) life->socket->treeId = allocation.treeId;
      pathMark(life->timing, "allocate-root");
      bool proxy = false, nativeOpened = false, peerOpened = false;
      auto open = [&](ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot)
          -> kj::Promise<OpenEvent> {
        auto grant = server.releaseIngressExecution(preparation);
        if (!grant) co_return server.startExecutionPreparation(kj::mv(preparation));
        publishHttp(*grant);
        if (upgrade) server.markSocketHandoffParent(*slot);
        auto policy = kj::heap<LocalIngressExecutionPolicy>(server, headerTable, slot, life, selection.version->key(),
            selected->socketReports);
        life->nativeLeaseReports = true;
        kj::Maybe<kj::Exception> failure;
        try { co_await opener->open({std::move(*grant), kj::mv(policy)}); }
        catch (const kj::Exception& error) { failure = error.clone(); }
        server.drainExecutionReports();
        KJ_IF_SOME(error, failure) {
          life->nativeLeaseReports = false;
          try { co_await slot->process->rejectAfterCrash(error.clone()); }
          catch (const kj::Exception&) {}
          server.drainExecutionReports();
          co_return co_await kj::Promise<OpenEvent>(error.clone());
        }
        nativeOpened = true;
        co_return OpenEvent{nullptr, kj::READY_NOW};
      };
      std::function<kj::Promise<InvocationAttempt>(std::string, RemoteInvocationData)> remoteOpen;
      if (opener->supportsPeerAttempts()) {
        remoteOpen = [&](std::string targetServerId, RemoteInvocationData invocation)
            -> kj::Promise<InvocationAttempt> {
          const auto& config = server.placementConfig();
          auto peer = server.member(targetServerId);
          if (peer == nullptr) {
            auto reason = ("target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + ": node=") + targetServerId;
            server.rejectPeerUnavailable(reason);
            co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
          }
          if (remainingLeaseMs(invocation.expiresAtMonotonicMs) == 0) {
            server.rejectExpiredLease("lease expired before forwarding");
            co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
          }
          const auto identity = peer->address + "#" + peer->epoch;
          coworkerd::RemotePeerAttempt attempt{
              targetServerId,
              peer->address,
              peer->epoch,
              identity,
              config.peerTimeoutMs,
              invocation.workerId,
              invocation.versionId,
              invocation.contentHash,
              invocation.definitionHash,
              invocation.treeId,
              invocation.parentInvocationId,
              invocation.expiresAtMonotonicMs,
              invocation.depth,
              invocation.placementHops,
              invocation.alreadyPlaced,
              invocation.originServerId,
              invocation.callSequence,
              invocation.orderSequence,
              invocation.pins,
              invocation.ingressRoot,
              invocation.ingressServerId,
              invocation.entrypoint,
              invocation.preferIdle,
              invocation.webSocketUpgrade,
          };
          auto proxyState = std::make_shared<ProxyIngressState>(server);
          auto policy = kj::heap<RemoteIngressExecutionPolicy>(
              server, headerTable, life, targetServerId, selection.version->key(),
              invocation.expiresAtMonotonicMs, proxyState, selected->socketReports);
          auto outcome = co_await opener->openPeer(std::move(attempt), kj::mv(policy));
          if (outcome.remoteInvocationBytes != 0) {
            server.observeRemoteInvocationSize(outcome.remoteInvocationBytes, outcome.remoteInvocationPinCount);
          }
          using Outcome = coworkerd::RemotePeerAttemptResult::Outcome;
          switch (outcome.outcome) {
            case Outcome::ACCEPTED:
              proxyState->activate();
              life->nativeLeaseReports = true;
              if (life->socket) {
                life->socket->forwarded = true;
                life->socket->executingNodeId = targetServerId;
                pathMark(life->timing, "peer-websocket-direct");
              }
              peerOpened = true;
              co_return InvocationAttempt{nullptr, std::nullopt, false, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            case Outcome::REJECTED: {
              auto refused = outcome.rejection.value_or(server.refusal("PEER_UNAVAILABLE", "peer rejected invocation"));
              const bool retry = rerouteAfter(refused);
              co_return InvocationAttempt{nullptr, std::move(refused), retry, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
            case Outcome::LOCAL_OVERLOAD: {
              // Local attempt memory exhaustion must not blame or avoid the peer.
              auto reason = outcome.detail.empty() ? std::string("node ingress attempt memory") : outcome.detail;
              auto refused = server.refusal("OVERLOADED", reason, 503, true);
              refused.notExecuted = true;
              refused.retryable = true;
              co_return InvocationAttempt{nullptr, std::move(refused), false, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
            case Outcome::STALE_MEMBER: {
              auto reason = outcome.detail.empty()
                  ? ("target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + " or its identity changed before dispatch: node=") + targetServerId
                  : outcome.detail;
              server.rejectPeerUnavailable(reason);
              co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
            case Outcome::CONNECT_FAILED: {
              auto reason = "peer unavailable node=" + targetServerId + " detail=" + outcome.detail;
              server.rejectPeerUnavailable(reason);
              peerForwarder.countPeerUnavailable(targetServerId);
              co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true, true,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
            case Outcome::OBJECT_OPEN_LOST:
              KJ_FAIL_REQUIRE("object open result returned for ordinary ingress");
            case Outcome::UNCERTAIN: {
              auto reason = "peer open result uncertain node=" + targetServerId + " detail=" + outcome.detail;
              std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
              co_return InvocationAttempt{nullptr, server.refusal("RESULT_UNCERTAIN", reason), false, false,
                  outcome.attemptStartedAtMs, outcome.sessionOpenedAtMs, identity};
            }
          }
          KJ_UNREACHABLE;
        };
      }
      std::string placedOn;
      auto dispatcher = co_await peerForwarder.place(selection.version, allocation, &proxy,
          upgrade ? &placedOn : nullptr, open, remoteOpen);
      placement.reset();
      if (nativeOpened || peerOpened) {
        KJ_REQUIRE(!nativeOpened || !proxy);
        server.recordHttpForward(true);
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressOpened{});
      }
      if (life->socket) {
        life->socket->forwarded = proxy;
        life->socket->executingNodeId = std::move(placedOn);
      }
      co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{
          kj::heap<PreparedPlacedHttp>(*this, std::move(dispatcher), life, selected->host,
              selection.version->key(), proxy)});
    }
    auto localResult = co_await prepareLocalRoot(selection, deadline, life->lease, life->timing, true, life->source);
    placement.reset();
    if (localResult.is<LocalRootFailure>()) {
      auto& failure = localResult.get<LocalRootFailure>();
      co_return preparedResponse(failure.status, std::move(failure.body), life);
    }
    auto& local = localResult.get<LocalRootExecution>();
    if (life->socket) life->socket->treeId = local.slot->process->treeId;
    try {
      auto grant = server.releaseIngressExecution(local.preparation);
      if (grant) {
        if (!server.placementConfig().ingressPlacement) publishHttp(*grant);
        if (upgrade) server.markSocketHandoffParent(*local.slot);
        life->nativeLeaseReports = true;
        auto policy = kj::heap<LocalIngressExecutionPolicy>(server, headerTable, local.slot, life, local.targetKey,
            selected->socketReports);
        server.recordHttpForward(true);
        co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressExecution{std::move(*grant), kj::mv(policy)});
      }
    } catch (const ProcessUnavailable& error) {
      co_return reject(server.processRefusal(error, true));
    }
    // A fixture/nontransferable preparation already owns its reservation. Run
    // exactly that preparation, rather than returning compatibility and doing
    // route/admission/load/preparation a second time.
    co_return coworkerd::PreparedIngressResult(coworkerd::PreparedIngressHttp{
        kj::heap<PreparedLocalHttp>(*this, kj::mv(local), std::move(life), selected->host)});
  }

  kj::Promise<void> routeRequest(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      Response& response, std::shared_ptr<const coworkerd::SelectedIngressRequest> prepared) {
    // The management endpoints: with a token set, nothing under /__coworkerd/ but ready and
    // probe runs without it.
    if (auto refused = server.managementRefusal(url, headers); !refused.empty()) {
      server.managementRefused("ingress", method, url, refused);
      co_return co_await sendUnauthorized(response, headerTable);
    }
    if (method == kj::HttpMethod::POST && url == "/__coworkerd/test-control-pause" &&
        coworkerd::pauseControlForTest()) {
      co_return co_await sendText(response, 200, "OK", "resumed\n", "text/plain");
    }
    if (url == "/__coworkerd/probe") {
      // Liveness: the process serves, whatever its readiness or drain.
      co_return co_await sendText(response, 200, "OK", "alive\n", "text/plain");
    }
    if (url == "/__coworkerd/ready") {
      // Not ready once draining: a front load balancer takes the Server out.
      const bool ready = server.processesReady() && !server.draining();
      co_return co_await sendText(response, ready ? 200 : 503, ready ? "OK" : "Service Unavailable",
          server.draining() ? "draining\n" : "ready\n", "text/plain");
    }
    if (url == "/__coworkerd/drain" || url == "/__coworkerd/drain?wait=1") {
      // POST starts the exit, as the first SIGTERM does (idempotent); GET shows its progress;
      // GET ?wait=1 answers once the lease is revoked, just before the process exits.
      if (method == kj::HttpMethod::POST && url == "/__coworkerd/drain") {
        server.requestDrain("endpoint");
        co_return co_await sendText(response, 200, "OK", server.drainJson(), "application/json");
      }
      if (method != kj::HttpMethod::GET) {
        co_return co_await sendText(response, 405, "Method Not Allowed",
            "{\"code\":\"METHOD_NOT_ALLOWED\",\"reason\":\"POST /__coworkerd/drain starts the exit; GET shows it\"}", "application/json");
      }
      if (url == "/__coworkerd/drain") co_return co_await sendText(response, 200, "OK", server.drainJson(), "application/json");
      if (!server.draining()) {
        co_return co_await sendText(response, 409, "Conflict",
            "{\"code\":\"NOT_DRAINING\",\"reason\":\"the Server is not draining\"}", "application/json");
      }
      ++server.pendingDrainResponses;
      KJ_DEFER(--server.pendingDrainResponses);
      auto record = co_await server.waitForDrainEnd();
      co_return co_await sendText(response, 200, "OK", record, "application/json");
    }
    if (std::string(url.cStr()).starts_with("/__coworkerd/process-placement?workers=")) {
      auto query = std::string(url.cStr()).substr(std::string("/__coworkerd/process-placement?workers=").size());
      std::vector<std::string> workers; std::istringstream input(query); std::string worker;
      while (std::getline(input, worker, ',')) { KJ_REQUIRE(coworkerd::workerFullName(worker), "invalid debug workerId"); workers.push_back(worker); }
      co_return co_await sendText(response, 200, "OK", server.processPlacement(workers), "application/json");
    }
    if (std::string(url.cStr()).starts_with("/__coworkerd/placement?")) {
      auto query = std::string(url.cStr()).substr(std::string("/__coworkerd/placement?workers=").size());
      std::vector<std::string> workers; std::istringstream input(query); std::string worker;
      while (std::getline(input, worker, ',')) { KJ_REQUIRE(coworkerd::workerFullName(worker), "invalid debug workerId"); workers.push_back(worker); }
      co_return co_await sendText(response, 200, "OK", server.debugPlacement(workers), "application/json");
    }
    if (url == "/__coworkerd/deployment") {
      co_return co_await sendText(response, 200, "OK", server.deploymentJson(), "application/json");
    }
    if (url == TrialService::PATH) {
      co_return co_await trials.serve(method, headers, requestBody, response);
    }
    if (WorkerLogsEndpoint::matches(url)) {
      co_return co_await logs.serve(method, url, response);
    }
    constexpr std::string_view socketStatePrefix = "/__coworkerd/state?managedSocket=";
    const std::string_view stateUrl(url.cStr(), url.size());
    if (stateUrl.starts_with(socketStatePrefix)) {
      const auto id = stateUrl.substr(socketStatePrefix.size());
      if (method != kj::HttpMethod::GET) {
        co_return co_await sendText(response, 405, "Method Not Allowed",
            "{\"code\":\"METHOD_NOT_ALLOWED\",\"reason\":\"managed socket state requires GET\"}", "application/json");
      }
      if (id.empty()) {
        co_return co_await sendText(response, 400, "Bad Request",
            "{\"code\":\"INVALID_SOCKET_ID\",\"reason\":\"expected a managed socket ID\"}", "application/json");
      }
      if (auto detail = server.webSockets().managedSocketState(id)) {
        co_return co_await sendText(response, 200, "OK", *detail, "application/json");
      }
      co_return co_await sendText(response, 404, "Not Found",
          "{\"code\":\"WEBSOCKET_NOT_FOUND\",\"reason\":\"no managed socket with that ID\"}", "application/json");
    }
    if (url == "/__coworkerd/state") {
      co_return co_await sendText(
          response, 200, "OK",
          co_await server.stateJson(peerForwarder.stateJson(), peerForwarder.avoidanceJson(), peerForwarder.connectBudgetJson()), "application/json");
    }
    {
      const std::string_view target(url.cStr());
      const auto path = target.substr(0, target.find('?'));
      if (path == "/__coworkerd/rotate" || path == "/__coworkerd/rotation") {
        co_return co_await sendText(response, 410, "Gone",
            R"({"code":"ROTATION_REMOVED","reason":"Drain and replace one node at a time with its matching release."})",
            "application/json");
      }
    }
    if (url == "/__coworkerd/reload") {
      if (method != kj::HttpMethod::POST) {
        co_return co_await sendText(response, 405, "Method Not Allowed",
            "{\"code\":\"METHOD_NOT_ALLOWED\",\"reason\":\"reload requires POST\"}", "application/json");
      }
      if (server.draining()) {
        co_return co_await sendText(response, 409, "Conflict",
            "{\"code\":\"SERVER_DRAINING\",\"reason\":\"a draining Server applies no deployment change\"}", "application/json");
      }
      if (server.placementConfig().desiredState.backend != "file") {
        co_return co_await sendText(response, 409, "Conflict",
            "{\"code\":\"RELOAD_UNAVAILABLE\",\"reason\":\"reload is only available for the file backend\"}", "application/json");
      }
      server.reload();
      co_return co_await sendText(
          response, 200, "OK",
          co_await server.stateJson(peerForwarder.stateJson(), peerForwarder.avoidanceJson(), peerForwarder.connectBudgetJson()), "application/json");
    }

    // Compatibility preparations retain the wait until this second RPC.
    // No suspension between releasing the wait and entering the active count.
    if (prepared && prepared->http) prepared->http->wait.finish();
    if (server.draining()) {
      // A new root while draining: refused before anything executes; the client (or the
      // front load balancer) sends it to another Server.
      auto refusal = drainingIngressRefusal();
      server.observeLocalRefusal(refusal, "localIngress");
      co_return co_await sendText(response, 503, "Service Unavailable",
          refusalBody(refusal, 0), "application/json");
    }
    // Counted until the response is complete, wherever the root executes (the Server's drain).
    server.ingressBegin();
    KJ_DEFER(server.ingressEnd());
    auto timing = pathTiming("ingress");
    std::string host = prepared ? prepared->host : "localhost";
    if (!prepared) {
      KJ_IF_SOME(value, headers.get(kj::HttpHeaderId::HOST)) { host = value.cStr(); }
      host = coworkerd::ingressHost(std::move(host));
    }
    const auto path = prepared ? prepared->path : coworkerd::ingressPath(url.cStr());
    const auto deadline = prepared && prepared->assetRouteDeadline ? *prepared->assetRouteDeadline : server.rootDeadline();
    coworkerd::DeploymentState::Selection selected;
    if (!tenantIngress) {
      selected = prepared ? prepared->selection : server.route(host, path);
      if (prepared) {
        server.noteSelectedRoute(selected);
      }
      if (selected.kind != coworkerd::DeploymentState::Selection::Kind::SELECTED) {
        // Nothing executed: no route, a broken route, or a Worker whose
        // deployment state is invalid at this revision.
        using Kind = coworkerd::DeploymentState::Selection::Kind;
        const bool missing = selected.kind == Kind::NOT_FOUND;
        const std::string code = missing ? "ROUTE_NOT_FOUND" : selected.kind == Kind::ROUTE_INVALID ? "ROUTE_INVALID" : "WORKER_INVALID";
        const std::string reason = missing ? "no route matched " + host + path :
            (selected.kind == Kind::ROUTE_INVALID ? "route " : "Worker ") +
            (selected.kind == Kind::ROUTE_INVALID ? selected.routeKey : selected.workerId) + ": " + selected.reason;
        auto failure = server.refusal(code, reason, missing ? 404 : 503, true);
        server.observeLocalRefusal(failure, "localIngress");
        co_return co_await sendText(response, failure.status, statusText(failure.status),
            rejectionJson(code, reason, deadline), "application/json");
      }
      // A retained route pins a version, not permission to run a deleted Worker.
      if (prepared) {
        if (auto unavailable = server.selectedIngressRefusal(selected); !unavailable.first.empty()) {
          auto failure = server.refusal(unavailable.first, unavailable.second, 503, true);
          server.observeLocalRefusal(failure, "localIngress");
          co_return co_await sendText(response, 503, "Service Unavailable",
              rejectionJson(failure.code, failure.reason, deadline), "application/json");
        }
      }
      // A tenant being deleted, or one whose record is gone: nothing of it starts here any more.
      if (const auto unavailable = server.tenantUnavailable(coworkerd::tenantOf(selected.version->workerId)); !unavailable.empty()) {
        auto failure = server.refusal("TENANT_UNAVAILABLE", unavailable, 503, true);
        server.observeLocalRefusal(failure, "localIngress");
        co_return co_await sendText(response, 503, "Service Unavailable",
            rejectionJson(failure.code, failure.reason, deadline), "application/json");
      }
    }
    // A burst of cold headers must not run every preparation chain before an
    // established Worker's ready I/O. Admission remains per request.
    uint64_t requestBytes = sizeof(kj::HttpHeaders) + url.size() + path.size() + host.size();
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      requestBytes += name.size() + value.size() + sizeof(std::pair<std::string, std::string>);
    });
    const bool descriptorPressure = server.requestDescriptorsOverBudget();
    auto requestMemory = (prepared || descriptorPressure) ? kj::Own<coworkerd::NativeExecutionByteCredit>()
                                                         : server.reserveRequestMemory(true, requestBytes);
    if (descriptorPressure || (!prepared && requestMemory.get() == nullptr)) {
      auto refused = server.nodeResourceRefusal(
          descriptorPressure ? "node descriptors" : "node ingress memory", true);
      server.observeLocalRefusal(refused, "localIngress");
      co_return co_await sendText(response, 503, "Service Unavailable", refusalBody(refused, deadline), "application/json");
    }
    std::optional<coworkerd::catalog::AdmittedIngress> admission;
    std::shared_ptr<const WorkerSource> source;
    if (tenantIngress) {
      // Retain both immutable views and their placement pins. The catalog
      // has already answered any asset request before returning a Worker.
      admission = co_await tenantIngress->accept(method, url, headers, response, deadline);
      if (!admission) co_return;
      source = admission->takeSource();
      selected = std::move(admission->selection);
    }
    auto coldRoute = server.beginThreadedColdRoute(*selected.version, source.get());
    KJ_DEFER(server.endThreadedColdRoute(coldRoute));
    if (!coldRoute.empty()) {
      pathMark(timing, "cold-yield-start");
      co_await coworkerd::yieldForIngress(server.clock());
      pathMark(timing, "cold-yield-end");
    }
    if (!tenantIngress && selected.version->assets && (!prepared || !prepared->assetRouteDeadline) &&
        co_await assets.serve(*selected.version, coworkerd::AssetLayer::Source::INGRESS, method, path, headers,
            response, deadline)) co_return;
    if (timing) timing->target = selected.version->key();
    pathMark(timing, "route");
    const bool upgrade = method == kj::HttpMethod::GET && headers.isWebSocket();
    if (auto refused = server.nodeMemoryRefusal(ServerCore::MemoryWork::FORWARD)) {
      if (upgrade) server.webSockets().noteRefusal(coworkerd::tenantOf(selected.version->workerId));
      server.observeLocalRefusal(*refused, "localIngress");
      co_return co_await sendText(response, 503, "Service Unavailable", refusalBody(*refused, deadline), "application/json");
    }
    // Only the node holding the client socket charges a place. Refuse a full node before dispatch.
    std::unique_ptr<IngressWebSocket> webSocket;
    if (upgrade) {
      auto& sockets = server.webSockets();
      webSocket = std::make_unique<IngressWebSocket>(sockets, coworkerd::tenantOf(selected.version->workerId));
      if (!webSocket->reserved) {
        auto refused = server.refusal("WEBSOCKET_NODE_CAPACITY", sockets.fullReason(), 503, true);
        refused.inFlight = sockets.inUse();
        refused.limit = sockets.limit();
        refused.notExecuted = refused.retryable = true;
        server.observeLocalRefusal(refused, "localIngress");
        co_return co_await sendText(response, 503, "Service Unavailable", refusalBody(refused, deadline), "application/json");
      }
      webSocket->workerId = selected.version->workerId;
      webSocket->versionId = selected.version->versionId;
    }
    auto requestLease = std::make_shared<coworkerd::RequestLease>(server.clock());
    std::function<void(int64_t)> reportRequestReleased;
    // After a complete response this release must leave its earlier drain
    // unchanged. Before response completion it interrupts pending execution.
    auto drainRequest = kj::defer([&requestLease, &reportRequestReleased, &timer = server.clock()] {
      const auto at = timer.now();
      if (reportRequestReleased) reportRequestReleased((at - kj::origin<kj::TimePoint>()) / kj::NANOSECONDS);
      else requestLease->abandonAt(at);
    });
    if (server.placementConfig().ingressPlacement && !server.placementConfig().hasPlacement(selected.version->workerId)) {
      auto allocation = server.allocateRoot(selected.pins, deadline);
      allocation.workerSource = source;
      allocation.webSocketUpgrade = upgrade;
      allocation.requestLease = requestLease;
      allocation.timing = timing;
      pathMark(timing, "allocate-root");
      if (webSocket) webSocket->treeId = allocation.treeId;
      bool proxy = false;
      std::string placedOn;
      auto dispatcher = co_await peerForwarder.place(selected.version, allocation, &proxy, &placedOn);
      if (admission) admission->placement.reset();
      if (webSocket) { webSocket->forwarded = proxy; webSocket->executingNodeId = placedOn; }
      if (proxy) server.proxyIngress(true);
      auto proxySlot = kj::defer([&] { if (proxy) server.proxyIngress(false); });
      co_return co_await forwarder.forward({std::move(dispatcher), kj::READY_NOW}, method,
          kj::str("http://", host.c_str(), url), headers.clone(), requestBody, response, requestLease,
          timing, selected.version->key(),
          std::move(webSocket));
    }
    auto preparedLocal = co_await prepareLocalRoot(std::move(selected), deadline, requestLease, timing, false, source);
    if (admission) admission->placement.reset();
    if (preparedLocal.is<LocalRootFailure>()) {
      auto& failure = preparedLocal.get<LocalRootFailure>();
      co_return co_await sendText(response, failure.status, statusText(failure.status),
          std::move(failure.body), "application/json");
    }
    auto& local = preparedLocal.get<LocalRootExecution>();
    std::optional<InvocationRejection> processFailure;
    try {
    auto opening = local.slot;
    auto targetKey = std::move(local.targetKey);
    auto opened = server.startExecutionPreparation(kj::mv(local.preparation));
    reportRequestReleased = std::move(opened.requestReleased);
    try {
      co_await kj::mv(opened.ready);
    } catch (const kj::Exception& error) {
      processFailure = server.ordinaryOpenFailure(*opening, error);
    }
    if (!processFailure) {
      if (webSocket && opening->process) webSocket->treeId = opening->process->treeId;
      opened.ready = kj::READY_NOW;
      co_return co_await forwarder.forward(
          std::move(opened), method, kj::str("http://", host.c_str(), url), headers.clone(),
          requestBody, response, requestLease, timing, std::move(targetKey), std::move(webSocket));
    }
    } catch (const ProcessUnavailable& error) {
      processFailure = server.processRefusal(error, true);
    }
    server.observeLocalRefusal(*processFailure, "localIngress");
    co_return co_await sendText(response, processFailure->status, statusText(processFailure->status),
        refusalBody(*processFailure, deadline), "application/json");
  }

  kj::Promise<void> sendText(
      Response& response,
      uint status,
      kj::StringPtr statusText,
      std::string text,
      kj::StringPtr contentType) {
    kj::HttpHeaders headers(headerTable);
    headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, contentType);
    auto body = response.send(status, statusText, headers, text.size());
    co_await body->write(kj::arrayPtr(
        reinterpret_cast<const kj::byte*>(text.data()), text.size()));
  }

  ServerCore& server;
  PeerForwarder& peerForwarder;
  HttpForwarder& forwarder;
  TrialService& trials;
  WorkerLogsEndpoint& logs;
  const kj::HttpHeaderTable& headerTable;
  coworkerd::AssetLayer assets;
  coworkerd::catalog::GatewayIngress* const tenantIngress;
};

}  // namespace
