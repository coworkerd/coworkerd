#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"
#include "serving/server-core.h"
#include "serving/rejection.h"
#include "serving/websocket-relay.h"

#include "websocket-transport.h"
#include "execution-http.h"
#include "coworkerd.capnp.h"
#include "membership.h"
#include "durable-log.h"
#include "managed-websocket-delivery.h"
#include "process-pool.h"
#include "execution-http-events.h"
#include "websocket-policy-reports.h"

#include <capnp/compat/http-over-capnp.h>
#include <kj/array.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/function.h>
#include <kj/memory.h>
#include <kj/string.h>
#include <kj/time.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace {

class TrackingHttpResponse final: public kj::HttpService::Response {
public:
  explicit TrackingHttpResponse(Response& inner, SharedPathTiming timing = {}, std::shared_ptr<AdmissionSlot> slot = {},
      std::function<void()> responseStarted = {})
      : inner(inner), timing(std::move(timing)), slot(std::move(slot)), responseStarted(std::move(responseStarted)) {}

  kj::Own<kj::AsyncOutputStream> send(
      uint status, kj::StringPtr statusText, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
    pathMark(timing, "workerd-headers");
    if (responseStarted) responseStarted();
    else if (slot) slot->decide(true);
    auto body = inner.send(status, statusText, headers, expectedBodySize);
    started = true;
    sentStatus = status;
    return body;
  }

  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    if (responseStarted) responseStarted();
    else if (slot) slot->decide(true);
    auto socket = inner.acceptWebSocket(headers);
    started = true;
    sentStatus = 101;
    return socket;
  }

  bool hasStarted() const { return started; }
  uint status() const { return sentStatus; }

private:
  Response& inner;
  SharedPathTiming timing;
  std::shared_ptr<AdmissionSlot> slot;
  std::function<void()> responseStarted;
  bool started = false;
  uint sentStatus = 0;
};

void phaseTimingFor(const char* stage, double started, const std::string* invocationId,
    std::string_view treeId = {}, std::string_view processId = {}, uint64_t generation = 0) {
  if (std::getenv("COWORKERD_TIMING") == nullptr) return;
  std::cout << "[phase-time] {\"stage\":\"" << stage << "\",\"elapsedMicros\":"
      << std::setprecision(17) << (monotonicTimeMs() - started) * 1000;
  if (invocationId) std::cout << ",\"invocationId\":\"" << *invocationId << "\",\"treeId\":\"" << treeId
      << "\",\"processId\":\"" << processId << "\",\"processGeneration\":" << generation;
  std::cout << "}" << std::endl;
}
void phaseTiming(const char* stage, double started, const std::shared_ptr<coworkerd::ProcessCall>& call) {
  if (call) phaseTimingFor(stage, started, &call->invocationId, call->treeId, call->processId, call->generation);
  else phaseTimingFor(stage, started, nullptr);
}
// A response header by name, whatever its case ("" when absent).
std::string headerValue(const kj::HttpHeaders& headers, std::string_view name) {
  std::string value;
  headers.forEach([&](kj::StringPtr key, kj::StringPtr text) {
    if (value.empty() && key.size() == name.size() &&
        std::equal(name.begin(), name.end(), key.begin(), [](char a, char b) { return std::tolower(a) == std::tolower(b); }))
      value = text.cStr();
  });
  return value;
}

// The response of an ingress root on the node that executes it -- this node's ingress or another's --, when the request
// asks for a WebSocket. When the Worker accepts it (101), the response's WebSocket toward the ingress and the socket
// toward workerd become the connection's relay on this node (WebSocketRelay): the
// connection holds its call tree's lease, renewed at each message toward the Worker, and gives its admission slot back
// at once -- between two messages it is not executing --; a limit that ends the request closes it with 1011 and the
// limit's code. Otherwise it is an HTTP response like TrackingHttpResponse's.
class LocalWebSocketResponse: public kj::HttpService::Response {
public:
  virtual void endLocalWebSocket() = 0;
  virtual void keepLocalManagedSocket(kj::Promise<void> closed, kj::Function<void()> cancel) = 0;
};

struct WebSocketUpgradeDecision {
  std::optional<uint32_t> managedFacet;
  WebSocketRegistry::HandoffProof handoff;
  std::string handoffMarker;
};

// Resolve the Worker's private 101 metadata against the live invocation and
// registry on CONTROL before the transport opens the client socket.
WebSocketUpgradeDecision resolveWebSocketUpgrade(AdmissionSlot& slot, const kj::HttpHeaders& headers) {
  auto& server = *slot.server;
  auto& process = *slot.process;
  auto marker = headerValue(headers, MANAGED_SOCKET_HEADER);
  WebSocketUpgradeDecision decision;
  if (slot.durableLog && process.threadedDurableRole() && server.socketDispatch()) {
    if (marker == process.invocationId) {
      decision.managedFacet = 0;
    } else if (marker.starts_with(process.invocationId + ":")) {
      const auto digits = std::string_view(marker).substr(process.invocationId.size() + 1);
      uint32_t facet;
      const auto parsed = std::from_chars(digits.begin(), digits.end(), facet);
      if (parsed.ec == std::errc() && parsed.ptr == digits.end() && facet > 0 && facet <= UINT16_MAX) {
        decision.managedFacet = facet;
      }
    }
  }
  if (slot.root && !slot.durable && !requestLeaseEnded(slot.requestLease) &&
      marker.starts_with(SOCKET_HANDOFF_PREFIX)) {
    const auto nonce = std::string_view(marker).substr(SOCKET_HANDOFF_PREFIX.size());
    decision.handoff = server.webSockets().proveOrdinaryHandoff(nonce, process.invocationId, slot.leaseGeneration);
    server.webSockets().checkReplayedHandoffForTest(nonce, process.invocationId, slot.leaseGeneration);
    if (decision.handoff.ready != nullptr || decision.handoff.awaitingHome != kj::none || decision.handoff.peer) {
      decision.handoffMarker = std::move(marker);
    }
  }
  return decision;
}

class ExecutionResponse final: public capnp::HttpOverCapnpFactory::WebSocketReceiver {
public:
  ExecutionResponse(Response& inner, std::shared_ptr<AdmissionSlot> slot, std::optional<double> localIngressAt)
      : inner(inner), slot(std::move(slot)), localIngressAt(localIngressAt), startedAt(monotonicTimeMs()) {
    if (localIngressAt || forwardedRoot()) localRelayClosed = kj::newPromiseAndFulfiller<bool>();
  }
  ~ExecutionResponse() noexcept(false) {
    if (managedInput) managedInput->abort();
  }
  kj::Own<kj::AsyncOutputStream> send(
      uint status, kj::StringPtr statusText, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
    pathMark(slot->timing, "workerd-headers");
    slot->pendingUpgrade = nullptr;
    slot->decide(true);
    auto body = inner.send(status, statusText, headers, expectedBodySize);
    started = true;
    sentStatus = status;
    return body;
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    auto pipe = kj::newWebSocketPipe();
    startWebSocket(headers, kj::mv(pipe.ends[1]));
    return kj::mv(pipe.ends[0]);
  }
  bool retainsWebSocket(const kj::HttpHeaders& headers) override {
    // A colocated ordinary relay can adopt the native response's socket on
    // this owner. Managed markers still take the existing handoff path.
    return localIngressAt.has_value() && slot->root && !slot->durable &&
        headerValue(headers, MANAGED_SOCKET_HEADER).empty();
  }
  void takeWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> worker) override {
    startWebSocket(headers, kj::mv(worker));
    phaseTiming("websocket-native-retained", startedAt, slot->process);
  }

private:
  void startWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> worker) {
    pathMark(slot->timing, "workerd-headers");
    slot->decide(true);
    auto& server = *slot->server;
    auto process = slot->process;
    KJ_ASSERT(process != nullptr, "a WebSocket answered without a process call");
    auto decision = resolveWebSocketUpgrade(*slot, headers);
    const bool nodeTransport = decision.managedFacet.has_value();
    auto& handoff = decision.handoff;
    ordinaryHandoffProof = std::move(decision.handoffMarker);
    kj::HttpHeaders publicHeaders(server.responseHeaders());
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (strcasecmp(name.cStr(), MANAGED_SOCKET_HEADER) != 0) publicHeaders.addPtrPtr(name, value);
    });
    std::string handoffOffer;
    if (nodeTransport && slot->socketHandoffParent) {
      handoffOffer = server.webSockets().offerHandoff(*slot->socketHandoffParent);
    }
    KJ_DEFER(if (!handoffOffer.empty()) server.webSockets().expireHandoff(handoffOffer));
    kj::String handoffHeader;
    if (nodeTransport && slot->peerSocketHandoff) {
      handoffHeader = kj::str(SOCKET_HANDOFF_PREFIX.data(), slot->peerSocketHandoff->nonce.c_str());
    } else if (!handoffOffer.empty()) {
      handoffHeader = kj::str(SOCKET_HANDOFF_PREFIX.data(), handoffOffer.c_str());
    }
    if (handoffHeader.size() != 0) publicHeaders.addPtrPtr(MANAGED_SOCKET_HEADER, handoffHeader);
    kj::Maybe<rpc::ManagedSocketOutput::Client> bindingInput;
    if (nodeTransport && slot->socketOutput.get()) {
      bindingInput = slot->socketOutput->activate();
    }
    auto ingress = inner.acceptWebSocket(publicHeaders);
    process->setWebSocketUpgraded(true);
    started = true;
    if (handoff.ready != nullptr && (localIngressAt || forwardedRoot())) {
      auto& home = kj::downcast<WebSocketRelay>(*handoff.ready);
      if (home.readyForLocalHandoff()) {
        auto state = home.commitLocalHandoff(kj::mv(ingress), localIngressAt);
        rememberHandoff(std::move(state));
        slot->report(101, "");
        slot->finish();
        running = retireOrdinaryLeg(kj::mv(worker)).fork();
        return;
      }
      if (home.canAcceptLocalHandoff()) {
        handoff.awaitingHome = kj::Promise<std::string>(std::string(home.managedId()));
      } else {
        server.webSockets().recordHandoffDisposition("local-leg-unavailable");
      }
    }
    WebSocketRelay::Identity identity;
    identity.nodeId = server.placementConfig().serverId;
    identity.workerId = process->workerId; identity.versionId = process->versionId;
    identity.treeId = process->treeId; identity.invocationId = process->invocationId;
    identity.peerNodeId = slot->ingressNodeId;
    identity.forwarded = !slot->ingressNodeId.empty() && slot->ingressNodeId != identity.nodeId;
    identity.protocol = headerValue(headers, "sec-websocket-protocol");
    const auto answeredAt = monotonicTimeMs();
    identity.handshakeMs = answeredAt - startedAt;
    if (localIngressAt) identity.ingressHandshakeMs = answeredAt - *localIngressAt;
    const auto invocation = process->invocationId;
    WebSocketRelay::Hooks hooks;
    const auto leaseGeneration = slot->leaseGeneration;
    // Managed frames use prepareDurableSocket(), which opens a fresh object
    // log event on dispatch even after the upgrade's ordinary lease retires.
    if (!nodeTransport) hooks.message = [&server, invocation, leaseGeneration](coworkerd::WebSocketFrameObservation frame) {
      server.receiveSocketMessage(invocation, leaseGeneration, frame);
    };
    hooks.limitCode = [process]() -> std::string {
      if (process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
      if (process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
      if (process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
      return {};
    };
    hooks.ended = [&server, invocation, leaseGeneration](bool abandoned) {
      server.releaseLease(invocation, leaseGeneration, server.clock().now(), abandoned);
    };
    hooks.propagateAbruptClose = true;
    hooks.clientReceiveBudgeted = localIngressAt.has_value();
    slot->report(101, "");
    relay = kj::heap<WebSocketRelay>(server.webSockets(), server.clock(), WebSocketRegistry::Role::EXECUTION, std::move(identity),
        kj::mv(ingress), kj::mv(worker), std::move(hooks));
    relay->setPlace(process->processId, process->generation);
    if ((localIngressAt || forwardedRoot()) && (handoff.awaitingHome != kj::none || handoff.peer)) {
      relay->awaitLocalHandoff();
    }
    if (slot->durable && slot->durableLog != nullptr)
      relay->holdObject(*slot->durableLog, slot->durableObject, process->processId, process->generation,
          slot->durableDefinition);
    if (nodeTransport) {
      managedInput = relay->useNodeTransport(std::strtoull(server.epoch().c_str(), nullptr, 10),
          server.socketDispatch(), slot->durablePin.get(), *decision.managedFacet);
      managedInput->binding = kj::mv(bindingInput);
      relay->setManagedOutput(kj::mv(slot->socketOutput));
      relay->watchHandoffOffer(std::exchange(handoffOffer, {}));
      relay->watchPeerHandoffOffer(std::exchange(slot->peerSocketHandoff, std::nullopt));
    }
    if (!nodeTransport) server.holdLease(invocation, leaseGeneration);
    slot->pendingUpgrade = nullptr;
    // Between two messages the connection is not executing: the node's admission count and the process's calls in flight
    // leave it; its request context stays open in workerd until the connection ends.
    slot->finish();
    if (nodeTransport) {
      auto runningTransport = relay->run().attach(kj::mv(relay)).fork();
      // A canceled ingress or peer RPC still drops the real socket, but the
      // owner needs to observe that disconnect and deliver its terminal event.
      server.webSockets().keepManagedTransport(runningTransport.addBranch());
      running = kj::mv(runningTransport);
    } else {
      auto transport = relay->run();
      if (localIngressAt || forwardedRoot()) {
        transport = kj::mv(transport).then([this] {
          localTransportEnded();
        }, [this](kj::Exception&& failure) {
          localTransportEnded();
          kj::throwRecoverableException(kj::mv(failure));
        });
      }
      running = kj::mv(transport).fork();
      if (localIngressAt || forwardedRoot()) {
        if (handoff.peer) {
          lateHandoff = completePeerHandoff(std::move(handoff.peer)).eagerlyEvaluate([](kj::Exception&&) {});
        }
        KJ_IF_SOME(wait, handoff.awaitingHome) {
          lateHandoff = kj::mv(wait).then([this, expiresAt = handoff.expiresAt](std::string homeId)
              -> kj::Promise<void> {
            if (homeId.empty()) return kj::READY_NOW;
            return completeLateLocalHandoff(std::move(homeId), expiresAt);
          }).eagerlyEvaluate(nullptr);
        }
      }
    }
  }

public:
  bool hasStarted() const { return started; }
  uint status() const { return sentStatus; }
  bool upgraded() const { return running != kj::none; }
  bool nodeOwned() const { return managedInput != nullptr || localHandoffCommitted; }
  kj::Maybe<kj::Promise<void>> releaseForwardedHandoff() {
    return kj::mv(forwardedManaged);
  }
  kj::Promise<void> allowLocalSettlement(kj::Promise<void> request) {
    KJ_IF_SOME(closed, localRelayClosed) {
      auto expiry = kj::mv(closed.promise).then([this](bool graceExpired) -> kj::Promise<void> {
        if (!graceExpired) {
          co_await slot->server->clock().afterDelay(WebSocketRelay::CLOSE_GRACE_MS * kj::MILLISECONDS);
        }
        localSettlementTimedOut = true;
        phaseTiming("websocket-workerd-grace-expired", startedAt, slot->process);
        kj::throwRecoverableException(KJ_EXCEPTION(DISCONNECTED, "local WebSocket close grace expired"));
      });
      return kj::mv(request).exclusiveJoin(kj::mv(expiry));
    }
    return request;
  }
  // The request toward workerd ended (its failure, if it failed): the relay may still be closing the connection.
  kj::Promise<void> settled(kj::Maybe<kj::Exception> failure) {
    if (failure == kj::none) phaseTiming("websocket-workerd-complete", startedAt, slot->process);
    KJ_IF_SOME(error, failure) {
      if (localHandoffCommitted && !localSettlementTimedOut &&
          error.getType() == kj::Exception::Type::DISCONNECTED) {
        phaseTiming("websocket-workerd-handoff-disconnected", startedAt, slot->process);
      }
    }
    if (managedInput) managedInput->attachmentPipe = nullptr;
    if (relay.get() != nullptr) relay->innerSettled(kj::mv(failure));
    auto finished = KJ_ASSERT_NONNULL(running).addBranch();
    KJ_IF_SOME(retiring, lateRetirement) {
      return kj::joinPromisesFailFast(kj::arr(kj::mv(finished), kj::mv(retiring)));
    }
    if (managedInput && managedInput->local) {
      return kj::mv(finished).exclusiveJoin(managedInput->local->retired.addBranch());
    }
    if (managedInput && managedInput->peerHttp) {
      return kj::mv(finished).exclusiveJoin(kj::mv(managedInput->peerHttp->promise));
    }
    return finished;
  }

private:
  bool forwardedRoot() const {
    return slot->root && !slot->ingressNodeId.empty() &&
        slot->ingressNodeId != slot->server->placementConfig().serverId;
  }
  void keepManagedSocket(kj::Promise<void> closed, kj::Function<void()> cancel) {
    if (localIngressAt) {
      kj::downcast<LocalWebSocketResponse>(inner).keepLocalManagedSocket(kj::mv(closed), kj::mv(cancel));
    } else {
      forwardedManaged = kj::mv(closed).attach(kj::defer([cancel = kj::mv(cancel)]() mutable { cancel(); }));
    }
  }
  void rememberHandoff(std::shared_ptr<WebSocketRelay::ManagedInput> state) {
    handoffHomeForRetirement = state;
    auto closed = state->local->closed.addBranch();
    keepManagedSocket(kj::mv(closed), [state = std::move(state)] {
      if (state->relay && state->reader.committed()) state->relay->detachCommittedClient();
    });
    noteHandoff(localIngressAt ? "local-committed" : "forwarded-committed");
  }
  void noteHandoff(std::string_view disposition) {
    // Both local and forwarded sockets can outlive the ordinary invocation.
    slot->pendingUpgrade = nullptr;
    // Once its response bridge is retired, normal request-lease drain rules
    // apply to legitimate background work in the former ordinary invocation.
    slot->process->setWebSocketUpgraded(false);
    localHandoffCommitted = true;
    slot->server->webSockets().recordHandoffDisposition(disposition);
  }
  void allowOrdinaryHandoffSettlement() {
    auto& closed = KJ_ASSERT_NONNULL(localRelayClosed);
    if (closed.fulfiller->isWaiting()) closed.fulfiller->fulfill(false);
  }
  kj::Promise<void> retireOrdinaryLeg(kj::Own<kj::WebSocket> socket) {
    return retireWebSocketLeg(slot->server->clock(), kj::mv(socket), std::move(ordinaryHandoffProof))
        .then([this, state = std::move(handoffHomeForRetirement)]() {
      auto& binding = state->local->bindingCanRetire;
      if (binding->isWaiting()) binding->fulfill();
      allowOrdinaryHandoffSettlement();
    }).eagerlyEvaluate(nullptr);
  }

  kj::Promise<void> completeLateLocalHandoff(std::string homeId, double expiresAt) {
    auto& server = *slot->server;
    bool deferred = false, finished = false;
    auto finish = [&](std::string_view reason) {
      finished = true;
      server.webSockets().recordHandoffDisposition(reason);
    };
    KJ_DEFER(if (!finished) server.webSockets().recordHandoffDisposition(
        deferred ? "local-deferred-client-ended" : "local-attempt-cancelled"));
    while (true) {
      const bool afterWindow = monotonicTimeMs() >= expiresAt;
      if (relay.get() == nullptr || !relay->handoffLegsOpen()) {
        finish(afterWindow ? "local-deferred-client-ended" : "local-leg-unavailable");
        co_return;
      }
      if (afterWindow ? !server.holdsSocketLease(slot->process->invocationId, slot->leaseGeneration)
                      : requestLeaseEnded(slot->requestLease)) {
        finish("local-lease-ended");
        co_return;
      }
      auto* found = server.webSockets().managedSocket(homeId);
      if (found == nullptr) {
        finish("local-home-ended");
        co_return;
      }
      auto& home = kj::downcast<WebSocketRelay>(*found);
      if (!relay->canReleaseOriginalLegs(home) || !home.canAcceptLocalHandoff(afterWindow)) {
        finish(afterWindow ? "local-deferred-home-ended" : "local-leg-unavailable");
        co_return;
      }
      if (home.readyForLocalHandoff(relay.get())) {
        auto original = relay->releaseOriginalLegs();
        auto state = home.commitLocalHandoff(kj::mv(original.client), localIngressAt,
            std::move(original.pendingClientRead), relay.get());
        rememberHandoff(std::move(state));
        finish(
            localIngressAt ? "local-committed-after-101" : "forwarded-committed-after-101");
        lateRetirement = retireOrdinaryLeg(kj::mv(original.worker));
        co_return;
      }
      if (monotonicTimeMs() < expiresAt) {
        co_await server.clock().afterDelay(20 * kj::MILLISECONDS);
      } else {
        if (!deferred) {
          server.webSockets().recordHandoffDisposition("local-deferred-busy");
          deferred = true;
        }
        co_await relay->onHandoffProgress().exclusiveJoin(home.onHandoffProgress());
      }
    }
  }

  kj::Promise<void> completePeerHandoff(std::shared_ptr<PeerSocketHandoffAttempt> attempt) {
    auto& server = *slot->server;
    auto& sockets = server.webSockets();
    bool homeReleased = false, deferred = false, finished = false;
    auto finish = [&](std::string_view reason) {
      finished = true;
      sockets.recordHandoffDisposition(reason);
    };
    KJ_DEFER(if (!finished) sockets.recordHandoffDisposition("peer-client-ended"));
    while (true) {
      const bool afterWindow = monotonicTimeMs() >= attempt->expiresAt;
      if (relay.get() == nullptr || !relay->handoffLegsOpen()) {
        finish("peer-client-ended");
        co_return;
      }
      if (afterWindow ? !server.holdsSocketLease(slot->process->invocationId, slot->leaseGeneration)
                      : requestLeaseEnded(slot->requestLease)) {
        finish("peer-lease-ended");
        co_return;
      }
      const auto* member = server.member(attempt->node);
      if (member == nullptr || member->epoch != std::to_string(attempt->nodeEpoch) ||
          member->state != "active" || !attempt->sessionIsCurrent()) {
        finish("peer-session-ended");
        co_return;
      }
      if (attempt->binding != nullptr && !attempt->binding->handoffLegsOpen()) {
        finish("peer-binding-ended");
        co_return;
      }
      if (attempt->homeReady && attempt->binding != nullptr && relay->readyForPeerHandoff(*attempt->binding)) {
        if (!homeReleased) {
          // The original proof was matched before its deadline. Releasing this
          // same live home transport gets a bounded round trip of its own.
          const auto duration = SOCKET_HANDOFF_OFFER_LIFETIME;
          try {
            auto release = attempt->home.releaseHttpRequest().send();
            if (!(co_await server.clock().timeoutAfter(duration, kj::mv(release))).getAccepted()) {
              finish("peer-home-refused");
              co_return;
            }
          } catch (const kj::Exception&) {
            finish("peer-release-unavailable");
            co_return;
          }
          homeReleased = true;
          continue;
        }
        auto original = relay->releaseOriginalLegs();
        auto binding = attempt->binding->releaseOriginalLegs();
        binding.pendingClientRead.reset();
        auto direct = relay->splicePeerHandoff(original, binding, attempt->node, localIngressAt.has_value());
        attempt->committed = true;
        auto lifetime = std::make_shared<kj::Canceler>();
        auto transport = lifetime->wrap(direct->run());
        auto running = kj::mv(transport).attach(kj::mv(direct), kj::mv(attempt->session),
            std::shared_ptr(lifetime)).fork();
        sockets.keepManagedTransport(running.addBranch());
        keepManagedSocket(running.addBranch().catch_([](kj::Exception&&) {}), [lifetime = std::move(lifetime)] {
          lifetime->cancel(KJ_EXCEPTION(DISCONNECTED, "the upgraded peer WebSocket request ended"));
        });
        noteHandoff(localIngressAt ? "home-peer-committed" : "two-peers-committed");
        finished = true;
        lateRetirement = retireWebSocketLeg(server.clock(), kj::mv(original.worker), std::move(ordinaryHandoffProof))
            .then([&clock = server.clock(), socket = kj::mv(binding.client)]() mutable {
          return retireWebSocketLeg(clock, kj::mv(socket));
        }).then([this, attempt = std::move(attempt)] {
          if (attempt->retired.fulfiller->isWaiting()) attempt->retired.fulfiller->fulfill();
          allowOrdinaryHandoffSettlement();
        }).eagerlyEvaluate(nullptr);
        co_return;
      }
      if (monotonicTimeMs() < attempt->expiresAt) {
        co_await server.clock().afterDelay(10 * kj::MILLISECONDS);
      } else {
        if (!attempt->homeReady || attempt->binding == nullptr) {
          finish("peer-home-unready");
          co_return;
        }
        if (!deferred) {
          sockets.recordHandoffDisposition("peer-deferred-busy");
          deferred = true;
        }
        co_await relay->onHandoffProgress().exclusiveJoin(attempt->binding->onHandoffProgress());
      }
    }
  }

  void localTransportEnded() {
    if (localHandoffCommitted) {
      if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
        auto gate = fs::path(test) / "hold-retired-socket-relay";
        std::error_code error;
        if (fs::exists(gate, error)) {
          std::cout << "[websocket-test] retired ordinary relay held" << std::endl;
          auto& server = *slot->server;
          server.webSockets().keepManagedTransport(server.clock().timeoutAfter(10 * kj::SECONDS,
              waitForSocketTestGate(server.clock(), std::move(gate))).catch_([](kj::Exception&&) {})
              .attach(kj::mv(relay)));
          return;
        }
      }
      relay = nullptr;
      return;
    }
    if (!localIngressAt) return;
    bool graceExpired = relay->expiredCloseGrace();
    // The relay drops the borrowed client socket here. Keep the native pipe
    // until its HTTP request settles so it can return after a normal close.
    settlingSocket = relay->releaseWorkerSocket();
    relay = nullptr;
    kj::downcast<LocalWebSocketResponse>(inner).endLocalWebSocket();
    auto& closed = KJ_ASSERT_NONNULL(localRelayClosed);
    if (closed.fulfiller->isWaiting()) closed.fulfiller->fulfill(kj::mv(graceExpired));
  }

  Response& inner;
  std::shared_ptr<AdmissionSlot> slot;
  std::optional<double> localIngressAt;
  double startedAt;
  bool started = false;
  uint sentStatus = 0;
  bool localHandoffCommitted = false, localSettlementTimedOut = false;
  std::string ordinaryHandoffProof;
  kj::Maybe<kj::PromiseFulfillerPair<bool>> localRelayClosed;
  std::shared_ptr<WebSocketRelay::ManagedInput> managedInput;
  kj::Maybe<kj::Promise<void>> forwardedManaged;
  std::shared_ptr<WebSocketRelay::ManagedInput> handoffHomeForRetirement;
  kj::Own<kj::WebSocket> settlingSocket;
  kj::Own<WebSocketRelay> relay;
  kj::Maybe<kj::ForkedPromise<void>> running;  // destroyed before the relayed response
  kj::Maybe<kj::Promise<void>> lateRetirement, lateHandoff;
};

// Keep the caller's upload promise on this side of the admission wrapper.
// A shortened Cap'n Proto pipe would expose a queued event's native rejection
// to the upload separately from the HTTP error response we send below.
class SqlAdmissionBody final: public kj::AsyncInputStream {
public:
  explicit SqlAdmissionBody(kj::AsyncInputStream& inner): inner(inner) {}
  kj::Promise<size_t> tryRead(void* buffer, size_t minBytes, size_t maxBytes) override {
    return inner.tryRead(buffer, minBytes, maxBytes);
  }
  kj::Maybe<uint64_t> tryGetLength() override { return inner.tryGetLength(); }
private:
  kj::AsyncInputStream& inner;
};

class AdmissionHttpService final: public kj::HttpService {
public:
  AdmissionHttpService(kj::Own<kj::HttpService> inner, std::shared_ptr<AdmissionSlot> slot,
      const kj::HttpHeaderTable& headers, std::optional<double> localIngressAt,
      coworkerd::ExecutionHttpCallbacks httpEvents)
      : inner(std::move(inner)), slot(std::move(slot)), headers(headers), localIngressAt(localIngressAt),
        httpEvents(std::move(httpEvents)) {}
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& requestHeaders,
      kj::AsyncInputStream& body, Response& response) override {
    const bool upgrade = method == kj::HttpMethod::GET && requestHeaders.isWebSocket();
    auto finish = kj::defer([this, slot = slot, upgrade] {
      if (slot->durable && slot->server != nullptr) {
        if (auto gate = coworkerd::durableHttpReleaseGateForTest()) {
          coworkerd::holdDurableHttpReleaseForTest(slot->server->clock(), std::move(*gate), kj::mv(inner),
              [slot, completed = !upgrade ? httpEvents.requestFinished : std::function<void()>()] {
            if (completed) completed(); else slot->finish();
          });
          return;
        }
      }
      if (!upgrade && httpEvents.requestFinished) httpEvents.requestFinished();
      else slot->finish();
    });
    if (slot->peerIngressUpgrade.value_or(false) && !upgrade) {
      auto refused = slot->server->refusal("WEBSOCKET_UPGRADE_MISMATCH",
          "the forwarded HTTP request did not match its WebSocket upgrade intent", 400, true);
      refused.notExecuted = true;
      co_return co_await refuseBeforeDispatch(response, refused, "peerIngress");
    }
    // The executing peer and the Durable Object home can keep a relay after
    // this HTTP call. Check the current socket headroom before entering workerd.
    if (upgrade && slot->server != nullptr && (slot->durable || slot->peerIngressUpgrade.has_value())) {
      if (auto refused = slot->server->nodeMemoryRefusal(slot->durable ?
              ServerCore::MemoryWork::OBJECT : ServerCore::MemoryWork::ORDINARY)) {
        co_return co_await refuseBeforeDispatch(response, *refused,
            slot->durable ? "durableWebSocket" : "peerIngress");
      }
    }
    // An ingress root's upgrade, or one to a Durable Object, may become a WebSocket connection relayed here.
    if (upgrade && (slot->root || slot->durable) && slot->server != nullptr) {
      if (slot->root && !slot->durable && slot->process) slot->server->markSocketHandoffParent(*slot);
      KJ_DEFER(slot->pendingUpgrade = nullptr);
      co_return co_await webSocketRequest(method, url, requestHeaders, body, response);
    }
    auto tracked = kj::heap<TrackingHttpResponse>(response, slot->timing, slot, httpEvents.responseStarted);
    auto started = monotonicTimeMs();
    std::string failure;
    std::string platformCode;
    bool answered = false;
    SqlAdmissionBody sqlBody(body);
    KJ_DEFER(if (!answered && slot->threadedSql) slot->process->sqlClientDisconnected());
    try {
      pathMark(slot->timing, "http-dispatch");
      auto request = inner->request(method, url, requestHeaders, slot->threadedSql ? sqlBody : body, *tracked);
      if (slot->requestLease && !slot->closeLeaseOnFinish) {
        request = kj::mv(request).exclusiveJoin(slot->requestLease->whenClosed().then([]() -> kj::Promise<void> {
          return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
        }));
      }
      if (slot->process) request = kj::mv(request).exclusiveJoin(slot->process->onExit())
          .catch_([process = slot->process](kj::Exception&& error) -> kj::Promise<void> {
        return process->rejectAfterCrash(kj::mv(error));
      });
      co_await kj::mv(request).attach(std::move(finish));
      answered = true;
      phaseTiming("request-through-body", started, slot->process);
      pathMark(slot->timing, "workerd-end");
      if (slot->timing && slot->timing->kind == "binding") slot->timing->emit();
      // Only a call with an outcome to report (a Durable Object's [do] line) needs its limit code: limitCode() reads the
      // process's event pipe three times.
      report(tracked->status(), slot->outcome ? limitCode() : std::string());
      co_return;
    } catch (const kj::Exception& error) {
      answered = true;
      if (slot->process) slot->process->snapshotAfterFailure();
      if (tracked->hasStarted()) { report(tracked->status(), limitCode()); throw; }
      failure = error.getDescription().cStr();
      if (slot->process) platformCode = rpcFailureCode(error);
    }
    co_await refuse(*tracked, failure, platformCode);
  }
private:
  void report(uint status, const std::string& code) {
    if (httpEvents.outcome) httpEvents.outcome(status, code.c_str());
    else slot->report(status, code);
  }
  kj::Promise<void> refuseBeforeDispatch(Response& response, const InvocationRejection& refused,
      const char* source) {
    slot->decide(false);
    slot->report(refused.status, refused.code);
    slot->server->observeRefusal(refused, source);
    LeaseRejectionHttpService service(headers, refused.status, statusText(refused.status),
        refusalBody(refused, slot->deadline));
    co_await service.respond(response);
  }

  // An ingress root that asks for a WebSocket. Once the Worker answered 101 the connection is the response: when the request
  // toward workerd ends, its relay finishes the closing (1011 and a code for a request a limit ended), and the request here
  // ends normally after it, so that every node on the way keeps the connection until its close frames have passed.
  kj::Promise<void> webSocketRequest(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& requestHeaders,
      kj::AsyncInputStream& body, Response& response) {
    auto tracked = kj::heap<ExecutionResponse>(response, slot, localIngressAt);
    kj::Maybe<kj::Exception> failed;
    std::string failure;
    try {
      pathMark(slot->timing, "http-dispatch");
      auto request = inner->request(method, url, requestHeaders, body, *tracked);
      if (slot->requestLease) {
        auto leaseEnd = slot->requestLease->whenClosed().then([response = tracked.get()]() -> kj::Promise<void> {
          if (response->upgraded()) return kj::NEVER_DONE;
          return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
        });
        request = kj::mv(request).exclusiveJoin(kj::mv(leaseEnd));
      }
      if (slot->process) request = kj::mv(request).exclusiveJoin(slot->process->onExit())
          .catch_([process = slot->process](kj::Exception&& error) -> kj::Promise<void> {
        return process->rejectAfterCrash(kj::mv(error));
      });
      co_await tracked->allowLocalSettlement(kj::mv(request));
    } catch (const kj::Exception& error) {
      if (slot->process) slot->process->snapshotAfterFailure();
      failed = error.clone();
      failure = error.getDescription().cStr();
    }
    if (tracked->upgraded()) {
      if (tracked->nodeOwned()) inner = nullptr;
      co_await tracked->settled(kj::mv(failed));
      KJ_IF_SOME(socket, tracked->releaseForwardedHandoff()) {
        // The peer's HTTP response still anchors its WebSocket. Its
        // lifetime is now independent from the ordinary attempt.
        // Settle and drop the ordinary report producer before retaining the
        // peer socket; otherwise its reserved attempt bytes live until close.
        {
          auto completed = std::exchange(httpEvents, {});
          if (completed.requestFinished) completed.requestFinished();
        }
        tracked = nullptr;
        slot->memory = nullptr;
        slot->requestLease.reset();
        slot->process.reset();
        co_await kj::mv(socket);
      }
      co_return;
    }
    KJ_IF_SOME(error, failed) {
      if (tracked->hasStarted()) {
        report(tracked->status(), limitCode());
        kj::throwFatalException(kj::mv(error));
      }
      co_await refuse(*tracked, failure, slot->process ? rpcFailureCode(error) : "");
      co_return;
    }
    // An upgrade that receives an ordinary response has the same outcome
    // accounting as ordinary HTTP, including a body that fails after headers.
    report(tracked->status(), slot->outcome ? limitCode() : std::string());
  }
  // A failure before the response started: the code the call's limits or its process say.
  kj::Promise<void> refuse(kj::HttpService::Response& tracked, const std::string& failure,
      const std::string& platformCode = "") {
    auto result = executionFailureResponse(limitCode(), platformCode, failure,
        slot->threadedSql, slot->outboundPolicy);
    report(result.status, result.code);
    auto rejection = kj::heap<LeaseRejectionHttpService>(headers, result.status,
        statusText(result.status), rejectionJson(result.code, result.reason, 0));
    co_await rejection->respond(tracked);
  }
  // The limit that ended the call, if one did ("" otherwise).
  std::string limitCode() const {
    if (slot->process && slot->process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
    if (slot->process && slot->process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
    if (slot->process && slot->process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
    return {};
  }
  kj::Own<kj::HttpService> inner;
  std::shared_ptr<AdmissionSlot> slot;
  const kj::HttpHeaderTable& headers;
  std::optional<double> localIngressAt;
  coworkerd::ExecutionHttpCallbacks httpEvents;
};
class AdmissionDispatcher final: public rpc::EventDispatcher::Server {
public:
  AdmissionDispatcher(rpc::EventDispatcher::Client inner, std::shared_ptr<AdmissionSlot> slot,
      capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers,
      coworkerd::ExecutionHttpCallbacks httpEvents)
      : inner(std::move(inner)), slot(std::move(slot)), factory(factory), headers(headers),
        httpEvents(std::move(httpEvents)) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    context.initResults().setHttp(factory.kjToCapnp(openHttpService()));
    // Resolution failures travel through the pipelined service and are classified there.
    return kj::READY_NOW;
  }
  kj::Own<kj::HttpService> openLocalRootHttp(std::optional<double> localUpgradeAt) {
    KJ_ASSERT(slot->root && !slot->durable);
    return openHttpService(localUpgradeAt);
  }
  // The same event as a JS RPC session: the slot is held for the session's life, as it is for a request's.
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    auto opened = inner.jsRpcSessionRequest(capnp::MessageSize{4, 0}).send();
    auto results = context.initResults(capnp::MessageSize{4, 2});
    results.setTopLevel(opened.getTopLevel());
    results.setSession(opened.getSession());
    return kj::READY_NOW;
  }
private:
  kj::Own<kj::HttpService> openHttpService(std::optional<double> localIngressAt = {}) {
    const auto started = monotonicTimeMs();
    pathMark(slot->timing, "http-service");
    auto call = inner.getHttpServiceRequest().send();
    // These opens each dispatch one HTTP event. The HTTP capability now owns
    // the invocation, including when the peer response outlives its worker.
    const bool forwardedRoot = slot->root && !slot->ingressNodeId.empty() &&
        slot->ingressNodeId != slot->server->placementConfig().serverId;
    if (localIngressAt || forwardedRoot || (slot->durable && slot->process && slot->process->threadedDurableRole())) {
      inner = nullptr;
    }
    kj::Maybe<kj::Function<void()>> onResponseComplete;
    if (slot->durable && slot->process && slot->process->threadedDurableRole() && !slot->threadedSql) {
      onResponseComplete = kj::Function<void()>([slot = slot] {
        slot->markDurableResponseComplete();
      });
    }
    auto service = kj::heap<AdmissionHttpService>(
        factory.capnpToKj(call.getHttp(), {}, kj::mv(onResponseComplete)), slot, headers, localIngressAt,
        std::exchange(httpEvents, {}));
    phaseTiming("in-flight-wrapper", started, slot->process);
    return service;
  }
  rpc::EventDispatcher::Client inner;
  std::shared_ptr<AdmissionSlot> slot;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headers;
  coworkerd::ExecutionHttpCallbacks httpEvents;
};
rpc::EventDispatcher::Client trackAdmission(rpc::EventDispatcher::Client dispatcher,
    std::shared_ptr<AdmissionSlot> slot, capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers,
    capnp::CapabilityServerSet<rpc::EventDispatcher>& localDispatchers, coworkerd::ExecutionHttpCallbacks httpEvents) {
  return localDispatchers.add(kj::heap<AdmissionDispatcher>(std::move(dispatcher), std::move(slot), factory, headers,
      std::move(httpEvents)));
}

kj::Own<kj::HttpService> ServerCore::openLocalRootHttp(rpc::EventDispatcher::Client& dispatcher,
    std::optional<double> localUpgradeAt) {
  // Both successful local placement paths return the admitted dispatcher directly.
  // Remote dispatchers, placement refusals and unresolved capabilities use the RPC bridge.
  KJ_IF_SOME(local, localDispatchers.tryGetLocalServerSync(dispatcher)) {
    return kj::downcast<AdmissionDispatcher>(local).openLocalRootHttp(localUpgradeAt);
  }
  return {};
}

}  // namespace
