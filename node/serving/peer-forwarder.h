#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"
#include "serving/server-core.h"
#include "serving/rejection.h"
#include "serving/websocket-relay.h"
#include "serving/admission-http.h"

#include "caller-lease.h"
#include "invocation-contract.h"
#include "websocket-handoff-progress.h"
#include "websocket-transport.h"
#include "rpc-clock.h"
#include "placement-contract.h"
#include "reasons.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "native-resource-plan.h"
#include "membership.h"
#include "platform-definition.h"
#include "deployment.h"
#include "process-pool.h"
#include "egress.h"
#include "peer-auth.h"
#include "peer-avoidance.h"
#include "peer-execution.h"
#include "peer-liveness.h"
#include "peer-purpose-router.h"
#include "request-lease.h"
#include "tenancy.h"
#include "ingress-execution-control.h"
#include "peer-capabilities.h"
#include "recovery-gate.h"
#include "selected-ingress.h"

#include <capnp/any.h>
#include <capnp/compat/http-over-capnp.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/function.h>
#include <kj/memory.h>
#include <kj/refcount.h>
#include <kj/string.h>
#include <kj/time.h>
#include <kj/timer.h>
#include <openssl/sha.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace {

struct RemoteInvocationData {
  std::string workerId;
  std::string versionId;
  std::string contentHash;
  std::string treeId;
  std::string parentInvocationId;
  double expiresAtMonotonicMs;
  uint16_t depth;
  uint8_t placementHops;
  bool alreadyPlaced;
  std::string originServerId;
  uint64_t callSequence;
  uint64_t orderSequence;
  SharedVersionPins pins;
  std::string definitionHash;
  bool ingressRoot = false;
  std::string ingressServerId;
  std::string entrypoint;
  NativeProps nativeProps;
  bool preferIdle = false;
  std::shared_ptr<coworkerd::RequestLease> requestLease;
  bool webSocketUpgrade = false;
};

using coworkerd::CallerLeaseServer;
using coworkerd::watchCallerLease;

// A request to a Durable Object sent to the owner of its shard (PeerServer.openObjectInvocation).
struct ObjectInvocationData {
  std::string workerId;
  DurableTarget target;
  // The shard's epoch the receiver is expected to hold (0: it is asked to take the shard), and the receiver's membership
  // epoch.
  uint64_t expectedEpoch = 0;
  uint64_t destinationEpoch = 0;
  // A stateless Worker's call: its child allocation in the caller's tree. None: an object's call (callerObjectId).
  std::optional<ChildAllocation> allocation;
  std::string callerNamespaceId, callerObjectId;
};

class PeerSocketHandoffReceipt final: public rpc::PeerSocketHandoff::Server {
public:
  PeerSocketHandoffReceipt(ServerCore& server, std::string nonce, SocketHandoffParent parent,
      std::string node, uint64_t nodeEpoch, const DurableTarget& target, std::string definitionIdentity,
      const std::shared_ptr<PeerSocketHandoffAttempt>& attempt)
      : server(server), nonce(std::move(nonce)), parent(std::move(parent)), node(std::move(node)),
        nodeEpoch(nodeEpoch), namespaceId(target.namespaceId), objectId(target.objectId),
        shardEpoch(target.shardEpoch), dataEpoch(target.dataEpoch), definitionIdentity(std::move(definitionIdentity)),
        attempt(attempt) {}

  kj::Promise<void> acknowledge(AcknowledgeContext context) override {
    auto params = context.getParams();
    auto home = params.getHome();
    auto authority = home.getAuthority();
    const auto definition = home.getDefinition();
    const auto identity = std::string_view(definition.begin(), definition.size());
    const bool matchesDefinition = definitionIdentity.ends_with(':')
        ? identity.size() == definitionIdentity.size() + SHA256_DIGEST_LENGTH * 2 && identity.starts_with(definitionIdentity)
        : identity == definitionIdentity;
    const auto* member = server.member(node);
    if (member == nullptr || member->epoch != std::to_string(nodeEpoch) || member->state != "active" ||
        params.getNonce() != nonce.c_str() || home.getNodeId() != node.c_str() || home.getNodeEpoch() != nodeEpoch ||
        home.getNamespaceId() != namespaceId.c_str() || home.getObjectId() != objectId.c_str() ||
        !matchesDefinition || home.getFacet() > UINT16_MAX || authority.getGeneration() == 0 ||
        authority.getSocketId() != authority.getInvocationId() || !safeName(authority.getInvocationId().cStr()) ||
        authority.getShardEpoch() == 0 || authority.getDataEpoch() == 0 ||
        (shardEpoch != 0 && authority.getShardEpoch() != shardEpoch) ||
        (dataEpoch != 0 && authority.getDataEpoch() != dataEpoch) || !server.liveSocketHandoffParent(parent)) {
      return kj::READY_NOW;
    }
    const auto current = attempt.lock();
    if (!current || !current->sessionIsCurrent()) {
      server.webSockets().recordHandoffDisposition("peer-session-fenced");
      return kj::READY_NOW;
    }
    kj::Maybe<rpc::PeerSocketHandoffTransport::Client> transport;
    if (home.hasTransport()) transport = home.getTransport();
    server.webSockets().acknowledgePeerHandoffHome(nonce, kj::mv(transport));
    return kj::READY_NOW;
  }

private:
  ServerCore& server;
  const std::string nonce;
  const SocketHandoffParent parent;
  const std::string node;
  const uint64_t nodeEpoch;
  const std::string namespaceId, objectId;
  const uint64_t shardEpoch, dataEpoch;
  const std::string definitionIdentity;
  const std::weak_ptr<PeerSocketHandoffAttempt> attempt;
};

class PeerConnection final {
public:
  PeerConnection(
      uint64_t generation,
      double openedAtMs,
      std::unique_ptr<coworkerd::InvocationSocketCredit> socketCredit,
      kj::Own<kj::NetworkAddress> address,
      kj::Own<kj::HttpClient> connector,
      kj::Own<kj::AsyncIoStream> stream,
      kj::Own<coworkerd::CoarseTwoPartyClient> rpcSystem,
      rpc::PeerServer::Client peer,
      const coworkerd::PeerAuth& auth)
      : generation(generation),
        openedAt(openedAtMs),
        socketCredit(std::move(socketCredit)),
        address(std::move(address)),
        connector(std::move(connector)),
        stream(std::move(stream)),
        rpcSystem(std::move(rpcSystem)),
        peer(std::move(peer)),
        handoffSession(std::make_shared<const PeerSocketHandoffSession>(auth)) {}

  rpc::PeerServer::Client& client() {
    return peer;
  }
  double openedAtMs() const { return openedAt; }
  void setOwnerTailSupport(bool supported) { ownerTailSupport = supported; }
  bool supportsOwnerTail() const { return ownerTailSupport; }
  void setPeerCapabilities(coworkerd::PeerCapabilities bits) { peerCapabilities = bits; }
  coworkerd::PeerCapabilities negotiatedPeerCapabilities() const { return peerCapabilities; }

  void watchDisconnect(coworkerd::PeerLivenessClock& clock, kj::Function<void()> observed) {
    auto keepalive = coworkerd::runPeerKeepalive(clock, [this]() {
      return peer.keepAliveRequest().send().ignoreResult();
    });
    disconnectWatch = rpcSystem->onDisconnect().exclusiveJoin(kj::mv(keepalive)).catch_([this](kj::Exception&&) {
      // An unresponsive peer can still have a seemingly open TCP stream.
      kj::runCatchingExceptions([this]() { stream->abortRead(); });
      kj::runCatchingExceptions([this]() { stream->shutdownWrite(); });
    }).then(
        [this, observed = kj::mv(observed)]() mutable {
      if (markDisconnected()) observed();
    }).eagerlyEvaluate(nullptr);
  }

  bool isDisconnected() const {
    return disconnected;
  }

  bool markDisconnected() {
    if (disconnected) return false;
    disconnected = true;
    fenceSocketHandoffs();
    return true;
  }
  bool markTailFailed() { return !std::exchange(tailFailed, true); }
  bool canFetchTails() const { return !disconnected && !tailFailed; }

  uint64_t getGeneration() const {
    return generation;
  }
  std::weak_ptr<const PeerSocketHandoffSession> socketHandoffSession() const { return handoffSession; }
  // An older peer session can finish its existing HTTP and WebSocket work.
  // It can no longer authorize a new handoff on that transport.
  void fenceSocketHandoffs() { handoffSession.reset(); }

private:
  uint64_t generation;
  double openedAt = 0;
  std::unique_ptr<coworkerd::InvocationSocketCredit> socketCredit;
  kj::Own<kj::NetworkAddress> address;
  kj::Own<kj::HttpClient> connector;
  kj::Own<kj::AsyncIoStream> stream;
  kj::Own<coworkerd::CoarseTwoPartyClient> rpcSystem;
  rpc::PeerServer::Client peer;
  std::shared_ptr<const PeerSocketHandoffSession> handoffSession;
  bool disconnected = false;
  bool tailFailed = false;
  bool ownerTailSupport = false;
  coworkerd::PeerCapabilities peerCapabilities = 0;
  kj::Promise<void> disconnectWatch = kj::READY_NOW;
};

class PeerBindingHttpResponse final: public capnp::HttpOverCapnpFactory::WebSocketReceiver {
public:
  PeerBindingHttpResponse(Response& response, ServerCore& server, kj::Rc<PeerConnection> connection,
      std::shared_ptr<PeerSocketHandoffAttempt> attempt)
      : tracked(response), server(server), connection(kj::mv(connection)), attempt(std::move(attempt)) {}
  ~PeerBindingHttpResponse() noexcept(false) {
    if (attempt && attempt->binding == relay.get()) attempt->binding = nullptr;
  }
  kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expected) override {
    return tracked.send(status, text, headers, expected);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
    return tracked.acceptWebSocket(headers);
  }
  bool retainsWebSocket(const kj::HttpHeaders& headers) override {
    if (!attempt || attempt->binding != nullptr || monotonicTimeMs() >= attempt->expiresAt ||
        !attempt->sessionIsCurrent()) return false;
    const auto marker = headerValue(headers, MANAGED_SOCKET_HEADER);
    return marker.starts_with(SOCKET_HANDOFF_PREFIX) &&
        std::string_view(marker).substr(SOCKET_HANDOFF_PREFIX.size()) == attempt->nonce;
  }
  void takeWebSocket(const kj::HttpHeaders& headers, kj::Own<kj::WebSocket> home) override {
    auto native = tracked.acceptWebSocket(headers);
    relay = kj::heap<WebSocketRelay>(server.webSockets(), server.clock(), WebSocketRegistry::Role::INGRESS,
        WebSocketRelay::Identity{}, kj::mv(native), kj::mv(home),
        WebSocketRelay::Hooks{.propagateAbruptClose = true}, false);
    relay->awaitPeerBindingHandoff();
    attempt->session = kj::heap(connection.addRef());
    attempt->binding = relay.get();
    running = relay->run().eagerlyEvaluate(nullptr);
    attempt->readiness.notify();
  }
  bool hasStarted() const { return tracked.hasStarted(); }
  kj::Promise<void> settled() {
    KJ_IF_SOME(bridge, running) {
      co_await kj::mv(bridge);
      if (attempt->committed) co_await kj::mv(attempt->retired.promise);
    }
  }

private:
  TrackingHttpResponse tracked;
  ServerCore& server;
  kj::Rc<PeerConnection> connection;
  std::shared_ptr<PeerSocketHandoffAttempt> attempt;
  kj::Own<WebSocketRelay> relay;
  kj::Maybe<kj::Promise<void>> running;
};

class AttachedHttpService final: public kj::HttpService {
public:
  AttachedHttpService(
      kj::Own<kj::HttpService> inner,
      kj::Rc<PeerConnection> connection,
      const kj::HttpHeaderTable& headerTable,
      std::string targetServerId,
      double expiresAtMonotonicMs, ServerCore* server = nullptr,
      std::shared_ptr<PeerSocketHandoffAttempt> attempt = {})
      : inner(std::move(inner)), connection(std::move(connection)),
        headerTable(headerTable), targetServerId(std::move(targetServerId)),
        expiresAtMonotonicMs(expiresAtMonotonicMs), server(server), attempt(std::move(attempt)) {}

  kj::Promise<void> request(
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      Response& response) override {
    if (attempt && method == kj::HttpMethod::GET && headers.isWebSocket()) {
      return requestWithHandoff(method, url, headers, requestBody, response);
    }
    auto tracked = kj::heap<TrackingHttpResponse>(response);
    auto request = kj::evalNow([&]() {
      return inner->request(method, url, headers, requestBody, *tracked);
    });
    return request.catch_([this, ptr = tracked.get()](kj::Exception&& error)
        -> kj::Promise<void> {
      if (ptr->hasStarted()) return std::move(error);
      return rejectUncertain(*ptr, error);
    }).attach(std::move(tracked), connection.addRef());
  }

private:
  kj::Promise<void> requestWithHandoff(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) {
    PeerBindingHttpResponse tracked(response, *server, connection.addRef(), attempt);
    kj::Maybe<kj::Exception> failure;
    try {
      co_await inner->request(method, url, headers, body, tracked);
    } catch (const kj::Exception& error) {
      if (tracked.hasStarted()) throw;
      failure = error.clone();
    }
    KJ_IF_SOME(error, failure) {
      co_return co_await rejectUncertain(tracked, error);
    }
    // The home can retire its HTTP request while this response still has the
    // native Binding leg. Keep it through fallback or through retirement.
    co_await tracked.settled();
  }
  kj::Promise<void> rejectUncertain(Response& response, const kj::Exception& error) {
    auto reason = "peer request result uncertain node=" + targetServerId +
        " detail=" + error.getDescription().cStr();
    std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
    auto rejection = kj::heap<LeaseRejectionHttpService>(headerTable, 503, "Service Unavailable",
        rejectionJson("RESULT_UNCERTAIN", reason, expiresAtMonotonicMs));
    return rejection->respond(response).attach(std::move(rejection));
  }
  kj::Own<kj::HttpService> inner;
  kj::Rc<PeerConnection> connection;
  const kj::HttpHeaderTable& headerTable;
  std::string targetServerId;
  double expiresAtMonotonicMs;
  ServerCore* server;
  std::shared_ptr<PeerSocketHandoffAttempt> attempt;
};

// A capability of another node with this node's peer session attached: the session is held for as long as the
// capability is, as it is for a request relayed over it (AttachedHttpService). Every call is sent on as it arrived.
class AttachedCapability final: public rpc::JsRpcTarget::Server {
public:
  AttachedCapability(capnp::Capability::Client inner, kj::Rc<PeerConnection> connection)
      : inner(kj::mv(inner)), connection(kj::mv(connection)) {}

  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    auto request = inner.typelessRequest(interfaceId, methodId, context.getParams().targetSize(), {});
    request.set(context.getParams());
    context.releaseParams();
    return {context.tailCall(kj::mv(request)), false, true};
  }

private:
  capnp::Capability::Client inner;
  kj::Rc<PeerConnection> connection;
};

class PeerProxyEventDispatcher final: public rpc::EventDispatcher::Server {
public:
  PeerProxyEventDispatcher(
      rpc::EventDispatcher::Client remote,
      kj::Rc<PeerConnection> connection,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable,
      std::string targetServerId,
      double expiresAtMonotonicMs, ServerCore* server = nullptr,
      std::shared_ptr<PeerSocketHandoffAttempt> attempt = {})
      : remote(std::move(remote)),
        connection(std::move(connection)),
        factory(factory), headerTable(headerTable),
        targetServerId(std::move(targetServerId)), expiresAtMonotonicMs(expiresAtMonotonicMs),
        server(server), attempt(std::move(attempt)) {}

  kj::Own<kj::HttpService> openHttpService() {
    auto response = remote.getHttpServiceRequest().send();
    return kj::heap<AttachedHttpService>(factory.capnpToKj(response.getHttp()),
        connection.addRef(), headerTable, targetServerId, expiresAtMonotonicMs, server, attempt);
  }

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    context.initResults(capnp::MessageSize{4, 1}).setHttp(factory.kjToCapnp(openHttpService()));
    // The pipelined HTTP capability carries resolution failures into the service
    // wrapper, where pre-header failures can be classified as uncertain.
    return kj::READY_NOW;
  }

  // A method call placed on another node: the session is opened there and its capabilities are proxied over this
  // peer session, which is held for as long as they are. Nothing of the call is read here.
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    auto opened = remote.jsRpcSessionRequest(capnp::MessageSize{4, 0}).send();
    auto results = context.initResults(capnp::MessageSize{4, 2});
    results.setTopLevel(kj::heap<AttachedCapability>(opened.getTopLevel(), connection.addRef()));
    results.setSession(opened.getSession());
    return kj::READY_NOW;
  }

private:
  rpc::EventDispatcher::Client remote;
  kj::Rc<PeerConnection> connection;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  std::string targetServerId;
  double expiresAtMonotonicMs;
  ServerCore* server;
  std::shared_ptr<PeerSocketHandoffAttempt> attempt;
};

class PeerForwarder final {
public:
  coworkerd::RpcMessageCounts& messageCounts() { return rpcMessages; }
  coworkerd::PeerLivenessClock& livenessClock() { return peerClock; }
  void setExtraMessageCounts(std::function<std::pair<uint64_t, uint64_t>()> callback) {
    extraMessageCounts = std::move(callback);
  }
  void countPeerUnavailable(const std::string& targetServerId) {
    ++peerStates[targetServerId].peerUnavailableResponses;
  }
  std::string messageCountsJson() const {
    const auto extra = extraMessageCounts ? extraMessageCounts() : std::pair<uint64_t, uint64_t>{0, 0};
    return "{\"sent\":" + std::to_string(rpcMessages.sent + extra.first) + ",\"received\":" +
        std::to_string(rpcMessages.received + extra.second) + "}";
  }

  PeerForwarder(
      ServerCore& server,
      kj::Network& network,
      kj::Timer& timer,
      const kj::HttpHeaderTable& headerTable,
      capnp::HttpOverCapnpFactory& factory,
      coworkerd::PeerAuth& peerAuth, coworkerd::PeerCapabilities advertisedCapabilities,
      std::shared_ptr<coworkerd::InvocationSocketBudget> invocationSockets = {})
      : server(server),
        network(network),
        timer(timer),
        headerTable(headerTable),
        factory(factory),
        peerAuth(peerAuth), advertisedCapabilities(advertisedCapabilities),
        invocationSockets(std::move(invocationSockets)) {}

  coworkerd::PeerCapabilities localPeerCapabilities() const { return advertisedCapabilities; }

  std::string stateJson() const {
    std::ostringstream output;
    output << "{";
    size_t index = 0;
    for (const auto& [serverId, state] : peerStates) {
      if (index++ > 0) output << ',';
      bool connected = false;
      bool connecting = false;
      KJ_IF_SOME(connection, state.connection) {
        connected = !connection->isDisconnected();
      }
      KJ_IF_SOME(_promise, state.connecting) {
        connecting = !state.connectingSettled;
      }
      output << "\"" << jsonEscape(serverId) << "\":{";
      output << "\"connected\":" << (connected ? "true" : "false")
             << ",\"connecting\":" << (connecting ? "true" : "false")
             << ",\"connectAttempts\":" << state.connectAttempts
             << ",\"successfulConnections\":" << state.successfulConnections
             << ",\"disconnects\":" << state.disconnects
             << ",\"peerUnavailableResponses\":" << state.peerUnavailableResponses
             << "}";
    }
    output << "}";
    return output.str();
  }

  std::string connectBudgetJson() const {
    return "{\"active\":" + std::to_string(peerConnects.active()) +
        ",\"peak\":" + std::to_string(peerConnects.peakActive()) +
        ",\"attempts\":" + std::to_string(peerConnects.started()) + "}";
  }

  rpc::EventDispatcher::Client open(const std::string& targetServerId, RemoteInvocationData invocation) {
    const auto deadline = invocation.expiresAtMonotonicMs;
    auto promise = openStatic(targetServerId, std::move(invocation)).then(
        [this, deadline, targetServerId](InvocationAttempt&& result) -> rpc::EventDispatcher::Client {
      server.observeStaticAttempt(targetServerId, result.failure);
      if (!result.failure) return std::move(result.dispatcher);
      return rejectedDispatcher(factory, headerTable, *result.failure, deadline);
    });
    return rpc::EventDispatcher::Client(std::move(promise));
  }

  kj::Promise<InvocationAttempt> openStatic(std::string target, RemoteInvocationData invocation) {
    co_return co_await tryOpen(target, invocation);
  }

  kj::Own<kj::HttpService> openForwardedUpgrade(rpc::EventDispatcher::Client& dispatcher) {
    // Only an accepted ingress root from this peer forwarder can skip the local adapter.
    KJ_IF_SOME(proxy, ingressDispatchers.tryGetLocalServerSync(dispatcher)) {
      return kj::downcast<PeerProxyEventDispatcher>(proxy).openHttpService();
    }
    return {};
  }

public:
  kj::Promise<InvocationAttempt> tryOpen(std::string targetServerId, RemoteInvocationData invocation) {
    const auto& config = server.placementConfig();
    auto peer = server.member(targetServerId);
    if (peer == nullptr) {
      auto reason = ("target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + ": node=") + targetServerId;
      server.rejectPeerUnavailable(reason);
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
    }
    const auto identity = peer->address + "#" + peer->epoch;
    const auto address = peer->address;
    const auto epoch = peer->epoch;
    const auto deadline = invocation.expiresAtMonotonicMs;
    const auto attemptStartedAtMs = monotonicTimeMs();
    if (remainingLeaseMs(deadline) == 0) {
      server.rejectExpiredLease("lease expired before forwarding");
      co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
    }
    kj::Maybe<kj::Rc<PeerConnection>> connected;
    try {
      connected = co_await getConnection(targetServerId, address, identity, config.peerTimeoutMs);
    } catch (const kj::Exception& error) {
      auto reason = "peer unavailable node=" + targetServerId + " detail=" + error.getDescription().cStr();
      server.rejectPeerUnavailable(reason);
      ++peerStates[targetServerId].peerUnavailableResponses;
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true, true,
          attemptStartedAtMs, 0, identity};
    }
    auto connection = KJ_ASSERT_NONNULL(connected).addRef();
    const auto sessionOpenedAtMs = connection->openedAtMs();
    auto current = server.member(targetServerId);
    // A watch update may observe re-registration while the connection opens.
    // Keep the captured epoch; the receiver knows whether this instance held it.
    if (current == nullptr || current->address != address) {
      auto reason = ("target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + " or its address changed before dispatch: node=") + targetServerId;
      server.rejectPeerUnavailable(reason);
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
    }
    auto request = connection->client().openInvocationRequest();
    auto remote = request.initInvocation();
    remote.setWorkerId(invocation.workerId.c_str()); remote.setVersionId(invocation.versionId.c_str());
    remote.setContentHash(invocation.contentHash.c_str()); remote.setDefinitionHash(invocation.definitionHash.c_str());
    remote.setTreeId(invocation.treeId.c_str()); remote.setParentInvocationId(invocation.parentInvocationId.c_str());
    remote.setDepth(invocation.depth); remote.setPlacementHops(invocation.placementHops);
    remote.setAlreadyPlaced(invocation.alreadyPlaced); remote.setOriginServerId(invocation.originServerId.c_str());
    remote.setIngressRoot(invocation.ingressRoot); remote.setIngressServerId(invocation.ingressServerId.c_str());
    remote.setPreferIdle(invocation.preferIdle);
    remote.setWebSocketUpgrade(invocation.webSocketUpgrade);
    remote.setEntrypoint(invocation.entrypoint.c_str());
    if (invocation.requestLease) {
      remote.setCallerLease(kj::heap<CallerLeaseServer>(invocation.requestLease));
      remote.initCallerLeaseState();
    }
    if (invocation.nativeProps) remote.getCoworkerdProps().set(invocation.nativeProps->getRoot<capnp::AnyPointer>());
    remote.setCallSequence(invocation.callSequence); remote.setOrderSequence(invocation.orderSequence);
    remote.setDestinationEpoch(epoch.c_str());
    auto pins = remote.initVersionPins(invocation.pins->size()); size_t index = 0;
    for (const auto& [worker, pin] : *invocation.pins) {
      pins[index].setWorkerId(pin.workerId.c_str()); pins[index].setVersionId(pin.versionId.c_str());
      pins[index].setContentHash(pin.contentHash.c_str()); pins[index++].setDefinitionHash(pin.definitionHash.c_str());
    }
    server.observeRemoteInvocationSize(remote.asReader().totalSize().wordCount * sizeof(capnp::word), invocation.pins->size());
    // Sample after building the message. Emit the diagnostic only once the peer
    // result arrives, so synchronous log flushing is not part of the wire delay.
    const auto remainingCapturedAtMonotonicMs = monotonicTimeMs();
    const auto remaining = std::max(0.0, deadline - remainingCapturedAtMonotonicMs);
    if (remaining == 0 || requestLeaseEnded(invocation.requestLease)) {
      server.rejectExpiredLease("lease expired before forwarding");
      co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
    }
    remote.setRemainingMs(remaining);
    auto recordSend = [&] {
      std::cout << "[peer-send] {\"nodeId\":\"" << targetServerId << "\",\"treeId\":\"" << invocation.treeId
                << "\",\"remainingMs\":" << std::setprecision(17) << remaining
                << ",\"capturedAtMonotonicMs\":" << remainingCapturedAtMonotonicMs
                << ",\"expiresAtMonotonicMs\":" << deadline
                << ",\"ingressRoot\":" << (invocation.ingressRoot ? "true" : "false")
                << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
    };
    try {
      // No capability is exposed to workerd until this explicit result arrives.
      auto started = monotonicTimeMs();
      if (invocation.requestLease) coworkerd::writeCallerLeaseState(timer,
          coworkerd::snapshotCallerLease(timer, *invocation.requestLease), remote.getCallerLeaseState());
      auto response = co_await timer.timeoutAfter(config.peerTimeoutMs * kj::MILLISECONDS, request.send());
      recordSend();
      phaseTiming("peer-open-response", started);
      auto result = response.getResult();
      if (result.isRejected()) {
        auto refused = readRefusal(result.getRejected());
        const bool retry = rerouteAfter(refused);
        co_return InvocationAttempt{nullptr, std::move(refused), retry, false,
            attemptStartedAtMs, sessionOpenedAtMs, identity};
      }
      auto proxy = kj::heap<PeerProxyEventDispatcher>(
          result.getAccepted(), connection.addRef(), factory, headerTable, targetServerId, deadline);
      auto dispatcher = invocation.ingressRoot ? ingressDispatchers.add(kj::mv(proxy))
                                              : rpc::EventDispatcher::Client(kj::mv(proxy));
      co_return InvocationAttempt{kj::mv(dispatcher), std::nullopt, false};
    } catch (const kj::Exception& error) {
      recordSend();
      markConnectionDisconnected(targetServerId, connection);
      auto reason = "peer open result uncertain node=" + targetServerId + " detail=" + error.getDescription().cStr();
      std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
      // Once openInvocation has been sent, transport failure is never proof of non-execution.
      co_return InvocationAttempt{nullptr, server.refusal("RESULT_UNCERTAIN", reason), false};
    }
  }

  // Open a route to the shard owner. The first operation on the accepted
  // dispatcher is the point after which the object may have executed.
  struct PeerOffer {
    std::shared_ptr<PeerSocketHandoffAttempt> attempt;
    rpc::PeerSocketHandoff::Client receipt;
  };
  std::optional<PeerOffer> offerPeerSocket(const std::string& node, const ObjectInvocationData& invocation,
      const VersionDefinition& version, PeerConnection* connection = nullptr) {
    const auto& target = invocation.target;
    if (!invocation.allocation || target.isDatabase() || target.alarmAtUnixMs || !invocation.destinationEpoch ||
        !(advertisedCapabilities & coworkerd::PEER_SOCKET_HANDOFF)) return {};
    auto parent = server.socketHandoffParent(*invocation.allocation);
    if (!parent) return {};
    auto& sockets = server.webSockets();
    auto candidate = std::make_shared<PeerSocketHandoffAttempt>();
    candidate->node = node;
    candidate->nodeEpoch = invocation.destinationEpoch;
    auto nonce = sockets.offerHandoff(*parent, candidate);
    if (nonce.empty()) return {};
    if (connection) {
      candidate->peerSession = connection->socketHandoffSession();
    } else {
      candidate->auth = &peerAuth;
      candidate->loopOffer = std::make_shared<coworkerd::RemoteSocketOffer>(nonce);
      candidate->loopOffer->splice = std::make_shared<coworkerd::WebSocketPeerSplice>();
    }
    auto definition = version.definitionHash + ":";
    if (target.platformClass) {
      const auto limits = server.namedLimits(version.workerId);
      definition = coworkerd::platformCopyKey(coworkerd::tenantOf(version.workerId),
          target.platformClass->definition, version, std::min(limits.cpuMs, 30000u), limits.memoryMiB);
    }
    rpc::PeerSocketHandoff::Client receipt = kj::heap<PeerSocketHandoffReceipt>(server, nonce, std::move(*parent),
        node, invocation.destinationEpoch, target, std::move(definition), candidate);
    sockets.keepManagedTransport(timer.afterDelay(SOCKET_HANDOFF_OFFER_LIFETIME)
        .then([&sockets, nonce = std::move(nonce)]() { sockets.expireHandoff(nonce); }));
    return PeerOffer{std::move(candidate), kj::mv(receipt)};
  }

  kj::Promise<InvocationAttempt> tryOpenObject(std::string targetServerId, ObjectInvocationData invocation,
      const VersionDefinition& version, std::string address = {}) {
    const auto& config = server.placementConfig();
    if (address.empty()) {
      auto peer = server.member(targetServerId);
      if (peer == nullptr) {
        auto reason = ("the owner of the object's shard is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + ": node=") + targetServerId;
        server.rejectPeerUnavailable(reason);
        co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
      }
      address = peer->address;
    }
    const auto identity = address + "#" + std::to_string(invocation.destinationEpoch);
    const auto deadline = invocation.allocation ? invocation.allocation->expiresAtMonotonicMs : server.rootDeadline();
    const auto attemptStartedAtMs = monotonicTimeMs();
    if (remainingLeaseMs(deadline) == 0) {
      server.rejectExpiredLease("lease expired before forwarding");
      co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
    }
    kj::Maybe<kj::Rc<PeerConnection>> connected;
    try {
      connected = co_await getConnection(targetServerId, address, identity, config.peerTimeoutMs);
    } catch (const kj::Exception& error) {
      auto reason = "peer unavailable node=" + targetServerId + " detail=" + error.getDescription().cStr();
      server.rejectPeerUnavailable(reason);
      ++peerStates[targetServerId].peerUnavailableResponses;
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true, true,
          attemptStartedAtMs, 0, identity};
    }
    auto connection = KJ_ASSERT_NONNULL(connected).addRef();
    const auto sessionOpenedAtMs = connection->openedAtMs();
    auto request = connection->client().openObjectInvocationRequest();
    auto remote = request.initInvocation();
    const auto& target = invocation.target;
    remote.setWorkerId(invocation.workerId.c_str());
    remote.setNamespaceId(target.namespaceId.c_str());
    remote.setClassName(target.className.c_str());
    remote.setObjectId(target.objectId.c_str());
    if (const auto& name = target.actorName) remote.setActorName(kj::StringPtr(name->c_str(), name->size()));
    remote.setShard(target.shard);
    remote.setShardEpoch(invocation.expectedEpoch);
    remote.setHops(target.hops);
    remote.setDestinationEpoch(std::to_string(invocation.destinationEpoch).c_str());
    remote.setOriginServerId(config.serverId.c_str());
    std::shared_ptr<PeerSocketHandoffAttempt> handoff;
    if (invocation.allocation) {
      const auto& allocation = *invocation.allocation;
      remote.setTreeId(allocation.treeId.c_str());
      remote.setParentInvocationId(allocation.parentInvocationId.c_str());
      remote.setDepth(allocation.depth);
      remote.setCallSequence(allocation.callSequence);
      remote.setOrderSequence(allocation.orderSequence);
      remote.setIngressServerId(allocation.ingressServerId.c_str());
      if (allocation.requestLease) remote.setCallerLease(coworkerd::newObjectCallerLease(timer, allocation.requestLease));
      if (connection->negotiatedPeerCapabilities() & coworkerd::PEER_SOCKET_HANDOFF) {
        if (auto offer = offerPeerSocket(targetServerId, invocation, version, connection.get())) {
          remote.setSocketHandoffNonce(offer->attempt->nonce.c_str());
          remote.setSocketHandoff(kj::mv(offer->receipt));
          handoff = std::move(offer->attempt);
        }
      }
    } else {
      remote.setCallerNamespaceId(invocation.callerNamespaceId.c_str());
      remote.setCallerObjectId(invocation.callerObjectId.c_str());
      remote.setIngressServerId(config.serverId.c_str());
    }
    // A database's object, and the firing of an object's alarm, whoever the caller is.
    remote.setDatabase(target.database.c_str());
    remote.setAlarmAtUnixMs(target.alarmAtUnixMs);
    remote.setAlarmRetryCount(target.alarmRetryCount);
    remote.setAlarmFacetId(target.alarmFacetId);
    // A build with the original platform loader can reject a database hint. Its own database mapping needs
    // only the stable namespace and object identifiers already on the wire.
    if (target.platformClass && !target.isDatabase()) {
      remote.setPlatformDefinition(target.platformClass->definition.c_str());
      remote.setPlatformClass(target.platformClass->name.c_str());
    }
    const auto remaining = std::max(0.0, deadline - monotonicTimeMs());
    if (remaining == 0 || (invocation.allocation && requestLeaseEnded(invocation.allocation->requestLease))) {
      server.rejectExpiredLease("lease expired before forwarding");
      co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before forwarding", 410), true};
    }
    remote.setRemainingMs(remaining);
    if (target.sqlDeadline)
      remote.setSqlRemainingMs(std::max(0.0, *target.sqlDeadline - monotonicTimeMs()));
    try {
      // No capability is exposed to workerd until this explicit result arrives.
      if (invocation.allocation && invocation.allocation->requestLease) coworkerd::writeCallerLeaseState(timer,
          coworkerd::snapshotCallerLease(timer, *invocation.allocation->requestLease), remote.initCallerLeaseState());
      auto response = co_await timer.timeoutAfter(config.peerTimeoutMs * kj::MILLISECONDS, request.send());
      auto result = response.getResult();
      if (result.isRejected()) {
        auto refused = readRefusal(result.getRejected());
        const bool retry = rerouteAfter(refused);
        co_return InvocationAttempt{nullptr, std::move(refused), retry, false,
            attemptStartedAtMs, sessionOpenedAtMs, identity};
      }
      co_return InvocationAttempt{rpc::EventDispatcher::Client(kj::heap<PeerProxyEventDispatcher>(
          result.getAccepted(), connection.addRef(), factory, headerTable, targetServerId, deadline,
          &server, std::move(handoff))), std::nullopt, false};
    } catch (const kj::Exception& error) {
      markConnectionDisconnected(targetServerId, connection);
      auto reason = "peer unavailable before object dispatch node=" + targetServerId + " detail=" + error.getDescription().cStr();
      // The receiver defers recovery and execution until the first event on the accepted capability. No event
      // has been sent while this open is pending, so losing its answer is still known non-execution.
      server.rejectPeerUnavailable(reason);
      ++peerStates[targetServerId].peerUnavailableResponses;
      co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
    }
  }

  using RemoteOpen = std::function<kj::Promise<InvocationAttempt>(std::string, RemoteInvocationData)>;

  kj::Promise<InvocationAttempt> tryBindingOnLoop(coworkerd::IngressAttemptOpener& opener,
      std::string target, coworkerd::RemotePeerAttempt attempt, kj::Own<coworkerd::IngressExecutionPolicy> policy) {
    if (attempt.targetAddress.empty()) {
      auto peer = server.member(target);
      if (peer == nullptr) {
        auto reason = "target is " + coworkerd::reasons::NOT_IN_MEMBERSHIP + ": node=" + target;
        server.rejectPeerUnavailable(reason);
        co_return InvocationAttempt{nullptr, server.refusal("PEER_UNAVAILABLE", reason), true};
      }
      attempt.targetAddress = peer->address;
      if (attempt.destinationEpoch.empty()) attempt.destinationEpoch = peer->epoch;
    }
    attempt.targetServerId = target;
    attempt.memberIdentity = attempt.targetAddress + "#" + attempt.destinationEpoch;
    attempt.peerTimeoutMs = server.placementConfig().peerTimeoutMs;
    const bool object = attempt.object.has_value();
    auto result = co_await opener.openPeer(std::move(attempt), kj::mv(policy));
    if (result.remoteInvocationBytes != 0)
      server.observeRemoteInvocationSize(result.remoteInvocationBytes, result.remoteInvocationPinCount);
    std::optional<InvocationRejection> refusal;
    bool retry = false;
    bool connectionFailure = false;
    using Outcome = coworkerd::RemotePeerAttemptResult::Outcome;
    switch (result.outcome) {
      case Outcome::ACCEPTED:
        break;
      case Outcome::REJECTED:
        KJ_REQUIRE(result.rejection.has_value(), "peer rejected an open without a refusal");
        refusal = std::move(result.rejection);
        retry = rerouteAfter(*refusal);
        break;
      case Outcome::LOCAL_OVERLOAD:
        refusal = server.refusal("OVERLOADED", result.detail);
        refusal->notExecuted = refusal->retryable = true;
        break;
      case Outcome::OBJECT_OPEN_LOST: {
        auto reason = "peer unavailable before object dispatch node=" + target + " detail=" + result.detail;
        server.rejectPeerUnavailable(reason);
        countPeerUnavailable(target);
        refusal = server.refusal("PEER_UNAVAILABLE", reason);
        refusal->notExecuted = refusal->retryable = true;
        retry = true;
        break;
      }
      case Outcome::CONNECT_FAILED:
      case Outcome::STALE_MEMBER: {
        auto reason = "peer unavailable node=" + target + " detail=" + result.detail;
        if (!object || result.outcome != Outcome::STALE_MEMBER) server.rejectPeerUnavailable(reason);
        connectionFailure = result.outcome == Outcome::CONNECT_FAILED;
        if (connectionFailure) countPeerUnavailable(target);
        refusal = server.refusal("PEER_UNAVAILABLE", reason);
        retry = true;
        break;
      }
      case Outcome::UNCERTAIN: {
        auto reason = "peer open result uncertain node=" + target + " detail=" + result.detail;
        std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
        refusal = server.refusal("RESULT_UNCERTAIN", reason);
        break;
      }
    }
    co_return InvocationAttempt{nullptr, std::move(refusal), retry, connectionFailure,
        result.attemptStartedAtMs, result.sessionOpenedAtMs, std::move(result.memberIdentity),
        object && result.outcome == Outcome::STALE_MEMBER};
  }

  std::string avoidanceJson() const {
    return avoidance.json(monotonicTimeMs());
  }

  // `forwarded`: the call went to another node; `placedOn`: the node it went to.
  kj::Promise<rpc::EventDispatcher::Client> place(std::shared_ptr<const VersionDefinition> version,
      ChildAllocation allocation, bool* forwarded = nullptr, std::string* placedOn = nullptr,
      std::function<kj::Promise<OpenEvent>(ServerCore::RootPreparation, std::shared_ptr<AdmissionSlot>)> localOpen = {},
      RemoteOpen remoteOpen = {}) {
    if (allocation.timing) allocation.timing->treeId = allocation.treeId;
    pathMark(allocation.timing, "placement-start");
    const auto& config = server.placementConfig();
    const auto decisionStart = monotonicTimeMs();
    const auto placementId = server.nextPlacementId();
    auto ranked = server.candidates(version->workerId);
    const auto home = ranked.empty() ? "" : ranked.front();
    // A draining Server, or one whose epoch expired by its own clock, is the last of its own candidates: Home, the
    // others, then itself.
    const bool lastResort = server.lastResort();
    const bool selfRanked = std::find(ranked.begin(), ranked.end(), config.serverId) != ranked.end();
    auto ordered = coworkerd::placementOrder(ranked, config.serverId, lastResort, home, selfRanked);
    if (forwarded) *forwarded = false;
    bool homeFailed = avoidance.avoided(home, monotonicTimeMs());
    bool localFirst = coworkerd::chooseHotLocalPlacement(lastResort, selfRanked,
        [&] { return server.hot(version->definitionHash); }, [&] {
          return !server.admission(version->workerId, allocation.ingressRoot,
              allocation.expiresAtMonotonicMs, false, false, nullptr, true, false);
        });
    if (localFirst && home != config.serverId && server.drawHome()) {
      localFirst = false; server.decision("probabilityHome", allocation.ingressRoot);
    } else if (localFirst) {
      server.decision(home == config.serverId ? "localHome" : "localHot", allocation.ingressRoot);
      coworkerd::prioritizePlacementNode(ordered, config.serverId);
    }
    // The policy point for where a stateless subcall executes (placement.subcalls, docs/architecture.md, section 4):
    // it is given the caller's node -- this one, since a Binding call is allocated where its caller runs -- and the
    // order the rules above produced, and returns the order to try. "home" leaves it as it is; "local" puts the
    // caller's node first, as Cloudflare's Service Bindings run in the caller's own place. Both are kept, so that a
    // mixed rule can take their place without touching anything else here.
    if (!allocation.ingressRoot) ordered = server.subcallOrder({config.serverId, version->workerId}, std::move(ordered));
    // Preserve Home -> local -> ranked order within both avoidance partitions.
    // A hot, admitted local version stays first; no candidate is removed.
    coworkerd::orderByPlacementAvoidance(ordered, localFirst, [this](const auto& id) {
      return !avoidance.avoided(id, monotonicTimeMs());
    });
    server.decisionTiming(decisionStart);
    pathMark(allocation.timing, "placement-decision");
    server.recordForward(*version, allocation, ordered.empty() ? "" : ordered.front());
    std::string rankedCandidates = "[";
    for (const auto& id : ranked) {
      if (rankedCandidates.size() > 1) rankedCandidates += ',';
      rankedCandidates += '"' + jsonEscape(id) + '"';
    }
    rankedCandidates += ']';
    std::cout << "[allocation] {\"placementId\":\"" << placementId << "\",\"treeId\":\"" << allocation.treeId
              << "\",\"parentInvocationId\":\"" << allocation.parentInvocationId << "\",\"target\":\"" << version->key()
              << "\",\"charged\":" << allocation.charged
              << ",\"remainingAfter\":" << allocation.remainingAfter << ",\"initialHops\":" << unsigned(config.initialPlacementHops)
              << ",\"kind\":\"" << (allocation.ingressRoot ? "ingress" : "binding") << "\",\"ingressNodeId\":\""
              << jsonEscape(allocation.ingressServerId) << "\""
              << ",\"rankedCandidates\":" << rankedCandidates
              << ",\"expiresAtMonotonicMs\":" << std::setprecision(17) << allocation.expiresAtMonotonicMs << "}" << std::endl;
    uint8_t hops = config.initialPlacementHops;
    pathMark(allocation.timing, "placement-logs");
    std::string failures = "["; size_t attempted = 0;
    bool packagesUnavailable = true;  // every candidate tried failed to load the package
    auto attemptHereOnce = [&](bool preferIdle, std::shared_ptr<coworkerd::ProcessCall>& retired)
        -> kj::Promise<InvocationAttempt> {
      InvocationAttempt result;
      pathMark(allocation.timing, "admission-start");
      auto admitted = server.reserveLocal(version->workerId, allocation.ingressRoot,
          allocation.expiresAtMonotonicMs, preferIdle);
      pathMark(allocation.timing, "admission-end");
      if (admitted.refused) result = {nullptr, std::move(admitted.refused), true};
      else {
        auto slot = std::move(admitted.slot);
        pathMark(allocation.timing, "code-start");
        const bool resident = server.prepareResidentCode(*version, *slot, allocation.workerSource);
        std::string unavailable;
        if (!resident) {
          unavailable = co_await server.prepareWorkerCode(*version, allocation.expiresAtMonotonicMs,
              *slot, allocation.workerSource);
        }
        pathMark(allocation.timing, "code-end");
        if (!unavailable.empty()) {
          server.rejectVersionUnavailable(unavailable);
          result = {nullptr, server.refusal("VERSION_UNAVAILABLE", unavailable, 409), true};
        } else if (remainingLeaseMs(allocation.expiresAtMonotonicMs) == 0) {
          result = {nullptr, server.refusal("LEASE_EXPIRED", "lease expired before execution", 410), true};
        } else if (auto missing = server.secretRefusal(*version, allocation.ingressRoot,
                       false, allocation.workerSource.get())) {
          result = {nullptr, std::move(missing), true};
        } else {
          LoadCheck check;
          auto immediate = resident ? server.tryAdmitResident(*version, allocation.entrypoint,
              allocation.ingressRoot, allocation.expiresAtMonotonicMs, slot, preferIdle) : std::nullopt;
          if (immediate) {
            if (immediate->refused) co_return InvocationAttempt{nullptr, std::move(immediate->refused), true};
          } else {
            auto current = co_await server.admit(version->workerId, allocation.ingressRoot,
                allocation.expiresAtMonotonicMs, false, false, nullptr, slot, preferIdle);
            if (current.refused) co_return InvocationAttempt{nullptr, std::move(current.refused), true};
            check = co_await server.loadCheck(version, allocation.entrypoint, allocation.expiresAtMonotonicMs,
                allocation.ingressRoot, retired ? std::optional{retired->invocationSequence} : std::nullopt,
                allocation.workerSource);
            if (check.refusal) {
              const bool retry = rerouteAfter(*check.refusal);
              co_return InvocationAttempt{nullptr, std::move(check.refusal), retry};
            }
            auto finalAdmission = co_await server.admit(version->workerId,
                allocation.ingressRoot, allocation.expiresAtMonotonicMs, false, false, nullptr, slot, preferIdle);
            if (finalAdmission.refused) co_return InvocationAttempt{nullptr, std::move(finalAdmission.refused), true};
          }
          if (requestLeaseEnded(allocation.requestLease)) {
            server.rejectExpiredLease("lease expired before execution");
            co_return InvocationAttempt{nullptr, server.refusal("LEASE_EXPIRED", "lease expired before execution", 410), true};
          }
          try {
            auto localAllocation = allocation;
            if (localOpen) localAllocation.nativeProps.reset();
            auto preparation = server.prepareAllocated(version, allocation.ingressRoot ? "ingress" : "binding",
                std::move(localAllocation), slot, check, retired.get(), bool(localOpen));
            auto opened = localOpen ? co_await localOpen(kj::mv(preparation), slot)
                : server.startExecutionPreparation(kj::mv(preparation));
            // Commit placement only after the native admission decision.
            co_await kj::mv(opened.ready);
            result = {std::move(opened.dispatcher), std::nullopt, false};
          } catch (const ProcessUnavailable& error) {
            result = {nullptr, server.processRefusal(error), true};
          } catch (const kj::Exception& error) {
            auto refusal = server.ordinaryOpenFailure(*slot, error);
            const bool retry = refusal.notExecuted && rerouteAfter(refusal);
            if (!retired && retry && slot->process &&
                slot->process->preExecutionRefusal == coworkerd::PreExecutionRefusal::RETIRING) {
              retired = slot->process;
              slot->finish();
            }
            result = {nullptr, std::move(refusal), retry};
          }
        }
      }
      co_return result;
    };
    auto attemptHere = [&](bool preferIdle) -> kj::Promise<InvocationAttempt> {
      std::shared_ptr<coworkerd::ProcessCall> retired;
      auto result = co_await attemptHereOnce(preferIdle, retired);
      if (retired && !requestLeaseEnded(allocation.requestLease))
        co_return co_await attemptHereOnce(preferIdle, retired);
      co_return result;
    };
    auto invocationFor = [&](uint8_t remainingHops, bool preferIdle) {
      const auto& pin = allocation.pins->at(version->workerId);
      return RemoteInvocationData{version->workerId, pin.versionId, pin.contentHash,
          allocation.treeId, allocation.parentInvocationId, allocation.expiresAtMonotonicMs,
          allocation.depth, remainingHops, true, config.serverId, allocation.callSequence, allocation.orderSequence,
          allocation.pins, pin.definitionHash, allocation.ingressRoot, allocation.ingressServerId, allocation.entrypoint,
          allocation.nativeProps, preferIdle, allocation.requestLease, allocation.webSocketUpgrade};
    };
    bool allNotExecuted = true;
    size_t finalRefusals = 0;
    const auto firstPassSize = std::min<size_t>(ordered.size(), hops);
    std::vector<std::string> saturated;
    for (size_t i = 0; i < firstPassSize + saturated.size(); ++i) {
      // Revisit only explicit soft refusals from the bounded first pass.
      const bool fallback = i >= firstPassSize;
      if (!fallback) --hops;
      else if (i == firstPassSize && saturated.size() > 1) {
        const auto now = monotonicTimeMs();
        const bool localLast = server.lastResort();
        coworkerd::orderSaturationFallbacks(saturated, nextSaturationFallback++, [&](const auto& nodeId) {
          if (localLast && nodeId == config.serverId) return 2;
          return avoidance.avoided(nodeId, now) ? 1 : 0;
        });
      }
      const auto& id = fallback ? saturated[i - firstPassSize] : ordered[i];
      const bool preferIdle = !fallback && allocation.ingressRoot && firstPassSize > 1;
      InvocationAttempt result;
      const auto startedAt = wallTimeMsForTest();
      if (id == config.serverId) result = co_await attemptHere(preferIdle);
      else {
        if (!remoteOpen && allocation.fallbackProps) {
          allocation.nativeProps = co_await allocation.fallbackProps();
          allocation.fallbackProps = {};
        }
        result = remoteOpen ? co_await remoteOpen(id, invocationFor(hops, preferIdle))
                            : co_await tryOpen(id, invocationFor(hops, preferIdle));
      }
      server.observeAttempt(id, allocation.ingressRoot, result.failure);
      if (id == config.serverId && result.failure && result.retryable)
      {
        server.observeRefusal(*result.failure, allocation.ingressRoot ? "localIngress" : "localBinding");
        std::cout << "[refusal] {\"treeId\":\"" << allocation.treeId << "\",\"nodeId\":\"" << id
                  << "\",\"source\":\"" << (allocation.ingressRoot ? "localIngress" : "localBinding")
                  << "\",\"observedAtUnixMs\":" << wallTimeMsForTest()
                  << ",\"failure\":" << result.failure->json() << "}" << std::endl;
      }
      auto rank = std::find(ranked.begin(), ranked.end(), id) - ranked.begin() + 1;
      std::cout << "[attempt] {\"placementId\":\"" << placementId << "\",\"treeId\":\"" << allocation.treeId
                << "\",\"parentInvocationId\":\"" << allocation.parentInvocationId << "\",\"target\":\"" << version->key()
                << "\",\"nodeId\":\"" << id << "\",\"home\":\"" << home << "\",\"attempt\":" << attempted + 1
                << ",\"rank\":" << rank << ",\"hopsRemaining\":" << unsigned(hops)
                << ",\"saturationFallback\":" << (fallback ? "true" : "false")
                << ",\"startedAtUnixMs\":" << startedAt << ",\"observedAtUnixMs\":" << wallTimeMsForTest()
                << ",\"definitionHash\":\"" << version->definitionHash
                << "\",\"kind\":\"" << (allocation.ingressRoot ? "ingress" : "binding")
                << "\",\"pinsSha256\":\"" << pinsHash(allocation.pins) << "\",\"expiresAtMonotonicMs\":" << std::setprecision(17) << allocation.expiresAtMonotonicMs
                << ",\"retryable\":" << (result.retryable ? "true" : "false")
                << ",\"connectionFailure\":" << (result.connectionFailure ? "true" : "false")
                << ",\"failure\":" << (result.failure ? result.failure->json() : "null") << "}" << std::endl;
      ++attempted;
      pathMark(allocation.timing, "attempt-logs");
      if (result.failure && result.failure->code == "LOAD_FAILED")
        server.loadFailed(*version, *result.failure, id, allocation.ingressRoot ? "ingress" : "binding",
            result.retryable && i + 1 < firstPassSize + saturated.size());
      if (!result.failure) {
        avoidance.clear(id);
        if (forwarded) *forwarded = id != config.serverId;
        if (placedOn) *placedOn = id;
        if (fallback) server.decision("saturationFallback", allocation.ingressRoot);
        else if (!localFirst) server.decision(id == config.serverId && homeFailed ? "homeFailureLocal" :
            id == config.serverId && id == home ? "localHome" : id == home ? "toHome" : "candidate" + std::to_string(rank), allocation.ingressRoot);
        co_return std::move(result.dispatcher);
      }
      if (!result.retryable) co_return rejectedDispatcher(factory, headerTable, *result.failure, allocation.expiresAtMonotonicMs);
      // The call's lease ran out: no other candidate can take it, and none is to be avoided for it (a refusal of this
      // Server's own was counted above).
      if (result.failure->code == "LEASE_EXPIRED") {
        if (id != config.serverId) server.observeLocalRefusal(*result.failure, allocation.ingressRoot ? "localIngress" : "localBinding");
        co_return rejectedDispatcher(factory, headerTable, *result.failure, allocation.expiresAtMonotonicMs);
      }
      if (id == home) homeFailed = true;
      if (attempted > 1) failures += ',';
      failures += "{\"nodeId\":\"" + id + "\",\"failure\":" + result.failure->json() + "}";
      const auto& refusal = *result.failure;
      if (preferIdle && coworkerd::placementSaturationRefusal(refusal.code) && rerouteAfter(refusal)) {
        // Keep the probe in attempt diagnostics. The retry determines the candidate's final refusal.
        saturated.push_back(id);
      } else {
        ++finalRefusals;
        allNotExecuted = allNotExecuted && refusal.notExecuted;
        packagesUnavailable = packagesUnavailable && refusal.code == "LOAD_FAILED" &&
            refusal.category == PACKAGE_UNAVAILABLE;
        if (!coworkerd::placementSaturationRefusal(refusal.code)) {
          avoidance.recordFailure(id, {
              monotonicTimeMs(),
              result.attemptStartedAtMs,
              result.sessionOpenedAtMs,
              result.memberIdentity,
              refusal.avoidMs,
              result.connectionFailure,
              config.connectBackoffMs,
              config.avoidMaxMs,
          });
        }
      }
      if (i + 1 < firstPassSize + saturated.size()) server.reroute(result.failure->code);
    }
    failures += ']';
    auto refusal = server.refusal("PLACEMENT_EXHAUSTED", coworkerd::placementExhaustionReason(hops), 503, allocation.ingressRoot);
    // Preserve explicit pre-execution proof through placement aggregation. A failed
    // connection alone is insufficient evidence that another node did not execute.
    if (finalRefusals > 0 && allNotExecuted) refusal.notExecuted = refusal.retryable = true;
    if (finalRefusals > 0 && packagesUnavailable) {
      // No candidate could load the code package: the load failure is the answer.
      refusal = server.refusal("LOAD_FAILED", "the code package could not be fetched or verified on any candidate (" +
          std::to_string(finalRefusals) + (finalRefusals == 1 ? " attempt)" : " attempts)"), 503, allocation.ingressRoot);
      refusal.category = PACKAGE_UNAVAILABLE;
    }
    server.observeLocalRefusal(refusal, allocation.ingressRoot ? "localIngress" : "localBinding");
    auto body = refusal.json(); body.pop_back();
    body += ",\"attempts\":" + failures + ",\"hopsExhausted\":" + (hops == 0 ? "true" : "false") +
        ",\"error\":\"execution rejected before start\"}";
    co_return rpc::EventDispatcher::Client(kj::heap<LeaseRejectionEventDispatcher>(factory, headerTable, 503,
        "Service Unavailable", std::move(body), refusal.code));
  }


private:
  static std::string pinsHash(const SharedVersionPins& pins) {
    std::string value;
    for (const auto& [id, pin] : *pins) value += id + "\n" + pin.definitionHash + "\n";
    return sha256Hex(value);
  }
  coworkerd::PeerAvoidanceTable avoidance;
  uint64_t nextSaturationFallback = 0;

  struct PeerState: coworkerd::PeerConnectionReuse<PeerConnection> {
    kj::Maybe<kj::ForkedPromise<kj::Rc<PeerConnection>>> connecting;
    // The attempt in `connecting` has settled. Its fork is released by the next getConnection(),
    // never from the fork's own continuation: when every caller waiting on it was cancelled, that
    // would destroy the fork while it runs the continuation (a use after free in KJ's ForkHub).
    bool connectingSettled = false;
    uint64_t connectAttempts = 0;
    uint64_t successfulConnections = 0;
    uint64_t disconnects = 0;
    uint64_t peerUnavailableResponses = 0;
    uint64_t signingGeneration = 0;
  };

  kj::Promise<kj::Rc<PeerConnection>> getConnection(
      const std::string& targetServerId,
      const std::string& addressText,
      const std::string& memberIdentity,
      uint32_t timeoutMs) {
    auto& state = peerStates[targetServerId];
    // A connection signed with an earlier signing key is not reused (key rotation); its calls in flight finish
    // on it, and it closes once they have.
    if (state.memberIdentity != memberIdentity || state.signingGeneration != peerAuth.signingGeneration()) {
      KJ_IF_SOME(previous, state.connection) previous->fenceSocketHandoffs();
      state.connection = kj::none;
      state.connecting = kj::none;
      state.connectingSettled = false;
      state.stale = false;
      ++state.generation;
      state.memberIdentity = memberIdentity;
      state.signingGeneration = peerAuth.signingGeneration();
    }
    KJ_IF_SOME(connection, state.connection) {
      if (!state.stale && !connection->isDisconnected()) return connection.addRef();
      connection->fenceSocketHandoffs();
      state.connection = kj::none;
    }
    state.stale = false;
    if (state.connectingSettled) {
      state.connecting = kj::none;
      state.connectingSettled = false;
    }
    KJ_IF_SOME(connecting, state.connecting) {
      return connecting.addBranch();
    }

    const auto generation = ++state.generation;
    ++state.connectAttempts;
    state.connectingSettled = false;
    auto connected = connectPeer(targetServerId, addressText, generation, timeoutMs)
        .then([this, targetServerId, generation](kj::Rc<PeerConnection>&& connection) {
      auto found = peerStates.find(targetServerId);
      if (found != peerStates.end() && found->second.generation == generation) {
        found->second.connection = connection.addRef();
        found->second.connectingSettled = true;
        ++found->second.successfulConnections;
      } else {
        connection->fenceSocketHandoffs();
      }
      connection->watchDisconnect(peerClock, [this, targetServerId]() {
        if (auto found = peerStates.find(targetServerId); found != peerStates.end()) ++found->second.disconnects;
      });
      return std::move(connection);
    }).catch_([this, targetServerId, generation](kj::Exception&& error)
                  -> kj::Promise<kj::Rc<PeerConnection>> {
      auto found = peerStates.find(targetServerId);
      if (found != peerStates.end() && found->second.generation == generation) {
        found->second.connectingSettled = true;
      }
      return kj::mv(error);
    }).fork();
    state.connecting = kj::mv(connected);
    return KJ_ASSERT_NONNULL(state.connecting).addBranch();
  }

  kj::Promise<kj::Rc<PeerConnection>> connectPeer(
      std::string targetServerId,
      std::string addressText,
      uint64_t generation,
      uint32_t timeoutMs) {
    auto permit = co_await peerConnects.acquire(targetServerId + "@" + addressText);
    auto dial = [&]() -> kj::Promise<kj::Rc<PeerConnection>> {
      std::unique_ptr<coworkerd::InvocationSocketCredit> socketCredit;
      if (invocationSockets) {
        socketCredit = std::make_unique<coworkerd::InvocationSocketCredit>(
            invocationSockets, coworkerd::InvocationSocket::PEER_OUTBOUND);
        KJ_REQUIRE(socketCredit->isAcquired(), "node descriptors exhausted for outbound peer session");
      }
      auto address = co_await network.parseAddress(addressText.c_str());
      auto connector = kj::newHttpClient(timer, headerTable, *address);
      // The connection is signed for its target with the cluster key (peer-auth.h); every call it carries is
      // inside the authenticated session.
      kj::HttpHeaders connectHeaders(headerTable);
      connectHeaders.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
      connectHeaders.addPtrPtr("X-Coworkerd-Peer-Purpose", coworkerd::PEER_PURPOSE_CONTROL);
      auto challenge = peerAuth.signConnect(connectHeaders, targetServerId, advertisedCapabilities);
      auto tunnel = connector->connect("coworkerd-peer", connectHeaders, {});
      // Await the 200 CONNECT response BEFORE creating CoarseTwoPartyClient or
      // sending a Bootstrap message so purpose handoff finishes cleanly first.
      auto status = co_await kj::mv(tunnel.status);
      KJ_REQUIRE(status.statusCode == 200, "peer rejected Cap'n Proto CONNECT");
      KJ_REQUIRE(headerValue(*status.headers, "x-coworkerd-peer-protocol") == "2",
          "incompatible peer protocol revision");
      bool supported = false;
      status.headers->forEach([&](kj::StringPtr name, kj::StringPtr value) {
        std::string key(name.cStr());
        std::transform(key.begin(), key.end(), key.begin(), [](unsigned char c) { return char(std::tolower(c)); });
        if (key == "x-coworkerd-tail-owner" && value == "1") supported = true;
      });
      const auto remote = peerAuth.verifyConnectCapabilities(
          *status.headers, challenge, coworkerd::PeerAuth::ConnectDirection::RESPONSE);
      auto stream = std::move(tunnel.connection);
      auto rpcSystem = kj::heap<coworkerd::CoarseTwoPartyClient>(*stream, rpcMessages);
      auto peerClient = rpcSystem->bootstrap().castAs<rpc::PeerServer>();
      auto connection = kj::rc<PeerConnection>(
          generation,
          monotonicTimeMs(),
          std::move(socketCredit),
          std::move(address),
          std::move(connector),
          std::move(stream),
          std::move(rpcSystem),
          std::move(peerClient), peerAuth);
      connection->setOwnerTailSupport(supported);
      connection->setPeerCapabilities(remote & advertisedCapabilities);
      co_return kj::mv(connection);
    };
    co_return co_await timer.timeoutAfter(timeoutMs * kj::MILLISECONDS, dial());
  }

  void markConnectionDisconnected(
      const std::string& targetServerId,
      kj::Rc<PeerConnection>& connection) {
    if (!connection->markDisconnected()) return;
    auto found = peerStates.find(targetServerId);
    if (found == peerStates.end()) return;
    ++found->second.disconnects;
    if (found->second.generation == connection->getGeneration()) {
      found->second.connection = kj::none;
      // A settled attempt still holds this connection as its result (never called from the
      // attempt's own continuation, so it can be released here).
      if (found->second.connectingSettled) {
        found->second.connecting = kj::none;
        found->second.connectingSettled = false;
      }
      ++found->second.generation;
    }
  }

  ServerCore& server;
  kj::Network& network;
  kj::Timer& timer;
  const kj::HttpHeaderTable& headerTable;
  capnp::HttpOverCapnpFactory& factory;
  coworkerd::PeerAuth& peerAuth;
  const coworkerd::PeerCapabilities advertisedCapabilities;
  std::shared_ptr<coworkerd::InvocationSocketBudget> invocationSockets;
  std::function<std::pair<uint64_t, uint64_t>()> extraMessageCounts;
  coworkerd::RpcMessageCounts rpcMessages;
  capnp::CapabilityServerSet<rpc::EventDispatcher> ingressDispatchers;
  coworkerd::PeerLivenessClock peerClock{timer};
  coworkerd::RecoveryGate peerConnects{timer, 4};
  std::map<std::string, PeerState> peerStates;
};

}  // namespace
