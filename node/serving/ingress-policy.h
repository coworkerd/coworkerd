#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"
#include "serving/server-core.h"
#include "serving/rejection.h"
#include "serving/websocket-relay.h"
#include "serving/admission-http.h"
#include "serving/http-forwarder.h"

#include "websocket-handoff-progress.h"
#include "websocket-transport.h"
#include "rpc-error.h"
#include "coworkerd.capnp.h"
#include "membership.h"
#include "durable-log.h"
#include "managed-websocket-delivery.h"
#include "process-pool.h"
#include "peer-execution.h"
#include "request-lease.h"
#include "tenancy.h"
#include "catalog/runtime-consumers.h"
#include "ingress-execution-control.h"
#include "selected-ingress.h"

#include <kj/array.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/string.h>
#include <kj/time.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace {

// A draining node still waits for an accepted socket, independently of
// whether the foreground HTTP request has anything left to do.
class IngressFlight {
public:
  explicit IngressFlight(ServerCore& server): server(&server) { server.ingressBegin(); }
  IngressFlight(IngressFlight&& other) noexcept: server(std::exchange(other.server, nullptr)) {}
  ~IngressFlight() { end(); }
  void end() {
    if (auto* owner = std::exchange(server, nullptr)) owner->ingressEnd();
  }
private:
  ServerCore* server;
};

// Owned only by CONTROL. Native lease transitions come from the accepting
// owner's reserved reports, never from a delayed capability destruction time.
struct PreparedIngressLifetime {
  explicit PreparedIngressLifetime(ServerCore& server)
      : server(server), flight(server), timing(pathTiming("ingress")) {}
  ~PreparedIngressLifetime() {
    releaseLegacyLease();
    end();
  }
  void releaseLegacyLease() {
    if (!lease || nativeLeaseReports) return;
    const auto at = releasedAtNanos ? releasedAtNanos->load(std::memory_order_acquire) : -1;
    lease->abandonAt(at >= 0 ? kj::origin<kj::TimePoint>() + at * kj::NANOSECONDS : server.clock().now());
  }
  void end() {
    if (ended) return;
    ended = true;
    server.endThreadedColdRoute(coldRoute);
    flight.end();
  }
  std::optional<coworkerd::catalog::RuntimeRequest> request;
  std::shared_ptr<const WorkerSource> source;
  std::string coldRoute;
  ServerCore& server;
  IngressFlight flight;
  SharedPathTiming timing;
  std::shared_ptr<coworkerd::RequestLease> lease;
  std::unique_ptr<IngressWebSocket> socket;
  std::shared_ptr<coworkerd::IngressAttemptMailbox> attempts;
  std::shared_ptr<std::atomic<int64_t>> releasedAtNanos;
  bool nativeLeaseReports = false, ended = false;
};

// A committed peer link has a registry entry, but neither frame pump lives
// on CONTROL. The two terminal replies bound the lifetime of the entry.
class RegisteredPeerSplice final: public WebSocketRegistry::Relay {
public:
  RegisteredPeerSplice(ServerCore& server, Relay& previous, WebSocketRelay::Identity identity,
      WebSocketRegistry::Role nextRole, double started, std::shared_ptr<coworkerd::WebSocketPeerSplice> splice,
      kj::Own<coworkerd::ManagedSocketOutput> output, rpc::ManagedSocketOutput::Client home,
      coworkerd::WebSocketHandoffWatermark position, kj::Own<void> reservation)
      : server(server), identity(std::move(identity)), started(started), splice(std::move(splice)),
        output(kj::mv(output)), home(kj::mv(home)), reservation(kj::mv(reservation)),
        client(this->output->activate(this->splice)) {
    tenant = previous.tenant;
    role = nextRole;
    ended.toWorker = position.toWorker;
    ended.toClient = position.toClient;
    server.webSockets().splicePeerRelay(previous, *this);
  }
  ~RegisteredPeerSplice() noexcept(false) {
    splice->stop();
    if (auto first = splice->firstClose(); first && ended.direction.empty()) {
      ended.direction = first->source == coworkerd::WebSocketPeerSplice::End::CLIENT ? "client" : "worker";
      ended.code = first->code;
      reason = std::move(first->reason);
    }
    ended.toWorker += splice->toHomeCount();
    ended.toClient += splice->toClientCount();
    server.webSockets().closed(*this, ended);
    WebSocketRelay::logConnection(role, identity, tenant, {}, 0, &ended, reason, monotonicTimeMs() - started);
  }
  const coworkerd::DurableLog::ObjectIdentity* durableIdentity() const override { return nullptr; }
  std::string_view peerNode() const override { return identity.peerNodeId; }
  void goAway(const std::string& why) override {
    if (closing != kj::none) return;
    ended.cause = why;
    auto message = why == "drain" ? "the node is draining" : "the node no longer owns this object";
    if (!splice->firstClose()) {
      ended.direction = "node";
      ended.code = 1001;
      reason = message;
    }
    auto close = output->write(kj::WebSocket::Close{1001, kj::str(message)});
    closing = server.clock().timeoutAfter(2 * kj::SECONDS, kj::mv(close))
        .catch_([](kj::Exception&&) {}).then([link = splice] { link->stop(); }).eagerlyEvaluate(nullptr);
  }
  kj::Promise<void> run() {
    return kj::joinPromisesFailFast(kj::arr(
        client.pumpRequest().send().ignoreResult(), home.pumpRequest().send().ignoreResult()))
        .catch_([this](kj::Exception&&) {
      if (ended.cause.empty()) ended.cause = "peer-lost";
    });
  }
private:
  ServerCore& server;
  WebSocketRelay::Identity identity;
  double started;
  std::shared_ptr<coworkerd::WebSocketPeerSplice> splice;
  kj::Own<coworkerd::ManagedSocketOutput> output;
  rpc::ManagedSocketOutput::Client home;
  kj::Own<void> reservation;
  rpc::ManagedSocketOutput::Client client;
  WebSocketRegistry::Ended ended;
  std::string reason;
  kj::Maybe<kj::Promise<void>> closing;
};

// This CONTROL registration owns policy and the node-wide place. Neither
// end of the upgraded connection is present here.
class AcceptingSocketRegistration: public WebSocketRegistry::Relay, public coworkerd::PublicSocketRegistration {
public:
  using Reports = coworkerd::WebSocketPolicyReports;
  using Owner = rpc::IngressExecutionControl::AcceptingWebSocket::Client;
  using LocalClose = std::function<void(std::string)>;
  // A local registration owns its one close notification. Only a remote
  // or transferable registration needs a capability to the accepting loop.
  using Target = kj::OneOf<LocalClose, Owner>;
  virtual ~AcceptingSocketRegistration() noexcept(false) = default;

  void consume(coworkerd::WebSocketPolicyReports::Progress progress) override {
    const bool execution = role == WebSocketRegistry::Role::EXECUTION;
    if (execution && !settlementObserved) {
      using End = coworkerd::WebSocketPolicyReports::WorkerEnd;
      auto result = reports->workerEnd();
      if (result == End::TIMED_OUT) {
        settledTiming("websocket-workerd-grace-expired");
        settlementObserved = true;
      } else if (result == End::COMPLETED || (transferred() && result == End::DISCONNECTED)) {
        settledTiming(result == End::COMPLETED ? "websocket-workerd-complete" :
            "websocket-workerd-handoff-disconnected");
        settlementObserved = true;
      }
    }
    if (!registered) return;
    if (execution) server.receiveSocketMessage(invocation, leaseGeneration, progress.latest, true);
    if (progress.closed) {
      if (auto terminal = reports->takeTerminal()) close(*terminal);
    }
  }
  void goAway(const std::string& cause) override {
    if (!registered || closeCommand != kj::none) return;
    KJ_IF_SOME(local, closeTarget.tryGet<LocalClose>()) {
      if (auto close = std::exchange(local, {})) close(cause);
      return;
    }
    auto request = remoteOwner().goAwayRequest();
    request.setCause(cause.c_str());
    closeCommand = request.send().ignoreResult().eagerlyEvaluate([](kj::Exception&&) {});
  }
  const coworkerd::DurableLog::ObjectIdentity* durableIdentity() const override { return nullptr; }
  // Only a registration which retired its admission owns the process watch.
  virtual kj::Promise<void> onExit() const { KJ_UNREACHABLE; }
  std::string limitAfterFailure() const override { KJ_UNREACHABLE; }

protected:
  AcceptingSocketRegistration(ServerCore& server, const AdmissionSlot* slot,
      const PreparedIngressLifetime* life, const std::shared_ptr<Reports>& reports)
      : server(server), reports(reports), invocation(slot ? slot->process->invocationId : life->socket->treeId),
        leaseGeneration(slot ? slot->leaseGeneration : InvocationLeaseGeneration{}) {}

  void activate(AdmissionSlot* slot, PreparedIngressLifetime* life, double preparedAt,
      WebSocketRelay::Identity& identity, kj::StringPtr protocol, Target nextOwner) {
    KJ_REQUIRE(!registered && (life ? life->socket != nullptr : slot != nullptr) && !server.draining() &&
        !requestLeaseEnded(life ? life->lease : slot->requestLease),
        "accepting WebSocket preparation is no longer live");
    identity.nodeId = server.placementConfig().serverId;
    if (slot) {
      const auto& process = *slot->process;
      role = WebSocketRegistry::Role::EXECUTION;
      alsoIngress = life != nullptr;
      tenant = coworkerd::tenantOf(process.workerId);
      processId = process.processId;
      generation = process.generation;
      identity.workerId = process.workerId;
      identity.versionId = process.versionId;
      identity.treeId = process.treeId;
      identity.invocationId = invocation;
      identity.peerNodeId = alsoIngress ? identity.nodeId : slot->ingressNodeId;
      identity.forwarded = !identity.peerNodeId.empty() && identity.peerNodeId != identity.nodeId;
    } else {
      const auto& ingress = *life->socket;
      tenant = ingress.tenant();
      identity.workerId = ingress.workerId;
      identity.versionId = ingress.versionId;
      identity.treeId = ingress.treeId;
      identity.forwarded = true;
      identity.peerNodeId = ingress.executingNodeId;
    }
    closeTarget = kj::mv(nextOwner);
    startedAt = monotonicTimeMs();
    identity.protocol = protocol.cStr();
    identity.handshakeMs = startedAt - (life ? life->socket->receivedAtMonotonicMs : preparedAt);
    if (!slot) {
      server.webSockets().opened(*this);
      registered = true;
      life->lease->beginDrain();
      WebSocketRelay::logConnection(role, identity, tenant, processId, generation);
      return;
    }
    if (alsoIngress) identity.ingressHandshakeMs = identity.handshakeMs;
    slot->decide(true);
    slot->process->setWebSocketUpgraded(true);
    server.holdLease(invocation, leaseGeneration);
    KJ_REQUIRE(server.holdsSocketLease(invocation, leaseGeneration), "accepting WebSocket lost its invocation lease");
    slot->pendingUpgrade = nullptr;
    server.registerSocketReports(invocation, reports, leaseGeneration);
    server.webSockets().opened(*this);
    registered = true;
    slot->report(101, "");
    slot->finish();
    if (alsoIngress) WebSocketRelay::logConnection(WebSocketRegistry::Role::INGRESS, identity, tenant, processId, generation);
    WebSocketRelay::logConnection(role, identity, tenant, processId, generation);
    phaseTiming("websocket-accepting-open", life ? life->socket->receivedAtMonotonicMs : preparedAt, slot->process);
  }

  // The owning policy destroys its registration before the shared reports.
  // A public 101 can fail after CONTROL accepted the socket but before the
  // accepting loop published a terminal observation.
  void finish(const std::shared_ptr<std::atomic<int64_t>>& marker) {
    if (!registered) return;
    if (auto terminal = reports->takeTerminal()) {
      close(*terminal);
    } else {
      const auto observedAt = marker ? marker->load(std::memory_order_acquire) : -1;
      close({observedAt < 0 ? server.clock().now() : kj::origin<kj::TimePoint>() + observedAt * kj::NANOSECONDS, true});
    }
  }

  WebSocketRegistry::Ended retire(const Reports::Terminal& terminal) {
    registered = false;
    const bool execution = role == WebSocketRegistry::Role::EXECUTION;
    WebSocketRegistry::Ended ended{terminal.code, terminal.direction.data(), terminal.cause.data(),
        terminal.toWorker, terminal.toClient};
    if (ended.direction.empty()) ended.direction = "node";
    if (ended.cause.empty() && terminal.abandoned) ended.cause = execution ? "ingress-lost" : "client-lost";
    if (!execution) return ended;
    if (!settlementObserved && ended.cause == "grace") {
      settledTiming("websocket-workerd-grace-expired");
      settlementObserved = true;
    }
    // Destruction can take the terminal before consume() runs.
    reports->retireProgress();
    server.applyPublishedSocketEnd(invocation, leaseGeneration);
    return ended;
  }

  void closeExecution(const Reports::Terminal& terminal, const WebSocketRegistry::Ended& ended,
      const WebSocketRelay::Identity& identity, double duration) {
    auto ingress = ended;
    if (ended.cause == "ingress-lost") ingress.cause = "client-lost";
    else if (ended.cause == "rotation" || ended.cause == "limit" || ended.cause == "worker-lost") {
      if (ingress.direction == "node") ingress.direction = "worker";
      ingress.cause.clear();
    }
    server.webSockets().closed(*this, ended, ingress);
    WebSocketRelay::logConnection(role, identity, tenant, processId, generation, &ended, terminal.reason.data(), duration);
    if (alsoIngress) {
      WebSocketRelay::logConnection(WebSocketRegistry::Role::INGRESS, identity, tenant, processId, generation,
          &ingress, terminal.reason.data(), duration);
    }
    server.releaseLease(invocation, leaseGeneration, terminal.observedAt, terminal.abandoned);
  }

  ServerCore& server;
  std::shared_ptr<Reports> reports;
  std::string invocation;
  InvocationLeaseGeneration leaseGeneration;
  double startedAt = 0;
  Owner& remoteOwner() { return closeTarget.get<Owner>(); }
  Target closeTarget;
  kj::Maybe<kj::Promise<void>> closeCommand;
  bool registered = false;

private:
  bool settlementObserved = false;
  virtual bool transferred() const { return false; }
  virtual const std::string& treeId() const = 0;
  virtual void close(const Reports::Terminal& terminal) = 0;
  void settledTiming(const char* stage) const {
    phaseTimingFor(stage, startedAt, &invocation, treeId(), processId, generation);
  }
};

// A local root without a transfer offer needs neither a peer leg nor a
// handoff state machine. Its log identity has just one invocation and one
// node. Protocol and handshake data only exist while publishing the open.
class OrdinarySocketRegistration final: public AcceptingSocketRegistration {
public:
  static bool eligible(const AdmissionSlot& slot, const PreparedIngressLifetime& life, std::string_view nonce) {
    return nonce.empty() && life.nativeLeaseReports && !life.ended && life.socket && !life.socket->forwarded &&
        slot.root && !slot.durable && !slot.peerIngressUpgrade.has_value() && !slot.notExecuted;
  }

  OrdinarySocketRegistration(ServerCore& server, AdmissionSlot& slot, PreparedIngressLifetime& life, const std::shared_ptr<Reports>& reports)
      : AcceptingSocketRegistration(server, &slot, &life, reports), releasedAtNanos(life.releasedAtNanos) {}
  ~OrdinarySocketRegistration() override { finish(releasedAtNanos); }

  coworkerd::OpenedAcceptingWebSocket open(AdmissionSlot& slot, PreparedIngressLifetime& life,
      kj::StringPtr protocol, Target nextOwner) {
    WebSocketRelay::Identity identity;
    KJ_DEFER(worker = std::move(identity.workerId); version = std::move(identity.versionId);
        tree = std::move(identity.treeId));
    activate(&slot, &life, life.socket->receivedAtMonotonicMs, identity, protocol, kj::mv(nextOwner));
    // Do not take the reservation or drain count until activation succeeds.
    // Before this point the HTTP preparation still owns them on every error.
    held.emplace(Held{slot.process->socketGeneration(), std::move(*life.socket), std::move(life.flight)});
    life.socket.reset();
    slot.process->onNativeRefused = {};
    return {invocation, false};
  }
  kj::Promise<void> onExit() const override { return held->process.onExit(); }
  std::string limitAfterFailure() const override {
    return held->process.limitAfterFailure(invocation, worker, version);
  }
  std::string_view peerNode() const override { return server.placementConfig().serverId; }

private:
  const std::string& treeId() const override { return tree; }
  void close(const Reports::Terminal& terminal) override {
    const auto duration = monotonicTimeMs() - startedAt;
    auto ended = retire(terminal);
    WebSocketRelay::Identity identity;
    identity.nodeId = identity.peerNodeId = server.placementConfig().serverId;
    identity.workerId = worker;
    identity.versionId = version;
    identity.treeId = tree;
    identity.invocationId = invocation;
    closeExecution(terminal, ended, identity, duration);
    if (held) held->reservation.release();
  }

  struct Held {
    coworkerd::SocketGeneration process;
    IngressSocketPlace reservation;
    IngressFlight flight;
  };
  std::optional<Held> held;
  std::shared_ptr<std::atomic<int64_t>> releasedAtNanos;
  std::string worker, version, tree;
};

class TransferableSocketRegistration final: public AcceptingSocketRegistration {
public:
  TransferableSocketRegistration(ServerCore& server, std::shared_ptr<AdmissionSlot> slot,
      std::shared_ptr<PreparedIngressLifetime> life, const std::shared_ptr<Reports>& reports, double preparedAt = monotonicTimeMs())
      : AcceptingSocketRegistration(server, slot.get(), life.get(), reports),
        slot(std::move(slot)), life(std::move(life)), preparedAt(preparedAt) {}
  ~TransferableSocketRegistration() override {
    handoff = kj::none;
    finish(life ? life->releasedAtNanos : nullptr);
  }
  std::string_view peerNode() const override { return identity.peerNodeId; }
  coworkerd::OpenedAcceptingWebSocket open(kj::StringPtr protocol, Owner nextOwner, std::string_view handoffNonce,
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> peerOutput = {}) {
    activate(slot.get(), life.get(), preparedAt, identity, protocol, kj::mv(nextOwner));
    if (!slot) return {invocation, false, false};
    auto& registry = server.webSockets();
    if (!slot->root || slot->durable || (life ? !life->attempts : !peerOutput) ||
        !registry.canPrepareOrdinaryHandoff(handoffNonce, invocation, leaseGeneration)) return {invocation, false};
    auto proof = registry.proveOrdinaryHandoff(handoffNonce, invocation, leaseGeneration);
    registry.checkReplayedHandoffForTest(handoffNonce, invocation, leaseGeneration);
    if (proof.peer) {
      auto output = life ? life->attempts->socketOutput() : std::move(peerOutput);
      const bool waitForPeerPump = proof.peer->loopOffer != nullptr;
      auto transfer = waitForPeerPump
          ? moveToLoopPeer(std::move(proof.peer), std::move(output))
          : moveToPeer(std::move(proof.peer), std::move(output));
      handoff = kj::mv(transfer).eagerlyEvaluate([](kj::Exception&& e) {
        KJ_LOG(WARNING, "WebSocket peer handoff failed", e);
      });
      return {invocation, true, true, waitForPeerPump};
    }
    if (proof.ready) proof.awaitingHome = kj::Promise<std::string>(std::string(proof.ready->managedId()));
    KJ_IF_SOME(wait, proof.awaitingHome) {
      auto output = life ? life->attempts->socketOutput() : std::move(peerOutput);
      handoff = kj::mv(wait).then([this, expires = proof.expiresAt, output = std::move(output)](std::string id) {
        return moveToHome(std::move(id), expires, output);
      }).eagerlyEvaluate([](kj::Exception&&) {});
      return {invocation, true};
    }
    return {invocation, false};
  }

private:
  bool transferred() const override { return committed || loopCommitted || peerCommitted.get(); }
  const std::string& treeId() const override { return identity.treeId; }
  bool mayTransfer() const {
    return registered && closeCommand == kj::none && !server.draining() &&
        server.holdsSocketLease(invocation, leaseGeneration);
  }
  // A rejected commit can leave an idle socket at the same boundary, for
  // example when the offer timer fired. Resume both pumps before waiting.
  // Do not require another frame, or let a persistent refusal spin CONTROL.
  kj::Promise<void> retryRefusedCommit() {
    return server.clock().afterDelay(20 * kj::MILLISECONDS);
  }
  // The first deadline marks a busy handoff. Once deferred, only progress
  // or termination can wake it. Subscribe locally before resuming a pump;
  // the accepting loop checks for a changed boundary on subscription.
  kj::Promise<void> beforeDeadline(kj::Promise<void> changed, double expires, bool deferred) {
    if (deferred) return kj::mv(changed);
    const auto remaining = std::max(0.0, expires - monotonicTimeMs());
    return changed.exclusiveJoin(server.clock().afterDelay(int64_t(remaining * 1000000) * kj::NANOSECONDS));
  }
  kj::Promise<bool> waitForChange(kj::Promise<void> local,
      std::optional<coworkerd::WebSocketHandoffWatermark> position, double expires, bool deferred) {
    auto change = remoteOwner().awaitChangeRequest();
    if (position) {
      change.setHasPosition(true);
      change.setToWorker(position->toWorker);
      change.setToClient(position->toClient);
    }
    auto changed = change.send().then([](auto reply) { return reply.getActive(); });
    return changed.exclusiveJoin(beforeDeadline(kj::mv(local), expires, deferred).then([] { return true; }));
  }
  using LoopSocket = rpc::IngressExecutionControl::AcceptingWebSocket;
  using Position = std::optional<coworkerd::WebSocketHandoffWatermark>;
  static kj::Promise<Position> pauseLeg(LoopSocket::Client& socket, uint64_t token) {
    auto request = socket.prepareHandoffRequest();
    request.setOffer(token);
    return request.send().then([](auto reply) -> Position {
      if (!reply.getReady()) return {};
      return coworkerd::WebSocketHandoffWatermark{reply.getToWorker(), reply.getToClient()};
    });
  }
  static kj::Promise<void> resumeLeg(LoopSocket::Client& socket, uint64_t token) {
    auto request = socket.cancelHandoffRequest();
    request.setOffer(token);
    return request.send().ignoreResult();
  }
  static kj::Promise<bool> changedLeg(LoopSocket::Client& socket, Position position) {
    auto request = socket.awaitChangeRequest();
    if (position) {
      request.setHasPosition(true);
      request.setToWorker(position->toWorker);
      request.setToClient(position->toClient);
    }
    return request.send().then([](auto reply) { return reply.getActive(); });
  }
  static auto commitLeg(LoopSocket::Client& socket, uint64_t token, coworkerd::WebSocketHandoffWatermark position) {
    auto request = socket.commitHandoffRequest();
    request.setOffer(token);
    request.setToWorker(position.toWorker);
    request.setToClient(position.toClient);
    return request.send();
  }

  kj::Promise<void> moveToLoopPeer(std::shared_ptr<PeerSocketHandoffAttempt> attempt,
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> outputSlot) {
    auto& registry = server.webSockets();
    const char* reason = "peer-client-ended";
    KJ_DEFER(if (!loopCommitted) registry.recordHandoffDisposition(reason));
    auto current = [&] {
      auto member = server.member(attempt->node);
      return mayTransfer() && member && member->epoch == std::to_string(attempt->nodeEpoch) &&
          member->state == "active" && attempt->sessionIsCurrent();
    };
    while (!attempt->homeReady || attempt->loopBinding == kj::none) {
      if (!current() || monotonicTimeMs() >= attempt->expiresAt) {
        reason = "peer-home-unready";
        co_return;
      }
      co_await beforeDeadline(attempt->readiness.wait(), attempt->expiresAt, false);
    }
    auto& binding = KJ_ASSERT_NONNULL(attempt->loopBinding);
    bool released = false, deferred = false;
    for (uint64_t token = 1; token; ++token) {
      if (!current()) { reason = "peer-session-ended"; co_return; }
      if (!deferred && monotonicTimeMs() >= attempt->expiresAt) {
        registry.recordHandoffDisposition("peer-deferred-busy");
        deferred = true;
      }
      // If one RPC fails, an already prepared leg resumes on its own
      // two-second offer timer even if cancellation misses the reply.
      registry.recordHandoffPrepare();
      auto paused = co_await kj::joinPromisesFailFast(kj::arr(pauseLeg(remoteOwner(), token), pauseLeg(binding, token)));
      const bool matched = coworkerd::matchingWebSocketHandoff(paused[0], paused[1]);
      if (released && matched && current()) {
        const auto position = *paused[0];
        auto client = co_await commitLeg(remoteOwner(), token, position);
        if (client.getCommitted()) {
          auto output = kj::heap<coworkerd::ManagedSocketOutput>(std::move(outputSlot), client.getOwner());
          // Once the client has committed it cannot fall back to the old
          // Worker. A disappearing home must close that client exactly once.
          KJ_DEFER(if (output.get()) registry.keepManagedTransport(
              coworkerd::closeUnadoptedSocket(server.clock(), kj::mv(output), server.draining())));
          reason = "peer-binding-ended";
          if (!current()) co_return;
          auto home = co_await commitLeg(binding, token, position);
          if (!home.getCommitted() || !current()) co_return;
          auto direct = identity;
          direct.peerNodeId = attempt->node;
          direct.forwarded = true;
          direct.ingressHandshakeMs.reset();
          kj::Own<void> reservation;
          if (life) reservation = kj::heap<std::unique_ptr<IngressWebSocket>>(std::move(life->socket));
          auto relay = kj::heap<RegisteredPeerSplice>(server, *this, std::move(direct),
              life ? WebSocketRegistry::Role::INGRESS : WebSocketRegistry::Role::EXECUTION, startedAt,
              attempt->loopOffer->splice, kj::mv(output), home.getOwner(), position, kj::mv(reservation));
          attempt->committed = true;
          loopCommitted = true;
          auto running = relay->run();
          registry.keepManagedTransport(kj::mv(running).attach(kj::mv(relay)));
          slot->process->retireWebSocketBridge();
          phaseTiming("websocket-accepting-handoff", startedAt, slot->process);
          registry.recordHandoffDisposition(life ? "home-peer-committed" : "two-peers-committed");
          registry.recordHandoffDisposition("loop-peer-spliced");
          co_return;
        }
      }
      co_await kj::joinPromisesFailFast(kj::arr(resumeLeg(remoteOwner(), token), resumeLeg(binding, token)));
      if (!current()) co_return;
      if (matched) {
        if (released) {
          co_await retryRefusedCommit();
          continue;
        }
        auto request = attempt->home.releaseHttpRequest();
        auto response = co_await server.clock().timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, request.send());
        if (!response.getAccepted()) co_return;
        released = true;
        continue;
      }
      // Subscribe with the positions observed before resuming. A write
      // completed in between satisfies the wait immediately.
      auto change = changedLeg(remoteOwner(), paused[0]).exclusiveJoin(changedLeg(binding, paused[1]));
      if (!deferred) {
        auto deadline = beforeDeadline(kj::NEVER_DONE, attempt->expiresAt, false).then([] { return true; });
        change = change.exclusiveJoin(kj::mv(deadline));
      }
      if (!(co_await kj::mv(change))) co_return;
    }
  }

  kj::Promise<void> moveToPeer(std::shared_ptr<PeerSocketHandoffAttempt> attempt,
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> outputSlot) {
    auto& registry = server.webSockets();
    const char* reason = "peer-client-ended";
    KJ_DEFER(if (!peerCommitted.get()) registry.recordHandoffDisposition(reason));
    auto current = [&] {
      auto member = server.member(attempt->node);
      return mayTransfer() && member && member->epoch == std::to_string(attempt->nodeEpoch) &&
          member->state == "active" && attempt->sessionIsCurrent();
    };
    bool released = false, deferred = false;
    for (uint64_t token = 1; token != 0; ++token) {
      if (!current()) { reason = "peer-session-ended"; co_return; }
      if (!attempt->homeReady || !attempt->binding) {
        if (monotonicTimeMs() >= attempt->expiresAt) { reason = "peer-home-unready"; co_return; }
        co_await beforeDeadline(attempt->readiness.wait(), attempt->expiresAt, deferred);
        continue;
      }
      if (!attempt->binding->handoffLegsOpen()) { reason = "peer-binding-ended"; co_return; }
      if (!deferred && monotonicTimeMs() >= attempt->expiresAt) {
        registry.recordHandoffDisposition("peer-deferred-busy");
        deferred = true;
      }
      registry.recordHandoffPrepare();
      auto prepare = remoteOwner().prepareHandoffRequest();
      prepare.setOffer(token);
      auto paused = co_await prepare.send();
      if (!paused.getReady()) {
        if (!current() || !attempt->binding || !attempt->binding->handoffLegsOpen()) co_return;
        if (!(co_await waitForChange(attempt->binding->onHandoffProgress(), {},
            attempt->expiresAt, deferred))) co_return;
        continue;
      }
      const coworkerd::WebSocketHandoffWatermark position{paused.getToWorker(), paused.getToClient()};
      auto matches = [&] { return current() && attempt->binding && attempt->binding->peerBoundary(position); };
      const bool triedCommit = released && matches();
      if (triedCommit) {
        auto resume = attempt->binding->pausePeerBinding();
        KJ_DEFER(if (resume->isWaiting()) resume->fulfill());
        auto commit = remoteOwner().commitHandoffRequest();
        commit.setOffer(token);
        commit.setToWorker(position.toWorker);
        commit.setToClient(position.toClient);
        auto reply = co_await commit.send();
        if (reply.getCommitted()) {
          if (!matches()) {
            reason = "peer-binding-ended";
            auto closing = kj::heap<coworkerd::ManagedSocketOutput>(std::move(outputSlot), reply.getOwner());
            registry.keepManagedTransport(coworkerd::closeUnadoptedSocket(server.clock(),
                kj::mv(closing), server.draining()));
            co_return;
          }
          auto binding = attempt->binding->releaseOriginalLegs();
          binding.pendingClientRead.reset();
          auto direct = identity;
          direct.peerNodeId = attempt->node;
          direct.forwarded = true;
          direct.ingressHandshakeMs.reset();
          auto relay = kj::heap<WebSocketRelay>(registry, server.clock(),
              life ? WebSocketRegistry::Role::INGRESS : WebSocketRegistry::Role::EXECUTION,
              std::move(direct), kj::heap<coworkerd::DetachableWebSocket>(kj::Own<kj::WebSocket>()),
              kj::mv(binding.worker), WebSocketRelay::Hooks{.propagateAbruptClose = true});
          auto input = outputSlot->preparePeerInput();
          auto output = kj::heap<coworkerd::ManagedSocketOutput>(std::move(outputSlot), reply.getOwner());
          kj::Own<void> reservation;
          if (life) reservation = kj::heap<std::unique_ptr<IngressWebSocket>>(std::move(life->socket));
          relay->adoptPeerIngress(*this, position, std::move(binding.pendingWorkerRead), std::move(input),
              kj::mv(output), kj::mv(reservation));
          attempt->committed = true;
          auto running = relay->run();
          registry.keepManagedTransport(kj::mv(running).attach(kj::mv(relay), kj::mv(attempt->session)));
          auto release = kj::newPromiseAndFulfiller<void>();
          peerCommitted = kj::mv(release.fulfiller);
          auto retired = server.clock().timeoutAfter(2 * kj::SECONDS, kj::mv(release.promise))
              .catch_([](kj::Exception&&) {})
              .then([&clock = server.clock(), old = kj::mv(binding.client)]() mutable {
            return retireWebSocketLeg(clock, kj::mv(old));
          }).then([attempt] {
            if (attempt->retired.fulfiller->isWaiting()) attempt->retired.fulfiller->fulfill();
          });
          registry.keepManagedTransport(kj::mv(retired));
          slot->process->retireWebSocketBridge();
          phaseTiming("websocket-accepting-handoff", startedAt, slot->process);
          registry.recordHandoffDisposition(life ? "home-peer-committed" : "two-peers-committed");
          co_return;
        }
      }
      // The home release is a separate bounded round trip. Leave the old
      // bridge flowing during it and compare both positions again afterwards.
      const bool releaseHome = !released && matches();
      auto changed = attempt->binding && !triedCommit
          ? attempt->binding->onHandoffProgress() : kj::Promise<void>(kj::NEVER_DONE);
      auto cancel = remoteOwner().cancelHandoffRequest();
      cancel.setOffer(token);
      co_await cancel.send();
      if (!current() || !attempt->binding || !attempt->binding->handoffLegsOpen()) co_return;
      if (triedCommit) {
        co_await retryRefusedCommit();
        continue;
      }
      if (!releaseHome) {
        if (!(co_await waitForChange(kj::mv(changed), position, attempt->expiresAt, deferred))) co_return;
        continue;
      }
      {
        auto request = attempt->home.releaseHttpRequest();
        reason = "peer-release-unavailable";
        auto response = co_await server.clock().timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, request.send());
        if (!response.getAccepted()) { reason = "peer-home-refused"; co_return; }
        reason = "peer-client-ended";
        released = true;
      }
    }
  }

  kj::Promise<void> moveToHome(std::string id, double expires,
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> outputSlot) {
    if (id.empty()) co_return;
    auto& registry = server.webSockets();
    bool deferred = false;
    KJ_DEFER(if (!committed) registry.recordHandoffDisposition(
        deferred ? "local-deferred-client-ended" : "local-attempt-cancelled"));
    for (uint64_t token = 1; token != 0; ++token) {
      if (!mayTransfer()) co_return;
      auto* found = registry.managedSocket(id);
      if (!found || found->tenant != tenant) co_return;
      auto& home = kj::downcast<WebSocketRelay>(*found);
      if (!home.canAcceptLocalHandoff(true)) co_return;
      if (monotonicTimeMs() >= expires && !deferred) {
        registry.recordHandoffDisposition("local-deferred-busy");
        deferred = true;
      }
      if (home.parked()) {
        co_await beforeDeadline(home.onHandoffProgress(), expires, deferred);
        continue;
      }
      registry.recordHandoffPrepare();
      auto prepare = remoteOwner().prepareHandoffRequest();
      prepare.setOffer(token);
      auto paused = co_await prepare.send();
      // The managed relay can disappear while prepare is in flight.
      auto* current = registry.managedSocket(id);
      if (!mayTransfer() || !current || current->tenant != tenant ||
          !kj::downcast<WebSocketRelay>(*current).canAcceptLocalHandoff(true)) {
        if (paused.getReady()) {
          auto cancel = remoteOwner().cancelHandoffRequest();
          cancel.setOffer(token);
          co_await cancel.send();
        }
        co_return;
      }
      auto& target = kj::downcast<WebSocketRelay>(*current);
      if (!paused.getReady()) {
        if (!(co_await waitForChange(target.onHandoffProgress(), {}, expires, deferred))) co_return;
        continue;
      }
      const coworkerd::WebSocketHandoffWatermark position{paused.getToWorker(), paused.getToClient()};
      kj::Maybe<kj::Promise<void>> changed;
      if (auto input = target.pauseForIngress(position)) {
        KJ_DEFER(input->switching.reset());
        auto commit = remoteOwner().commitHandoffRequest();
        commit.setOffer(token);
        commit.setToWorker(paused.getToWorker());
        commit.setToClient(paused.getToClient());
        auto reply = co_await commit.send();
        if (reply.getCommitted()) {
          auto output = kj::heap<coworkerd::ManagedSocketOutput>(std::move(outputSlot), reply.getOwner());
          if (!mayTransfer() || !input->relay || registry.managedSocket(id) != input->relay ||
              !input->relay->canAcceptLocalHandoff(true)) {
            // Commit is irreversible. The old transport no longer handles
            // goAway(). Keep the replacement alive for the close write.
            registry.keepManagedTransport(coworkerd::closeUnadoptedSocket(server.clock(),
                kj::mv(output), server.draining()));
            co_return;
          }
          kj::Own<void> reservation;
          if (life) reservation = kj::heap<std::unique_ptr<IngressWebSocket>>(std::move(life->socket));
          input->relay->commitIngress(*this, identity.handshakeMs, kj::mv(output), kj::mv(reservation));
          committed = input;
          phaseTiming("websocket-accepting-handoff", startedAt, slot->process);
          slot->process->retireWebSocketBridge();
          registry.recordHandoffDisposition(life ? "local-committed" : "forwarded-committed");
          registry.recordHandoffDisposition(life ? "local-committed-after-101" : "forwarded-committed-after-101");
          co_return;
        }
      } else {
        changed = target.onHandoffProgress();
      }
      auto cancel = remoteOwner().cancelHandoffRequest();
      cancel.setOffer(token);
      co_await cancel.send();
      KJ_IF_SOME(progress, changed) {
        if (!(co_await waitForChange(kj::mv(progress), position, expires, deferred))) co_return;
      } else {
        co_await retryRefusedCommit();
      }
    }
  }
  void close(const Reports::Terminal& terminal) override {
    const auto duration = monotonicTimeMs() - startedAt;
    auto ended = retire(terminal);
    if (!slot) {
      server.webSockets().closed(*this, ended);
      WebSocketRelay::logConnection(role, identity, tenant, processId, generation, &ended, terminal.reason.data(), duration);
      life->socket.reset();
      pathMark(life->timing, "response-end");
      if (life->timing) life->timing->emit();
      return;
    }
    if (loopCommitted || peerCommitted.get()) {
      if (peerCommitted.get() && peerCommitted->isWaiting()) peerCommitted->fulfill();
      server.releaseLease(invocation, leaseGeneration, terminal.observedAt, terminal.abandoned);
      return;
    }
    if (committed) {
      server.webSockets().closed(*this, ended, {}, true);
      auto& release = committed->local->bindingCanRetire;
      if (release->isWaiting()) release->fulfill();
      server.releaseLease(invocation, leaseGeneration, terminal.observedAt, terminal.abandoned);
      return;
    }
    closeExecution(terminal, ended, identity, duration);
    if (life) life->socket.reset();
  }
  std::shared_ptr<AdmissionSlot> slot;
  std::shared_ptr<PreparedIngressLifetime> life;
  WebSocketRelay::Identity identity;
  const double preparedAt;
  bool loopCommitted = false;
  kj::Own<kj::PromiseFulfiller<void>> peerCommitted;
  std::shared_ptr<WebSocketRelay::ManagedInput> committed;
  kj::Maybe<kj::Promise<void>> handoff;
};

class PreparedIngressResponseService final: public kj::HttpService {
public:
  PreparedIngressResponseService(kj::Own<kj::HttpService> inner,
      std::shared_ptr<PreparedIngressLifetime> life, bool catalogReply = false)
      : inner(kj::mv(inner)), life(std::move(life)), catalogReply(catalogReply) {}
  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    KJ_DEFER(life->end());
    auto send = inner->request(method, url, headers, body, response);
    // A catalog reply may be a large asset. Drain rejections themselves
    // must still be writable after the cutoff.
    if (catalogReply) send = send.exclusiveJoin(life->server.ingressCutoff());
    try {
      co_await kj::mv(send);
    } catch (const kj::Exception& error) {
      if (ServerCore::drainCut(error)) life->server.countCutIngress();
      throw;
    }
  }
private:
  kj::Own<kj::HttpService> inner;
  std::shared_ptr<PreparedIngressLifetime> life;
  bool catalogReply;
};

class LocalIngressExecutionPolicy final: public coworkerd::IngressExecutionPolicy {
public:
  LocalIngressExecutionPolicy(ServerCore& server, const kj::HttpHeaderTable& headers,
      std::shared_ptr<AdmissionSlot> slot, std::shared_ptr<PreparedIngressLifetime> life, std::string target,
      std::shared_ptr<coworkerd::WebSocketPolicyReports> socketReports = {},
      std::shared_ptr<coworkerd::ManagedSocketWriteSlot> peerOutput = {})
      : server(server), headers(headers), slot(std::move(slot)), life(std::move(life)), target(std::move(target)),
        socketReports(std::move(socketReports)), peerOutput(std::move(peerOutput)) {}
  kj::Promise<void> watchExit() override {
    if (!slot) return socket->onExit().exclusiveJoin(server.ingressCutoff());
    auto exit = slot->process->onExit().exclusiveJoin(server.ingressCutoff());
    const auto& lease = life ? life->lease : slot->requestLease;
    // The watcher can briefly outlive the preparation during a 101. It
    // borrows the HTTP deadline only until the caller drops its watch.
    if (lease) exit = kj::mv(exit).exclusiveJoin(lease->whenClosed().then([this]() -> kj::Promise<void> {
      if (socket) return kj::NEVER_DONE;
      return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
    }).attach(kj::cp(lease)));
    return exit;
  }
  std::optional<coworkerd::OpenedAcceptingWebSocket> tryOpenOrdinary(
      kj::StringPtr protocol, std::function<void(std::string)> close) override {
    KJ_REQUIRE(socketReports != nullptr && !socket);
    server.drainExecutionReports();
    if (!life || !slot || !OrdinarySocketRegistration::eligible(*slot, *life, {})) return {};
    return openOrdinary(protocol, std::move(close));
  }
  std::unique_ptr<coworkerd::PublicSocketRegistration> takeOrdinary() override {
    if (slot || life) return {};
    return std::move(socket);
  }
  coworkerd::OpenedAcceptingWebSocket openWebSocket(kj::StringPtr protocol,
      rpc::IngressExecutionControl::AcceptingWebSocket::Client owner, std::string_view handoffNonce) override {
    KJ_REQUIRE(socketReports != nullptr && (!life || life->socket != nullptr) && socket == nullptr,
        "ingress has no reserved WebSocket preparation");
    server.drainExecutionReports();
    if (life && slot && OrdinarySocketRegistration::eligible(*slot, *life, handoffNonce)) {
      return openOrdinary(protocol, kj::mv(owner));
    }
    auto registration = std::make_unique<TransferableSocketRegistration>(server, slot, life, socketReports, preparedAt);
    auto opened = registration->open(protocol, kj::mv(owner), handoffNonce, std::move(peerOutput));
    socket = std::move(registration);
    return opened;
  }
  void declineWebSocket() override {
    KJ_REQUIRE(slot != nullptr, "cannot decline a committed WebSocket");
    slot->pendingUpgrade = nullptr;
    // Only the public ingress owns a place. Peer execution has no place.
    if (life) life->socket.reset();
  }
  void webSocketProgress(coworkerd::WebSocketPolicyReports::Progress progress) override {
    KJ_REQUIRE(socket != nullptr);
    socket->consume(progress);
  }
  std::string webSocketLimit() override {
    KJ_REQUIRE(socket != nullptr);
    if (!slot) return socket->limitAfterFailure();
    slot->process->snapshotAfterFailure();
    return limitCode();
  }
  kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure value) override {
    KJ_REQUIRE(slot != nullptr, "cannot classify an HTTP failure after a WebSocket commit");
    server.drainExecutionReports();
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    if (ServerCore::drainCut(error)) {
      server.countCutIngress();
      if (value.responseStatus != 0) co_return coworkerd::IngressFailureResolution{};
      co_return refusal(503, "RESULT_UNCERTAIN", "request cut at the Server's drain deadline");
    }
    // Match the existing admission wrapper's crash observation/quarantine
    // ordering before exposing its HTTP failure to the caller.
    try { co_await slot->process->rejectAfterCrash(error.clone()); }
    catch (const kj::Exception&) {}
    server.drainExecutionReports();
    if (value.opening) {
      auto result = server.ordinaryOpenFailure(*slot, error);
      server.observeLocalRefusal(result, "localIngress");
      co_return coworkerd::IngressFailureResolution{kj::heap<LeaseRejectionHttpService>(
          headers, result.status, statusText(result.status), refusalBody(result, slot->deadline))};
    }
    auto code = limitCode();
    if (value.responseStatus != 0) {
      slot->report(value.responseStatus, code);
      co_return coworkerd::IngressFailureResolution{};
    }
    auto result = executionFailureResponse(std::move(code), rpcFailureCode(error), value.detail,
        slot->threadedSql, slot->outboundPolicy);
    slot->report(result.status, result.code);
    co_return refusal(result.status, result.code, result.reason);
  }
  void responseDone(int64_t, uint64_t) override {
    // Native reports retain the exact response-end/release timestamps and
    // preserve their order even if CONTROL was delayed. Do not start a second
    // lease deadline from receipt time (or replace a prior cancellation).
    server.drainExecutionReports();
    if (life) {
      life->end();
      pathMark(life->timing, "response-end");
      if (life->timing) life->timing->emit();
    }
  }
  void lateFailure(coworkerd::IngressExecutionFailure value, uint64_t completedAt) override {
    KJ_REQUIRE(slot != nullptr, "cannot report a late HTTP failure after a WebSocket commit");
    server.drainExecutionReports();
    if (value.responseStatus != 0) slot->report(value.responseStatus, limitCode());
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    server.lateBackendFailure(target, error, completedAt);
  }
private:
  coworkerd::OpenedAcceptingWebSocket openOrdinary(kj::StringPtr protocol,
      AcceptingSocketRegistration::Target owner) {
    auto registration = std::make_unique<OrdinarySocketRegistration>(server, *slot, *life, socketReports);
    auto opened = registration->open(*slot, *life, protocol, kj::mv(owner));
    socket = std::move(registration);
    // Only the socket registration survives the transfer.
    slot.reset();
    life.reset();
    peerOutput.reset();
    std::string().swap(target);
    return opened;
  }
  std::string limitCode() const {
    const auto& process = slot->process;
    if (process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
    if (process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
    if (process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
    return {};
  }
  coworkerd::IngressFailureResolution refusal(uint status, const std::string& code, const std::string& reason) {
    return {kj::heap<LeaseRejectionHttpService>(headers, status, statusText(status), rejectionJson(code, reason, 0))};
  }
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<AdmissionSlot> slot;
  std::shared_ptr<PreparedIngressLifetime> life;
  std::string target;
  std::shared_ptr<coworkerd::WebSocketPolicyReports> socketReports;
  std::shared_ptr<coworkerd::ManagedSocketWriteSlot> peerOutput;
  const double preparedAt = monotonicTimeMs();
  std::unique_ptr<AcceptingSocketRegistration> socket;
};

// One shared owner for both halves of ServerCore::proxyIngress(true/false) so
// dropping RemoteIngressExecutionPolicy before openPeer() returns can never
// leave proxyingIngress elevated.
struct ProxyIngressState {
  explicit ProxyIngressState(ServerCore& server): server(server) {}
  void activate() {
    if (destroyed || active) return;
    active = true;
    server.proxyIngress(true);
  }
  void deactivate() {
    destroyed = true;
    if (!active) return;
    active = false;
    server.proxyIngress(false);
  }
  ServerCore& server;
  bool active = false;
  bool destroyed = false;
};

class RemoteIngressExecutionPolicy final: public coworkerd::IngressExecutionPolicy {
public:
  RemoteIngressExecutionPolicy(ServerCore& server, const kj::HttpHeaderTable& headers,
      std::shared_ptr<PreparedIngressLifetime> life, std::string targetServerId,
      std::string targetKey, double deadline, std::shared_ptr<ProxyIngressState> proxyState,
      std::shared_ptr<coworkerd::WebSocketPolicyReports> socketReports)
      : server(server), headers(headers), life(std::move(life)),
        targetServerId(std::move(targetServerId)), targetKey(std::move(targetKey)),
        deadline(deadline), proxyState(std::move(proxyState)), socketReports(std::move(socketReports)) {}
  ~RemoteIngressExecutionPolicy() noexcept(false) override {
    if (proxyState) proxyState->deactivate();
  }
  kj::Promise<void> watchExit() override {
    auto exit = server.ingressCutoff();
    if (life->lease) exit = kj::mv(exit).exclusiveJoin(life->lease->whenClosed().then([this]() -> kj::Promise<void> {
      if (socket) return kj::NEVER_DONE;
      return KJ_EXCEPTION(DISCONNECTED, "caller lease ended during execution");
    }));
    return exit;
  }
  coworkerd::OpenedAcceptingWebSocket openWebSocket(kj::StringPtr protocol,
      rpc::IngressExecutionControl::AcceptingWebSocket::Client owner, std::string_view handoffNonce) override {
    KJ_REQUIRE(socketReports != nullptr && life->socket != nullptr && life->socket->forwarded && socket == nullptr,
        "peer ingress has no reserved WebSocket preparation");
    auto registration = std::make_unique<TransferableSocketRegistration>(server, nullptr, life, socketReports);
    auto opened = registration->open(protocol, kj::mv(owner), handoffNonce);
    socket = std::move(registration);
    return opened;
  }
  void declineWebSocket() override { life->socket.reset(); }
  void webSocketProgress(coworkerd::WebSocketPolicyReports::Progress progress) override {
    KJ_REQUIRE(socket != nullptr);
    socket->consume(progress);
  }
  kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure value) override {
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    if (ServerCore::drainCut(error)) {
      server.countCutIngress();
      if (value.responseStatus != 0) co_return coworkerd::IngressFailureResolution{};
      co_return refusal(503, "RESULT_UNCERTAIN", "request cut at the Server's drain deadline", 0);
    }
    if (value.responseStatus != 0) co_return coworkerd::IngressFailureResolution{};
    auto reason = "peer request result uncertain node=" + targetServerId + " detail=" + value.detail;
    std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
    co_return refusal(503, "RESULT_UNCERTAIN", reason, deadline);
  }
  void responseDone(int64_t, uint64_t) override {
    life->socket.reset();
    life->end();
    pathMark(life->timing, "response-end");
    if (life->timing) life->timing->emit();
  }
  void lateFailure(coworkerd::IngressExecutionFailure value, uint64_t completedAt) override {
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    server.lateBackendFailure(targetKey, error, completedAt);
  }
private:
  coworkerd::IngressFailureResolution refusal(uint status, const std::string& code,
      const std::string& reason, double expires) {
    return {kj::heap<LeaseRejectionHttpService>(
        headers, status, statusText(status), rejectionJson(code, reason, expires))};
  }
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<PreparedIngressLifetime> life;
  std::string targetServerId;
  std::string targetKey;
  double deadline;
  std::shared_ptr<ProxyIngressState> proxyState;
  std::shared_ptr<coworkerd::WebSocketPolicyReports> socketReports;
  std::unique_ptr<AcceptingSocketRegistration> socket;
};

}  // namespace
