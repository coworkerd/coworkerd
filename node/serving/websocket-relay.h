#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"

#include "websocket-handoff-progress.h"
#include "websocket-transport.h"
#include "ordinary-websocket-transport.h"
#include "coworkerd.capnp.h"
#include "durable-log.h"
#include "durable-log-port.h"
#include "parked-websocket.h"
#include "managed-websocket-delivery.h"
#include "process-pool.h"
#include "tenancy.h"
#include "managed-websocket-upload.h"
#include "selected-ingress.h"
#include "websocket-policy-reports.h"

#include <capnp/message.h>
#include <kj/array.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/time.h>
#include <kj/timer.h>

#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace {

// Settle the old native response endpoints with an internal close after the
// public socket has left the bridge. Neither side still owns application frames.
kj::Promise<void> retireWebSocketLeg(kj::Timer& timer, kj::Own<kj::WebSocket> socket,
    std::string handoffProof = {}) {
  try {
    co_await timer.timeoutAfter(2 * kj::SECONDS, kj::joinPromisesFailFast(kj::arr(
        socket->close(1000, handoffProof.c_str()), socket->receive().ignoreResult())));
  } catch (const kj::Exception&) {}
  socket = nullptr;
}

// One relay of an inbound WebSocket connection (WebSocketRegistry): `outer` toward the client -- the client itself at the
// ingress, the ingress node at the node that executes it -- and `inner` toward the Worker -- the executing node, or
// workerd. Text and binary messages and close frames pass on as they come, each direction in order (fragments, pings and
// pongs are KJ's own); a message is at most MAX_MESSAGE_BYTES, workerd's default. A close frame from one side goes to
// the other, which has CLOSE_GRACE_MS to answer with its own; without an answer the relay answers the first side itself
// and ends. A side that ends without a close frame ends the other abruptly, so its peer sees an abnormal closure (1006):
// the client vanished, or the node the connection runs on can no longer be reached. On the executing node a Worker side
// that fails -- a limit ended the request, its process exited -- closes the ingress side with 1011 and the code an HTTP
// answer would carry (CPU_LIMIT_EXCEEDED, MEMORY_LIMIT_EXCEEDED, RESULT_UNCERTAIN). goAway() closes both sides with 1001.
// One [websocket] line per role when the relay starts and one when it ends.
class PeerSocketHandoffTransport final: public rpc::PeerSocketHandoffTransport::Server {
public:
  PeerSocketHandoffTransport(WebSocketRegistry& registry, kj::Timer& timer, std::string socket,
      uint64_t nodeEpoch, uint64_t generation)
      : registry(registry), timer(timer), socket(std::move(socket)), nodeEpoch(nodeEpoch), generation(generation) {}

  kj::Promise<void> releaseHttp(ReleaseHttpContext context) override;

private:
  WebSocketRegistry& registry;
  kj::Timer& timer;
  const std::string socket;
  const uint64_t nodeEpoch, generation;
};

class WebSocketRelay final: public WebSocketRegistry::Relay {
public:
  using ManagedSocket = coworkerd::ParkedWebSocket;
  struct ParkedTree {
    // One shared snapshot per park, including when only the root has sockets.
    std::optional<std::string> rootName;
    capnp::MallocMessageBuilder message;
    std::map<uint32_t, rpc::ThreadedSocketFacet::Reader> byId;
  };
  static constexpr size_t MAX_MESSAGE_BYTES = coworkerd::WebSocketReadSlot::MAX_MESSAGE_BYTES;
  static constexpr uint32_t CLOSE_GRACE_MS = 2000;
  // The close capnp's HTTP-over-capnp sends on a WebSocket whose request failed with OVERLOADED: workerd ends a request
  // that way when a limit ended it.
  static constexpr const char* OVERLOAD_REASON = "Service overloaded; retry later.";
  struct Identity {
    std::string nodeId, workerId, versionId, treeId, invocationId;
    // The other node of the connection: the executing one at the ingress (empty while it is this one), the ingress one
    // at the executing node.
    std::string peerNodeId;
    bool forwarded = false;
    std::string protocol;
    double handshakeMs = 0;
    std::optional<double> ingressHandshakeMs;
  };
  struct ManagedInput {
    void abort() {
      if (!peerHttpReleased) reader.abortOriginal();
    }
    struct LocalHandoff {
      kj::Own<kj::PromiseFulfiller<void>> retiredFulfiller, closedFulfiller;
      kj::Own<kj::PromiseFulfiller<void>> bindingCanRetire;
      kj::ForkedPromise<void> retired = fulfilledBy(retiredFulfiller);
      kj::ForkedPromise<void> closed = fulfilledBy(closedFulfiller);
      bool forwarded = false;
    };
    bool peerHttpReleased = false;
    coworkerd::ManagedWebSocketReader reader;
    kj::Maybe<rpc::ManagedSocketOutput::Client> binding;
    kj::Canceler bindingPump;
    // Only held during the irreversible RPC. Sends arriving while the owner
    // changes must wait for the decision before selecting a writer.
    struct Switch {
      explicit Switch(kj::PromiseFulfillerPair<void> gate)
          : resume(kj::mv(gate.fulfiller)), ready(gate.promise.fork()) {}
      kj::Own<kj::PromiseFulfiller<void>> resume;
      kj::ForkedPromise<void> ready;
      ~Switch() noexcept(false) { resume->fulfill(); }
    };
    std::optional<Switch> switching;
    // CONTROL-only. Invalidate before canceling any pending read in the destructor.
    WebSocketRelay* relay = nullptr;
    std::unique_ptr<LocalHandoff> local;
    std::optional<kj::PromiseFulfillerPair<void>> peerHttp;
    std::string handoffOffer;
    // Destroying this end aborts both directions. Keep it through native response settlement.
    kj::Own<kj::WebSocket> attachmentPipe;
  };
  using DetachableWebSocket = coworkerd::DetachableWebSocket;
  using HandoffRead = coworkerd::WebSocketReadSlot;
  struct OriginalLegs {
    kj::Own<kj::WebSocket> client, worker;
    std::unique_ptr<HandoffRead> pendingClientRead, pendingWorkerRead;
  };
  struct Hooks {
    // optional: a pass-through relay has no execution or lifecycle reports.
    std::function<void(coworkerd::WebSocketFrameObservation)> message; // each message toward the Worker
    std::function<std::string()> limitCode;  // the code a limit ended the request with, "" when none did
    std::function<void(bool)> ended;         // true when the client transport was lost without a close frame
    bool propagateAbruptClose = false;
    bool clientReceiveBudgeted = false;
  };
  WebSocketRelay(WebSocketRegistry& registry, kj::Timer& timer, WebSocketRegistry::Role role, Identity identity,
      kj::Own<kj::WebSocket> outerSocket, kj::Own<kj::WebSocket> innerSocket, Hooks hooks, bool tracked = true)
      : registry(registry), timer(timer), identity(std::move(identity)), hooks(std::move(hooks)),
        outer(std::move(outerSocket)), inner(std::move(innerSocket)), innerWriter(std::in_place), tracked(tracked) {
    this->role = role;
    alsoIngress = this->identity.ingressHandshakeMs.has_value();
    this->tenant = coworkerd::tenantOf(this->identity.workerId);
  }
  ~WebSocketRelay() noexcept(false) {
    notifyHandoffProgress();
    if (managedInput) {
      // The HTTP request can retain ManagedInput past the socket lifetime.
      managedInput->relay = nullptr;
      managedInput->reader.stop();
    }
    managedCommands.cancel("the node closed the socket");
    if (managedInput && !managedInput->handoffOffer.empty()) {
      registry.expireHandoff(managedInput->handoffOffer);
    }
    objectHold = nullptr;
    if (!started) return;
    syncOrdinaryTransport();
    // Ended from outside before its own end: the request it runs in was canceled -- at the executing node, because the
    // ingress side went away (its peer session broke).
    if (!runEnded && cause.empty()) {
      cause = role == WebSocketRegistry::Role::EXECUTION ? "ingress-lost" : "cancelled";
      if (direction.empty()) direction = "client";
    }
    if (registered) {
      registry.closed(*this, ended(),
          alsoIngress ? std::optional(ended(WebSocketRegistry::Role::INGRESS)) : std::nullopt, handedOff);
      if (!handedOff) {
        log("close", role);
        if (alsoIngress) log("close", WebSocketRegistry::Role::INGRESS);
      }
    }
    if (hooks.ended) hooks.ended(!outerClosed && (outerBroken || cause == "ingress-lost"));
    if (managedInput && managedInput->local && managedInput->reader.committed()) {
      managedInput->local->closedFulfiller->fulfill();
    }
  }
  void setPlace(std::string processId, uint64_t generation) { this->processId = std::move(processId); this->generation = generation; }
  void holdObject(coworkerd::DurableLogPort& log, coworkerd::DurableLog::ObjectIdentity object,
      std::string processId, uint64_t generation, std::string definition) {
    socketDefinition = std::move(definition);
    durableObject = std::move(object); durableGeneration = generation;
    verifiedTerm = durableObject.shardEpoch;
    objectHold = log.holdConnection(durableObject, std::move(processId), generation);
    durableLog = &log;
  }
  const coworkerd::DurableLog::ObjectIdentity* durableIdentity() const override {
    return durableLog ? &durableObject : nullptr;
  }
  // The pump and kernel keep the original home identity. Only
  // delivery to the local ledger moves to the continued term.
  void continueHome(uint64_t term) override { durableObject.shardEpoch = term; }
  std::string_view managedId() const override {
    return managed ? std::string_view(identity.invocationId) : std::string_view();
  }
  std::optional<DurableSocketEvent> beginDelivery(const coworkerd::ManagedWebSocketDelivery& frame) {
    if (!managed || frame.id != identity.invocationId || !managed->beginDelivery(frame.owner, frame.position))
      return std::nullopt;
    return DurableSocketEvent{durableObject, {identity.invocationId, frame.position, managedFacet,
        managed->autoResponseTime(), frame.metadata}, managedPin};
  }
  // Issued only for this transport. A delayed request cannot select a
  // similarly named socket after the managed relay has been retired.
  kj::Own<coworkerd::ManagedSocketInputPolicy> inputPolicy(bool originalBinding = false) {
    KJ_REQUIRE(managed.has_value() && managedInput != nullptr);
    std::weak_ptr<ManagedInput> input = managedInput;
    return kj::heap<coworkerd::ManagedSocketInputPolicy>(managedOwner,
        [input, originalBinding]() -> ManagedSocket* {
          auto state = input.lock();
          if (!state || !state->relay || (originalBinding && state->reader.committed())) return nullptr;
          return &*state->relay->managed;
        },
        [] { return wallTimeMsForTest(); },
        [input](bool written) {
          if (auto state = input.lock(); state && state->relay) {
            // Publish the count before waking anyone waiting for matching
            // handoff positions. A failed write cannot complete a handoff.
            auto& relay = *state->relay;
            if (written) ++relay.toClient;
            else relay.handoffProgress.fence();
            relay.notifyHandoffProgress();
          }
        });
  }

  using SocketDelivery = coworkerd::BindingPreparationOwner::SocketDelivery;
  kj::Own<SocketDelivery> holdDelivery(const coworkerd::ManagedWebSocketDelivery& frame) {
    if (frame.wake) registry.recordSocketWake();
    if (frame.refusal) {
      syntheticClose = SyntheticClose::DELIVERING;
      nodeClose(frame.refusal->code, frame.refusal->reason, frame.refusal->cause);
    }
    if (frame.metadata.kind == coworkerd::ManagedWebSocketFrame::Kind::TEXT ||
        frame.metadata.kind == coworkerd::ManagedWebSocketFrame::Kind::BINARY) ++toWorker;
    return kj::heap<SocketDelivery>([input = std::weak_ptr<ManagedInput>(managedInput),
        owner = frame.owner, position = frame.position](DurableSocketResult result) {
      auto state = input.lock();
      if (!state || !state->relay) return;
      auto& relay = *state->relay;
      if (!relay.managed->complete(owner, position)) return;
      if (relay.syntheticClose == SyntheticClose::DELIVERING) relay.syntheticClose = SyntheticClose::SETTLED;
      if (!result.delivered) relay.refuseDelivery(result);
      relay.notifyHandoffProgress();
    });
  }
  const char* managedRoute() const override {
    if (managedInput && managedInput->peerHttpReleased) return "peer-transport";
    if (!managedInput || !managedInput->reader.committed()) return "managed";
    return managedInput->local->forwarded ? "forwarded-handoff" : "local-handoff";
  }
  std::string_view peerNode() const override { return identity.peerNodeId; }
  bool managedAuthority(uint64_t nodeEpoch, rpc::ThreadedSocketAuthority::Reader authority,
      bool closeReply = false) const {
    return managed && (!closing || (closeReply && syntheticClose != SyntheticClose::NONE)) &&
        authority.getDataEpoch() == durableObject.dataEpoch && authority.getShardEpoch() == durableObject.dataEpoch &&
        managed->authorized({nodeEpoch, durableObject.dataEpoch},
            {authority.getInvocationId().cStr(), authority.getGeneration()});
  }
  bool matchesDurableDefinition(const DurableTarget& target, std::string_view definition) const override {
    return managed && managed->alive(managedOwner) && socketDefinition == definition &&
        target.dataEpoch == durableObject.dataEpoch && target.shardEpoch == durableObject.shardEpoch;
  }
  std::shared_ptr<ManagedInput> useNodeTransport(
      uint64_t nodeEpoch, DurableSocketDispatch dispatch,
      const VersionPin* pin, uint32_t facet) {
    KJ_REQUIRE(durableLog != nullptr && dispatch);
    managedOwner = {nodeEpoch, durableObject.dataEpoch};
    managed.emplace(managedOwner, ManagedSocket::Home{identity.invocationId, generation});
    dispatchManaged = std::move(dispatch);
    // Keep the original pin without retaining the Worker source for the life of the socket.
    if (pin) managedPin = *pin;
    managedFacet = facet;
    managedDatabase = durableLog->socketFacetDatabase(durableObject, nodeEpoch, processId, generation, facet);
    registry.accountReceive(*outer);
    innerBroken = true;
    innerWriter.reset();
    managedInput = std::make_shared<ManagedInput>();
    managedInput->relay = this;
    managedInput->attachmentPipe = kj::mv(inner);
    return managedInput;
  }
  void setManagedOutput(kj::Own<coworkerd::WebSocketWriter::Output> output) {
    KJ_REQUIRE(managedInput != nullptr && !started);
    outerWriter.setOutput(kj::mv(output));
  }
  void watchHandoffOffer(std::string offer) {
    if (offer.empty()) return;
    managedInput->local = std::make_unique<ManagedInput::LocalHandoff>();
    managedInput->handoffOffer = std::move(offer);
    tasks.add(timer.afterDelay(SOCKET_HANDOFF_OFFER_LIFETIME).then([this]() {
      registry.expireHandoff(managedInput->handoffOffer);
      std::string().swap(managedInput->handoffOffer);
    }));
  }
  void watchPeerHandoffOffer(std::optional<PeerSocketHandoffOffer> offer) {
    if (offer) managedInput->peerHttp.emplace(kj::newPromiseAndFulfiller<void>());
    peerHandoffOffer = std::move(offer);
  }
  bool releasePeerHandoffHttp(uint64_t nodeEpoch, uint64_t generation) {
    if (!managedInput->peerHttp || closing || managedInput->reader.aborted() || nodeEpoch != managedOwner.nodeEpoch ||
        !managed->authorized(managedOwner, {identity.invocationId, generation})) return false;
    if (!managedInput->peerHttpReleased) {
      managedInput->peerHttpReleased = true;
      hooks.limitCode = {};
      managedInput->peerHttp->fulfiller->fulfill();
    }
    return true;
  }
  bool canAcceptLocalHandoff(bool allowParked = false) {
    return managed && !closing && !outerBroken && managedInput->local && !managedInput->reader.committed() &&
        !managedInput->reader.aborted() && !attached.fulfiller->isWaiting() && managed->alive(managedOwner) &&
        (allowParked || !parked());
  }
  // Allocate a notification only while a confirmed handoff awaits a boundary.
  // Both directions keep their normal flow control; no idle-socket timer remains.
  kj::Promise<void> onHandoffProgress() { return handoffProgress.wait(); }
  void notifyHandoffProgress() { handoffProgress.notify(); }
  bool readyForLocalHandoff(const WebSocketRelay* previous = nullptr) {
    if (!canAcceptLocalHandoff()) return false;
    // Both node relays observe the same ordered application messages. The
    // ordinary end is a native pass-through, so a count gap is still in flight.
    const auto position = managed->handoffPosition(managedOwner, durableGeneration);
    if (!position) return false;
    const auto original = previous
        ? previous->handoffProgress.atBoundary({previous->toWorker, previous->toClient})
        : std::optional(coworkerd::WebSocketHandoffWatermark{});
    return coworkerd::matchingWebSocketHandoff(original, handoffProgress.atBoundary({*position, toClient}));
  }
  std::shared_ptr<ManagedInput> pauseForIngress(coworkerd::WebSocketHandoffWatermark position) {
    if (!canAcceptLocalHandoff() || alsoIngress || managedInput->switching) return {};
    const auto at = managed->handoffPosition(managedOwner, durableGeneration);
    if (!at || !coworkerd::matchingWebSocketHandoff(position, handoffProgress.atBoundary({*at, toClient}))) return {};
    managedInput->switching.emplace(kj::newPromiseAndFulfiller<void>());
    return managedInput;
  }
  void commitIngress(WebSocketRegistry::Relay& previous, double handshakeMs,
      kj::Own<coworkerd::ManagedSocketOutput> output, kj::Own<void> reservation) {
    KJ_REQUIRE(managedInput->switching.has_value() && canAcceptLocalHandoff(true) && !alsoIngress);
    acceptingInput = output->activate();
    acceptingReservation = kj::mv(reservation);
    // A forwarded root keeps its public reservation on the ingress node.
    managedInput->local->forwarded = !previous.alsoIngress;
    if (previous.alsoIngress) {
      registry.transferLocalIngress(previous, *this);
      identity.ingressHandshakeMs = handshakeMs;
    }
    hooks.limitCode = {};
    auto old = kj::mv(outer);
    // The writer uses the capability exclusively. No byte stream or pending
    // receive crosses back from the accepting loop.
    outer = kj::heap<DetachableWebSocket>(kj::Own<kj::WebSocket>());
    outerWriter.setOutput(kj::mv(output));
    managedInput->reader.adopt({});
    managedInput->bindingPump.cancel(KJ_EXCEPTION(DISCONNECTED, "public socket took over managed input"));
    retireBinding(kj::mv(old));
  }
  void awaitLocalHandoff() {
    KJ_REQUIRE(!ordinaryTransport, "handoff must be selected before ordinary transport starts");
    handoffRead = std::make_unique<HandoffRead>();
  }
  void awaitPeerBindingHandoff() {
    awaitLocalHandoff();
    peerHandoffRead = std::make_unique<HandoffRead>();
  }
  bool handoffLegsOpen() const {
    return started && handoffRead && !handedOff && !closing && !innerBroken && !outerBroken;
  }
  bool canReleaseOriginalLegs(const WebSocketRelay& home) const {
    return handoffLegsOpen() && tenant == home.tenant;
  }
  bool readyForPeerHandoff(const WebSocketRelay& binding) const {
    return handoffLegsOpen() && binding.handoffLegsOpen() && coworkerd::matchingWebSocketHandoff(
        handoffProgress.atBoundary({toWorker, toClient}),
        binding.handoffProgress.atBoundary({binding.toWorker, binding.toClient}));
  }
  kj::Own<WebSocketRelay> splicePeerHandoff(OriginalLegs& original, OriginalLegs& binding,
      const std::string& home, bool local) {
    auto direct = identity;
    direct.peerNodeId = home;
    direct.forwarded = true;
    if (direct.ingressHandshakeMs) direct.handshakeMs = *direct.ingressHandshakeMs;
    direct.ingressHandshakeMs.reset();
    auto relay = kj::heap<WebSocketRelay>(registry, timer,
        local ? WebSocketRegistry::Role::INGRESS : WebSocketRegistry::Role::EXECUTION, std::move(direct),
        kj::mv(original.client), kj::mv(binding.worker),
        Hooks{.propagateAbruptClose = true, .clientReceiveBudgeted = hooks.clientReceiveBudgeted});
    relay->handoffRead = std::move(original.pendingClientRead);
    relay->peerHandoffRead = std::move(binding.pendingWorkerRead);
    relay->peerSpliced = true;
    relay->toWorker = toWorker;
    relay->toClient = toClient;
    registry.splicePeerRelay(*this, *relay);
    registered = false;
    relay->registered = true;
    return relay;
  }
  // Once both counters match, keep each pending receive in its original
  // slot until the accepting loop confirms the commit or the offer unwinds.
  bool peerBoundary(coworkerd::WebSocketHandoffWatermark position) const {
    return handoffLegsOpen() && peerHandoffRead && !handoffRead->messagePending() &&
        !handoffRead->terminalPending() && !peerHandoffRead->terminalPending() &&
        handoffProgress.atBoundary({toWorker, toClient}) == position;
  }
  kj::Own<kj::PromiseFulfiller<void>> pausePeerBinding() {
    auto gate = kj::newPromiseAndFulfiller<void>();
    peerResume = gate.promise.fork();
    return kj::mv(gate.fulfiller);
  }
  void adoptPeerIngress(WebSocketRegistry::Relay& previous,
      coworkerd::WebSocketHandoffWatermark position, std::unique_ptr<HandoffRead> retained,
      std::shared_ptr<coworkerd::WebSocketFrameTransfer> input, kj::Own<coworkerd::ManagedSocketOutput> output,
      kj::Own<void> reservation) {
    acceptingReservation = kj::mv(reservation);
    peerInput = std::move(input);
    acceptingInput = output->activate();
    outerWriter.setOutput(kj::mv(output));
    peerHandoffRead = std::move(retained);
    toWorker = position.toWorker;
    toClient = position.toClient;
    registry.splicePeerRelay(previous, *this);
    registered = true;
  }
  OriginalLegs releaseOriginalLegs() {
    handedOff = true;
    ordinaryHandoffReads.cancel(KJ_EXCEPTION(DISCONNECTED, "the ordinary WebSocket was handed off"));
    return {kj::mv(outer), kj::mv(inner), std::move(handoffRead), std::move(peerHandoffRead)};
  }
  void detachCommittedClient() {
    if (managedInput->reader.aborted()) return;
    managedInput->reader.stop();
    outerBroken = true;
    managedCommands.cancel(KJ_EXCEPTION(DISCONNECTED, "the upgraded WebSocket request ended"));
    parkWriteTimeout = kj::none;
    kj::downcast<DetachableWebSocket>(*outer).detach();
  }
  std::shared_ptr<ManagedInput> commitLocalHandoff(kj::Own<kj::WebSocket> client, std::optional<double> ingressAt,
      std::unique_ptr<HandoffRead> nextClientRead = {}, WebSocketRelay* previous = nullptr) {
    auto& local = *managedInput->local;
    KJ_ASSERT(readyForLocalHandoff(previous) && !alsoIngress);
    // Both directions are drained. Retire the Binding writer before installing
    // the public socket so no subsequent frame can reach the previous leg.
    outerWriter.clearOutput();
    managedInput->reader.adopt(std::move(nextClientRead));
    managedInput->bindingPump.cancel(KJ_EXCEPTION(DISCONNECTED, "managed Binding handed off"));
    local.forwarded = !ingressAt.has_value();
    // Current managed delivery events report their own limits. The opening
    // attempt has no further authority over this socket.
    hooks.limitCode = {};
    auto old = kj::mv(outer);
    // A local ingress decoder was budgeted at 101. Its pending read and any
    // fragment reservations move with that socket when the relay takes it.
    if (!ingressAt) registry.accountReceive(*client);
    outer = kj::heap<DetachableWebSocket>(kj::mv(client));
    if (ingressAt) {
      identity.ingressHandshakeMs = monotonicTimeMs() - *ingressAt;
      if (previous) registry.transferLocalIngress(*previous, *this);
      else {
        registry.openLocalIngress(*this);
        log("open", WebSocketRegistry::Role::INGRESS);
      }
    }
    retireBinding(kj::mv(old));
    return managedInput;
  }
  void retireBinding(kj::Own<kj::WebSocket> old) {
    auto& local = *managedInput->local;
    auto release = kj::newPromiseAndFulfiller<void>();
    local.bindingCanRetire = kj::mv(release.fulfiller);
    // Keep the old Binding leg alive until the ordinary side delivers the
    // commit signal. Aborting it first can cancel the Worker's upstream pump.
    auto retire = timer.timeoutAfter(2 * kj::SECONDS, kj::mv(release.promise))
        .catch_([](kj::Exception&&) {})
        .then([&clock = timer, old = kj::mv(old)]() mutable {
      return retireWebSocketLeg(clock, kj::mv(old));
    });
    registry.keepManagedTransport(kj::mv(retire).then([input = managedInput]() {
      input->local->retiredFulfiller->fulfill();
    }));
  }
  void refuseManagedWrite() {
    if (!closing) nodeClose(1013, coworkerd::WEBSOCKET_FRAME_CAPACITY_REASON, "frame-capacity");
  }
  auto trackManagedWrite() {
    handoffProgress.beganWrite();
    return kj::defer([this] {
      handoffProgress.finishedWrite();
      if (!handoffProgress.writePending()) parkWriteTimeout = kj::none;
    });
  }
  kj::Maybe<kj::Promise<bool>> beforeFrame() {
    if (!durableLog || durableLog->socketFrameCurrent(durableObject, processId, durableGeneration, verifiedTerm))
      return kj::none;
    return durableLog->resumeSocket(durableObject, processId, durableGeneration, socketDefinition)
        .then([this](uint64_t term) {
      if (!term || closing || term != durableObject.shardEpoch) return false;
      verifiedTerm = term;
      return true;
    }, [](kj::Exception&&) { return false; });
  }
  kj::Promise<void> managedSend(kj::WebSocket::Message message) {
    if (managedInput->switching) {
      return managedCommands.wrap(managedInput->switching->ready.addBranch().then(
          [this, message = kj::mv(message)]() mutable { return managedSend(kj::mv(message)); }));
    }
    KJ_IF_SOME(close, message.tryGet<kj::WebSocket::Close>()) {
      auto writing = trackManagedWrite();
      return managedCommands.wrap(closeFrom(false, close.code,
          std::string(close.reason.begin(), close.reason.size())).attach(kj::mv(writing)));
    }
    return managedCommands.wrap(writeManaged(kj::mv(message)));
  }
  bool belongsTo(const coworkerd::DurableLog::ObjectIdentity& object) const {
    return object.namespaceId == durableObject.namespaceId && object.objectId == durableObject.objectId &&
        object.dataEpoch == durableObject.dataEpoch && object.shardEpoch == durableObject.shardEpoch;
  }
  void actorReset(std::string_view code) {
    if (closing || parked()) return;
    managed->fence(managedOwner);
    if (socketLimitCode(code)) nodeClose(1011, std::string(code), "limit");
    else if (code == "DO_CODE_UPDATED") nodeClose(1001, "the Durable Object definition changed", "definition-changed");
    else nodeClose(1011, "Durable Object reset", "actor-reset");
  }
  bool canPark(const coworkerd::DurableLog::ObjectIdentity& object, uint64_t generation, uint64_t position) {
    if (!managed || closing || managedInput->switching || !belongsTo(object) ||
        !managed->canParkOpen(managedOwner, generation, position)) return false;
    if (!handoffProgress.writePending()) return true;
    if (parkWriteTimeout == kj::none) {
      parkWriteTimeout = timer.afterDelay(5 * kj::SECONDS).then([this] {
        if (closing) return;
        direction = "node";
        cause = "park-write-timeout";
        outer->abort();
        finish();
      }).eagerlyEvaluate(nullptr);
    }
    return false;
  }
  uint32_t facetId() const { return managedFacet; }
  uint32_t facetDatabase() const { return managedDatabase; }
  const ParkedTree* parkedTree() const { return parkedState.get(); }
  void park(uint64_t generation, ManagedSocket::Snapshot snapshot, std::shared_ptr<ParkedTree> starts) {
    managed->parkOpen(managedOwner, generation, std::move(snapshot));
    notifyHandoffProgress();
    parkedState = std::move(starts);
    if (objectHold.get() != nullptr) {
      objectHold = nullptr;
      processId.clear();
    }
  }
  bool parked() const override { return managed && managed->parked(managedOwner); }
  const ManagedSocket::Snapshot* adoptable(const coworkerd::DurableLog::ObjectIdentity& object,
      const ManagedSocket::Home& home) const {
    return managed && (!closing || syntheticClose == SyntheticClose::DELIVERING) && belongsTo(object)
        ? managed->adoptable(managedOwner, home) : nullptr;
  }
  void adopt(ManagedSocket::Home home, std::string process) {
    if (!this->parked()) return;
    setPlace(process, home.generation);
    holdObject(*durableLog, durableObject, process, home.generation, socketDefinition);
    managed->adopt(managedOwner, std::move(home));
    notifyHandoffProgress();
  }
  const auto& automaticResponse() const { return managed->automatic(); }
  bool configureManaged(uint64_t nodeEpoch, rpc::ThreadedSocketAuthority::Reader authority,
      std::optional<std::pair<std::string, std::string>> response) {
    if (!managedAuthority(nodeEpoch, authority)) return false;
    const auto configured = managed->configure({nodeEpoch, durableObject.dataEpoch},
        {authority.getInvocationId().cStr(), authority.getGeneration()}, std::move(response));
    if (configured && attached.fulfiller->isWaiting()) {
      // The HTTP-over-Cap'n-Proto response still owns one end of the unused
      // upgrade pipe. Finish its response pump so this invocation releases the
      // home, while the node's relay continues on the real transport.
      if (managedInput->attachmentPipe.get() != nullptr) managedInput->attachmentPipe->disconnect();
      attached.fulfiller->fulfill();
      acknowledgeHandoffHome();
    }
    return configured;
  }
  // Until both directions have ended -- each with its close frame, or one abruptly --, or the grace after the first
  // close ran out.
  kj::Promise<void> run() {
    started = true;
    startedAt = monotonicTimeMs();
    if (tracked && !registered) {
      registry.opened(*this);
      registered = true;
      if (alsoIngress) log("open", WebSocketRegistry::Role::INGRESS);
      log("open", role);
    }
    if (managed) {
      try {
        co_await pumpManaged().exclusiveJoin(end.addBranch());
      } catch (const kj::Exception& error) {
        if (!closing) {
          KJ_LOG(WARNING, "Durable Object socket transport failed", cleanReason(error.getDescription().cStr()).c_str());
          nodeClose(1011, "Durable Object socket transport failed", "transport-failed");
        }
      }
      if (closing && endFulfiller->isWaiting()) co_await end.addBranch();
    } else if (peerInput) {
      KJ_DEFER(peerInput->stop());
      co_await kj::joinPromises(kj::arr(pumpPeerClient(), pump(false))).exclusiveJoin(end.addBranch());
    } else if (!closing && (peerSpliced || (!handoffRead && !peerHandoffRead))) {
      coworkerd::OrdinaryWebSocketTransport::Hooks transportHooks{
        .message = hooks.message, .limitCode = hooks.limitCode, .propagateAbruptClose = hooks.propagateAbruptClose,
        .clientReceiveBudgeted = hooks.clientReceiveBudgeted,
      };
      if (durableLog) transportHooks.beforeFrame = [this] { return beforeFrame(); };
      ordinaryTransport = std::make_unique<coworkerd::OrdinaryWebSocketTransport>(timer, *outer, *inner,
          role == WebSocketRegistry::Role::EXECUTION, identity.forwarded,
          std::move(transportHooks));
      if (peerSpliced) {
        ordinaryTransport->resumeFromHandoff({toWorker, toClient},
            {std::move(handoffRead), std::move(peerHandoffRead)});
      }
      if (!innerDoneFulfiller->isWaiting()) ordinaryTransport->innerSettled(innerFailed);
      KJ_DEFER(syncOrdinaryTransport());
      co_await ordinaryTransport->run();
    } else {
      co_await kj::joinPromises(kj::arr(pump(true), pump(false))).exclusiveJoin(end.addBranch());
    }
    runEnded = true;
  }
  void goAway(const std::string& why) override {
    if (ordinaryTransport) { ordinaryTransport->goAway(why); return; }
    if (handedOff) return;
    if (managed) managed->fence(managedOwner);
    parkedState.reset();
    if (closing) return;
    if (why == "worker-lost") return nodeClose(1011, "RESULT_UNCERTAIN", why);
    nodeClose(1001, why == "drain" ? "the node is draining" : why == "owner-expired" ? "the node no longer owns this object"
        : why == "definition-changed" ? "the Durable Object definition changed"
        : why == "facet-deleted" ? "the Durable Object facet was deleted"
        : why == "facet-aborted" ? "the Durable Object facet was aborted"
        : why == "actor-reset" ? "Durable Object reset" : "the process is being replaced", why);
  }
  // The executing node: the request toward workerd ended -- its failure, if it failed.
  void innerSettled(kj::Maybe<kj::Exception> failure) {
    innerFailed = failure != kj::none;
    if (innerFailed) handoffProgress.fence();
    if (ordinaryTransport) ordinaryTransport->innerSettled(innerFailed);
    if (innerDoneFulfiller->isWaiting()) innerDoneFulfiller->fulfill();
  }
  bool expiredCloseGrace() const { return ordinaryTransport ? ordinaryTransport->state().closeGraceExpired : closeGraceExpired; }
  kj::Own<kj::WebSocket> releaseWorkerSocket() {
    syncOrdinaryTransport();
    ordinaryTransport.reset();  // Cancel close timers/writes before releasing their borrowed socket.
    return kj::mv(inner);
  }

private:
  void acknowledgeHandoffHome() {
    if (managedInput->handoffOffer.empty() && !peerHandoffOffer) return;
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      std::error_code error;
      if (fs::exists(fs::path(test) / "drop-socket-handoff-ack", error)) {
        peerHandoffOffer.reset();
        return;
      }
      const auto gate = fs::path(test) / "hold-socket-handoff-ack";
      if (fs::exists(gate, error)) {
        tasks.add(timer.timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, waitForSocketTestGate(timer, gate))
            .then([this]() { sendHandoffHomeAcknowledgement(); }).catch_([this](kj::Exception&&) {
          peerHandoffOffer.reset();
        }));
        return;
      }
    }
    sendHandoffHomeAcknowledgement();
  }
  void sendHandoffHomeAcknowledgement() {
    auto peer = std::exchange(peerHandoffOffer, std::nullopt);
    if (closing || !managed->authorized(managedOwner, {identity.invocationId, durableGeneration})) return;
    if (!managedInput->handoffOffer.empty()) registry.acknowledgeHandoffHome(managedInput->handoffOffer, *this);
    if (!peer) return;
    auto send = [&]() {
      auto receipt = peer->receipt.acknowledgeRequest();
      receipt.setNonce(peer->nonce.c_str());
      auto home = receipt.initHome();
      home.setNodeId(identity.nodeId.c_str());
      home.setNodeEpoch(managedOwner.nodeEpoch);
      home.setNamespaceId(durableObject.namespaceId.c_str());
      home.setObjectId(durableObject.objectId.c_str());
      home.setDefinition(socketDefinition.c_str());
      home.setFacet(managedFacet);
      auto authority = home.initAuthority();
      authority.setSocketId(identity.invocationId.c_str());
      authority.setInvocationId(identity.invocationId.c_str());
      authority.setDataEpoch(durableObject.dataEpoch);
      authority.setShardEpoch(durableObject.shardEpoch);
      authority.setGeneration(durableGeneration);
      home.setTransport(kj::heap<PeerSocketHandoffTransport>(registry, timer, identity.invocationId,
          managedOwner.nodeEpoch, durableGeneration));
      tasks.add(timer.timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, receipt.send().ignoreResult())
          .catch_([](kj::Exception&&) {}));
    };
    send();
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      std::error_code error;
      if (fs::exists(fs::path(test) / "duplicate-socket-handoff-ack", error)) send();
    }
  }

  using Writer = coworkerd::WebSocketWriter;

  kj::Promise<void> writeManaged(kj::WebSocket::Message message) {
    auto writing = trackManagedWrite();
    if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
      const auto gate = fs::path(test) / "hold-socket-write";
      std::error_code error;
      if (fs::exists(gate, error)) {
        std::cout << "[websocket-test] managed write held" << std::endl;
        co_await waitForSocketTestGate(timer, gate);
      }
    }
    for (;;) {
      KJ_IF_SOME(wait, beforeFrame()) {
        if (!co_await kj::mv(wait)) {
          goAway("owner-expired");
          KJ_FAIL_REQUIRE("socket home expired");
        }
      } else break;
    }
    ++toClient;
    co_await outerWriter.send(*outer, kj::mv(message), kj::mv(writing));
  }

  void refuseDelivery(const DurableSocketResult& result) {
    if (!closing && result.terminalCode == "DO_CODE_UPDATED") goAway("definition-changed");
    else if (!closing && socketLimitCode(result.terminalCode)) actorReset(result.terminalCode);
    if (!closing) nodeClose(1013, "Durable Object socket wake refused", "wake-refused");
  }

  // A Binding pump may be interrupted by adoption. A public pump is
  // terminal and can only fall back to a synthetic disconnect.
  kj::Promise<bool> pumpOwner(rpc::ManagedSocketOutput::Client& owner, bool original) {
    auto request = owner.pumpRequest();
    request.setId(identity.invocationId.c_str());
    request.setNodeEpoch(managedOwner.nodeEpoch);
    request.setShardEpoch(managedOwner.shardEpoch);
    request.setPolicy(inputPolicy(original));
    auto switched = [&] { return original && managedInput->reader.committed(); };
    try {
      auto result = co_await managedInput->bindingPump.wrap(request.send());
      if (switched()) co_return false;
      using End = rpc::ManagedSocketOutput::End;
      if (result.getEnd() == End::DISCONNECTED) {
        outerBroken = true;
        direction = "client";
        cause = "ingress-lost";
      } else if (result.getEnd() == End::CLOSED && syntheticClose == SyntheticClose::NONE) {
        auto reason = result.getReason().asChars();
        KJ_REQUIRE(reason.size() <= coworkerd::WEBSOCKET_CLOSE_REASON_BYTES);
        std::string text(reason.begin(), reason.size());
        co_await closeFrom(true, result.getCode(), text);
        co_await outerWriter.close(*outer, result.getCode(), text);
      } else if (result.getEnd() == End::REFUSED && !closing) {
        refuseDelivery({});
      }
      co_return true;
    } catch (const kj::Exception&) {
      if (switched()) co_return false;
      if (closing) co_return true;
      managedInput->reader.stop();
      co_return false;
    }
  }

  kj::Promise<void> pumpManaged() {
    using Input = coworkerd::ManagedSocketInput;
    co_await timer.timeoutAfter(10 * kj::SECONDS, kj::mv(attached.promise));
    KJ_IF_SOME(binding, managedInput->binding) {
      if (!managedInput->reader.committed() && co_await pumpOwner(binding, true)) co_return;
      managedInput->binding = kj::none;
    }
    for (;;) {
      KJ_IF_SOME(owner, acceptingInput) {
        if (co_await pumpOwner(owner, false)) co_return;
        acceptingInput = kj::none;
      }
      Input input(inputPolicy());
      co_await input.pump(managedInput->reader, outerWriter, outer, *registry.frameBudget(), outerBroken,
          [this] {
            if (acceptingInput != kj::none) return Input::ReadMode::STOP;
            if (!closing) return Input::ReadMode::OPEN;
            return innerClosed && !outerClosed ? Input::ReadMode::CLOSE_ONLY : Input::ReadMode::STOP;
          },
          [this](Input::Frame frame, bool disconnected) {
            return deliverManaged(kj::mv(frame), disconnected);
          });
      if (acceptingInput == kj::none) co_return;
    }
  }

  kj::Promise<bool> deliverManaged(coworkerd::ManagedSocketInput::Frame action, bool disconnected) {
    auto& prepared = *action.delivery;
    if (auto& rejected = prepared.refusal) {
      syntheticClose = SyntheticClose::DELIVERING;
      nodeClose(rejected->code, rejected->reason, rejected->cause);
    }
    KJ_DEFER(if (syntheticClose == SyntheticClose::DELIVERING) syntheticClose = SyntheticClose::SETTLED);
    if (action.action == coworkerd::ManagedSocketInput::Action::WAKE) registry.recordSocketWake();
    const auto metadata = prepared.upload->metadata();
    const bool closingFrame = disconnected || metadata.kind == coworkerd::ManagedWebSocketFrame::Kind::CLOSE;
    std::string closeReason;
    if (metadata.wasClean && metadata.bytes > 0) {
      auto reason = prepared.upload->body().asChars();
      closeReason.assign(reason.begin(), reason.size());
    }
    if (!closingFrame) ++toWorker;
    coworkerd::ManagedWebSocketDelivery event{identity.invocationId, managedOwner, action.position, metadata};
    const auto result = co_await dispatchManaged(std::move(event), kj::mv(prepared.upload));
    managed->complete(managedOwner, action.position);
    notifyHandoffProgress();
    if (syntheticClose != SyntheticClose::NONE) co_return false;
    if (managedInput->reader.aborted() && !closingFrame) co_return true;
    if (!result.delivered) {
      refuseDelivery(result);
      co_await end.addBranch();
      co_return false;
    }
    if (closingFrame) {
      if (disconnected) {
        direction = "client";
        cause = "ingress-lost";
      } else {
        co_await closeFrom(true, metadata.closeCode, closeReason);
        co_await outerWriter.close(*outer, metadata.closeCode, closeReason);
      }
      co_return false;
    }
    co_return true;
  }

  kj::Promise<void> pumpPeerClient() {
    auto request = KJ_ASSERT_NONNULL(acceptingInput).pumpRequest();
    bool failed = false;
    try {
      auto write = peerInput->consume([this](kj::WebSocket::Message message) {
        KJ_IF_SOME(close, message.tryGet<kj::WebSocket::Close>()) {
          return closeFrom(true, close.code, std::string(close.reason.begin(), close.reason.size()));
        }
        ++toWorker;
        return innerWriter->send(*inner, kj::mv(message));
      });
      co_await kj::joinPromisesFailFast(kj::arr(kj::mv(write), request.send().ignoreResult()));
    } catch (const kj::Exception&) {
      failed = true;
    }
    if (failed) co_await sideFailed(false);
  }

  kj::Promise<void> pump(bool towardWorker) {
    auto& from = towardWorker ? *outer : *inner;
    auto& to = towardWorker ? *innerWriter : outerWriter;
    auto& destination = towardWorker ? *inner : *outer;
    while (true) {
      kj::Maybe<kj::WebSocket::Message> received;
      bool failed = false;
      try {
        auto& pending = towardWorker ? handoffRead : peerHandoffRead;
        if (pending) {
          co_await ordinaryHandoffReads.wrap(pending->wait(from));
          KJ_IF_SOME(resume, peerResume) {
            co_await ordinaryHandoffReads.wrap(resume.addBranch());
          }
          if (handedOff) co_return;
          received = pending->take();
        } else {
          auto read = from.receive(MAX_MESSAGE_BYTES);
          if (handoffRead || peerHandoffRead) read = ordinaryHandoffReads.wrap(kj::mv(read));
          received = co_await kj::mv(read);
        }
      } catch (const kj::Exception& error) {
        if (!handedOff && towardWorker && hooks.clientReceiveBudgeted && coworkerd::webSocketFrameCapacityExceeded(error)) {
          nodeClose(1013, coworkerd::WEBSOCKET_FRAME_CAPACITY_REASON, "frame-capacity");
          co_return;
        }
        failed = true;
      }
      if (handedOff) co_return;
      if (failed) { co_await sideFailed(!towardWorker); co_return; }
      auto message = kj::mv(KJ_ASSERT_NONNULL(received));
      if (message.is<kj::WebSocket::Close>()) {
        auto& close = message.get<kj::WebSocket::Close>();
        co_await closeFrom(towardWorker, close.code, std::string(close.reason.begin(), close.reason.size()));
        co_return;
      }
      handoffProgress.beganWrite();
      KJ_DEFER(handoffProgress.finishedWrite());
      for (;;) {
        KJ_IF_SOME(wait, beforeFrame()) {
          if (!co_await kj::mv(wait)) {
            goAway("owner-expired");
            co_return;
          }
        } else break;
      }
      ++(towardWorker ? toWorker : toClient);
      if (towardWorker && hooks.message) hooks.message({toWorker, timer.now()});
      bool sent = true;
      try {
        if (handoffRead && std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
          co_await coworkerd::holdHandoffWriteForTest(timer, towardWorker);
        }
        co_await to.send(destination, kj::mv(message));
      } catch (const kj::Exception&) {
        sent = false;
      }
      if (!sent) { co_await sideFailed(towardWorker); co_return; }
    }
  }

  // A close frame from the client side (towardWorker) or the Worker side, passed on to the other; at the executing node
  // the close capnp sends for a request a limit ended becomes 1011 with the limit's code.
  kj::Promise<void> closeFrom(bool towardWorker, uint16_t code, std::string reason) {
    if (direction.empty()) { direction = towardWorker ? "client" : "worker"; firstCode = code; firstReason = reason; }
    (towardWorker ? outerClosed : innerClosed) = true;
    if (!towardWorker && role == WebSocketRegistry::Role::EXECUTION && code == 1013 && reason == OVERLOAD_REASON) {
      auto limit = co_await failureCode(false);
      if (!limit.empty()) { code = 1011; reason = limit; cause = "limit"; failure = limit; }
    }
    beginClosing();
    if (towardWorker && !innerWriter) co_return;
    try {
      auto& destination = towardWorker ? *inner : *outer;
      co_await (towardWorker ? *innerWriter : outerWriter).close(destination, code, reason);
    } catch (const kj::Exception&) {}
  }

  // A side ended without a close frame (its socket failed). The other ends abruptly, except at the executing node, where a
  // failed Worker side closes the ingress side with 1011.
  kj::Promise<void> sideFailed(bool innerSide) {
    if ((innerSide ? innerBroken : outerBroken)) co_return;
    (innerSide ? innerBroken : outerBroken) = true;
    handoffProgress.fence();
    if (innerSide && role == WebSocketRegistry::Role::EXECUTION && !outerBroken && !outerWriter.hasClosed()) {
      auto code = co_await failureCode(true);
      if (code == "RESULT_UNCERTAIN" && outerClosed && firstCode != 1006) {
        // The client already started a normal close. A peer can drop its
        // receive side after seeing that frame, before relaying its reply.
        try { co_await outerWriter.close(*outer, firstCode, firstReason); } catch (const kj::Exception&) {}
        co_return;
      }
      if (direction.empty()) direction = "node";
      if (cause.empty()) cause = code == "RESULT_UNCERTAIN" ? "worker-lost" : "limit";
      failure = code;
      beginClosing();
      try { co_await outerWriter.close(*outer, 1011, code); } catch (const kj::Exception&) {}
      co_return;
    }
    // A threaded Durable Object can sit behind an ordinary Worker or a
    // forwarded relay. Preserve the client's transport failure through those
    // pipes so its node-owned socket gets an error event instead of a close.
    if (!innerSide && !innerBroken && hooks.propagateAbruptClose) inner->abort();
    if (cause.empty()) {
      cause = innerSide ? (identity.forwarded ? "peer-lost" : "worker-lost") :
          (role == WebSocketRegistry::Role::INGRESS ? "client-lost" : "ingress-lost");
      if (direction.empty()) direction = innerSide ? "worker" : "client";
    }
    finish();
  }

  // The code a failed Worker side ends the connection with: the limit that ended the request, else RESULT_UNCERTAIN. The
  // request toward workerd ends after its socket (capnp closes the socket, then rethrows), so its outcome is awaited a
  // little when no limit row is there yet.
  kj::Promise<std::string> failureCode(bool failed) {
    auto code = hooks.limitCode ? hooks.limitCode() : std::string();
    if (code.empty()) {
      co_await innerDone.addBranch().exclusiveJoin(timer.afterDelay(1000 * kj::MILLISECONDS));
      code = hooks.limitCode ? hooks.limitCode() : std::string();
    }
    if (code.empty() && (failed || innerFailed)) code = "RESULT_UNCERTAIN";
    co_return code;
  }

  // The node ends the connection: both sides get `code` (1001 going away).
  void nodeClose(uint16_t code, const std::string& reason, const std::string& why) {
    if (direction.empty()) { direction = "node"; firstCode = code; firstReason = reason; }
    if (cause.empty()) cause = why;
    beginClosing();
    if (!outerBroken) tasks.add(outerWriter.close(*outer, code, reason).catch_([](kj::Exception&&) {}));
    if (!innerBroken) tasks.add(innerWriter->close(*inner, code, reason).catch_([](kj::Exception&&) {}));
  }

  // After the first close frame the other side has the grace to answer; then the relay answers what is still open with the
  // first side's code and ends.
  void beginClosing() {
    if (closing) return;
    closing = true;
    handoffProgress.fence();
    grace = timer.afterDelay(CLOSE_GRACE_MS * kj::MILLISECONDS).then([this]() -> kj::Promise<void> {
      if (cause.empty()) cause = "grace";
      auto answer = [this](Writer& writer, kj::WebSocket& socket, bool broken) -> kj::Promise<void> {
        if (broken || writer.hasClosed()) return kj::READY_NOW;
        return writer.close(socket, firstCode ? firstCode : 1000, firstReason).catch_([](kj::Exception&&) {});
      };
      auto innerAnswer = innerWriter ? answer(*innerWriter, *inner, innerBroken) : kj::Promise<void>(kj::READY_NOW);
      return kj::joinPromises(kj::arr(answer(outerWriter, *outer, outerBroken), kj::mv(innerAnswer)))
          .exclusiveJoin(timer.afterDelay(200 * kj::MILLISECONDS));
    }).then([this]() {
      closeGraceExpired = true;
      finish();
    }).eagerlyEvaluate(nullptr);
  }
  void finish() { if (endFulfiller->isWaiting()) endFulfiller->fulfill(); }

  void syncOrdinaryTransport() {
    if (!ordinaryTransport) return;
    ordinaryCloseResult = std::make_pair(ordinaryTransport->closeCode(), ordinaryTransport->closeReason());
    const auto& state = ordinaryTransport->state();
    closing = state.closing; outerClosed = state.outerClosed; innerClosed = state.innerClosed;
    outerBroken = state.outerBroken; innerBroken = state.innerBroken; innerFailed = state.innerFailed;
    closeGraceExpired = state.closeGraceExpired;
    toWorker = state.toWorker; toClient = state.toClient;
    direction = state.direction; cause = state.cause; failure = state.failure;
    firstReason = state.firstReason; firstCode = state.firstCode;
  }

  WebSocketRegistry::Ended ended(WebSocketRegistry::Role loggedRole = WebSocketRegistry::Role::EXECUTION) const {
    WebSocketRegistry::Ended out;
    // The code of the connection as the outer side has it: the one it sent first, else the one it was sent, else none.
    out.code = direction == "client" && outerClosed ? firstCode : outerWriter.hasClosed() ? outerWriter.sentCode() : 1006;
    if (ordinaryCloseResult) out.code = ordinaryCloseResult->first;
    if (out.code == 0) out.code = 1006;
    out.direction = direction.empty() ? "node" : direction;
    out.cause = cause;
    out.toWorker = toWorker;
    out.toClient = toClient;
    // The ingress used to see the frame from the execution relay. Keep its
    // view separate from the execution relay's generation and limit events.
    if (alsoIngress && loggedRole == WebSocketRegistry::Role::INGRESS) {
      if (cause == "ingress-lost") {
        out.cause = runEnded ? "client-lost" : "cancelled";
      } else if (cause == "recovery" || cause == "limit" || cause == "worker-lost") {
        if (out.direction == "node") out.direction = "worker";
        out.cause = closeGraceExpired && !outerClosed ? "grace" : "";
      }
    }
    return out;
  }
public:
  static void logConnection(WebSocketRegistry::Role loggedRole, const Identity& identity,
      const std::string& tenant, const std::string& processId, uint64_t generation,
      const WebSocketRegistry::Ended* ended = nullptr, const std::string& reason = {}, double durationMs = 0) {
    const auto* event = ended == nullptr ? "open" : "close";
    const bool execution = loggedRole == WebSocketRegistry::Role::EXECUTION;
    std::ostringstream out;
    out << std::setprecision(17) << "[websocket] {\"event\":\"" << event << "\",\"nodeId\":\"" << jsonEscape(identity.nodeId)
        << "\",\"role\":\"" << WebSocketRegistry::roleName(loggedRole) << "\",\"tenant\":\"" << jsonEscape(tenant)
        << "\",\"workerId\":\"" << jsonEscape(identity.workerId) << "\",\"versionId\":\"" << jsonEscape(identity.versionId)
        << "\",\"treeId\":\"" << jsonEscape(identity.treeId) << "\",\"invocationId\":\""
        << (execution ? jsonEscape(identity.invocationId) : "")
        << "\",\"peerNodeId\":\"" << (execution || identity.forwarded ? jsonEscape(identity.peerNodeId) : "")
        << "\",\"forwarded\":" << (identity.forwarded ? "true" : "false");
    if (execution)
      out << ",\"processId\":\"" << jsonEscape(processId) << "\",\"processGeneration\":" << generation;
    if (ended == nullptr) {
      const auto handshakeMs = execution ? identity.handshakeMs : identity.ingressHandshakeMs.value_or(identity.handshakeMs);
      out << ",\"protocol\":\"" << jsonEscape(identity.protocol) << "\",\"handshakeMs\":" << handshakeMs;
    } else {
      const auto& e = *ended;
      out << ",\"direction\":\"" << e.direction << "\",\"code\":" << e.code << ",\"reason\":\"" << jsonEscape(cleanReason(reason))
          << "\",\"cause\":\"" << e.cause << "\",\"messages\":{\"toWorker\":" << e.toWorker
          << ",\"toClient\":" << e.toClient << "},\"durationMs\":" << durationMs;
    }
    out << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}";
    std::cout << out.str() << std::endl;
  }
private:
  void log(const char* event, WebSocketRegistry::Role loggedRole) const {
    if (std::string_view(event) == "open") {
      logConnection(loggedRole, identity, tenant, processId, generation);
    } else {
      const auto e = ended(loggedRole);
      const auto& reason = ordinaryCloseResult ? ordinaryCloseResult->second :
          direction == "client" && outerClosed ? firstReason : outerWriter.hasClosed() ? outerWriter.sentReason() : std::string();
      logConnection(loggedRole, identity, tenant, processId, generation, &e, reason, monotonicTimeMs() - startedAt);
    }
  }
  WebSocketRegistry& registry;
  kj::Timer& timer;
  Identity identity;
  Hooks hooks;
  coworkerd::DurableLogPort* durableLog = nullptr;
  coworkerd::DurableLog::ObjectIdentity durableObject;
  uint64_t durableGeneration = 0, verifiedTerm = 0;
  kj::Own<void> objectHold;  // of the connection, while a process serves it
  kj::Own<kj::WebSocket> outer, inner;
  std::unique_ptr<coworkerd::OrdinaryWebSocketTransport> ordinaryTransport;
  std::optional<std::pair<uint16_t, std::string>> ordinaryCloseResult;
  std::unique_ptr<HandoffRead> handoffRead, peerHandoffRead;
  kj::Canceler ordinaryHandoffReads;
  kj::Maybe<kj::ForkedPromise<void>> peerResume;
  std::shared_ptr<coworkerd::WebSocketFrameTransfer> peerInput;
  coworkerd::WebSocketHandoffProgress handoffProgress;
  // Queued write guards release both of these when the writer is destroyed.
  kj::Maybe<kj::Promise<void>> parkWriteTimeout;
  Writer outerWriter;
  std::optional<Writer> innerWriter;
  std::optional<ManagedSocket> managed;
  std::shared_ptr<ParkedTree> parkedState;
  uint32_t managedFacet = 0, managedDatabase = 0;
  ManagedSocket::Owner managedOwner{};
  DurableSocketDispatch dispatchManaged;
  std::shared_ptr<ManagedInput> managedInput;
  kj::Own<void> acceptingReservation;
  kj::Maybe<rpc::ManagedSocketOutput::Client> acceptingInput;
  std::optional<PeerSocketHandoffOffer> peerHandoffOffer;
  kj::PromiseFulfillerPair<void> attached = kj::newPromiseAndFulfiller<void>();
  std::string socketDefinition;
  std::optional<VersionPin> managedPin;
  kj::Canceler managedCommands;
  struct Errors final: public kj::TaskSet::ErrorHandler { void taskFailed(kj::Exception&&) override {} } errors;
  kj::TaskSet tasks{errors};
  static kj::ForkedPromise<void> fulfilledBy(kj::Own<kj::PromiseFulfiller<void>>& fulfiller) {
    auto paf = kj::newPromiseAndFulfiller<void>();
    fulfiller = kj::mv(paf.fulfiller);
    return paf.promise.fork();
  }
  kj::Own<kj::PromiseFulfiller<void>> endFulfiller, innerDoneFulfiller;
  kj::ForkedPromise<void> end = fulfilledBy(endFulfiller), innerDone = fulfilledBy(innerDoneFulfiller);
  kj::Promise<void> grace = nullptr;
  bool started = false, runEnded = false, closing = false, outerClosed = false, innerClosed = false, outerBroken = false,
      innerBroken = false, innerFailed = false, closeGraceExpired = false, handedOff = false;
  bool peerSpliced = false;
  bool registered = false;
  const bool tracked;
  // A parked home may adopt only during delivery. Its close reply can arrive later in the grace period.
  enum class SyntheticClose { NONE, DELIVERING, SETTLED };
  SyntheticClose syntheticClose = SyntheticClose::NONE;
  double startedAt = 0;
  uint64_t toWorker = 0, toClient = 0;
  // Who closed first (client, worker, node), with what; why the node ended it (drain, recovery, limit, peer-lost, ...);
  // the code a failed Worker side closed the ingress side with.
  std::string direction, cause, failure, firstReason;
  uint16_t firstCode = 0;
};

kj::Promise<void> PeerSocketHandoffTransport::releaseHttp(ReleaseHttpContext context) {
  if (const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR")) {
    const auto gate = fs::path(test) / "hold-socket-handoff-release";
    std::error_code error;
    if (fs::exists(gate, error)) {
      std::cout << "[websocket-test] peer HTTP release held" << std::endl;
      co_await timer.timeoutAfter(SOCKET_HANDOFF_OFFER_LIFETIME, waitForSocketTestGate(timer, gate));
    }
  }
  auto* relay = static_cast<WebSocketRelay*>(registry.managedSocket(socket));
  context.getResults().setAccepted(relay != nullptr && relay->releasePeerHandoffHttp(nodeEpoch, generation));
}

}  // namespace
