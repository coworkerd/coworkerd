#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/server-core.h"
#include "serving/rejection.h"
#include "serving/admission-http.h"
#include "serving/peer-forwarder.h"
#include "serving/peer-server.h"
#include "serving/binding-dispatch.h"
#include "serving/durable-dispatch.h"
#include "serving/binding-service.h"
#include "serving/ingress-policy.h"

#include "caller-lease.h"
#include "invocation-contract.h"
#include "forwarding-loop.h"
#include "rpc-error.h"
#include "coworkerd.capnp.h"
#include "native-resource-plan.h"
#include "durable-log-port.h"
#include "deployment.h"
#include "process-pool.h"
#include "egress.h"
#include "peer-auth.h"
#include "peer-execution.h"
#include "peer-liveness.h"
#include "peer-purpose-router.h"
#include "peer-session-budget.h"
#include "request-lease.h"
#include "tenancy.h"
#include "execution-grant-handoff.h"
#include "ingress-execution-control.h"
#include "peer-caller-lease.h"
#include "selected-ingress.h"

#include <capnp/compat/http-over-capnp.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/string.h>

#include <cstdlib>
#include <fcntl.h>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

class PeerSessionFenceServer final: public rpc::PeerSessionFence::Server {
public:
  PeerSessionFenceServer(coworkerd::PeerAuth& peerAuth, std::string keyTag, kj::ForkedPromise<void> retired)
      : peerAuth(peerAuth), keyTag(std::move(keyTag)), retired(kj::mv(retired)) {}
  kj::Promise<void> waitRetired(WaitRetiredContext) override {
    co_await retired.addBranch();
    peerAuth.sessionRetired(keyTag);
  }
private:
  coworkerd::PeerAuth& peerAuth;
  std::string keyTag;
  kj::ForkedPromise<void> retired;
};

class PeerExecutionControlServer final: public rpc::PeerExecutionControl::Server {
public:
  PeerExecutionControlServer(ServerCore& server, const kj::HttpHeaderTable& headers,
      capnp::HttpOverCapnpFactory& factory, std::shared_ptr<AdmissionSlot> slot,
      std::string treeId, std::string parentInvocationId, std::string targetKey, bool ingressRoot,
      std::unique_ptr<coworkerd::NativeExecutionByteCredit> memory)
      : memory(std::move(memory)), server(server), headers(headers), factory(factory),
        slot(std::move(slot)), treeId(std::move(treeId)),
        parentInvocationId(std::move(parentInvocationId)), targetKey(std::move(targetKey)),
        ingressRoot(ingressRoot) {}

  ~PeerExecutionControlServer() noexcept(false) {
    server.drainExecutionReports();
  }

  kj::Promise<void> finishHttp(FinishHttpContext) override {
    server.drainExecutionReports();
    slot.reset();
    return kj::READY_NOW;
  }

  kj::Promise<void> cancelBeforeOpen(CancelBeforeOpenContext context) override {
    auto currentSlot = std::move(slot);
    if (currentSlot) {
      currentSlot->notExecuted = true;
      currentSlot->rejectionCode = "LEASE_EXPIRED";
      currentSlot->rejectionReason = "the direct caller is gone";
      currentSlot->decide(false);
    }
    server.drainExecutionReports();
    server.rejectExpiredLease("the direct caller is gone");
    auto refusal = server.refusal("LEASE_EXPIRED", "the direct caller is gone", 410, ingressRoot);
    server.observeRefusal(refusal, ingressRoot ? "peerIngress" : "peerBinding");
    std::cout << "[refusal] {\"treeId\":\"" << treeId << "\",\"parentInvocationId\":\""
              << parentInvocationId << "\",\"target\":\"" << targetKey
              << "\",\"source\":\"" << (ingressRoot ? "peerIngress" : "peerBinding")
              << "\",\"nodeId\":\"" << server.placementConfig().serverId << "\",\"observedAtUnixMs\":"
              << wallTimeMsForTest() << ",\"failure\":" << refusal.json() << "}" << std::endl;
    writeRejection(context.getResults().initRejection(), refusal);
    return kj::READY_NOW;
  }

  kj::Promise<void> watchExit(WatchExitContext) override {
    KJ_REQUIRE(!watchStarted && slot != nullptr, "peer execution exit watch already consumed");
    watchStarted = true;
    return slot->process->onExit();
  }

  kj::Promise<void> openFailure(OpenFailureContext context) override {
    auto currentSlot = slot;
    KJ_REQUIRE(currentSlot != nullptr, "peer execution slot already finished");
    server.drainExecutionReports();
    auto input = context.getParams();
    auto error = coworkerd::tagRpcError(
        kj::Exception(failureType(input.getType()), __FILE__, __LINE__, kj::str(boundedDetail(input.getDetail()).c_str())),
        boundedCode(input.getCode()).c_str());
    try { co_await currentSlot->process->rejectAfterCrash(error.clone()); }
    catch (const kj::Exception&) {}
    server.drainExecutionReports();
    auto refusal = server.ordinaryOpenFailure(*currentSlot, error);
    server.observeRefusal(refusal, ingressRoot ? "peerIngress" : "peerBinding");
    std::cout << "[refusal] {\"treeId\":\"" << treeId << "\",\"parentInvocationId\":\""
              << parentInvocationId << "\",\"target\":\"" << targetKey
              << "\",\"source\":\"" << (ingressRoot ? "peerIngress" : "peerBinding")
              << "\",\"nodeId\":\"" << server.placementConfig().serverId << "\",\"observedAtUnixMs\":"
              << wallTimeMsForTest() << ",\"failure\":" << refusal.json() << "}" << std::endl;
    writeRejection(context.getResults().initRejection(), refusal);
  }

  kj::Promise<void> runtimeFailure(RuntimeFailureContext context) override {
    auto currentSlot = slot;
    KJ_REQUIRE(currentSlot != nullptr, "peer execution slot already finished");
    server.drainExecutionReports();
    auto input = context.getParams();
    const auto status = input.getResponseStatus();
    KJ_REQUIRE(status == 0 || (status >= 100 && status <= 599), "invalid peer response status");
    auto detail = boundedDetail(input.getDetail());
    auto error = coworkerd::tagRpcError(
        kj::Exception(failureType(input.getType()), __FILE__, __LINE__, kj::str(detail.c_str())),
        boundedCode(input.getCode()).c_str());
    try { co_await currentSlot->process->rejectAfterCrash(error.clone()); }
    catch (const kj::Exception&) {}
    server.drainExecutionReports();
    auto code = limitCode(*currentSlot);
    if (status != 0) {
      currentSlot->report(status, code);
      co_return;
    }
    auto result = executionFailureResponse(std::move(code), rpcFailureCode(error), detail,
        currentSlot->threadedSql, currentSlot->outboundPolicy);
    currentSlot->report(result.status, result.code);
    context.getResults().setHttp(factory.kjToCapnp(kj::heap<LeaseRejectionHttpService>(
        headers, result.status, statusText(result.status), rejectionJson(result.code, result.reason, 0))));
  }

private:
  static kj::Exception::Type failureType(rpc::IngressExecutionControl::FailureType type) {
    switch (type) {
      case rpc::IngressExecutionControl::FailureType::FAILED: return kj::Exception::Type::FAILED;
      case rpc::IngressExecutionControl::FailureType::OVERLOADED: return kj::Exception::Type::OVERLOADED;
      case rpc::IngressExecutionControl::FailureType::DISCONNECTED: return kj::Exception::Type::DISCONNECTED;
      case rpc::IngressExecutionControl::FailureType::UNIMPLEMENTED: return kj::Exception::Type::UNIMPLEMENTED;
    }
    KJ_FAIL_REQUIRE("unknown peer execution failure type");
  }
  static std::string boundedCode(kj::StringPtr code) {
    KJ_REQUIRE(code.size() <= 128, "peer failure code exceeds metadata limit");
    return std::string(code.cStr(), code.size());
  }
  static std::string boundedDetail(kj::StringPtr text) {
    if (text.size() > coworkerd::INGRESS_FAILURE_BYTES) return "execution failure detail exceeded metadata limit";
    return std::string(text.cStr(), text.size());
  }
  static std::string limitCode(const AdmissionSlot& currentSlot) {
    if (currentSlot.process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
    if (currentSlot.process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
    if (currentSlot.process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
    return {};
  }

  std::unique_ptr<coworkerd::NativeExecutionByteCredit> memory;
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  capnp::HttpOverCapnpFactory& factory;
  std::shared_ptr<AdmissionSlot> slot;
  std::string treeId, parentInvocationId, targetKey;
  bool ingressRoot = false;
  bool watchStarted = false;
};

class PeerControlServer final: public rpc::PeerControl::Server, public coworkerd::ShortObjectAdmission {
public:
  PeerControlServer(ServerCore& server, PeerForwarder& peerForwarder, DurableDispatch& durable,
      coworkerd::DurableLogPort& logPort, capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable, coworkerd::PeerAuth& peerAuth,
      kj::HttpService& managementService, std::shared_ptr<coworkerd::PeerInvocationMailbox> mailbox,
      std::shared_ptr<coworkerd::SelectedIngressMailbox> peerObjectMailbox,
      std::shared_ptr<coworkerd::PeerCallerLeaseControl> peerCallerLeases,
      std::shared_ptr<coworkerd::NativeExecutionByteBudget> memory)
      : server(server), peerForwarder(peerForwarder), durable(durable), logPort(logPort),
        factory(factory), headerTable(headerTable), peerAuth(peerAuth),
        managementService(managementService), mailbox(std::move(mailbox)),
        peerObjectMailbox(std::move(peerObjectMailbox)), peerCallerLeases(std::move(peerCallerLeases)),
        memory(std::move(memory)) {}

  kj::Promise<void> signConnect(SignConnectContext context) override {
    auto params = context.getParams();
    kj::HttpHeaders headers(headerTable);
    auto challenge = peerAuth.signConnect(headers, params.getTargetServerId().cStr(), params.getCapabilities());
    auto results = context.getResults();
    results.setSigningGeneration(peerAuth.signingGeneration());
    auto outChallenge = results.initChallenge();
    outChallenge.setKeyTag(challenge.keyTag.c_str());
    outChallenge.setTarget(challenge.target.c_str());
    outChallenge.setNonce(challenge.nonce.c_str());
    std::vector<std::pair<std::string, std::string>> pairs;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      pairs.emplace_back(std::string(name.cStr(), name.size()), std::string(value.cStr(), value.size()));
    });
    auto list = results.initHeaders(pairs.size());
    for (size_t i = 0; i < pairs.size(); ++i) {
      list[i].setName(pairs[i].first.c_str());
      list[i].setValue(pairs[i].second.c_str());
    }
    return kj::READY_NOW;
  }

  kj::Promise<void> verifyConnectResponse(VerifyConnectResponseContext context) override {
    auto params = context.getParams();
    auto inChallenge = params.getChallenge();
    coworkerd::PeerAuth::ConnectChallenge challenge{
        inChallenge.getKeyTag().cStr(), inChallenge.getTarget().cStr(), inChallenge.getNonce().cStr()};
    kj::HttpHeaders headers(headerTable);
    for (auto header : params.getHeaders()) {
      headers.addPtrPtr(header.getName().cStr(), header.getValue().cStr());
    }
    const auto bits = peerAuth.verifyConnectCapabilities(
        headers, challenge, coworkerd::PeerAuth::ConnectDirection::RESPONSE);
    context.getResults().setCapabilities(bits);
    return kj::READY_NOW;
  }

  kj::Promise<void> authorizeConnect(AuthorizeConnectContext context) override {
    auto params = context.getParams();
    const auto host = params.getHost();
    KJ_REQUIRE(host == "coworkerd-peer", "invalid peer Cap'n Proto CONNECT host");
    kj::HttpHeaders headers(headerTable);
    for (auto header : params.getHeaders()) {
      headers.addPtrPtr(header.getName().cStr(), header.getValue().cStr());
    }
    auto verdict = peerAuth.verify(headers, "CONNECT", host);
    auto results = context.getResults();
    if (!verdict.refusal.empty()) {
      peerAuth.refused("peer", "CONNECT", verdict);
      results.setStatus(401);
      return kj::READY_NOW;
    }
    if (headerValue(headers, "x-coworkerd-peer-protocol") != "2") {
      results.setStatus(409);
      return kj::READY_NOW;
    }
    kj::HttpHeaders accepted(headerTable);
    accepted.addPtrPtr("X-Coworkerd-Tail-Owner", "1");
    accepted.addPtrPtr("X-Coworkerd-Peer-Protocol", "2");
    const auto local = peerForwarder.localPeerCapabilities();
    const auto remote = peerAuth.verifyConnectCapabilities(
        headers, verdict.connect, coworkerd::PeerAuth::ConnectDirection::REQUEST);
    peerAuth.addConnectCapabilities(accepted, verdict.connect, coworkerd::PeerAuth::ConnectDirection::RESPONSE, local);

    results.setStatus(200);
    results.setAuthenticated(!verdict.keyTag.empty());
    results.setCapabilities(local & remote);
    std::vector<std::pair<std::string, std::string>> pairs;
    accepted.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      pairs.emplace_back(std::string(name.cStr(), name.size()), std::string(value.cStr(), value.size()));
    });
    auto list = results.initResponseHeaders(pairs.size());
    for (size_t i = 0; i < pairs.size(); ++i) {
      list[i].setName(pairs[i].first.c_str());
      list[i].setValue(pairs[i].second.c_str());
    }
    if (!verdict.keyTag.empty()) {
      // Register the retirement watcher synchronously BEFORE replying so key
      // retirement while the handshake answer is in transit still closes the session.
      auto retired = peerAuth.retired(verdict.keyTag).fork();
      results.setFence(kj::heap<PeerSessionFenceServer>(peerAuth, verdict.keyTag, kj::mv(retired)));
    }
    return kj::READY_NOW;
  }

  kj::Promise<void> managementHttp(ManagementHttpContext context) override {
    context.getResults().setHttp(factory.kjToCapnp(
        kj::Own<kj::HttpService>(&managementService, kj::NullDisposer::instance)));
    return kj::READY_NOW;
  }

  kj::Promise<void> legacyPeer(LegacyPeerContext context) override {
    auto params = context.getParams();
    auto liveness = std::make_shared<coworkerd::PeerReceiveLiveness>(peerForwarder.livenessClock());
    context.getResults().setPeer(kj::heap<PeerBootstrap>(
        server, peerForwarder, durable, logPort, factory, headerTable,
        std::move(liveness), params.getAuthenticated(), params.getCapabilities()));
    return kj::READY_NOW;
  }

  kj::Promise<void> preparePeerObject(PreparePeerObjectContext context) override {
    auto params = context.getParams();
    KJ_REQUIRE(params.hasTransport(), "peer object preparation requires its transport");
    co_await prepareObject(params, context.initResults().initResult(), &context);
  }

  kj::Promise<void> admitShort(rpc::PeerControl::PreparePeerObjectParams::Reader params,
      rpc::InvocationOpenResult::Builder result) override {
    return prepareObject(params, result, nullptr);
  }

private:
  // The RPC context or the local mailbox owner keeps both messages alive.
  // Claim the ticket exactly once, including when the result needs a fallback.
  kj::Promise<void> prepareObject(rpc::PeerControl::PreparePeerObjectParams::Reader params,
      rpc::InvocationOpenResult::Builder result, PreparePeerObjectContext* original) {
    auto selected = peerObjectMailbox->take(params.getTicket());
    KJ_REQUIRE(selected != nullptr && selected->grantReturn && selected->grantReturn->isWaiting(),
        "peer object preparation cancelled before admission");
    rpc::IngressExecutionTransport::Client transport = nullptr;
    if (original) {
      transport = params.getTransport();
    } else {
      using Delivery = coworkerd::SelectedIngressRequest::Delivery;
      auto remote = params.getInvocation();
      KJ_REQUIRE(!params.hasTransport() && params.hasInvocation() && params.totalSize().capCount == 0 &&
          params.getAuthenticated() && (params.getCapabilities() & coworkerd::PEER_SHORT_OBJECT) &&
          selected->objectReceiver && selected->callerLease && selected->callerLease->hasShortObject() &&
          (selected->peerDelivery == Delivery::GET || (selected->peerDelivery == Delivery::METHOD &&
              (params.getCapabilities() & coworkerd::PEER_JOINED_METHOD))) &&
          !remote.hasCallerLease() && !remote.hasSocketHandoff() && remote.getSocketHandoffNonce().size() == 0 &&
          remote.getAlarmAtUnixMs() == 0 && remote.getDatabase().size() == 0 &&
          remote.getPlatformDefinition().size() == 0, "invalid local short object preparation");
    }
    const bool hasCallerLease = selected->callerLease != nullptr || params.getInvocation().hasCallerLease();
    auto opener = coworkerd::newControlIngressAttemptOpener(kj::cp(transport), selected, factory, memory,
        hasCallerLease);
    std::shared_ptr<coworkerd::RequestLease> callerLease;
    if (selected->callerLease) {
      KJ_REQUIRE(peerCallerLeases != nullptr, "peer caller lease control is required");
      callerLease = peerCallerLeases->attach(selected->callerLease);
    }
    bool nativeOpened = false;
    auto localOpen = [&](ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot)
        -> kj::Promise<OpenEvent> {
      auto grant = server.releaseBindingExecution(preparation);
      if (!grant) {
        server.observePeerLegacyFallback();
        co_return server.startExecutionPreparation(kj::mv(preparation));
      }
      auto policy = kj::heap<LocalBindingExecutionPolicy>(server, headerTable, slot, slot->process->workerId, selected->attempts);
      kj::Maybe<kj::Exception> failure;
      try { co_await opener->open({std::move(*grant), kj::mv(policy)}); }
      catch (const kj::Exception& error) { failure = error.clone(); }
      server.drainExecutionReports();
      KJ_IF_SOME(error, failure) {
        try { co_await slot->process->rejectAfterCrash(error.clone()); }
        catch (const kj::Exception&) {}
        server.drainExecutionReports();
        if (slot->process->preExecutionRefusal != coworkerd::PreExecutionRefusal::NONE)
          co_return OpenEvent{nullptr, kj::READY_NOW, slot->process->preExecutionRefusal};
        co_return co_await kj::Promise<OpenEvent>(error.clone());
      }
      nativeOpened = true;
      server.observePeerObjectGrant(selected->peerDelivery);
      co_return OpenEvent{nullptr, kj::READY_NOW};
    };
    // A caller starting a new tree need not be retained by receivePeerObject.
    // Keep the mirror attached until CONTROL decides on its first operation.
    auto admissionLease = selected->callerLease && selected->callerLease->hasShortObject()
        ? callerLease : nullptr;
    const auto deadline = params.getReceivedAtMonotonicMs() + params.getInvocation().getRemainingMs();
    auto received = co_await receivePeerObject(server, durable, params.getInvocation(),
        params.getReceivedAtMonotonicMs(), params.getAuthenticated(), params.getCapabilities(),
        {params.getCallerClosing(), params.getCallerAbandoned(), params.getCallerDeadlineNanos()},
        localOpen, std::move(callerLease));
    if (original) original->releaseParams();
    if (received.refusal) {
      writeRefusal(result, *received.refusal);
      co_return;
    }
    if (admissionLease) {
      using Delivery = coworkerd::SelectedIngressRequest::Delivery;
      KJ_REQUIRE(selected->peerDelivery == Delivery::GET || selected->peerDelivery == Delivery::METHOD,
          "short admission requires a complete operation");
      KJ_REQUIRE(selected->grantReturn->isWaiting(), "peer object preparation cancelled during admission");
      // The source clock can have advanced since CONTROL last polled.
      if (deadline <= monotonicTimeMs() || admissionLease->remainingMs() == 0 ||
          !selected->callerLease->admitShortObject(kj::systemPreciseMonotonicClock().now())) {
        kj::throwFatalException(coworkerd::tagRpcError(KJ_EXCEPTION(FAILED,
            "jsg.Error: LEASE_EXPIRED: the peer object dispatcher expired before use"), "LEASE_EXPIRED"));
      }
      // The receipt must not wait for cold start. From here on failures
      // are execution outcomes, never a peer refusal proving non-execution.
      admissionLease.reset();
    } else {
      // A returned dispatcher, unjoined method or unmirrored caller still
      // needs the receiving loop to open the gate on its first operation.
      co_await transport.awaitObjectDispatchRequest().send();
    }
    auto opened = co_await received.open();
    if (nativeOpened) result.setAccepted(nullptr);
    else result.setAccepted(kj::heap<DeferredObjectDispatcher>(kj::mv(opened)));
  }

public:
  kj::Promise<void> preparePeerInvocation(PreparePeerInvocationContext context) override {
    using Outcome = rpc::PeerControl::PeerPreparationOutcome;
    auto req = mailbox->take(context.getParams().getTicket());
    KJ_REQUIRE(req != nullptr, "peer invocation request cancelled or already consumed");
    auto results = context.getResults();

    auto pins = std::make_shared<VersionPins>();
    KJ_REQUIRE(!req->pins.empty() && req->pins.size() <= coworkerd::MAX_DEPLOYMENT_CLOSURE,
        "invalid remote version pin count");
    for (const auto& value : req->pins) {
      KJ_REQUIRE(coworkerd::workerFullName(value.workerId) && safeName(value.versionId) &&
          validSha256(value.contentHash) && validSha256(value.definitionHash), "invalid remote version pin");
      KJ_REQUIRE(pins->emplace(value.workerId, value).second, "duplicate remote version pin");
    }
    RemoteInvocationData invocation{
        req->workerId,
        req->versionId,
        req->contentHash,
        req->treeId,
        req->parentInvocationId,
        req->expiresAtMonotonicMs,
        req->depth,
        req->placementHops,
        req->alreadyPlaced,
        req->originServerId,
        req->callSequence,
        req->orderSequence,
        pins,
        req->definitionHash,
        req->ingressRoot,
        req->ingressServerId,
        req->entrypoint,
        {},
        req->preferIdle,
        {},
        req->webSocketUpgrade,
    };
    if (req->callerLease) {
      KJ_REQUIRE(peerCallerLeases != nullptr, "peer caller lease control is required");
      invocation.requestLease = peerCallerLeases->attach(req->callerLease);
    } else if (context.getParams().hasCallerLease()) {
      invocation.requestLease = watchCallerLease(server.clock(), context.getParams().getCallerLease(), req->callerLeaseState);
    }

    auto reject = [&](InvocationRejection refusal) {
      server.observeRefusal(refusal, req->ingressRoot ? "peerIngress" : "peerBinding");
      std::cout << "[refusal] {\"treeId\":\"" << req->treeId << "\",\"parentInvocationId\":\""
                << req->parentInvocationId << "\",\"target\":\"" << req->workerId << "@" << req->versionId
                << "\",\"source\":\"" << (req->ingressRoot ? "peerIngress" : "peerBinding")
                << "\",\"nodeId\":\"" << server.placementConfig().serverId << "\",\"observedAtUnixMs\":"
                << wallTimeMsForTest() << ",\"failure\":" << refusal.json() << "}" << std::endl;
      results.setOutcome(Outcome::REJECTED);
      writeRejection(results.initRejection(), refusal);
    };

    auto admitted = co_await admitRemoteInvocation(
        server, invocation, req->destinationEpoch, req->remainingMs, /*handleRelayHere=*/false,
        [&]() { return !req->grantReturn.isWaiting() || requestLeaseEnded(invocation.requestLease); });
    if (admitted.outcome == RemoteInvocationAdmission::Outcome::REJECTED) {
      reject(*admitted.rejection);
      co_return;
    }
    if (admitted.outcome == RemoteInvocationAdmission::Outcome::NEEDS_RELAY) {
      server.observePeerLegacyFallback();
      results.setOutcome(Outcome::LEGACY);
      co_return;
    }

    auto slot = std::move(admitted.slot);
    auto credit = std::make_unique<coworkerd::NativeExecutionByteCredit>(
        memory, coworkerd::NativeExecutionBytes::INGRESS, sizeof(PeerExecutionControlServer) + sizeof(coworkerd::NativeExecutionByteCredit));
    if (!credit->isAcquired()) {
      server.observeRefusal(server.nodeResourceRefusal("node peer preparation memory", req->ingressRoot),
          req->ingressRoot ? "peerIngress" : "peerBinding");
      results.setOutcome(Outcome::CAPACITY);
      co_return;
    }
    std::optional<rpc::IngressExecutionControl::Client> socketControl;
    if (req->webSocketUpgrade) {
      KJ_REQUIRE(req->socketReports != nullptr, "peer WebSocket preparation has no report reservation");
      socketControl = coworkerd::newIngressExecutionControl(kj::heap<LocalIngressExecutionPolicy>(
          server, headerTable, slot, nullptr, admitted.version->key(), req->socketReports, req->socketOutput),
          factory, memory);
      if (!socketControl) {
        results.setOutcome(Outcome::CAPACITY);
        co_return;
      }
    }
    try {
      auto targetKey = admitted.version->key();
      auto prepared = server.prepareForwarded(std::move(admitted.version), req->treeId, req->parentInvocationId,
          req->depth, req->expiresAtMonotonicMs, req->callSequence, req->orderSequence,
          pins, slot, req->ingressRoot, req->ingressServerId, admitted.check, invocation.requestLease, true);
      auto grant = server.releasePeerExecution(prepared);
      if (!grant) {
        // Non-transferable preparations stay on CONTROL via legacyPeer with the
        // caller's real CallerLease capability; dropping `prepared` discards its
        // untracked reservation cleanly before returning LEGACY.
        server.observePeerLegacyFallback();
        results.setOutcome(Outcome::LEGACY);
        co_return;
      }
      if (req->webSocketUpgrade) server.markSocketHandoffParent(*slot);
      auto control = rpc::PeerExecutionControl::Client(kj::heap<PeerExecutionControlServer>(
          server, headerTable, factory, slot,
          req->treeId, req->parentInvocationId, std::move(targetKey), req->ingressRoot, std::move(credit)));
      const auto published = req->grantReturn.publish(std::move(*grant));
      if (published == coworkerd::ExecutionGrantHandoff::Published::ACCEPTED) {
        server.observePeerLoopGrant();
        results.setOutcome(Outcome::NATIVE_GRANT);
        results.setControl(kj::mv(control));
        if (socketControl) results.setSocketControl(kj::mv(*socketControl));
        co_return;
      }
      if (published == coworkerd::ExecutionGrantHandoff::Published::CANCELLED) {
        slot->notExecuted = true;
        slot->rejectionCode = "LEASE_EXPIRED";
        slot->rejectionReason = "the direct caller is gone";
        slot->decide(false);
      } else if (published == coworkerd::ExecutionGrantHandoff::Published::NO_MEMORY) {
        slot->notExecuted = true;
        slot->rejectionCode = "OVERLOADED";
        slot->rejectionReason = "node peer preparation memory";
        slot->decide(false);
      }
      grant.reset();
      server.drainExecutionReports();
      switch (published) {
        case coworkerd::ExecutionGrantHandoff::Published::ACCEPTED:
          KJ_UNREACHABLE;
        case coworkerd::ExecutionGrantHandoff::Published::NO_MEMORY:
          server.observeRefusal(server.nodeResourceRefusal("node peer preparation memory", req->ingressRoot),
              req->ingressRoot ? "peerIngress" : "peerBinding");
          results.setOutcome(Outcome::CAPACITY);
          co_return;
        case coworkerd::ExecutionGrantHandoff::Published::CANCELLED:
          server.rejectExpiredLease("the direct caller is gone");
          reject(server.refusal("LEASE_EXPIRED", "the direct caller is gone", 410, req->ingressRoot));
          co_return;
        case coworkerd::ExecutionGrantHandoff::Published::ALREADY_SETTLED:
          KJ_FAIL_REQUIRE("peer execution grant was already published or consumed");
      }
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
  coworkerd::PeerAuth& peerAuth;
  kj::HttpService& managementService;
  std::shared_ptr<coworkerd::PeerInvocationMailbox> mailbox;
  std::shared_ptr<coworkerd::SelectedIngressMailbox> peerObjectMailbox;
  std::shared_ptr<coworkerd::PeerCallerLeaseControl> peerCallerLeases;
  std::shared_ptr<coworkerd::NativeExecutionByteBudget> memory;
};

class ControlPeerConnectAdapter final: public kj::HttpService {
public:
  ControlPeerConnectAdapter(PeerRpcService& peerRpc, const kj::HttpHeaderTable& headerTable,
      std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> slot)
      : peerRpc(peerRpc), headerTable(headerTable), slot(std::move(slot)) {}
  kj::Promise<void> request(kj::HttpMethod, kj::StringPtr, const kj::HttpHeaders&,
      kj::AsyncInputStream&, Response& response) override {
    return response.sendError(404, "Cap'n Proto CONNECT required", headerTable);
  }
  kj::Promise<void> connect(kj::StringPtr host, const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection, ConnectResponse& response, kj::HttpConnectSettings settings) override {
    return peerRpc.connectWithSlot(host, headers, connection, response, settings, std::move(slot));
  }
private:
  PeerRpcService& peerRpc;
  const kj::HttpHeaderTable& headerTable;
  std::unique_ptr<coworkerd::PeerInboundSessionBudget::Slot> slot;
};

kj::Promise<void> serveControlPeerHandoff(kj::LowLevelAsyncIoProvider& provider, kj::HttpServer& peerServer,
    PeerRpcService& peerRpc, const kj::HttpHeaderTable& headerTable, coworkerd::PeerHandoffSocket handoff) {
  auto headerTableHold = std::move(handoff.headerTable);
  auto stream = provider.wrapSocketFd(kj::mv(handoff.fd));
  auto credit = std::move(handoff.socketCredit);
  auto slot = std::move(handoff.inboundSlot);
  auto factory = [&](kj::HttpServer::SuspendableRequest&) -> kj::Maybe<kj::Own<kj::HttpService>> {
    return kj::heap<ControlPeerConnectAdapter>(peerRpc, headerTable, std::move(slot));
  };
  co_await peerServer.listenHttpCleanDrain(*stream, kj::mv(factory), kj::mv(handoff.suspended));
}

kj::Promise<void> drainControlPeerInbox(kj::LowLevelAsyncIoProvider& provider, kj::HttpServer& peerServer,
    PeerRpcService& peerRpc, const kj::HttpHeaderTable& headerTable,
    coworkerd::PeerSocketInbox& inbox, kj::TaskSet& tasks) {
  for (;;) {
    auto next = co_await inbox.pop();
    KJ_IF_SOME(handoff, next) {
      tasks.add(serveControlPeerHandoff(provider, peerServer, peerRpc, headerTable, std::move(handoff))
          .catch_([](kj::Exception&&) {}));
    } else {
      co_return;
    }
  }
}

}  // namespace
