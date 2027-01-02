#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"
#include "serving/server-core.h"
#include "serving/rejection.h"
#include "serving/websocket-relay.h"
#include "serving/admission-http.h"
#include "serving/peer-forwarder.h"
#include "serving/peer-server.h"
#include "serving/binding-dispatch.h"
#include "serving/durable-dispatch.h"

#include "asset-layer.h"
#include "caller-lease.h"
#include "catalog/gateway-ingress.h"
#include "data/active-root.h"
#include "invocation-contract.h"
#include "websocket-handoff-progress.h"
#include "forwarding-loop.h"
#include "binding-rpc.h"
#include "binding-upgrade.h"
#include "rpc-clock.h"
#include "reasons.h"
#include "rpc-error.h"
#include "coworkerd.capnp.h"
#include "durable-log.h"
#include "durable-shards.h"
#include "parked-websocket.h"
#include "managed-websocket-delivery.h"
#include "deployment.h"
#include "process-pool.h"
#include "peer-execution.h"
#include "request-lease.h"
#include "tenancy.h"
#include "catalog/availability.h"
#include "execution-http-events.h"
#include "ingress-execution-control.h"
#include "managed-websocket-upload.h"
#include "selected-ingress.h"

#include <capnp/any.h>
#include <capnp/compat/http-over-capnp.h>
#include <capnp/compat/json.h>
#include <capnp/membrane.h>
#include <capnp/message.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/function.h>
#include <kj/memory.h>
#include <kj/refcount.h>
#include <kj/string.h>

#include <array>
#include <atomic>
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
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

namespace {

class BindingBootstrap;

// The native kernel opens this session to ask the node for a binding target over RPC.
class RpcSessionDispatcher final: public rpc::EventDispatcher::Server {
public:
  RpcSessionDispatcher(BindingBootstrap& bootstrap, NativeProps props): bootstrap(bootstrap), nativeProps(std::move(props)) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext) override {
    KJ_FAIL_REQUIRE("a JS RPC session carries no HTTP request");
  }
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override;

private:
  BindingBootstrap& bootstrap;
  NativeProps nativeProps;
};

// The top-level target of such a session: the one call made on it names the envelope and is answered with the
// target's own entrypoint, behind the call tree's lease. The session this object holds -- the caller's view of it and
// the one the executing node opened -- lasts exactly as long as this object, which the caller drops when it has let
// go of the entrypoint and everything reached through it.
class RpcBindTarget final: public rpc::JsRpcTarget::Server {
public:
  RpcBindTarget(BindingBootstrap& bootstrap, kj::Own<kj::PromiseFulfiller<void>> done, NativeProps props)
      : bootstrap(bootstrap), done(kj::mv(done)), nativeProps(std::move(props)) {}
  // Nothing was handed out: the session is over with this object. Once the bind answered, the capability's own
  // membrane holds the fulfiller instead, so the session lasts as long as the caller's capabilities.
  ~RpcBindTarget() noexcept(false) { if (done.get() != nullptr) done->fulfill(); }
  KJ_DISALLOW_COPY_AND_MOVE(RpcBindTarget);

  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    return {bind(interfaceId, methodId, kj::mv(context)), false, true};
  }

private:
  kj::Promise<void> bind(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context);
  BindingBootstrap& bootstrap;
  NativeProps nativeProps;
  kj::Own<kj::PromiseFulfiller<void>> done;
  bool used = false;
};

class DurableSocketControl final: public rpc::ThreadedSocketControl::Server {
public:
  DurableSocketControl(ServerCore& server, DurableDispatch& durable): server(server), durable(durable) {}

  kj::Promise<void> send(SendContext context) override {
    const auto params = context.getParams();
    const auto authority = params.getAuthority();
    const auto frame = params.getFrame();
    auto* relay = find(authority);
    KJ_REQUIRE(relay != nullptr && relay->managedAuthority(epoch(), authority, frame.isClose()),
        "stale Durable Object socket");
    auto output = server.webSockets().copyOutput(frame);
    context.releaseParams();
    KJ_IF_SOME(message, output) {
      co_await relay->managedSend(kj::mv(message));
    } else {
      relay->refuseManagedWrite();
      kj::throwRecoverableException(KJ_EXCEPTION(OVERLOADED, "WebSocket frame capacity"));
    }
  }

  kj::Promise<void> setAutoResponse(SetAutoResponseContext context) override {
    const auto params = context.getParams();
    const auto authority = params.getAuthority();
    auto* relay = find(authority);
    std::optional<std::pair<std::string, std::string>> response;
    if (params.getEnabled()) {
      const auto request = params.getRequest();
      const auto reply = params.getResponse();
      KJ_REQUIRE(request.size() <= 2048 && reply.size() <= 2048);
      response.emplace(std::string(request.begin(), request.size()), std::string(reply.begin(), reply.size()));
    }
    context.getResults().setAccepted(relay != nullptr &&
        relay->configureManaged(epoch(), authority, std::move(response)));
    return kj::READY_NOW;
  }

  kj::Promise<void> park(ParkContext context) override {
    struct Socket {
      WebSocketRelay* relay;
      WebSocketRelay::ManagedSocket::Snapshot snapshot;
    };
    const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR");
    if (test != nullptr) {
      co_await waitForSocketTestGate(server.clock(), fs::path(test) / "hold-socket-park");
    }
    const auto params = context.getParams();
    const auto open = params.getOpen();
    const auto current = co_await durable.authorizeSocketOpen(open);
    const auto attempt = params.getAttempt();
    if (!current || attempt == 0) co_return;
    auto& park = current->authority.transitions->park;
    if (attempt <= park.attempt) {
      context.getResults().setAccepted(park.attempt == attempt && park.accepted);
      co_return;
    }
    std::vector<Socket> prepared;
    std::set<WebSocketRelay*> unique;
    const auto facets = params.getFacets();
    KJ_REQUIRE(facets.size() <= UINT16_MAX);
    uint64_t startWords = 0;
    for (const auto facet : facets) {
      const auto size = facet.totalSize();
      KJ_REQUIRE(size.capCount == 0 && size.wordCount <= rpc::THREADED_SOCKET_FACET_MAX_WORDS &&
          size.wordCount <= rpc::THREADED_SOCKET_TREE_MAX_WORDS - startWords,
          "WebSocket facet startup options exceed the park limit");
      startWords += size.wordCount;
    }
    std::shared_ptr<WebSocketRelay::ParkedTree> starts;
    if (facets.size() != 0 || params.hasRootName()) {
      starts = std::make_shared<WebSocketRelay::ParkedTree>();
      if (params.hasRootName()) starts->rootName = coworkerd::checkedDurableObjectName(
          current->object.namespaceId, current->object.objectId, params.getRootName());
      starts->message.setRoot(facets);
      for (auto facet : starts->message.getRoot<capnp::List<rpc::ThreadedSocketFacet>>().asReader()) {
        const auto id = facet.getId();
        KJ_REQUIRE(id > 0 && id <= UINT16_MAX && facet.getParent() < id);
        KJ_REQUIRE(starts->byId.emplace(id, facet).second);
      }
      for (const auto& [_, facet] : starts->byId) {
        KJ_REQUIRE(facet.getParent() == 0 || starts->byId.contains(facet.getParent()));
      }
    }
    bool eligible = true;
    for (const auto entry : params.getSockets()) {
      auto* relay = find(entry.getAuthority());
      // A closed node transport no longer needs a snapshot. A live relay
      // with an outstanding application frame keeps the whole home active.
      if (!relay) continue;
      KJ_REQUIRE(relay->facetId() == entry.getFacetId());
      KJ_REQUIRE(relay->facetId() == 0 || (starts && starts->byId.contains(relay->facetId())));
      if (!unique.insert(relay).second || !relay->canPark(current->object, open.getGeneration(), entry.getLastFrame())) {
        eligible = false;
        continue;
      }
      const auto tags = entry.getTags();
      const auto attachment = entry.getAttachment();
      KJ_REQUIRE(tags.size() <= 10 && attachment.size() <= 16 * 1024);
      WebSocketRelay::ManagedSocket::Snapshot snapshot;
      for (const auto tag : tags) {
        KJ_REQUIRE(tag.size() <= 256);
        snapshot.tags.emplace_back(tag.begin(), tag.size());
      }
      if (entry.getHasAttachment())
        snapshot.attachment.emplace(reinterpret_cast<const char*>(attachment.begin()), attachment.size());
      snapshot.lastFrame = entry.getLastFrame();
      snapshot.closedOutgoing = entry.getClosedOutgoing();
      prepared.push_back({relay, std::move(snapshot)});
    }
    if (!eligible) co_return;
    current->authority.transitions->parkedOpen.store(open.getWalOpenId(), std::memory_order_release);
    // A root socket can be the only survivor. All relays share the same tree.
    for (auto& entry : prepared) {
      entry.relay->park(open.getGeneration(), std::move(entry.snapshot), starts);
    }
    park = {attempt, true};
    if (test != nullptr) co_await waitForSocketTestGate(server.clock(), fs::path(test) / "hold-socket-park-reply");
    context.getResults().setAccepted(true);
    co_return;
  }

  kj::Promise<void> resolvePark(ResolveParkContext context) override {
    const auto params = context.getParams();
    const auto current = co_await durable.authorizeSocketOpen(params.getOpen());
    const auto attempt = params.getAttempt();
    if (current && attempt != 0) {
      // A timed-out RPC can still be outstanding. Either report its commit or
      // fence it here before the actor accepts another event.
      auto& park = current->authority.transitions->park;
      if (park.attempt < attempt) park = {attempt, false};
      context.getResults().setAccepted(park.attempt == attempt && park.accepted);
    }
  }

  kj::Promise<void> closeAborted(CloseAbortedContext context) override {
    const auto params = context.getParams();
    if (const auto current = co_await durable.authorizeSocketOpen(params.getOpen())) {
      for (const auto id : params.getSocketIds()) {
        auto* relay = find(id);
        if (relay && relay->facetId() != 0 && relay->belongsTo(current->object)) {
          relay->goAway("facet-aborted");
        }
      }
    }
  }

  kj::Promise<void> adopt(AdoptContext context) override {
    const auto params = context.getParams();
    const bool resolving = params.getResolveOnly();
    const auto* test = std::getenv("COWORKERD_DO_TEST_LIFECYCLE_DIR");
    if (!resolving && test != nullptr) {
      co_await waitForSocketTestGate(server.clock(), fs::path(test) / "hold-socket-adopt");
    }
    const auto open = params.getOpen();
    const auto current = co_await durable.authorizeSocketOpen(open);
    const auto attempt = params.getAttempt();
    if (!current || attempt == 0) co_return;
    auto& adoption = current->authority.transitions->adopt;
    if (resolving && adoption.attempt < attempt) adoption = {attempt, false};
    if (adoption.attempt > attempt || (adoption.attempt == attempt && !adoption.accepted)) co_return;
    const auto invocation = open.getInvocationId();
    KJ_REQUIRE(invocation.size() > 0 && invocation.size() <= 255);
    const WebSocketRelay::ManagedSocket::Home home{invocation.cStr(), open.getGeneration()};
    std::vector<std::pair<WebSocketRelay*, const WebSocketRelay::ManagedSocket::Snapshot*>> selected;
    std::map<uint32_t, rpc::ThreadedSocketFacet::Reader> facets;
    const std::string* rootName = nullptr;
    for (auto* candidate : server.webSockets().managedObject(current->object.namespaceId, current->object.objectId)) {
      auto* relay = static_cast<WebSocketRelay*>(candidate);
      if (const auto* snapshot = relay->adoptable(current->object, home)) {
        selected.emplace_back(relay, snapshot);
        const auto* starts = relay->parkedTree();
        if (starts && starts->rootName) rootName = &*starts->rootName;
        for (auto facetId = relay->facetId(); facetId != 0;) {
          KJ_ASSERT(starts != nullptr);
          const auto facet = starts->byId.at(facetId);
          if (!facets.emplace(facetId, facet).second) break;
          facetId = facet.getParent();
        }
      } else if (relay->belongsTo(current->object)) {
        // This root is a successor. A connection left attached without
        // parking lost its previous actor and cannot be adopted.
        relay->goAway("home-closed");
      }
    }
    if (rootName) context.getResults().setRootName(kj::StringPtr(rootName->c_str(), rootName->size()));
    auto result = context.getResults().initSockets(selected.size());
    for (size_t i = 0; i < selected.size(); ++i) {
      const auto [relay, snapshot] = selected[i];
      auto out = result[i];
      out.setFacetId(relay->facetId());
      auto authority = out.initAuthority();
      const auto id = relay->managedId();
      authority.setSocketId(kj::str(kj::arrayPtr(id.begin(), id.size())));
      authority.setInvocationId(invocation);
      out.setLastFrame(snapshot->lastFrame);
      out.setClosedOutgoing(snapshot->closedOutgoing);
      auto tags = out.initTags(snapshot->tags.size());
      for (size_t j = 0; j < snapshot->tags.size(); ++j) {
        const auto& tag = snapshot->tags[j];
        tags.set(j, kj::str(kj::arrayPtr(tag.data(), tag.size())));
      }
      if (const auto& attachment = snapshot->attachment) {
        out.setHasAttachment(true);
        out.setAttachment(kj::arrayPtr(attachment->data(), attachment->size()).asBytes());
      }
      if (snapshot->autoResponseTime) out.setAutoResponseUnixMs(*snapshot->autoResponseTime);
      if (const auto& pair = relay->automaticResponse()) {
        out.setAutoResponseEnabled(true);
        out.setAutoRequest(kj::str(kj::arrayPtr(pair->first.data(), pair->first.size())));
        out.setAutoResponse(kj::str(kj::arrayPtr(pair->second.data(), pair->second.size())));
      }
    }
    auto facetList = context.getResults().initFacets(facets.size());
    size_t index = 0;
    for (const auto& [_, facet] : facets) facetList.setWithCaveats(index++, facet);
    for (const auto& [relay, _] : selected)
      relay->adopt(home, current->authority.process);
    adoption = {attempt, true};
    if (!resolving && test != nullptr)
      co_await waitForSocketTestGate(server.clock(), fs::path(test) / "hold-socket-adopt-reply");
    context.getResults().setAccepted(true);
    co_return;
  }

private:
  uint64_t epoch() const { return std::strtoull(server.epoch().c_str(), nullptr, 10); }
  WebSocketRelay* find(rpc::ThreadedSocketAuthority::Reader authority) const {
    return find(authority.getSocketId());
  }
  WebSocketRelay* find(kj::StringPtr id) const {
    return dynamic_cast<WebSocketRelay*>(server.webSockets().managedSocket({id.begin(), id.size()}));
  }
  ServerCore& server;
  DurableDispatch& durable;
};

// CONTROL policy for one local Binding candidate. No pointer to this state is
// carried by the grant or captured by a forwarding-loop callback.
class LocalBindingExecutionPolicy final: public coworkerd::IngressExecutionPolicy {
public:
  LocalBindingExecutionPolicy(ServerCore& server, const kj::HttpHeaderTable& headers,
      std::shared_ptr<AdmissionSlot> slot, std::string target,
      std::shared_ptr<coworkerd::IngressAttemptMailbox> attempts = {})
      : server(server), headers(headers), slot(std::move(slot)), target(std::move(target)), attempts(std::move(attempts)) {}
  void bindSocketOutput(rpc::ManagedSocketOutput::Client output) override {
    KJ_REQUIRE(attempts != nullptr && slot->durable && !slot->socketOutput.get());
    slot->socketOutput = kj::heap<coworkerd::ManagedSocketOutput>(attempts->socketOutput(), kj::mv(output));
  }
  ~LocalBindingExecutionPolicy() noexcept(false) {
    if (rpcStarted && !rpcReleased) server.observeRpcReleased();
  }
  kj::Own<kj::HttpService> handoffUpgrade(kj::Own<kj::HttpService> native) override {
    KJ_REQUIRE(!upgrade && !rpcStarted, "Binding execution already consumed");
    auto owner = std::make_shared<coworkerd::BindingUpgradeControl>(slot->process->executionClientState(),
        [slot = slot] { slot->finish(); });
    auto service = kj::heap<coworkerd::BindingUpgradeHttpService>(kj::heap<AdmissionHttpService>(
        kj::mv(native), slot, headers, std::nullopt, coworkerd::ExecutionHttpCallbacks{}), owner);
    owner->activate();
    server.takeBindingHttpOwnership(slot);
    upgrade = std::move(owner);
    return service;
  }
  void withdrawUpgrade() override {
    KJ_REQUIRE(upgrade != nullptr, "Binding upgrade was not handed off");
    upgrade->withdraw();
  }
  kj::Maybe<kj::Function<void()>> upgradeResponseComplete() override {
    if (slot->durable && !slot->threadedSql) {
      return kj::Function<void()>([slot = slot] { slot->markDurableResponseComplete(); });
    }
    return kj::none;
  }
  rpc::CallerLease::Client callerLease() override {
    return slot->requestLease ? rpc::CallerLease::Client(kj::heap<CallerLeaseServer>(slot->requestLease))
                              : rpc::CallerLease::Client(nullptr);
  }
  coworkerd::CallerLeaseSnapshot callerLeaseSnapshot() override {
    return slot->requestLease ? coworkerd::snapshotCallerLease(server.clock(), *slot->requestLease)
                              : coworkerd::CallerLeaseSnapshot{};
  }
  kj::Promise<void> watchExit() override {
    return slot->process->onExit().exclusiveJoin(server.whenLeaseExpires(slot->deadline, slot->requestLease))
        .catch_([this](kj::Exception&& error) -> kj::Promise<void> {
      ended = error.clone();
      if (rpcStarted && rpcFailureCode(error) == "LEASE_EXPIRED") server.observeRpcFailure("LEASE_EXPIRED");
      return kj::mv(error);
    });
  }
  void rpcEvent(coworkerd::ExecutionRpcEvent event, const std::string& code, uint64_t calls) override {
    using Event = coworkerd::ExecutionRpcEvent;
    if (event == Event::CALL || event == Event::RELEASED) {
      KJ_REQUIRE(rpcStarted && !rpcReleased && calls >= rpcCallsReported);
      server.observeRpcCall(slot->durable, calls - rpcCallsReported);
      rpcCallsReported = calls;
    }
    switch (event) {
      case Event::STARTED:
        KJ_REQUIRE(!rpcStarted && !rpcReleased, "RPC session was already started");
        KJ_IF_SOME(error, ended) { kj::throwFatalException(error.clone()); }
        rpcStarted = true; server.observeRpcSession(slot->durable); server.observeRpcProxied(); break;
      case Event::CALL:
        break;
      case Event::RELEASED:
        KJ_REQUIRE(rpcStarted && !rpcReleased); rpcReleased = true; server.observeRpcReleased(); break;
      case Event::FAILED:
        KJ_REQUIRE(rpcStarted); server.observeRpcFailure(code); break;
    }
  }
  void rpcFailure(const std::string& code, uint64_t count) override {
    KJ_REQUIRE(rpcStarted);
    server.observeRpcFailure(code, count);
  }
  kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure value) override {
    server.drainExecutionReports();
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    try { co_await slot->process->rejectAfterCrash(error.clone()); }
    catch (const kj::Exception&) {}
    server.drainExecutionReports();
    if (value.opening) {
      auto result = server.ordinaryOpenFailure(*slot, error);
      server.observeLocalRefusal(result, "localBinding");
      co_return coworkerd::IngressFailureResolution{kj::heap<LeaseRejectionHttpService>(
          headers, result.status, statusText(result.status), refusalBody(result, slot->deadline))};
    }
    auto code = limitCode();
    if (value.responseStatus != 0) {
      slot->report(value.responseStatus, code);
      co_return coworkerd::IngressFailureResolution{};
    }
    const auto detail = rpcFailureCode(error) == "LEASE_EXPIRED"
        ? "caller lease ended during execution" : value.detail;
    auto result = executionFailureResponse(std::move(code), rpcFailureCode(error), detail,
        slot->threadedSql, slot->outboundPolicy);
    slot->report(result.status, result.code);
    co_return coworkerd::IngressFailureResolution{kj::heap<LeaseRejectionHttpService>(
        headers, result.status, statusText(result.status), rejectionJson(result.code, result.reason, 0))};
  }
  void responseDone(int64_t, uint64_t) override {
    server.drainExecutionReports();
    if (slot->durable && !slot->threadedSql) slot->markDurableResponseComplete();
  }
  void lateFailure(coworkerd::IngressExecutionFailure value, uint64_t at) override {
    server.drainExecutionReports();
    if (value.responseStatus != 0) slot->report(value.responseStatus, limitCode());
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    server.lateBackendFailure(target, error, at);
  }
private:
  std::string limitCode() const {
    if (slot->process->processMemoryPressure()) return "PROCESS_MEMORY_PRESSURE";
    if (slot->process->memoryLimitExceeded()) return "MEMORY_LIMIT_EXCEEDED";
    if (slot->process->cpuLimitExceeded()) return "CPU_LIMIT_EXCEEDED";
    return {};
  }
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<AdmissionSlot> slot;
  std::string target;
  kj::Maybe<kj::Exception> ended;
  bool rpcStarted = false, rpcReleased = false;
  uint64_t rpcCallsReported = 0;
  std::shared_ptr<coworkerd::BindingUpgradeControl> upgrade;
  std::shared_ptr<coworkerd::IngressAttemptMailbox> attempts;
};

// A remote Binding owns no native admission slot on the caller's node.
class RemoteBindingExecutionPolicy final: public coworkerd::IngressExecutionPolicy {
public:
  RemoteBindingExecutionPolicy(ServerCore& server, const kj::HttpHeaderTable& headers,
      std::shared_ptr<coworkerd::RequestLease> caller, double deadline, std::string target, bool durable)
      : server(server), headers(headers), caller(std::move(caller)), deadline(deadline),
        target(std::move(target)), durable(durable) {}
  void setOffer(PeerForwarder::PeerOffer value) {
    handoff = std::move(value.attempt);
    receipt.emplace(kj::mv(value.receipt));
  }
  std::optional<rpc::PeerSocketHandoff::Client> takePeerReceipt() override {
    return std::exchange(receipt, std::nullopt);
  }
  coworkerd::OpenedAcceptingWebSocket openWebSocket(kj::StringPtr,
      rpc::IngressExecutionControl::AcceptingWebSocket::Client owner, std::string_view nonce) override {
    if (!handoff || handoff->loopBinding != kj::none || nonce != handoff->nonce ||
        !handoff->sessionIsCurrent() || monotonicTimeMs() >= handoff->expiresAt) return {"", false};
    handoff->loopBinding = kj::mv(owner);
    handoff->readiness.notify();
    return {"", true};
  }
  ~RemoteBindingExecutionPolicy() noexcept(false) override {
    if (rpcStarted && !rpcReleased) server.observeRpcReleased();
  }
  std::shared_ptr<coworkerd::RequestLease> objectCaller() override {
    return durable && !handoff ? caller : nullptr;
  }
  rpc::CallerLease::Client callerLease() override {
    return caller ? rpc::CallerLease::Client(kj::heap<CallerLeaseServer>(caller)) : rpc::CallerLease::Client(nullptr);
  }
  coworkerd::CallerLeaseSnapshot callerLeaseSnapshot() override {
    return caller ? coworkerd::snapshotCallerLease(server.clock(), *caller) : coworkerd::CallerLeaseSnapshot{};
  }
  kj::Promise<void> watchExit() override {
    return server.whenLeaseExpires(deadline, caller).exclusiveJoin(server.ingressCutoff());
  }
  void rpcEvent(coworkerd::ExecutionRpcEvent event, const std::string& code, uint64_t calls) override {
    using Event = coworkerd::ExecutionRpcEvent;
    if (event == Event::STARTED) {
      KJ_REQUIRE(!rpcStarted);
      rpcStarted = true;
      server.observeRpcSession(durable);
      server.observeRpcProxied();
    } else if (event == Event::FAILED) {
      server.observeRpcFailure(code);
    } else {
      KJ_REQUIRE(rpcStarted && !rpcReleased && calls >= reportedCalls);
      server.observeRpcCall(durable, calls - reportedCalls);
      reportedCalls = calls;
      if (event == Event::RELEASED) {
        rpcReleased = true;
        server.observeRpcReleased();
      }
    }
  }
  void rpcFailure(const std::string& code, uint64_t count) override { server.observeRpcFailure(code, count); }
  void responseDone(int64_t, uint64_t) override {}
  void lateFailure(coworkerd::IngressExecutionFailure value, uint64_t at) override {
    auto error = coworkerd::tagRpcError(
        kj::Exception(value.type, __FILE__, __LINE__, kj::str(value.detail.c_str())), value.code.c_str());
    server.lateBackendFailure(target, error, at);
  }
  kj::Promise<coworkerd::IngressFailureResolution> failure(coworkerd::IngressExecutionFailure value) override {
    if (value.responseStatus != 0) co_return coworkerd::IngressFailureResolution{};
    auto reason = "peer request result uncertain node=" + target + " detail=" + value.detail;
    std::cerr << "[server] RESULT_UNCERTAIN: " << cleanReason(reason) << std::endl;
    co_return coworkerd::IngressFailureResolution{kj::heap<LeaseRejectionHttpService>(
        headers, 503, statusText(503), rejectionJson("RESULT_UNCERTAIN", reason, deadline))};
  }
private:
  ServerCore& server;
  const kj::HttpHeaderTable& headers;
  std::shared_ptr<coworkerd::RequestLease> caller;
  double deadline;
  std::string target;
  bool durable;
  std::shared_ptr<PeerSocketHandoffAttempt> handoff;
  std::optional<rpc::PeerSocketHandoff::Client> receipt;
  bool rpcStarted = false, rpcReleased = false;
  uint64_t reportedCalls = 0;
};

class BindingBootstrap final: public rpc::ThreadedBootstrap::Server {
public:
  BindingBootstrap(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      DurableDispatch& durable,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable)
      : server(server),
        peerForwarder(peerForwarder),
        factory(factory),
        headerTable(headerTable),
        assets(server.assetLayer(headerTable)),
        dispatcher(server, peerForwarder, factory, headerTable),
        durable(durable) {}

  kj::Promise<OpenEvent> openOnOwner(coworkerd::IngressAttemptOpener& opener, bool& nativeOpened,
      ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot, std::string target,
      std::shared_ptr<coworkerd::IngressAttemptMailbox> attempts = {}) {
    auto grant = server.releaseBindingExecution(preparation);
    KJ_REQUIRE(grant.has_value(), "local execution requires an owned native grant");
    auto policy = kj::heap<LocalBindingExecutionPolicy>(server, headerTable, slot, target, std::move(attempts));
    kj::Maybe<kj::Exception> failure;
    try { co_await opener.open({std::move(*grant), kj::mv(policy)}); }
    catch (const kj::Exception& error) { failure = error.clone(); }
    server.drainExecutionReports();
    KJ_IF_SOME(error, failure) {
      try { co_await slot->process->rejectAfterCrash(error.clone()); }
      catch (const kj::Exception&) {}
      server.drainExecutionReports();
      if (slot->durable && slot->process->preExecutionRefusal != coworkerd::PreExecutionRefusal::NONE)
        co_return OpenEvent{nullptr, kj::READY_NOW, slot->process->preExecutionRefusal};
      co_return co_await kj::Promise<OpenEvent>(error.clone());
    }
    nativeOpened = true;
    co_return OpenEvent{nullptr, kj::READY_NOW};
  }

  kj::Promise<coworkerd::BindingPreparationOwner::SocketAdmission> prepareSocket(
      coworkerd::ManagedWebSocketDelivery frame, coworkerd::IngressAttemptOpener& opener) {
    using Admission = coworkerd::BindingPreparationOwner::SocketAdmission;
    if (server.perCallForTest() || server.usesDisposableDurableStorage()) co_return Admission{false, {}};
    bool opened = false;
    auto localOpen = [&](ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot) {
      KJ_REQUIRE(slot->durable && !slot->requestLease && !slot->threadedSql);
      auto target = slot->process->workerId + "@" + slot->process->versionId;
      return openOnOwner(opener, opened, kj::mv(preparation), std::move(slot), std::move(target));
    };
    kj::Own<WebSocketRelay::SocketDelivery> delivery;
    auto result = co_await prepareDurableSocket(durable, server, std::move(frame), localOpen, &delivery);
    if (result.refusal) {
      KJ_REQUIRE(!opened, "cannot refuse a socket frame after opening it");
      auto refusal = coworkerd::managedSocketRefusal(result.refusal->code);
      if (delivery.get()) delivery->complete(refusal);
      co_return Admission{false, std::move(refusal.terminalCode)};
    }
    KJ_REQUIRE(opened, "socket event did not reach its native owner");
    co_return Admission{true, {}, kj::mv(delivery)};
  }

  kj::Promise<rpc::EventDispatcher::Client> prepareBinding(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      std::shared_ptr<coworkerd::IngressAttemptOpener> opener, coworkerd::BindingPreparationOwner::FallbackProps fallbackProps) {
    KJ_REQUIRE(selected->binding.has_value() && selected->binding->size() <= 65536, "invalid owned Binding descriptor");
    capnp::MallocMessageBuilder message;
    auto descriptor = message.initRoot<rpc::BindingDescriptor>();
    capnp::JsonCodec json; json.setRejectUnknownFields(true);
    json.decode(kj::StringPtr(selected->binding->c_str()), descriptor);
    if (selected->bindingSocketObservation && selected->bindingSocketObservation->through.sequence) {
      server.applySocketBindingObservation(descriptor.getParentInvocationId().cStr(), *selected->bindingSocketObservation);
    }
    const auto target = std::string(descriptor.getWorkerId().cStr()) + "@" + descriptor.getVersionId().cStr();
    const auto startedAt = monotonicTimeMs();
    const double presented = descriptor.getExpiresAtMonotonicMs();
    const double rpcDeadline = selected->bindingRpc
        ? (presented > 0 ? presented : server.rootDeadline()) : 0;
    auto nativeOpened = std::make_shared<bool>(false);
    auto localOpen = [this, opener, nativeOpened, target, attempts = selected->attempts](
        ServerCore::RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot) {
      return openOnOwner(*opener, *nativeOpened, kj::mv(preparation), std::move(slot), target, attempts);
    };
    auto openPeer = [this, opener, nativeOpened](std::string node, coworkerd::RemotePeerAttempt attempt,
        std::shared_ptr<coworkerd::RequestLease> caller,
        std::optional<PeerForwarder::PeerOffer> offer = {}) -> kj::Promise<InvocationAttempt> {
      auto policy = kj::heap<RemoteBindingExecutionPolicy>(server, headerTable, std::move(caller),
          attempt.expiresAtMonotonicMs, node, attempt.object.has_value());
      if (offer) policy->setOffer(kj::mv(*offer));
      auto result = co_await peerForwarder.tryBindingOnLoop(*opener, std::move(node), std::move(attempt), kj::mv(policy));
      if (!result.failure) *nativeOpened = true;
      co_return result;
    };
    PeerForwarder::RemoteOpen remoteOpen;
    DurableDispatch::RemoteOpen remoteObjectOpen;
    if (opener->supportsPeerAttempts()) {
      remoteOpen = [openPeer](std::string node, RemoteInvocationData invocation) -> kj::Promise<InvocationAttempt> {
        co_return co_await openPeer(std::move(node), {
            .workerId = std::move(invocation.workerId),
            .versionId = std::move(invocation.versionId),
            .contentHash = std::move(invocation.contentHash),
            .definitionHash = std::move(invocation.definitionHash),
            .treeId = std::move(invocation.treeId),
            .parentInvocationId = std::move(invocation.parentInvocationId),
            .expiresAtMonotonicMs = invocation.expiresAtMonotonicMs,
            .depth = invocation.depth,
            .placementHops = invocation.placementHops,
            .alreadyPlaced = invocation.alreadyPlaced,
            .originServerId = std::move(invocation.originServerId),
            .callSequence = invocation.callSequence,
            .orderSequence = invocation.orderSequence,
            .pins = std::move(invocation.pins),
            .ingressRoot = false,
            .ingressServerId = std::move(invocation.ingressServerId),
            .entrypoint = std::move(invocation.entrypoint),
            .preferIdle = invocation.preferIdle,
        }, std::move(invocation.requestLease));
      };
      remoteObjectOpen = [this, openPeer](std::string node, ObjectInvocationData invocation, std::string address, double deadline,
                             const VersionDefinition& version) -> kj::Promise<InvocationAttempt> {
        auto offer = peerForwarder.offerPeerSocket(node, invocation, version);
        const auto& object = invocation.target;
        const auto& allocation = invocation.allocation;
        coworkerd::RemotePeerAttempt attempt{
            .targetAddress = std::move(address),
            .destinationEpoch = std::to_string(invocation.destinationEpoch),
            .workerId = std::move(invocation.workerId),
            .expiresAtMonotonicMs = deadline,
            .originServerId = server.placementConfig().serverId,
            .ingressRoot = false,
            .ingressServerId = server.placementConfig().serverId,
            .object = coworkerd::RemotePeerObject{
                object.namespaceId, object.objectId, object.className, object.database,
                std::move(invocation.callerNamespaceId), std::move(invocation.callerObjectId),
                object.platformClass && !object.isDatabase() ? object.platformClass->definition : std::string(),
                object.platformClass && !object.isDatabase() ? object.platformClass->name : std::string(),
                object.shard, invocation.expectedEpoch, object.hops, object.sqlDeadline, object.actorName},
        };
        if (allocation) {
          attempt.treeId = allocation->treeId;
          attempt.parentInvocationId = allocation->parentInvocationId;
          attempt.depth = allocation->depth;
          attempt.callSequence = allocation->callSequence;
          attempt.orderSequence = allocation->orderSequence;
          attempt.ingressServerId = allocation->ingressServerId;
          attempt.object->callerNamespaceId.clear();
          attempt.object->callerObjectId.clear();
        }
        if (offer) attempt.object->socketOffer = offer->attempt->loopOffer;
        co_return co_await openPeer(std::move(node), std::move(attempt),
            allocation ? allocation->requestLease : nullptr, kj::mv(offer));
      };
    }
    BindingDispatch::Dispatched result;
    auto assetHandoff = selected->bindingAsset;
    if (server.perCallForTest()) {
      auto props = co_await fallbackProps();
      co_await openBinding(descriptor.asReader(), pathTiming("binding"), result, !selected->bindingRpc,
          std::move(props), {}, {}, {}, {}, assetHandoff, nativeOpened, selected->bindingDebit.get());
    } else {
      co_await openBinding(descriptor.asReader(), pathTiming("binding"), result, !selected->bindingRpc, {}, std::move(localOpen),
          std::move(fallbackProps), std::move(remoteOpen), std::move(remoteObjectOpen), assetHandoff, nativeOpened, selected->bindingDebit.get());
    }
    if (selected->bindingRpc) {
      if (*nativeOpened) {
        recordRpcBinding(descriptor.asReader(), startedAt, rpcDeadline);
      } else {
        auto done = kj::newPromiseAndFulfiller<void>();
        auto target = co_await finishRpcTarget(descriptor.asReader(), std::move(result), kj::mv(done.fulfiller), startedAt, rpcDeadline);
        auto session = done.promise.then([] { return rpc::JsRpcSession::Client(nullptr); },
            [](kj::Exception&&) { return rpc::JsRpcSession::Client(nullptr); });
        co_return rpc::EventDispatcher::Client(kj::heap<coworkerd::binding_rpc::PreparedRpcDispatcher>(
            kj::mv(target), rpc::JsRpcSession::Client(kj::mv(session))));
      }
    }
    co_return kj::mv(result.dispatcher);
  }

  kj::Promise<void> socketControl(SocketControlContext context) override {
    context.getResults().setControl(kj::heap<DurableSocketControl>(server, durable));
    return kj::READY_NOW;
  }

  // A Binding call's own event: the descriptor the caller's runtime sent, decoded, then either a call to a Durable
  // Object of the Worker or a Service Binding call -- allocated in the caller's call tree, placed, dispatched. The
  // dispatcher goes to `out` exactly where the results used to take it, so that the `fetch` path and a JS RPC
  // session (jsRpcSession below) open an event in one and the same way. With `awaitReady` this promise waits for
  // the opened event, as `startEvent` always did; a session does not, because its answer is the target's own
  // capability and the open travels with it.
  kj::Promise<void> openBinding(rpc::BindingDescriptor::Reader descriptor, SharedPathTiming timing,
      BindingDispatch::Dispatched& out, bool awaitReady, NativeProps nativeProps = {},
      BindingDispatch::LocalOpen localOpen = {}, coworkerd::BindingPreparationOwner::FallbackProps fallbackProps = {},
      PeerForwarder::RemoteOpen remoteOpen = {}, DurableDispatch::RemoteOpen remoteObjectOpen = {},
      std::shared_ptr<coworkerd::BindingAssetHandoff> assetHandoff = {}, std::shared_ptr<bool> nativeOpened = {},
      const coworkerd::EnqueuedDebit* queued = nullptr) {
    // `context` below is this one, not the RPC call's: the body is what `startEvent` has always been, and it names
    // the dispatcher it chose in the one way it always has, so that the `fetch` path's behaviour is unchanged while a
    // method call opens its event through the very same code.
    struct Results {
      BindingDispatch::Dispatched& out;
      void setDispatcher(rpc::EventDispatcher::Client client) { out.dispatcher = kj::mv(client); }
    };
    struct Context {
      BindingDispatch::Dispatched& out;
      Results initResults(capnp::MessageSize = capnp::MessageSize{4, 1}) { return Results{out}; }
    } context{out};
    auto workerId = std::string(descriptor.getWorkerId().cStr());
    auto versionId = std::string(descriptor.getVersionId().cStr());
    auto contentHash = std::string(descriptor.getContentHash().cStr());
    auto entrypoint = std::string(descriptor.getEntrypoint().cStr());
    KJ_REQUIRE(entrypoint.empty() || safeName(entrypoint), "invalid Binding entrypoint");
    auto definitionHash = std::string(descriptor.getDefinitionHash().cStr());
    auto treeId = std::string(descriptor.getTreeId().cStr());
    auto parentInvocationId = std::string(descriptor.getParentInvocationId().cStr());
    auto callSequence = descriptor.getCallSequence();
    auto orderSequence = descriptor.getOrderSequence();
    auto expiresAtMonotonicMs = descriptor.getExpiresAtMonotonicMs();
    // An ASSETS Binding call names the calling version itself and allocates no child.
    const bool assetsCall = descriptor.getAssets();
    server.observeSequenceMapSize(descriptor.getSequenceMapSize());
    if (descriptor.hasDurableObject()) {
      // A call to a Durable Object of the calling Worker uses a namespace binding. From a stateless Worker a binding
      // call of its call tree, from an object (callerObjectId) a call of that object's.
      auto call = descriptor.getDurableObject();
      DurableDispatch::Request request;
      request.workerId = workerId;
      request.timing = timing;
      request.localOpen = std::move(localOpen);
      request.remoteOpen = std::move(remoteObjectOpen);
      request.target = {call.getNamespaceId().cStr(), call.getObjectId().cStr(), call.getClassName().cStr(), 0};
      // A d1_databases Binding's call: the database is the tenant's, and its class is the platform's own -- the
      // calling Worker's version declares nothing for it, so the dispatch takes its own path (databaseVersion).
      request.target.database = call.getDatabase().cStr();
      if (!request.target.database.empty()) {
        request.target.tenant = coworkerd::tenantOf(workerId);
        KJ_REQUIRE(coworkerd::apiName(request.target.database) &&
                request.target.className == coworkerd::DATABASE_CLASS_NAME,
            "invalid database call: the database's name or class");
        if (!server.catalogIngress()) {
          const auto* space = server.database(request.target.tenant, request.target.database);
          KJ_REQUIRE(space != nullptr && space->id == request.target.namespaceId,
              "invalid database call: the Binding names another namespace");
        }
      }
      const std::string callerNamespace = call.getCallerNamespaceId().cStr(), callerObject = call.getCallerObjectId().cStr();
      KJ_REQUIRE(coworkerd::workerFullName(workerId) && safeName(versionId) && validSha256(contentHash) && validSha256(definitionHash),
          "invalid Durable Object call: the calling version");
      KJ_REQUIRE(validSha256(request.target.namespaceId) && validSha256(request.target.objectId) &&
          coworkerd::environmentName(request.target.className), "invalid Durable Object call: namespace, object id or class");
      if (call.hasActorName()) request.target.actorName = coworkerd::checkedDurableObjectName(
          request.target.namespaceId, request.target.objectId, call.getActorName());
      KJ_REQUIRE(!assetsCall && entrypoint.empty(), "a Durable Object call names no entrypoint");
      try {
        if (!callerObject.empty()) {
          KJ_REQUIRE(validSha256(callerNamespace) && validSha256(callerObject), "invalid Durable Object call: the calling object");
          if (!request.target.isDatabase()) {
            request.target.hops = static_cast<uint16_t>(server.objectHops(callerNamespace + "/" + callerObject) + 1);
          }
          request.callerNamespaceId = callerNamespace;
          request.callerObjectId = callerObject;
        } else {
          KJ_REQUIRE(callerNamespace.empty(), "invalid Durable Object call: a caller namespace without an object");
        }
        const VersionPin caller{workerId, versionId, contentHash, definitionHash};
        const bool actor = !callerObject.empty();
        const bool namesEvent = !treeId.empty() || !parentInvocationId.empty();
        if (!actor || namesEvent) {
          KJ_REQUIRE(!treeId.empty() && safeName(treeId) && !parentInvocationId.empty() &&
              safeName(parentInvocationId) && expiresAtMonotonicMs > 0,
              "invalid Durable Object call: the caller's invocation");
        }
        if (actor) {
          // Use the same event the runtime selected for the debit, including
          // a newer request that took over the actor's outstanding work.
          request.allocation = server.allocateActorChild(treeId, parentInvocationId,
              expiresAtMonotonicMs, request.target.isDatabase(), caller, callerNamespace,
              request.eventSource, request.eventPins);
          expiresAtMonotonicMs = request.allocation ? request.allocation->expiresAtMonotonicMs : server.rootDeadline();
        } else {
          auto allocation = server.allocateChild(treeId, parentInvocationId, callSequence, orderSequence,
              expiresAtMonotonicMs, request.target.isDatabase() ? SubrequestKind::d1 : SubrequestKind::object, queued, &caller);
          expiresAtMonotonicMs = allocation.expiresAtMonotonicMs;
          allocation.timing = timing;
          request.allocation = std::move(allocation);
        }
        if (!server.perCallForTest() && (!actor || (request.source() && !request.target.isDatabase()))) {
          const auto& pins = request.allocation ? request.allocation->pins : request.eventPins;
          if (!pins || !(request.source()
              ? coworkerd::data::matchesObjectCaller(*request.source(), *pins, caller)
              : server.pinMatches(pins, caller))) {
            auto reason = "Durable Object call: the calling version disagrees with its lease's version pins";
            server.rejectPinMismatch(reason);
            server.observeLocalRefusal(server.refusal("VERSION_PIN_MISMATCH", reason, 409), "durableObject");
            context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
                "VERSION_PIN_MISMATCH", reason, expiresAtMonotonicMs));
            co_return;
          }
        }
      } catch (const kj::Exception& error) {
        std::string reason = error.getDescription().cStr();
        if (reason.find("D1 query budget exhausted") != std::string::npos) {
          auto detail = server.lastRejectionReason();
          server.observeLocalRefusal(server.refusal("D1_QUERY_BUDGET_EXHAUSTED", detail, 429), "durableObject");
          context.initResults().setDispatcher(makeD1BudgetRejection(factory, headerTable, "D1_QUERY_BUDGET_EXHAUSTED", detail));
          co_return;
        }
        const bool budget = reason.find("subrequest budget exhausted") != std::string::npos;
        const bool expired = reason.find("lease expired before execution") != std::string::npos;
        if (!budget && !expired) throw;
        auto detail = server.lastRejectionReason();
        if (detail.empty()) detail = reason;
        const char* code = budget ? "SUBREQUEST_BUDGET_EXHAUSTED" : "LEASE_EXPIRED";
        server.observeLocalRefusal(server.refusal(code, detail, budget ? 429 : 410), "durableObject");
        context.initResults().setDispatcher(budget && request.target.isDatabase()
            ? makeD1BudgetRejection(factory, headerTable, code, detail)
            : makeRejectionDispatcher(factory, headerTable, budget ? 429 : 410,
                budget ? "Too Many Requests" : "Gone", code, std::move(detail), expiresAtMonotonicMs));
        co_return;
      }
      auto dispatched = co_await durable.dispatch(std::move(request));
      context.initResults().setDispatcher(std::move(dispatched.dispatcher));
      if (awaitReady) co_return co_await std::move(dispatched.ready);
      out.ready = std::move(dispatched.ready);
      co_return;
    }
    KJ_REQUIRE(coworkerd::workerFullName(workerId), "invalid bound workerId");
    KJ_REQUIRE(safeName(versionId), "invalid bound versionId");
    KJ_REQUIRE(validSha256(contentHash), "invalid bound contentHash");
    KJ_REQUIRE(!treeId.empty(), "missing bound treeId");
    KJ_REQUIRE(safeName(treeId), "invalid bound treeId");
    KJ_REQUIRE(!parentInvocationId.empty(), "missing bound parent invocationId");
    KJ_REQUIRE(safeName(parentInvocationId), "invalid bound parent invocationId");
    KJ_REQUIRE(expiresAtMonotonicMs > 0, "missing bound lease deadline");
    if (server.requiresChildSequence() && !assetsCall) {
      KJ_REQUIRE(callSequence > 0, "missing bound call sequence");
      KJ_REQUIRE(orderSequence > 0, "missing bound order sequence");
    } else {
      KJ_REQUIRE(callSequence == 0, "unexpected bound call sequence");
      KJ_REQUIRE(orderSequence == 0, "unexpected bound order sequence");
    }
    pathMark(timing, "binding-descriptor");
    try {
      if (assetsCall) {
        KJ_REQUIRE(entrypoint.empty(), "an ASSETS Binding call names no entrypoint");
        auto pin = server.liveAssetPin(treeId, parentInvocationId,
            {workerId, versionId, contentHash, definitionHash}, expiresAtMonotonicMs);
        if (!pin) {
          auto reason = "ASSETS Binding version fields disagree with parent lease version pins";
          server.rejectPinMismatch(reason);
          server.observeLocalRefusal(server.refusal("VERSION_PIN_MISMATCH", reason, 409), "localBinding");
          context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
              "VERSION_PIN_MISMATCH", reason, expiresAtMonotonicMs));
          co_return;
        }
        std::string unavailable;
        std::shared_ptr<const VersionDefinition> version;
        std::shared_ptr<coworkerd::AssetReader> reader;
        if (server.catalogIngress()) {
          if (auto target = server.bindingTarget(parentInvocationId, *pin, true)) {
            version = std::move(target->version);
            reader = std::move(target->assets);
          } else {
            unavailable = "missing admitted ASSETS Binding";
          }
        } else {
          version = co_await server.resolveVersion(*pin, expiresAtMonotonicMs, unavailable);
        }
        if (version != nullptr && !(version->assets && version->assetsBinding())) {
          version = nullptr;
          unavailable = coworkerd::reasons::detail(coworkerd::reasons::DEFINITION_INCONSISTENT, "the version has no ASSETS Binding");
        }
        if (version == nullptr) {
          server.rejectVersionUnavailable(unavailable);
          server.observeLocalRefusal(server.refusal("VERSION_UNAVAILABLE", unavailable, 409), "localBinding");
          context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
              "VERSION_UNAVAILABLE", unavailable, expiresAtMonotonicMs));
          co_return;
        }
        if (assetHandoff) {
          assetHandoff->publish({std::move(version), expiresAtMonotonicMs, true, std::move(reader)});
          co_return;
        }
        context.initResults().setDispatcher(rpc::EventDispatcher::Client(kj::heap<AssetFirstDispatcher>(factory,
            kj::heap<AssetFirstHttpService>(assets, dispatcher, factory, std::move(version), std::nullopt, workerId,
                expiresAtMonotonicMs, std::move(reader)))));
        co_return;
      }
      if (auto refused = server.nodeMemoryRefusal(ServerCore::MemoryWork::FORWARD)) {
        // A same-message retry can arrive before the response capability
        // drops the last reference to the selected request.
        if (queued) queued->cancel();
        server.observeLocalRefusal(*refused, "localBinding");
        context.initResults().setDispatcher(rejectedDispatcher(factory, headerTable, *refused, expiresAtMonotonicMs));
        co_return;
      }
      const VersionPin pin{workerId, versionId, contentHash, definitionHash};
      auto allocation = server.allocateChild(
          treeId,
          parentInvocationId,
          callSequence,
          orderSequence,
          expiresAtMonotonicMs, SubrequestKind::worker, queued, &pin);
      // From here on the lease's own deadline: a WebSocket connection's is renewed past the one its runtime presents.
      expiresAtMonotonicMs = allocation.expiresAtMonotonicMs;
      allocation.timing = timing;
      allocation.entrypoint = entrypoint;
      allocation.nativeProps = std::move(nativeProps);
      allocation.fallbackProps = std::move(fallbackProps);
      pathMark(timing, "allocate-child");
      auto loopback = server.loopbackTarget(allocation, pin);
      const bool selfExport = loopback.has_value();
      if (!selfExport && !server.perCallForTest() && !server.pinMatches(allocation.pins, pin)) {
        auto reason = "Binding version fields disagree with parent lease version pins";
        server.rejectPinMismatch(reason);
        server.observeLocalRefusal(server.refusal("VERSION_PIN_MISMATCH", reason, 409), "localBinding");
        context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
            "VERSION_PIN_MISMATCH", reason, expiresAtMonotonicMs));
        co_return;
      }
      std::string unavailable;
      std::shared_ptr<const VersionDefinition> version;
      std::shared_ptr<coworkerd::AssetReader> reader;
      if (server.catalogIngress()) {
        auto target = selfExport ? std::move(loopback) : server.bindingTarget(parentInvocationId, pin, false);
        if (target) {
          version = std::move(target->version);
          allocation.workerSource = std::move(target->source);
          reader = std::move(target->assets);
          if (allocation.workerSource && allocation.workerSource->needsPolicy()) {
            auto prepared = co_await server.catalogIngress()->bindPolicyUntil(
                std::move(allocation.workerSource), server.clock(), expiresAtMonotonicMs, allocation.requestLease);
            if (auto error = std::get_if<coworkerd::catalog::Refusal>(&prepared)) {
              auto failure = server.refusal(error->code, error->reason, error->status);
              failure.notExecuted = true;
              failure.retryable = error->retryable;
              server.observeLocalRefusal(failure, "localBinding");
              context.initResults().setDispatcher(rejectedDispatcher(factory, headerTable, failure, expiresAtMonotonicMs));
              co_return;
            }
            allocation.workerSource = std::get<std::shared_ptr<const WorkerSource>>(std::move(prepared));
            KJ_REQUIRE(allocation.workerSource != nullptr && &allocation.workerSource->version() == version.get() &&
                allocation.workerSource->attached(), "binding policy changed the selected Worker");
          }
        } else {
          unavailable = "missing admitted Service Binding";
        }
      } else {
        version = co_await server.availableVersion(workerId, allocation.pins, unavailable, expiresAtMonotonicMs);
      }
      pathMark(timing, "resolve-definition");
      if (version == nullptr) {
        server.rejectVersionUnavailable(unavailable);
        server.observeLocalRefusal(server.refusal("VERSION_UNAVAILABLE", unavailable, 409), "localBinding");
        context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
            "VERSION_UNAVAILABLE", unavailable, expiresAtMonotonicMs));
        co_return;
      }
      // Forwarding-loop RPC calls already have an accepting owner and go
      // straight to its Worker preparation. Only fetch needs asset routing.
      if (!selfExport && version->assets && (awaitReady || !localOpen) &&
          (entrypoint.empty() || entrypoint == "default")) {
        if (assetHandoff) {
          assetHandoff->publish({version, expiresAtMonotonicMs, false, std::move(reader)});
          auto open = [this, version = std::move(version), allocation = std::move(allocation),
              workerId = std::move(workerId), localOpen = std::move(localOpen), remoteOpen = std::move(remoteOpen),
              nativeOpened]() mutable
              -> kj::Promise<std::optional<rpc::EventDispatcher::Client>> {
            const auto deadline = allocation.expiresAtMonotonicMs;
            try {
              auto dispatched = co_await dispatcher.dispatch(std::move(version), std::move(allocation),
                  std::move(workerId), std::move(localOpen), std::move(remoteOpen));
              co_await kj::mv(dispatched.ready);
              if (*nativeOpened) co_return std::nullopt;
              co_return std::move(dispatched.dispatcher);
            } catch (const kj::Exception& error) {
              if (coworkerd::rpcFailureCode(error) != "OVERLOADED" ||
                  !error.getDescription().contains("node Binding capability memory")) throw;
              auto refused = server.refusal("OVERLOADED", "node Binding capability memory", 503, true);
              co_return rejectedDispatcher(factory, headerTable, refused, deadline);
            }
          };
          context.initResults().setDispatcher(kj::heap<BindingAfterAssets>(std::move(open)));
          co_return;
        }
        if (allocation.fallbackProps) {
          allocation.nativeProps = co_await allocation.fallbackProps();
          allocation.fallbackProps = {};
        }
        // As at the ingress, the target's asset layer runs before its Worker
        // (wrangler routes a Binding without a named entrypoint through it).
        context.initResults().setDispatcher(rpc::EventDispatcher::Client(kj::heap<AssetFirstDispatcher>(factory,
            kj::heap<AssetFirstHttpService>(assets, dispatcher, factory, std::move(version), std::move(allocation), workerId,
                expiresAtMonotonicMs, std::move(reader)))));
        co_return;
      }
      auto dispatched = co_await dispatcher.dispatch(std::move(version), std::move(allocation), workerId,
          std::move(localOpen), std::move(remoteOpen));
      context.initResults().setDispatcher(std::move(dispatched.dispatcher));
      if (awaitReady) co_return co_await std::move(dispatched.ready);
      out.ready = std::move(dispatched.ready);
      co_return;
    } catch (const kj::Exception& error) {
      std::string reason = error.getDescription().cStr();
      if (reason.find("Binding call depth exceeds the hop limit") != std::string::npos) {
        std::string detail = "more than " + std::to_string(MAX_BINDING_DEPTH) + " nested calls to a Worker in one tree";
        server.observeLocalRefusal(server.refusal("BINDING_HOP_LIMIT", detail, 508), "localBinding");
        context.initResults().setDispatcher(makeRejectionDispatcher(factory, headerTable, 508, "Loop Detected",
            "BINDING_HOP_LIMIT", std::move(detail), expiresAtMonotonicMs));
        co_return;
      }
      const bool budget = reason.find("subrequest budget exhausted") != std::string::npos;
      const bool order = reason.find("Binding arrival out of order") != std::string::npos;
      const bool expired = reason.find("lease expired before execution") != std::string::npos;
      if (!budget && !order && !expired) throw;

      const uint status = budget ? 429 : expired ? 410 : 409;
      const char* statusText =
          budget ? "Too Many Requests" : expired ? "Gone" : "Conflict";
      auto detail = server.lastRejectionReason();
      if (detail.empty()) detail = reason;
      server.observeLocalRefusal(server.refusal(budget ? "SUBREQUEST_BUDGET_EXHAUSTED" :
          expired ? "LEASE_EXPIRED" : "BINDING_ARRIVAL_OUT_OF_ORDER", detail, status), "localBinding");
      context.initResults().setDispatcher(makeRejectionDispatcher(
          factory,
          headerTable,
          status,
          statusText,
          budget ? "SUBREQUEST_BUDGET_EXHAUSTED" :
              expired ? "LEASE_EXPIRED" : "BINDING_ARRIVAL_OUT_OF_ORDER",
          std::move(detail),
          expiresAtMonotonicMs));
      co_return;
    }  }

  kj::Promise<void> startEvent(StartEventContext context) override {
    auto metadata = context.getParams().getCfBlobJson();
    // A JS RPC session carries no cf: workerd sends none for one, in either direction (see JS_RPC_TARGET_TYPE_ID
    // above), so the envelope arrives as the name of the one method the session takes.
    if (metadata.size() == 0) {
      context.initResults(capnp::MessageSize{4, 1}).setDispatcher(kj::heap<RpcSessionDispatcher>(*this, NativeProps()));
      return kj::READY_NOW;
    }
    return startFetchEvent(context);
  }

  kj::Promise<void> startNativeEvent(StartNativeEventContext context) override {
    auto params = context.getParams();
    auto props = copyNativeProps(params.getCoworkerdProps());
    auto metadata = params.getCfBlobJson();
    if (metadata.size() == 0) {
      context.getResults().setDispatcher(kj::heap<RpcSessionDispatcher>(*this, std::move(props)));
      co_return;
    }
    capnp::MallocMessageBuilder message;
    auto descriptor = message.initRoot<rpc::BindingDescriptor>();
    capnp::JsonCodec json; json.setRejectUnknownFields(true); json.decode(metadata, descriptor);
    BindingDispatch::Dispatched out;
    co_await openBinding(descriptor.asReader(), pathTiming("binding"), out, true, std::move(props));
    context.getResults().setDispatcher(kj::mv(out.dispatcher));
  }

  kj::Promise<void> startFetchEvent(StartEventContext context) {
    auto timing = pathTiming("binding");
    auto metadata = context.getParams().getCfBlobJson();
    capnp::MallocMessageBuilder message;
    auto descriptor = message.initRoot<rpc::BindingDescriptor>();
    capnp::JsonCodec json;
    json.setRejectUnknownFields(true);
    json.decode(metadata, descriptor);
    BindingDispatch::Dispatched out;
    co_await openBinding(descriptor.asReader(), std::move(timing), out, true);
    context.initResults(capnp::MessageSize{4, 1}).setDispatcher(kj::mv(out.dispatcher));
  }

  // The target of a method call, for the session the runtime opened: the envelope is the method's name, the event it
  // opens is the same one a `fetch` through the Binding would open, and the answer is the target's own entrypoint --
  // workerd's own capability, behind this call tree's lease. Every method call the tenant then makes on it goes
  // straight to the target through this node, its arguments never decoded here.
  void observeRpcFailure(const std::string& code) { server.observeRpcFailure(code); }

  kj::Promise<capnp::Capability::Client> openRpcTarget(kj::StringPtr envelope,
      kj::Own<kj::PromiseFulfiller<void>> done, NativeProps nativeProps = {}) {
    auto timing = pathTiming("rpc");
    capnp::MallocMessageBuilder message;
    auto descriptor = message.initRoot<rpc::BindingDescriptor>();
    capnp::JsonCodec json;
    json.setRejectUnknownFields(true);
    json.decode(envelope, descriptor);
    const auto startedAt = monotonicTimeMs();
    const double presented = descriptor.getExpiresAtMonotonicMs();
    const double deadline = presented > 0 ? presented : server.rootDeadline();
    BindingDispatch::Dispatched out;
    co_await openBinding(descriptor.asReader(), std::move(timing), out, false, std::move(nativeProps));
    co_return co_await finishRpcTarget(descriptor.asReader(), std::move(out), kj::mv(done), startedAt, deadline);
  }

  kj::Promise<capnp::Capability::Client> finishRpcTarget(rpc::BindingDescriptor::Reader descriptor,
      BindingDispatch::Dispatched out, kj::Own<kj::PromiseFulfiller<void>> done, double startedAt, double deadline) {
    const bool durableCall = descriptor.hasDurableObject();
    auto started = out.dispatcher.jsRpcSessionRequest(capnp::MessageSize{4, 0}).send();
    server.observeRpcSession(durableCall);
    server.observeRpcProxied();
    recordRpcBinding(descriptor, startedAt, deadline);
    // The lease: a capability the target returned is the caller's for as long as the call tree lives, and no longer.
    // The lease running out is a failure of this call tree's capabilities, counted once under its own code.
    auto revoked = server.whenLeaseExpires(deadline, server.requestLeaseFor(descriptor.getParentInvocationId().cStr()))
        .catch_([&server = server](kj::Exception&& error) -> kj::Promise<void> {
      server.observeRpcFailure(rpcFailureCode(error));
      return kj::Promise<void>(kj::mv(error));
    });
    co_return capnp::membrane(capnp::Capability::Client(started.getTopLevel()),
        kj::refcounted<LeaseMembrane>(kj::mv(revoked), [&server = server, durableCall]() {
          server.observeRpcCall(durableCall);
        }, started.getSession(), kj::mv(out.ready), kj::mv(done), [&server = server]() { server.observeRpcReleased(); },
        [&server = server](const std::string& code) { server.observeRpcFailure(code); }));
  }

  void recordRpcBinding(rpc::BindingDescriptor::Reader descriptor, double startedAt, double deadline) {
    const bool durableCall = descriptor.hasDurableObject();
    // One [rpc] line per method call of a Binding, in the shape of a [do] line: who called, what it is addressed to
    // and how long the target's own capability took to come back.
    std::cout << std::setprecision(17) << "[rpc] {\"nodeId\":\"" << jsonEscape(server.placementConfig().serverId)
              << "\",\"target\":\"" << jsonEscape(std::string(descriptor.getWorkerId().cStr()) + "@" +
                     descriptor.getVersionId().cStr())
              << "\",\"entrypoint\":\"" << jsonEscape(descriptor.getEntrypoint().cStr())
              << "\",\"kind\":\"" << (durableCall ? "durableObject" : "serviceBinding")
              << "\",\"namespaceId\":\"" << (durableCall ? std::string(descriptor.getDurableObject().getNamespaceId().cStr()).substr(0, 12) : std::string())
              << "\",\"objectId\":\"" << (durableCall ? std::string(descriptor.getDurableObject().getObjectId().cStr()).substr(0, 12) : std::string())
              << "\",\"treeId\":\"" << jsonEscape(descriptor.getTreeId().cStr())
              << "\",\"parentInvocationId\":\"" << jsonEscape(descriptor.getParentInvocationId().cStr())
              << "\",\"elapsedMs\":" << monotonicTimeMs() - startedAt
              << ",\"expiresAtMonotonicMs\":" << deadline
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }


private:
  ServerCore& server;
  PeerForwarder& peerForwarder;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
  coworkerd::AssetLayer assets;
  BindingDispatch dispatcher;
  DurableDispatch& durable;
};

kj::Promise<void> RpcSessionDispatcher::jsRpcSession(JsRpcSessionContext context) {
  auto paf = kj::newPromiseAndFulfiller<void>();
  auto results = context.initResults(capnp::MessageSize{4, 2});
  results.setTopLevel(kj::heap<RpcBindTarget>(bootstrap, kj::mv(paf.fulfiller), std::move(nativeProps)));
  // Resolves to a null capability once the caller has dropped the target: workerd's own signal that the session is
  // over (src/workerd/api/worker-rpc.c++, JsRpcSessionCustomEvent).
  results.setSession(paf.promise.then([]() { return rpc::JsRpcSession::Client(nullptr); },
      [](kj::Exception&&) { return rpc::JsRpcSession::Client(nullptr); }));
  return kj::READY_NOW;
}

kj::Promise<void> RpcBindTarget::bind(uint64_t interfaceId, uint16_t methodId,
    capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) {
  KJ_REQUIRE(interfaceId == JS_RPC_TARGET_TYPE_ID && methodId == 0,
      "a Binding's JS RPC session carries one method call");
  KJ_REQUIRE(!used, "a Binding's JS RPC session carries one method call");
  used = true;
  auto params = context.getParams().getAs<rpc::JsRpcTarget::CallParams>();
  KJ_REQUIRE(params.which() == rpc::JsRpcTarget::CallParams::METHOD_NAME,
      "a Binding's JS RPC session names its envelope");
  try {
    auto target = co_await bootstrap.openRpcTarget(params.getMethodName(), kj::mv(done), std::move(nativeProps));
    auto request = target.typelessRequest(interfaceId, methodId, params.totalSize(), {});
    auto builder = request.initAs<rpc::JsRpcTarget::CallParams>();
    builder.setMethodName(JS_RPC_BIND_METHOD);
    copyCallParams(params, builder);
    context.releaseParams();
    co_return co_await context.tailCall(kj::mv(request));
  } catch (const kj::Exception& error) {
    // Only the platform detail identifies a platform refusal. Application messages are opaque.
    bootstrap.observeRpcFailure(rpcFailureCode(error));
    throw;
  }
}

class BindingRpcService final: public kj::HttpService, public coworkerd::BindingPreparationOwner {
public:
  BindingRpcService(
      ServerCore& server,
      PeerForwarder& peerForwarder,
      DurableDispatch& durable,
      capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable)
      : headerTable(headerTable), bootstrap([&] {
          auto owned = kj::heap<BindingBootstrap>(server, peerForwarder, durable, factory, headerTable);
          preparation = owned.get();
          return rpc::ThreadedBootstrap::Client(kj::mv(owned));
        }()), rpcServer(kj::cp(bootstrap)) {}

  kj::Promise<SocketAdmission> prepareSocket(
      coworkerd::ManagedWebSocketDelivery frame, coworkerd::IngressAttemptOpener& opener) override {
    return preparation->prepareSocket(std::move(frame), opener);
  }
  void observeRpcFailure(const std::string& code) override { preparation->observeRpcFailure(code); }
  kj::Promise<rpc::EventDispatcher::Client> prepareBinding(
      std::shared_ptr<const coworkerd::SelectedIngressRequest> selected,
      std::shared_ptr<coworkerd::IngressAttemptOpener> opener, FallbackProps props) override {
    return preparation->prepareBinding(std::move(selected), std::move(opener), std::move(props));
  }

  kj::Promise<void> request(
      kj::HttpMethod,
      kj::StringPtr,
      const kj::HttpHeaders&,
      kj::AsyncInputStream&,
      Response& response) override {
    return response.sendError(404, "Cap'n Proto CONNECT required", headerTable);
  }

  kj::Promise<void> connect(
      kj::StringPtr host,
      const kj::HttpHeaders&,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings) override {
    KJ_REQUIRE(host == "coworkerd-server", "invalid Cap'n Proto CONNECT host");
    response.accept(200, "OK", kj::HttpHeaders(headerTable));
    return rpcServer.accept(connection);
  }

private:
  const kj::HttpHeaderTable& headerTable;
  BindingBootstrap* preparation = nullptr;
  rpc::ThreadedBootstrap::Client bootstrap;
  coworkerd::CoarseTwoPartyServer rpcServer;
};

}  // namespace
