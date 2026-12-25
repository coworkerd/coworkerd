#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/server-core.h"
#include "serving/rejection.h"
#include "serving/peer-forwarder.h"

#include "asset-layer.h"
#include "forwarding-loop.h"
#include "rpc-error.h"
#include "coworkerd.capnp.h"
#include "process-pool.h"
#include "peer-execution.h"
#include "request-lease.h"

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

#include <algorithm>
#include <cstdint>
#include <fcntl.h>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace {

// Dispatch of a Binding call to Worker code once its child is allocated:
// dynamic or static placement, admission, code and execution.
class BindingDispatch final {
public:
  BindingDispatch(ServerCore& server, PeerForwarder& peerForwarder, capnp::HttpOverCapnpFactory& factory,
      const kj::HttpHeaderTable& headerTable)
      : server(server), peerForwarder(peerForwarder), factory(factory), headerTable(headerTable) {}

  struct Dispatched {
    rpc::EventDispatcher::Client dispatcher = nullptr;
    kj::Promise<void> ready = kj::READY_NOW;  // the opened event, for a local execution
  };

  using LocalOpen = std::function<kj::Promise<OpenEvent>(
      ServerCore::RootPreparation, std::shared_ptr<AdmissionSlot>)>;

  kj::Promise<Dispatched> dispatch(std::shared_ptr<const VersionDefinition> version, ChildAllocation allocation,
      std::string workerId, LocalOpen localOpen = {}, PeerForwarder::RemoteOpen remoteOpen = {}) {
    const auto expiresAtMonotonicMs = allocation.expiresAtMonotonicMs;
    auto timing = allocation.timing;
    try {
      if (!server.placementConfig().hasPlacement(workerId)) {
        co_return Dispatched{co_await peerForwarder.place(std::move(version), std::move(allocation), nullptr, nullptr,
            std::move(localOpen), std::move(remoteOpen))};
      }
      server.decision("staticOverride");
      auto targetServerId = server.targetServer(workerId);
      if (targetServerId != server.placementConfig().serverId) {
        auto placementHops = server.placementConfig().initialPlacementHops;
        KJ_REQUIRE(placementHops > 0, "placement hops exhausted before first forward");
        server.recordForward(*version, allocation, targetServerId);
        if (!remoteOpen && allocation.fallbackProps) allocation.nativeProps = co_await allocation.fallbackProps();
        RemoteInvocationData invocation{
          workerId,
          allocation.pins->at(workerId).versionId,
          allocation.pins->at(workerId).contentHash,
          allocation.treeId,
          allocation.parentInvocationId,
          allocation.expiresAtMonotonicMs,
          allocation.depth,
          static_cast<uint8_t>(placementHops - 1),
          true,
          server.placementConfig().serverId,
          allocation.callSequence,
          allocation.orderSequence,
          allocation.pins,
          allocation.pins->at(workerId).definitionHash,
          false,
          allocation.ingressServerId,
          allocation.entrypoint,
          allocation.nativeProps,
          false,
          allocation.requestLease,
        };
        if (!remoteOpen) co_return Dispatched{peerForwarder.open(targetServerId, std::move(invocation))};
        auto opened = co_await remoteOpen(targetServerId, std::move(invocation));
        server.observeStaticAttempt(targetServerId, opened.failure);
        if (opened.failure)
          co_return Dispatched{rejectedDispatcher(factory, headerTable, *opened.failure, expiresAtMonotonicMs)};
        co_return Dispatched{kj::mv(opened.dispatcher)};
      }
      auto admitted = co_await server.admit(version->workerId, false, expiresAtMonotonicMs);
      if (admitted.refused) {
        server.observeStaticAttempt(targetServerId, admitted.refused);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *admitted.refused, expiresAtMonotonicMs)};
      }
      pathMark(timing, "admission-end");
      auto slot = std::move(admitted.slot);
      pathMark(timing, "code-start");
      auto unavailable = co_await server.prepareWorkerCode(*version, expiresAtMonotonicMs,
          *slot, allocation.workerSource);
      pathMark(timing, "code-end");
      if (!unavailable.empty()) {
        server.rejectVersionUnavailable(unavailable);
        server.observeLocalRefusal(server.refusal("VERSION_UNAVAILABLE", unavailable, 409), "localBinding");
        server.observeStaticAttempt(targetServerId, server.refusal("VERSION_UNAVAILABLE", unavailable, 409));
        co_return Dispatched{makeRejectionDispatcher(factory, headerTable, 409, "Conflict",
            "VERSION_UNAVAILABLE", unavailable, expiresAtMonotonicMs)};
      }
      if (auto missing = server.secretRefusal(*version, false, false, allocation.workerSource.get())) {
        server.observeLocalRefusal(*missing, "localBinding");
        server.observeStaticAttempt(targetServerId, missing);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *missing, expiresAtMonotonicMs)};
      }
      auto current = co_await server.admit(version->workerId, false,
          expiresAtMonotonicMs, true, false, nullptr, slot);
      if (current.refused) {
        server.observeStaticAttempt(targetServerId, current.refused);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *current.refused, expiresAtMonotonicMs)};
      }
      auto check = co_await server.loadCheck(version, allocation.entrypoint, expiresAtMonotonicMs, false,
          {}, allocation.workerSource);
      if (check.refusal) {
        server.observeLocalRefusal(*check.refusal, "localBinding");
        server.observeStaticAttempt(targetServerId, check.refusal);
        if (check.refusal->code == "LOAD_FAILED") server.loadFailed(*version, *check.refusal, targetServerId, "binding", false);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *check.refusal, expiresAtMonotonicMs)};
      }
      current = co_await server.admit(version->workerId, false,
          expiresAtMonotonicMs, true, false, nullptr, slot);
      if (current.refused) {
        server.observeStaticAttempt(targetServerId, current.refused);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, *current.refused, expiresAtMonotonicMs)};
      }
      if (requestLeaseEnded(allocation.requestLease)) {
        server.rejectExpiredLease("lease expired before execution");
        auto refusal = server.refusal("LEASE_EXPIRED", "lease expired before execution", 410);
        server.observeStaticAttempt(targetServerId, refusal);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, refusal, expiresAtMonotonicMs)};
      }
      OpenEvent opened{nullptr, kj::READY_NOW};
      try {
        auto preparation = server.prepareAllocated(std::move(version), "binding", std::move(allocation), slot, check, nullptr, bool(localOpen));
        opened = localOpen ? co_await localOpen(kj::mv(preparation), slot)
            : server.startExecutionPreparation(kj::mv(preparation));
        co_await kj::mv(opened.ready);
      } catch (const kj::Exception& error) {
        auto refusal = server.ordinaryOpenFailure(*slot, error);
        server.observeStaticAttempt(targetServerId, refusal);
        co_return Dispatched{rejectedDispatcher(factory, headerTable, refusal, expiresAtMonotonicMs)};
      }
      server.observeStaticAttempt(targetServerId, std::nullopt);
      pathMark(timing, "attempt-logs");
      co_return Dispatched{std::move(opened.dispatcher), kj::READY_NOW};
    } catch (const ProcessUnavailable& error) {
      server.observeLocalRefusal(server.processRefusal(error), "localBinding");
      server.observeStaticAttempt(server.placementConfig().serverId, server.processRefusal(error));
      co_return Dispatched{rejectedDispatcher(factory, headerTable, server.processRefusal(error), expiresAtMonotonicMs)};
    }
  }

private:
  ServerCore& server;
  PeerForwarder& peerForwarder;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headerTable;
};

// A policy has exactly one local admission path. Its Service Bindings use the
// ordinary dispatcher, but this entrypoint never selects a peer or retries a
// second placement candidate.
class OutboundPolicyHttpService final: public kj::HttpService {
public:
  OutboundPolicyHttpService(ServerCore& server, capnp::HttpOverCapnpFactory& factory,
      ServerCore::OutboundSelection selected)
      : server(server), factory(factory), selected(std::move(selected)) {}

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(!used, "an outbound policy service carries one fetch");
    used = true;
    auto lease = selected.allocation.requestLease;
    bool completed = false;
    KJ_DEFER(if (completed) lease->beginDrain(); else lease->abandon());
    const auto deadline = selected.allocation.expiresAtMonotonicMs;
    auto remaining = static_cast<int64_t>(std::max(0.0, deadline - monotonicTimeMs())) * kj::MILLISECONDS;
    auto opening = open().exclusiveJoin(lease->whenPendingCallInterrupted().then([]() -> kj::Promise<OpenEvent> {
      return coworkerd::tagRpcError(KJ_EXCEPTION(DISCONNECTED, "outbound caller ended before dispatch"),
          "OUTBOUND_UNAVAILABLE");
    }));
    auto opened = co_await server.clock().timeoutAfter(remaining, kj::mv(opening));
    auto http = opened.dispatcher.getHttpServiceRequest().send();
    auto service = factory.capnpToKj(http.getHttp());
    PolicyResponse tracked(response, outcome, lease);
    auto call = service->request(method, url, headers, body, tracked).catch_(
        [result = outcome](kj::Exception&& error) -> kj::Promise<void> {
      const auto code = result->code.empty() ? rpcFailureCode(error) : result->code;
      return coworkerd::tagRpcError(kj::mv(error), mappedCode(code));
    });
    // This timer stops constraining the exchange once response headers arrive;
    // the body and WebSocket retain their own invocation lease.
    remaining = static_cast<int64_t>(std::max(0.0, selected.headerDeadline - monotonicTimeMs())) * kj::MILLISECONDS;
    auto headerLimit = server.clock().afterDelay(remaining).then([&tracked]() -> kj::Promise<void> {
      if (tracked.started) return kj::NEVER_DONE;
      return coworkerd::tagRpcError(KJ_EXCEPTION(OVERLOADED, "outbound policy response headers timed out"),
          "OUTBOUND_TIMEOUT");
    });
    auto ended = lease->whenClosed().then([]() -> kj::Promise<void> {
      return coworkerd::tagRpcError(KJ_EXCEPTION(DISCONNECTED, "outbound invocation lifetime ended"),
          "OUTBOUND_UNAVAILABLE");
    });
    co_await kj::mv(call).exclusiveJoin(kj::mv(headerLimit)).exclusiveJoin(kj::mv(ended));
    completed = true;
  }

private:
  struct Outcome { std::string code; };
  static kj::StringPtr mappedCode(const std::string& code) {
    if (code == "OUTBOUND_UNAVAILABLE" || code == "VERSION_UNAVAILABLE" || code == "LOAD_FAILED" ||
        code == "NOT_SUPPORTED" || code == "LEASE_EXPIRED") return "OUTBOUND_UNAVAILABLE";
    if (code == "CPU_LIMIT_EXCEEDED" || code == "MEMORY_LIMIT_EXCEEDED" ||
        code == "SUBREQUEST_BUDGET_EXHAUSTED" || code == "PROCESS_MEMORY_PRESSURE" ||
        code == "OUTBOUND_LIMIT") return "OUTBOUND_LIMIT";
    return "OUTBOUND_ERROR";
  }
  class PolicyResponse final: public Response {
  public:
    PolicyResponse(Response& inner, std::shared_ptr<Outcome> outcome,
        std::shared_ptr<coworkerd::RequestLease> lease)
        : inner(inner), outcome(std::move(outcome)), lease(std::move(lease)) {}
    kj::Own<kj::AsyncOutputStream> send(uint status, kj::StringPtr text, const kj::HttpHeaders& headers,
        kj::Maybe<uint64_t> length) override {
      check();
      return inner.send(status, text, headers, length);
    }
    kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders& headers) override {
      check();
      return inner.acceptWebSocket(headers);
    }
    bool started = false;
  private:
    void check() {
      if (!outcome->code.empty()) kj::throwFatalException(coworkerd::tagRpcError(
          KJ_EXCEPTION(FAILED, "outbound policy execution failed"), mappedCode(outcome->code)));
      started = true;
      // The accepted body/socket now owns this operation. In particular, the
      // ingress starts its ordinary request drain at a WebSocket upgrade;
      // that deadline must not close the independently retained connection.
      // Transport cancellation still abandons the operation in request().
      lease->stopWatchingCaller();
    }
    Response& inner;
    std::shared_ptr<Outcome> outcome;
    std::shared_ptr<coworkerd::RequestLease> lease;
  };

  kj::Promise<OpenEvent> open() {
    const auto deadline = selected.allocation.expiresAtMonotonicMs;
    auto refused = [&](const InvocationRejection& failure, bool capacity) -> void {
      server.observeLocalRefusal(failure, "outboundPolicy");
      const bool limited = failure.category == "limit" ||
          (capacity && (failure.code == "OVERLOADED" || failure.code == "PROCESS_MEMORY_PRESSURE" ||
                       failure.code == "WORKER_QUARANTINED"));
      auto code = limited ? "OUTBOUND_LIMIT" : "OUTBOUND_UNAVAILABLE";
      kj::throwFatalException(coworkerd::tagRpcError(KJ_EXCEPTION(FAILED, failure.reason.c_str()), code));
    };
    try {
      auto admitted = co_await server.admit(selected.version->workerId, false, deadline);
      if (admitted.refused) refused(*admitted.refused, true);
      auto slot = std::move(admitted.slot);
      auto unavailable = co_await server.prepareWorkerCode(*selected.version, deadline,
          *slot, selected.allocation.workerSource);
      if (!unavailable.empty()) refused(server.refusal("VERSION_UNAVAILABLE", unavailable, 409), false);
      if (auto missing = server.secretRefusal(*selected.version, false, false,
              selected.allocation.workerSource.get())) refused(*missing, false);
      auto current = co_await server.admit(selected.version->workerId, false, deadline, true, false, nullptr, slot);
      if (current.refused) refused(*current.refused, true);
      auto check = co_await server.loadCheck(selected.version, selected.allocation.entrypoint, deadline, false,
          {}, selected.allocation.workerSource);
      if (check.refusal) refused(*check.refusal, false);
      current = co_await server.admit(selected.version->workerId, false, deadline, true, false, nullptr, slot);
      if (current.refused) refused(*current.refused, true);
      if (requestLeaseEnded(selected.allocation.requestLease))
        refused(server.refusal("LEASE_EXPIRED", "outbound caller ended before execution", 410), false);
      slot->outcome = [result = outcome](uint, const std::string& code) { result->code = code; };
      auto opened = server.executeAllocated(selected.version, "outboundPolicy", std::move(selected.allocation), slot, check);
      try {
        co_await kj::mv(opened.ready);
      } catch (const kj::Exception& error) {
        auto failure = server.ordinaryOpenFailure(*slot, error);
        refused(failure, slot->capacityRejected);
      }
      opened.ready = kj::READY_NOW;
      co_return std::move(opened);
    } catch (const ProcessUnavailable& error) {
      refused(server.processRefusal(error), true);
    }
    KJ_UNREACHABLE;
  }

  ServerCore& server;
  capnp::HttpOverCapnpFactory& factory;
  ServerCore::OutboundSelection selected;
  std::shared_ptr<Outcome> outcome = std::make_shared<Outcome>();
  bool used = false;
};

// Accept a peer open before preparing the object. Only the first event asks for recovery or opens workerd;
// keeping the ready promise here preserves the event until its dispatcher and response are finished.
class DeferredObjectDispatcher final: public rpc::EventDispatcher::Server {
public:
  explicit DeferredObjectDispatcher(kj::Function<kj::Promise<BindingDispatch::Dispatched>()> open)
      : open(kj::mv(open)) {}
  explicit DeferredObjectDispatcher(BindingDispatch::Dispatched dispatched)
      : inner(kj::mv(dispatched.dispatcher)),
        ready(kj::mv(dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {})), preparing(kj::Promise<void>(kj::READY_NOW).fork()) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    co_await prepare();
    co_await context.tailCall(inner.getHttpServiceRequest());
  }
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    co_await prepare();
    co_await context.tailCall(inner.jsRpcSessionRequest(capnp::MessageSize{4, 0}));
  }
private:
  kj::Promise<void> prepare() {
    if (preparing == kj::none) {
      preparing = open().then([this](BindingDispatch::Dispatched dispatched) {
        inner = kj::mv(dispatched.dispatcher);
        ready = kj::mv(dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {});
      }).fork();
    }
    return KJ_ASSERT_NONNULL(preparing).addBranch();
  }
  kj::Function<kj::Promise<BindingDispatch::Dispatched>()> open;
  rpc::EventDispatcher::Client inner = nullptr;
  kj::Maybe<kj::Promise<void>> ready;
  kj::Maybe<kj::ForkedPromise<void>> preparing;
};

// A Binding call answered by the asset layer first. For a Service Binding to a
// Worker with assets (default entrypoint) the request goes to the Worker when
// the asset layer routes it there: dispatch happens then, with the child
// allocated when the call started. For the ASSETS Binding the assets answer.
class AssetFirstHttpService final: public kj::HttpService {
public:
  AssetFirstHttpService(coworkerd::AssetLayer& assets, BindingDispatch& dispatch, capnp::HttpOverCapnpFactory& factory,
      std::shared_ptr<const VersionDefinition> version, std::optional<ChildAllocation> allocation, std::string workerId,
      double deadline, std::shared_ptr<coworkerd::AssetReader> selected)
      : reader(std::move(selected)), assets(assets.withReader(reader.get())),
        dispatch(dispatch), factory(factory), version(std::move(version)),
        allocation(std::move(allocation)), workerId(std::move(workerId)), deadline(deadline) {}

  kj::Promise<void> request(kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) override {
    KJ_REQUIRE(!used, "a Binding call carries one request");
    used = true;
    const auto source = allocation ? coworkerd::AssetLayer::Source::BINDING : coworkerd::AssetLayer::Source::ASSETS_BINDING;
    if (co_await assets.serve(*version, source, method, coworkerd::requestPath(url), headers, response, deadline)) co_return;
    KJ_ASSERT(allocation.has_value(), "the ASSETS Binding never reaches a Worker");
    auto dispatched = co_await dispatch.dispatch(version, std::move(*allocation), workerId);
    auto ready = kj::mv(dispatched.ready).eagerlyEvaluate([](kj::Exception&&) {});
    auto http = factory.capnpToKj(dispatched.dispatcher.getHttpServiceRequest().send().getHttp());
    co_await http->request(method, url, headers, body, response);
  }

  // A method call on the Binding: the asset layer answers requests, never a method, so the call goes to the Worker.
  kj::Promise<rpc::EventDispatcher::Client> openWorker() {
    KJ_REQUIRE(!used, "a Binding call carries one request");
    used = true;
    KJ_REQUIRE(allocation.has_value(), "the ASSETS Binding has no methods");
    auto dispatched = co_await dispatch.dispatch(version, std::move(*allocation), workerId);
    co_return kj::mv(dispatched.dispatcher);
  }

private:
  std::shared_ptr<coworkerd::AssetReader> reader;
  coworkerd::AssetLayer assets;
  BindingDispatch& dispatch;
  capnp::HttpOverCapnpFactory& factory;
  std::shared_ptr<const VersionDefinition> version;
  std::optional<ChildAllocation> allocation;
  std::string workerId;
  double deadline;
  bool used = false;
};

class AssetFirstDispatcher final: public rpc::EventDispatcher::Server {
public:
  AssetFirstDispatcher(capnp::HttpOverCapnpFactory& factory, kj::Own<AssetFirstHttpService> service)
      : factory(factory), service(std::move(service)) {}
  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    KJ_REQUIRE(service.get() != nullptr, "a Binding call carries one request");
    context.initResults(capnp::MessageSize{4, 1}).setHttp(factory.kjToCapnp(kj::mv(service)));
    return kj::READY_NOW;
  }
  // The same event as a method call: it goes to the Worker, since the asset layer has no methods.
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    KJ_REQUIRE(service.get() != nullptr, "a Binding call carries one request");
    auto dispatcher = co_await service->openWorker();
    auto opened = dispatcher.jsRpcSessionRequest(capnp::MessageSize{4, 0}).send();
    auto results = context.initResults(capnp::MessageSize{4, 2});
    results.setTopLevel(opened.getTopLevel());
    results.setSession(opened.getSession());
  }
private:
  capnp::HttpOverCapnpFactory& factory;
  kj::Own<AssetFirstHttpService> service;
};

// The receiving loop calls this capability only on a Service Binding's
// Worker route. It owns the original allocation and opens it at most once.
class BindingAfterAssets final: public rpc::EventDispatcher::Server {
public:
  using Open = std::function<kj::Promise<std::optional<rpc::EventDispatcher::Client>>()>;
  explicit BindingAfterAssets(Open open): open(std::move(open)) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    auto start = std::exchange(open, {});
    KJ_REQUIRE(bool(start), "a Binding call carries one request");
    auto dispatched = co_await start();
    if (dispatched) {
      auto result = co_await dispatched->getHttpServiceRequest().send();
      context.getResults().setHttp(result.getHttp());
    }
    // A native open has already given the accepting owner its execution.
  }

private:
  Open open;
};

}  // namespace
