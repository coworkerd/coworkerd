#pragma once

#include "coworkerd.capnp.h"
#include "rpc-clock.h"

#include <capnp/membrane.h>
#include <limits>
#include <memory>

namespace coworkerd {

struct NativeExecutionEndpoint {
  uint64_t nodeOwner;
  uint64_t nodeIncarnation;
  uint64_t processGeneration;
  uint64_t executionOwner;
  uint64_t executionIncarnation;
  uint64_t sessionIncarnation;

  bool operator==(const NativeExecutionEndpoint&) const = default;

  static NativeExecutionEndpoint read(v1::rpc::NativeExecutionEndpoint::Reader endpoint) {
    return {endpoint.getNodeOwner(), endpoint.getNodeIncarnation(), endpoint.getProcessGeneration(),
      endpoint.getExecutionOwner(), endpoint.getExecutionIncarnation(), endpoint.getSessionIncarnation()};
  }

  void write(v1::rpc::NativeExecutionEndpoint::Builder endpoint) const {
    endpoint.setNodeOwner(nodeOwner);
    endpoint.setNodeIncarnation(nodeIncarnation);
    endpoint.setProcessGeneration(processGeneration);
    endpoint.setExecutionOwner(executionOwner);
    endpoint.setExecutionIncarnation(executionIncarnation);
    endpoint.setSessionIncarnation(sessionIncarnation);
  }
};

struct NativeExecutionAttempt {
  NativeExecutionEndpoint endpoint;
  kj::String invocationId;
  uint64_t sequence;
};

struct NativeExecutionPrepared {
  v1::rpc::EventDispatcher::Client dispatcher;
  bool budgetAccepted;
};

struct NativeExecutionRefused {
  v1::rpc::NativeExecutionRefusal reason;
  kj::String resource;
};

using NativeExecutionOpenResult = kj::OneOf<NativeExecutionPrepared, NativeExecutionRefused>;

// The socket and RPC system belong to the dialing node loop. The process
// pool owns routing and preconnected sockets separately.
class NativeRpcSession final: public std::enable_shared_from_this<NativeRpcSession> {
public:
  static std::shared_ptr<NativeRpcSession> create(kj::TaskSet& deferredDeletes) {
    return std::shared_ptr<NativeRpcSession>(new NativeRpcSession,
        [&deferredDeletes](NativeRpcSession* session) {
      // The last invocation export can be released by RpcSystem's message loop.
      // Destroy the RPC system only after that callback returns.
      auto next = kj::newPromiseAndFulfiller<void>();
      deferredDeletes.add(kj::mv(next.promise).then(
          [owned = std::unique_ptr<NativeRpcSession>(session)] {}));
      next.fulfiller->fulfill();
    });
  }

  void setStream(kj::Own<kj::AsyncIoStream> next) {
    KJ_REQUIRE(rpc.get() == nullptr, "cannot replace an established native session stream");
    socket = kj::mv(next);
  }
  kj::AsyncIoStream& stream() {
    KJ_REQUIRE(socket.get() != nullptr, "native RPC session has no connected stream");
    return *socket;
  }
  kj::Maybe<int> getFd() {
    if (socket.get() == nullptr) return kj::none;
    return socket->getFd();
  }

  v1::rpc::WorkerdBootstrap::Client start(capnp::ReaderOptions options) {
    return startRpc(options).castAs<v1::rpc::WorkerdBootstrap>();
  }

  // The caller gets this identity from the handoff before any RPC bytes are sent.
  void startExecution(capnp::ReaderOptions options, NativeExecutionEndpoint endpoint) {
    startRpc(options);
    execution = kj::heap<ExecutionState>(endpoint);
  }

  NativeExecutionAttempt newAttempt(kj::StringPtr invocationId) {
    KJ_REQUIRE(execution.get() != nullptr, "native execution session has not started");
    KJ_REQUIRE(invocationId.size() > 0 && execution->lastSequence != std::numeric_limits<uint64_t>::max(),
        "invalid native invocation identity or exhausted attempt sequence");
    return {execution->endpoint, kj::str(invocationId), ++execution->lastSequence};
  }

  // Keep the attempt identity available to the caller before submitting the
  // open, so its lease, credits and cancel route can be registered together.
  kj::Promise<NativeExecutionOpenResult> sendOpen(NativeExecutionAttempt attempt, kj::StringPtr descriptor,
      kj::Maybe<capnp::AnyPointer::Reader> props = kj::none,
      capnp::Capability::Client budgetLifetime = nullptr, uint64_t budgetTicket = 0,
      kj::Maybe<v1::rpc::NativeLeaseControl::Client> lease = kj::none) {
    KJ_REQUIRE(execution.get() != nullptr && execution->endpoint == attempt.endpoint &&
        attempt.sequence > execution->lastSentSequence && attempt.sequence <= execution->lastSequence,
        "invalid or already submitted native execution attempt");
    auto request = bootstrap.castAs<v1::rpc::NativeExecutionSession>().openRequest();
    auto wireAttempt = request.initAttempt();
    attempt.endpoint.write(wireAttempt.initEndpoint());
    wireAttempt.setInvocationId(attempt.invocationId);
    wireAttempt.setSequence(attempt.sequence);
    request.setCfBlobJson(descriptor);
    KJ_IF_SOME(value, props) { request.getCoworkerdProps().set(value); }
    request.setBudgetLifetime(kj::mv(budgetLifetime));
    request.setBudgetTicket(budgetTicket);
    KJ_IF_SOME(control, lease) { request.setLease(kj::mv(control)); }
    execution->lastSentSequence = attempt.sequence;
    return request.send().then([self = shared_from_this(), attempt = kj::mv(attempt)](auto response)
        -> NativeExecutionOpenResult {
      auto result = response.getResult();
      auto receipt = result.getAttempt();
      KJ_REQUIRE(NativeExecutionEndpoint::read(receipt.getEndpoint()) == attempt.endpoint &&
          receipt.getSequence() == attempt.sequence && receipt.getInvocationId() == attempt.invocationId,
          "native execution receipt belongs to a different attempt");
      if (result.isPrepared()) {
        auto prepared = result.getPrepared();
        KJ_REQUIRE(prepared.hasDispatcher(), "native execution receipt is missing its dispatcher");
        return NativeExecutionPrepared{self->retainInvocation(prepared.getDispatcher()), prepared.getBudgetAccepted()};
      }
      KJ_REQUIRE(result.isRefused(), "native execution receipt has no disposition");
      auto refused = result.getRefused();
      using Reason = v1::rpc::NativeExecutionRefusal;
      auto resource = refused.getResource();
      switch (refused.getReason()) {
        case Reason::CAPACITY:
          KJ_REQUIRE(resource.size() > 0, "native capacity refusal did not name a resource");
          break;
        case Reason::UNAVAILABLE:
        case Reason::LEASE_EXPIRED:
        case Reason::STORAGE_CLOSE_UNCONFIRMED:
          break;
        default:
          KJ_FAIL_REQUIRE("native execution receipt has an unknown refusal");
      }
      return NativeExecutionRefused{refused.getReason(), kj::str(resource)};
    });
  }

  v1::rpc::EventDispatcher::Client retainInvocation(v1::rpc::EventDispatcher::Client dispatcher) {
    return capnp::membrane(kj::mv(dispatcher), kj::refcounted<InvocationLifetime>(shared_from_this()));
  }

private:
  NativeRpcSession() = default;

  capnp::Capability::Client startRpc(capnp::ReaderOptions options) {
    KJ_REQUIRE(rpc.get() == nullptr, "native RPC session is already established");
    rpc = kj::heap<CoarseTwoPartyClient>(stream(), options);
    bootstrap = rpc->bootstrap();
    return bootstrap;
  }

  class InvocationLifetime final: public capnp::MembranePolicy, public kj::Refcounted {
  public:
    explicit InvocationLifetime(std::shared_ptr<NativeRpcSession> session): session(std::move(session)) {}
    kj::Maybe<capnp::Capability::Client> inboundCall(uint64_t, uint16_t, capnp::Capability::Client) override {
      return kj::none;
    }
    kj::Maybe<capnp::Capability::Client> outboundCall(uint64_t, uint16_t, capnp::Capability::Client) override {
      return kj::none;
    }
    kj::Own<capnp::MembranePolicy> addRef() override { return kj::addRef(*this); }
  private:
    std::shared_ptr<NativeRpcSession> session;
  };

  struct ExecutionState {
    explicit ExecutionState(NativeExecutionEndpoint endpoint): endpoint(endpoint) {}
    NativeExecutionEndpoint endpoint;
    uint64_t lastSequence = 0;
    uint64_t lastSentSequence = 0;
  };

  kj::Own<kj::AsyncIoStream> socket;
  kj::Own<CoarseTwoPartyClient> rpc;
  capnp::Capability::Client bootstrap = nullptr;
  kj::Own<ExecutionState> execution;
};

}  // namespace coworkerd
