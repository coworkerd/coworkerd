#pragma once

#include "coworkerd.capnp.h"
#include "rpc-error.h"
#include <capnp/membrane.h>
#include <capnp/message.h>
#include <functional>

namespace coworkerd {
namespace binding_rpc {
namespace rpc = v1::rpc;

// =====================================================================================================================
// JS RPC: a method call on a Service Binding or on a Durable Object stub (docs/compatibility.md, section 7), carried by
// workerd's own `EventDispatcher.jsRpcSession` (src/workerd/io/worker-interface.capnp). The node routes capabilities
// and reads only the routing envelope that the threaded kernel puts in the first method name. It copies
// the arguments, the caller's pusher and the answer from one message to the other, capabilities
// inside them included. A tenant's arguments are therefore serialized in the calling isolate and decoded in the
// target's, never here, and a capability the target returns reaches the caller as the target's own.
//
// Why the envelope travels as a method name: workerd sends no `cf` with a JS RPC session, in either direction
// (`Fetcher::getClientForOneCall` passes none, and `EventDispatcherImpl::getWorker()` starts the request without the
// one `startEvent` carried), so the channel that carries our descriptor for a `fetch` carries nothing for a method
// call. The name of the one method a session takes is the only text of our own on the way in.
inline constexpr uint64_t JS_RPC_TARGET_TYPE_ID = 0xa1a96525142a9d98ull;
// The method name that asks the dispatcher's top-level RPC target for its selected entrypoint or actor.
inline const kj::StringPtr JS_RPC_BIND_METHOD = "coworkerd-bind";

// One call's parameters copied into another request, except the method it names: a serialized JavaScript value is
// copied as the pointer it is, so nothing of it is decoded here.
inline void copyCallParams(rpc::JsRpcTarget::CallParams::Reader from, rpc::JsRpcTarget::CallParams::Builder to,
    bool includePusher = true) {
  auto operation = from.getOperation();
  switch (operation.which()) {
    case rpc::JsRpcTarget::CallParams::Operation::CALL_WITH_ARGS:
      to.getOperation().initCallWithArgs().set(operation.getCallWithArgs());
      break;
    case rpc::JsRpcTarget::CallParams::Operation::GET_PROPERTY:
      to.getOperation().setGetProperty();
      break;
  }
  auto handler = from.getResultsStreamHandler();
  if (includePusher && handler.which() == rpc::JsRpcTarget::CallParams::ResultsStreamHandler::EXTERNAL_PUSHER) {
    to.getResultsStreamHandler().setExternalPusher(handler.getExternalPusher());
  }
  if (from.hasCallerSpanContext()) to.getCallerSpanContext().set(from.getCallerSpanContext());
}

// A membrane redirect must copy capabilities through that same membrane in both directions. Observe the
// actual method result, retaining promise pipelining, without decoding its serialized JavaScript arguments.
class ObservedRpcCall final: public capnp::Capability::Server {
public:
  ObservedRpcCall(capnp::Capability::Client target, kj::Own<capnp::MembranePolicy> policy,
      std::function<void(const std::string&)> failed, bool reverse)
      : target(kj::mv(target)), policy(kj::mv(policy)), failed(std::move(failed)), reverse(reverse) {}

  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    return {forward(interfaceId, methodId, kj::mv(context)), false, true};
  }

private:
  kj::Promise<void> forward(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) {
    auto params = context.getParams();
    auto call = params.getAs<rpc::JsRpcTarget::CallParams>();
    // A real application call may have the same name as the descriptor.
    // The kernel supplies a results pusher for applications, even with no
    // arguments. Only the private handshake has neither arguments nor pusher.
    const bool binding = call.isMethodName() && call.getMethodName() == JS_RPC_BIND_METHOD &&
        !call.getOperation().hasCallWithArgs() && !call.getResultsStreamHandler().hasExternalPusher();
    try {
      auto request = target.typelessRequest(interfaceId, methodId, params.targetSize(), {});
      auto orphanage = capnp::Orphanage::getForMessageContaining(
          static_cast<capnp::AnyPointer::Builder&>(request));
      request.adopt(reverse ? capnp::copyOutOfMembrane(params, orphanage, policy->addRef())
                            : capnp::copyIntoMembrane(params, orphanage, policy->addRef()));
      context.releaseParams();
      auto sent = request.send();
      context.setPipeline(reverse ? capnp::reverseMembranePipeline(sent.noop(), policy->addRef())
                                  : capnp::membranePipeline(sent.noop(), policy->addRef()));
      auto response = co_await sent;
      auto results = context.getResultsOrphanage(response.targetSize());
      context.adoptResults(reverse ? capnp::copyIntoMembrane(response, results, policy->addRef())
                                   : capnp::copyOutOfMembrane(response, results, policy->addRef()));
    } catch (const kj::Exception& error) {
      const auto code = rpcFailureCode(error);
      // bind() observes binding failures, and the lease's revocation promise already counts its expiry.
      if (!binding && code != "LEASE_EXPIRED") failed(code);
      throw;
    }
  }
  capnp::Capability::Client target;
  kj::Own<capnp::MembranePolicy> policy;
  std::function<void(const std::string&)> failed;
  bool reverse;
};

// Everything a capability the node handed out may be used for, for as long as the call tree's lease lasts: the
// membrane wraps every capability that crosses it, in both directions, so a stub or a stream the target returned is
// revoked with the lease it was made under (docs/guide/errors.md). A call that crosses it is one method call of the
// session, which the node counts.
class LeaseMembrane final: public capnp::MembranePolicy, public kj::Refcounted {
public:
  LeaseMembrane(kj::Promise<void> revoked, std::function<void()> counted,
      rpc::JsRpcSession::Client session, kj::Promise<void> opened,
      kj::Own<kj::PromiseFulfiller<void>> done, std::function<void()> released,
      std::function<void(const std::string&)> failed)
      : revoked(revoked.fork()), counted(std::move(counted)), session(kj::mv(session)),
        opened(kj::mv(opened).eagerlyEvaluate([](kj::Exception&&) {})), done(kj::mv(done)),
        released(std::move(released)), failed(std::move(failed)) {}

  kj::Maybe<capnp::Capability::Client> inboundCall(
      uint64_t interfaceId, uint16_t methodId, capnp::Capability::Client target) override {
    if (interfaceId == JS_RPC_TARGET_TYPE_ID && methodId == 0 && counted) counted();
    if (interfaceId == JS_RPC_TARGET_TYPE_ID && methodId == 0)
      return capnp::Capability::Client(kj::heap<ObservedRpcCall>(kj::mv(target), addRef(), failed, false));
    return kj::none;
  }
  kj::Maybe<capnp::Capability::Client> outboundCall(
      uint64_t interfaceId, uint16_t methodId, capnp::Capability::Client target) override {
    if (interfaceId == JS_RPC_TARGET_TYPE_ID && methodId == 0)
      return capnp::Capability::Client(kj::heap<ObservedRpcCall>(kj::mv(target), addRef(), failed, true));
    return kj::none;
  }
  kj::Own<capnp::MembranePolicy> addRef() override { return kj::addRef(*this); }
  kj::Maybe<kj::Promise<void>> onRevoked() override { return revoked.addBranch(); }
  // The caller's session is over once every capability of this membrane is gone -- what workerd's own session
  // capability means (src/workerd/io/worker-interface.capnp): the target's stubs are the ones it introduced.
  ~LeaseMembrane() noexcept(false) { done->fulfill(); if (released) released(); }

private:
  kj::ForkedPromise<void> revoked;
  std::function<void()> counted;
  // The session the target opened: it lasts as long as any capability of this membrane, since the target's stubs are
  // the ones it introduced (src/workerd/io/worker-interface.capnp, jsRpcSession).
  rpc::JsRpcSession::Client session;
  kj::Promise<void> opened;
  kj::Own<kj::PromiseFulfiller<void>> done;
  std::function<void()> released;
  std::function<void(const std::string&)> failed;
};

// The threaded kernel's top-level BindingTarget forwards the real operation
// directly, except for its private descriptor handshake. A one-element path
// names the same application method without entering that handshake. Copy the
// entire message, including null arguments, the span and stream capabilities.
class BoundMethodTarget final: public rpc::JsRpcTarget::Server {
public:
  explicit BoundMethodTarget(capnp::Capability::Client target): target(kj::mv(target)) {}

  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    auto params = context.getParams();
    auto request = target.typelessRequest(interfaceId, methodId, params.targetSize(), {});
    request.set(params);
    if (interfaceId == JS_RPC_TARGET_TYPE_ID && methodId == 0) {
      auto call = params.getAs<rpc::JsRpcTarget::CallParams>();
      if (call.isMethodName() && call.getMethodName() == JS_RPC_BIND_METHOD) {
        request.getAs<rpc::JsRpcTarget::CallParams>().initMethodPath(1).set(0, JS_RPC_BIND_METHOD);
      }
    }
    context.releaseParams();
    return {context.tailCall(kj::mv(request)), false, true};
  }

private:
  capnp::Capability::Client target;
};

// The first call asks the selected event for the entrypoint or actor capability.
class RpcDescriptorTarget final: public rpc::JsRpcTarget::Server {
public:
  RpcDescriptorTarget(capnp::Capability::Client runtimeTarget, std::function<void()> accepted)
      : runtimeTarget(kj::mv(runtimeTarget)), accepted(std::move(accepted)) {}

  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    return {forward(interfaceId, methodId, kj::mv(context)), false, true};
  }

private:
  kj::Promise<void> forward(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) {
    KJ_REQUIRE(interfaceId == JS_RPC_TARGET_TYPE_ID && methodId == 0,
        "a Coworkerd JS RPC session carries one method call");
    auto params = context.getParams().getAs<rpc::JsRpcTarget::CallParams>();
    auto request = runtimeTarget.typelessRequest(interfaceId, methodId, params.totalSize(), {});
    auto builder = request.initAs<rpc::JsRpcTarget::CallParams>();
    builder.setMethodName(JS_RPC_BIND_METHOD);
    copyCallParams(params, builder);
    // The runtime answers with a capability, not by running a method: the property is read.
    builder.getOperation().setGetProperty();
    context.releaseParams();
    // The dispatcher is gone before the first pipelined property call arrives.
    // Transfer its one-shot reservation into this outstanding request; the
    // top-level target and returned tenant capabilities then hold none.
    return context.tailCall(kj::mv(request)).attach(kj::defer([notify = std::move(accepted)] { if (notify) notify(); }));
  }

  capnp::Capability::Client runtimeTarget;
  std::function<void()> accepted;
};

// Expose the native event as an HTTP service or as a JS RPC session.
class RpcDescriptorDispatcher final: public rpc::EventDispatcher::Server {
public:
  RpcDescriptorDispatcher(rpc::EventDispatcher::Client inner, std::function<void()> accepted)
      : inner(kj::mv(inner)), accepted(std::move(accepted)) {}

  kj::Promise<void> getHttpService(GetHttpServiceContext context) override {
    context.initResults(capnp::MessageSize{4, 1}).setHttp(inner.getHttpServiceRequest().send().getHttp());
    return kj::READY_NOW;
  }

  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    auto opened = inner.jsRpcSessionRequest().send();
    auto results = context.initResults(capnp::MessageSize{4, 2});
    results.setTopLevel(kj::heap<RpcDescriptorTarget>(opened.getTopLevel(), accepted));
    results.setSession(opened.getSession());
    return kj::READY_NOW;
  }

private:
  rpc::EventDispatcher::Client inner;
  std::function<void()> accepted;
};

// A prepared compatibility target: wrapping it never allocates a second call.
class PreparedRpcDispatcher final: public rpc::EventDispatcher::Server {
public:
  PreparedRpcDispatcher(capnp::Capability::Client target, rpc::JsRpcSession::Client session)
      : target(kj::mv(target)), session(kj::mv(session)) {}
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    KJ_REQUIRE(!used, "prepared RPC session already consumed"); used = true;
    context.getResults().setTopLevel(target.castAs<rpc::JsRpcTarget>());
    context.getResults().setSession(kj::mv(session));
    return kj::READY_NOW;
  }
private:
  capnp::Capability::Client target;
  rpc::JsRpcSession::Client session;
  bool used = false;
};

}  // namespace binding_rpc
}  // namespace coworkerd
