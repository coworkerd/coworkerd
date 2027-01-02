#pragma once

#include "binding-rpc.h"
#include "native-resource-plan.h"

#include <kj/timer.h>
#include <memory>

namespace coworkerd::short_method {

using Target = v1::rpc::JsRpcTarget;
using Result = v1::rpc::ShortObjectResult;
using Params = Target::CallParams;
using Results = Target::CallResults;
using Reply = capnp::Response<Results>;

constexpr size_t MAX_WORDS = 512;
constexpr size_t CREDIT = 4 * MAX_WORDS * sizeof(capnp::word);

// The only live input may be the runtime's result pusher. All other
// capabilities, including argument streams and callbacks, use normal RPC.
inline bool eligible(Params::Reader params) {
  const auto size = params.totalSize();
  auto handler = params.getResultsStreamHandler();
  return size.wordCount <= MAX_WORDS && size.capCount == 1 &&
      handler.isExternalPusher() && handler.hasExternalPusher();
}

inline bool withoutPusher(Params::Reader params) {
  auto size = params.totalSize();
  return size.wordCount <= MAX_WORDS && size.capCount == 0 &&
      !params.getResultsStreamHandler().hasExternalPusher();
}

// A stream may be pushed out of band even when the serialized value
// contains no capabilities. Never detach it from its external pusher.
// The result pipeline itself remains live, including speculative calls.
inline bool inlineResult(Results::Reader result) {
  const auto size = result.totalSize();
  return size.wordCount <= MAX_WORDS && !result.getHasDisposer() && !result.hasObsolete3() &&
      result.hasCallPipeline() && size.capCount == 1 &&
      result.getResult().getAs<v1::rpc::ShortJsValueShape>().getExternals().size() == 0;
}

inline void copy(Params::Reader params, Params::Builder request, bool includePusher = true) {
  if (params.isMethodName()) request.setMethodName(params.getMethodName());
  else request.setMethodPath(params.getMethodPath());
  binding_rpc::copyCallParams(params, request, includePusher);
}

struct Pending {
  std::unique_ptr<NativeExecutionByteCredit> credit;
  std::unique_ptr<capnp::MallocMessageBuilder> call;
};

// The kernel sends its envelope and pipelines a single application method.
// Start admission in envelope order. The peer open can take the actual
// parameters from this call without waiting for another network round trip.
class Join final: public Target::Server {
public:
  Join(std::shared_ptr<Pending> pending, kj::Promise<Target::Client> opening)
      : pending(std::move(pending)), target(kj::mv(opening)) {}

  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    auto params = context.getParams();
    if (interfaceId == binding_rpc::JS_RPC_TARGET_TYPE_ID && methodId == 0) {
      KJ_REQUIRE(!std::exchange(used, true), "one method per Binding session");
      auto op = params.getAs<Params>();
      if (!external && eligible(op)) {
        // Keep no pusher or other live capability in the pending operation.
        pending->call = std::make_unique<capnp::MallocMessageBuilder>(64);
        copy(op, pending->call->initRoot<Params>(), false);
      }
    } else {
      // JsRpcTarget also implements JsValue.ExternalPusher. Argument streams
      // may be pushed before call(). Use the same promised target in order.
      external = true;
    }
    auto request = target.typelessRequest(interfaceId, methodId, params.targetSize(), {});
    request.set(params);
    context.releaseParams();
    return {context.tailCall(kj::mv(request)), false, true};
  }
private:
  std::shared_ptr<Pending> pending;
  Target::Client target;
  bool external = false;
  bool used = false;
};

// Match workerd's cancellation contract on forwarding servers only. The
// node's mirror also has local servers with independent lifetime rules.
class Relay: public Target::Server {
public:
  DispatchCallResult dispatchCall(uint64_t interfaceId, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    auto result = Target::Server::dispatchCall(interfaceId, methodId, kj::mv(context));
    result.allowCancellation = true;
    return result;
  }
};

// At the caller, expose a received result to the ordinary lease membrane.
// It still observes one method and owns all capabilities returned by it.
class Answer final: public Relay {
public:
  Answer(Results::Reader answer, std::unique_ptr<NativeExecutionByteCredit> credit)
      : credit(std::move(credit)) {
    KJ_REQUIRE(inlineResult(answer), "invalid inline method result");
    value.setRoot(answer);
  }
  kj::Promise<void> call(CallContext context) override {
    KJ_REQUIRE(!std::exchange(used, true), "short result already taken");
    context.setResults(value.getRoot<Results>().asReader());
    return kj::READY_NOW;
  }
private:
  std::unique_ptr<NativeExecutionByteCredit> credit;
  capnp::MallocMessageBuilder value{64};
  bool used = false;
};

class Resume final: public Relay {
public:
  explicit Resume(Target::Client continuation): continuation(kj::mv(continuation)) {}
  kj::Promise<void> call(CallContext context) override {
    KJ_REQUIRE(!std::exchange(used, true), "short continuation already taken");
    auto request = continuation.callRequest();
    auto handler = context.getParams().getResultsStreamHandler();
    if (handler.hasExternalPusher()) request.getResultsStreamHandler().setExternalPusher(handler.getExternalPusher());
    context.releaseParams();
    return context.tailCall(kj::mv(request));
  }
private:
  Target::Client continuation;
  bool used = false;
};

// Owner side. Keep exactly one submitted call and its original pipeline,
// including exceptions. Long-running calls can return an acceptance receipt
// without waiting for the tenant or losing the caller's ability to pipeline.
class Running final: public Relay {
public:
  using Pusher = kj::Own<kj::PromiseFulfiller<capnp::Capability::Client>>;
  Running(capnp::RemotePromise<Results> sent, kj::Own<NativeExecutionByteCredit> credit, Pusher pusher)
      : credit(kj::mv(credit)), pusher(kj::mv(pusher)), pipeline(sent.getCallPipeline()),
        ready(kj::mv(sent).then([this](Reply response) { value = kj::mv(response); },
            [this](kj::Exception&& error) { failure = kj::mv(error); }).fork()) {}
  kj::Promise<void> wait() { return ready.addBranch(); }
  bool put(Result::Builder output) {
    KJ_IF_SOME(reply, value) {
      if (inlineResult(reply)) {
        output.setMethodValue(reply);
        return true;
      }
    }
    return false;
  }
  kj::Promise<void> call(CallContext context) override {
    KJ_REQUIRE(!std::exchange(used, true), "short continuation already consumed");
    auto handler = context.getParams().getResultsStreamHandler();
    KJ_REQUIRE(handler.hasExternalPusher(), "missing continuation pusher");
    pusher->fulfill(handler.getExternalPusher());
    pusher = nullptr;
    capnp::PipelineBuilder<Results> builder;
    builder.setCallPipeline(kj::mv(pipeline));
    context.setPipeline(builder.build());
    co_await wait();
    KJ_IF_SOME(error, failure) { kj::throwRecoverableException(error.clone()); }
    context.setResults(KJ_ASSERT_NONNULL(value));
  }
private:
  kj::Own<NativeExecutionByteCredit> credit;
  Pusher pusher;
  Target::Client pipeline;
  kj::Maybe<Reply> value;
  kj::Maybe<kj::Exception> failure;
  bool used = false;
  kj::ForkedPromise<void> ready;
};

inline kj::Promise<void> serve(Target::Client target, Params::Reader params, Result::Builder output,
    kj::Own<NativeExecutionByteCredit> credit, kj::Promise<void> timeout) {
  auto request = target.callRequest();
  copy(params, request);
  KJ_REQUIRE(withoutPusher(params), "short operation must not expose a capability");
  // A push, if any, waits for the original caller on the continuation.
  // It then crosses the same membrane as the returned external.
  auto deferred = kj::newPromiseAndFulfiller<capnp::Capability::Client>();
  request.getResultsStreamHandler().setExternalPusher(
      capnp::Capability::Client(kj::mv(deferred.promise)));
  auto running = kj::heap<Running>(request.send(), kj::mv(credit), kj::mv(deferred.fulfiller));
  co_await running->wait().exclusiveJoin(kj::mv(timeout));
  if (!running->put(output)) output.setMethodWait(kj::mv(running));
}
}  // namespace coworkerd::short_method
