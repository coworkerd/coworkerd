#include "binding-rpc.h"
#include "binding-memory.h"
#include "short-method.h"
#include <algorithm>
#include <kj/async-io.h>

namespace {
namespace rpc = coworkerd::v1::rpc;
using namespace coworkerd::binding_rpc;

class Session final: public rpc::JsRpcSession::Server {
public:
  explicit Session(unsigned& destroyed): destroyed(destroyed) {}
  ~Session() noexcept { ++destroyed; }
private:
  unsigned& destroyed;
};

class Target final: public rpc::JsRpcTarget::Server {
public:
  Target(unsigned& calls, bool entry = false): calls(calls), entry(entry) {}
  kj::Promise<void> call(CallContext context) override {
    ++calls;
    auto params = context.getParams();
    if (entry) {
      KJ_REQUIRE(params.getMethodName() == JS_RPC_BIND_METHOD &&
          params.getOperation().which() == rpc::JsRpcTarget::CallParams::Operation::GET_PROPERTY);
      context.getResults().setCallPipeline(kj::heap<Target>(calls));
    } else {
      KJ_REQUIRE(params.getMethodName() == "read");
      auto bytes = params.getOperation().getCallWithArgs().getAs<capnp::Data>();
      KJ_REQUIRE(bytes.asChars() == kj::StringPtr("opaque-payload").asArray());
      context.getResults().getResult().setAs<capnp::Data>(bytes);
    }
    return kj::READY_NOW;
  }
private:
  unsigned& calls;
  bool entry;
};

class Dispatcher final: public rpc::EventDispatcher::Server {
public:
  Dispatcher(unsigned& calls, unsigned& destroyed): calls(calls), destroyed(destroyed) {}
  kj::Promise<void> jsRpcSession(JsRpcSessionContext context) override {
    context.getResults().setTopLevel(kj::heap<Target>(calls, true));
    context.getResults().setSession(kj::heap<Session>(destroyed));
    return kj::READY_NOW;
  }
private:
  unsigned& calls;
  unsigned& destroyed;
};

void retainedCapability(bool revoke) {
  auto io = kj::setupAsyncIo();
  unsigned calls = 0, accepted = 0, counted = 0, released = 0, sessionDestroyed = 0;
  auto ended = kj::newPromiseAndFulfiller<void>();
  auto revoked = kj::newPromiseAndFulfiller<void>();
  rpc::JsRpcTarget::Client retained = nullptr;
  {
    rpc::EventDispatcher::Client native(kj::heap<Dispatcher>(calls, sessionDestroyed));
    rpc::EventDispatcher::Client adapted(kj::heap<RpcDescriptorDispatcher>(kj::mv(native), [&] { ++accepted; }));
    auto started = adapted.jsRpcSessionRequest().send();
    auto target = capnp::membrane(capnp::Capability::Client(started.getTopLevel()),
        kj::refcounted<LeaseMembrane>(kj::mv(revoked.promise), [&] { ++counted; }, started.getSession(),
            kj::READY_NOW, kj::mv(ended.fulfiller), [&] { ++released; },
            [](const std::string&) { KJ_FAIL_REQUIRE("unexpected RPC failure"); })).castAs<rpc::JsRpcTarget>();
    auto request = target.callRequest();
    request.setMethodName("routing-envelope"); request.getOperation().setGetProperty();
    auto sent = request.send();
    // Keep the pipelined returned target, not the initial descriptor or session.
    retained = sent.getCallPipeline();
    sent.wait(io.waitScope);
    KJ_REQUIRE(accepted == 1 && calls == 1);
  }
  KJ_REQUIRE(!ended.promise.poll(io.waitScope) && released == 0 && sessionDestroyed == 0,
      "dropping the initial dispatcher must retain the returned capability's session");
  {
    auto request = retained.callRequest(); request.setMethodName("read");
    request.getOperation().getCallWithArgs().setAs<capnp::Data>(kj::StringPtr("opaque-payload").asBytes());
    auto response = request.send().wait(io.waitScope);
    KJ_REQUIRE(response.getResult().getAs<capnp::Data>().asChars() == kj::StringPtr("opaque-payload").asArray() && calls == 2);
  }
  if (revoke) {
    revoked.fulfiller->reject(coworkerd::tagRpcError(KJ_EXCEPTION(FAILED, "fixture lease ended"), "LEASE_EXPIRED"));
    auto error = kj::runCatchingExceptions([&] {
      auto request = retained.callRequest(); request.setMethodName("read");
      request.getOperation().getCallWithArgs().setAs<capnp::Data>(kj::StringPtr("opaque-payload").asBytes());
      request.send().wait(io.waitScope);
    });
    KJ_REQUIRE(error != kj::none && coworkerd::rpcFailureCode(KJ_ASSERT_NONNULL(error)) == "LEASE_EXPIRED");
    KJ_REQUIRE(calls == 2, "revoked retained capability must not reach its target");
  }
  retained = nullptr;
  io.provider->getTimer().timeoutAfter(2 * kj::SECONDS, kj::mv(ended.promise)).wait(io.waitScope);
  KJ_REQUIRE(released == 1 && sessionDestroyed == 1 && counted >= 2,
      "last capability release must settle its membrane and native session exactly once");
}
// Model the threaded kernel's private bind name. A tenant method with
// that name must still run as an ordinary call on the actor.
void directMethod() {
  auto io = kj::setupAsyncIo();
  class Native final: public rpc::JsRpcTarget::Server {
  public:
    explicit Native(unsigned& calls): calls(calls) {}
    kj::Promise<void> call(CallContext context) override {
      auto params = context.getParams();
      auto op = params.getOperation();
      KJ_REQUIRE(op.isCallWithArgs());
      if (++calls == 1) {
        KJ_REQUIRE(params.isMethodName() && params.getMethodName() == "ping");
        KJ_REQUIRE(!op.hasCallWithArgs(), "an absent argument list must stay absent");
      } else {
        KJ_REQUIRE(params.isMethodPath() && params.getMethodPath().size() == 1);
        KJ_REQUIRE(params.getMethodPath()[0] == JS_RPC_BIND_METHOD);
        KJ_REQUIRE(params.getResultsStreamHandler().hasExternalPusher());
        auto bytes = op.getCallWithArgs().getAs<capnp::Data>();
        context.getResults().getResult().setAs<capnp::Data>(bytes);
      }
      return kj::READY_NOW;
    }
    unsigned& calls;
  };
  unsigned calls = 0;
  rpc::JsRpcTarget::Client native(kj::heap<Native>(calls));
  rpc::JsRpcTarget::Client target(kj::heap<BoundMethodTarget>(kj::cp(native)));
  auto ping = target.callRequest();
  ping.setMethodName("ping");
  ping.send().wait(io.waitScope);
  auto request = target.callRequest();
  request.setMethodName(JS_RPC_BIND_METHOD);
  request.getResultsStreamHandler().setExternalPusher(kj::mv(native));
  request.getOperation().getCallWithArgs().setAs<capnp::Data>(kj::StringPtr("opaque").asBytes());
  auto reply = request.send().wait(io.waitScope);
  KJ_REQUIRE(calls == 2 && reply.getResult().getAs<capnp::Data>().asChars() == kj::StringPtr("opaque").asArray());
}

namespace method = coworkerd::short_method;
using Budget = coworkerd::NativeExecutionByteBudget;
using Credit = coworkerd::NativeExecutionByteCredit;
constexpr auto BINDING = coworkerd::NativeExecutionBytes::BINDING;
// A second interface on the same capability, like JsValue.ExternalPusher.
constexpr uint64_t PUSH = 0xcde011045626a0d1ull;

class OrderedTarget final: public rpc::JsRpcTarget::Server {
public:
  explicit OrderedTarget(std::string& order): order(order) {}
  DispatchCallResult dispatchCall(uint64_t id, uint16_t methodId,
      capnp::CallContext<capnp::AnyPointer, capnp::AnyPointer> context) override {
    auto params = context.getParams().getAs<method::Params>();
    if (id == PUSH) {
      KJ_REQUIRE(methodId == 1 && params.getMethodName() == "stream");
      order += 'P';
    } else {
      KJ_REQUIRE(id == JS_RPC_TARGET_TYPE_ID && methodId == 0 && params.getMethodName() == "read" &&
          params.getResultsStreamHandler().hasExternalPusher());
      order += 'C';
    }
    context.initResults().initAs<method::Results>();
    return {kj::READY_NOW, false, true};
  }
private:
  std::string& order;
};

enum class Opening { METHOD, PUSH_FIRST, CANCEL };
void joinedMethod(Opening mode) {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  auto memory = std::make_shared<Budget>(method::CREDIT);
  auto opening = kj::newPromiseAndFulfiller<rpc::JsRpcTarget::Client>();
  std::string order;
  std::weak_ptr<method::Pending> owner;
  {
    auto pending = std::make_shared<method::Pending>();
    pending->credit = std::make_unique<Credit>(memory, BINDING, method::CREDIT);
    owner = pending;
    rpc::JsRpcTarget::Client join(kj::heap<method::Join>(pending, kj::mv(opening.promise)));
    kj::Maybe<capnp::RemotePromise<capnp::AnyPointer>> pushed;
    if (mode == Opening::PUSH_FIRST) {
      auto push = join.typelessRequest(PUSH, 1, kj::none, {});
      push.initAs<method::Params>().setMethodName("stream");
      pushed.emplace(push.send());
    }
    auto request = join.callRequest();
    request.setMethodName("read");
    request.getOperation().getCallWithArgs().setAs<capnp::Data>(kj::StringPtr("arg").asBytes());
    request.getResultsStreamHandler().setExternalPusher(kj::heap<OrderedTarget>(order));
    auto sent = request.send();
    KJ_REQUIRE(!sent.poll(wait) && order.empty());
    if (mode == Opening::PUSH_FIRST) {
      KJ_REQUIRE(!pending->call, "a preceding push must keep the method on ordinary RPC");
    } else {
      KJ_REQUIRE(bool(pending->call));
      auto copy = pending->call->getRoot<method::Params>().asReader();
      KJ_REQUIRE(copy.getMethodName() == "read" && method::withoutPusher(copy) &&
          copy.getOperation().getCallWithArgs().getAs<capnp::Data>().asChars() == kj::StringPtr("arg").asArray());
    }
    pending.reset();
    KJ_REQUIRE(!owner.expired() && memory->snapshot()[static_cast<size_t>(BINDING)] == method::CREDIT);
    if (mode != Opening::CANCEL) {
      opening.fulfiller->fulfill(rpc::JsRpcTarget::Client(kj::heap<OrderedTarget>(order)));
      KJ_IF_SOME(first, pushed) { first.wait(wait); }
      sent.wait(wait);
      KJ_REQUIRE(order == (mode == Opening::PUSH_FIRST ? "PC" : "C"));
    }
  }
  kj::evalLast([] {}).wait(wait);
  KJ_REQUIRE(owner.expired() && memory->snapshot() == Budget::Totals{});
  if (mode == Opening::CANCEL) {
    KJ_REQUIRE(!opening.fulfiller->isWaiting() && order.empty());
  }
}

enum class Outcome { VALUE, EXTERNAL, CANCEL };
struct MethodState {
  unsigned calls = 0, released = 0;
  std::string pushes;
};

class MethodOwner final: public method::Relay {
public:
  MethodOwner(Outcome mode, MethodState& state): mode(mode), state(state) {}
  kj::Promise<void> call(CallContext context) override {
    ++state.calls;
    auto params = context.getParams();
    KJ_REQUIRE(params.getMethodName() == "read" && params.getResultsStreamHandler().hasExternalPusher());
    if (mode == Outcome::CANCEL) {
      // The pushed result can only reach the caller once Resume has
      // supplied the original pusher to the already submitted call.
      auto pusher = params.getResultsStreamHandler().getExternalPusher();
      auto push = pusher.typelessRequest(PUSH, 1, kj::none, {});
      push.initAs<method::Params>().setMethodName("stream");
      return push.send().ignoreResult().then([]() -> kj::Promise<void> { return kj::NEVER_DONE; })
          .attach(kj::defer([&state = state] { ++state.released; }));
    }
    auto result = context.getResults();
    result.setCallPipeline(kj::heap<OrderedTarget>(state.pushes));
    auto value = result.getResult().initAs<rpc::ShortJsValueShape>();
    // An out-of-band stream adds no embedded capability to the result.
    if (mode == Outcome::EXTERNAL) value.initExternals(1);
    return kj::READY_NOW;
  }
private:
  Outcome mode;
  MethodState& state;
};

void runningMethod(Outcome mode) {
  auto io = kj::setupAsyncIo();
  auto& wait = io.waitScope;
  auto memory = std::make_shared<Budget>(method::CREDIT);
  MethodState state;
  {
    capnp::MallocMessageBuilder params, result;
    auto op = params.initRoot<method::Params>();
    op.setMethodName("read");
    auto out = result.initRoot<method::Result>();
    kj::Promise<void> receipt = kj::NEVER_DONE;
    if (mode == Outcome::CANCEL) receipt = kj::READY_NOW;
    method::serve(kj::heap<MethodOwner>(mode, state), op.asReader(), out,
        kj::heap<Credit>(memory, BINDING, method::CREDIT), kj::mv(receipt)).wait(wait);
    if (mode == Outcome::VALUE) {
      KJ_REQUIRE(out.isMethodValue() && method::inlineResult(out.getMethodValue().asReader()));
    } else {
      KJ_REQUIRE(out.isMethodWait(), "an external or unfinished result needs a continuation");
      rpc::JsRpcTarget::Client resume(kj::heap<method::Resume>(out.getMethodWait()));
      auto request = resume.callRequest();
      request.getResultsStreamHandler().setExternalPusher(kj::heap<OrderedTarget>(state.pushes));
      auto sent = request.send();
      if (mode == Outcome::EXTERNAL) {
        auto reply = sent.wait(wait);
        KJ_REQUIRE(reply.getResult().getAs<rpc::ShortJsValueShape>().getExternals().size() == 1 &&
            reply.hasCallPipeline() && !method::inlineResult(reply));
      } else {
        KJ_REQUIRE(!sent.poll(wait) && state.pushes == "P" && state.released == 0);
        KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(BINDING)] == method::CREDIT);
      }
    }
  }
  kj::evalLast([] {}).wait(wait);
  KJ_REQUIRE(state.calls == 1 && memory->snapshot() == Budget::Totals{});
  if (mode == Outcome::CANCEL) { KJ_REQUIRE(state.released == 1); }
}

void propsReservation() {
  auto memory = std::make_shared<coworkerd::NativeExecutionByteBudget>(65536);
  std::shared_ptr<capnp::MallocMessageBuilder> copied;
  {
    capnp::MallocMessageBuilder source;
    auto bytes = source.initRoot<capnp::AnyPointer>().initAs<capnp::Data>(16384);
    std::fill(bytes.begin(), bytes.end(), 0x5a);
    auto small = std::make_shared<coworkerd::NativeExecutionByteBudget>(4096);
    bool refused = false;
    try {
      (void)coworkerd::copyBindingProps(source.getRoot<capnp::AnyPointer>().asReader(), small);
    } catch (const coworkerd::BindingMemoryRefused& error) {
      refused = coworkerd::rpcFailureCode(error.rpcError()) == "OVERLOADED";
    }
    KJ_REQUIRE(refused && small->snapshot() == coworkerd::NativeExecutionByteBudget::Totals{},
        "failed props reservation must retain neither bytes nor capabilities");
    copied = coworkerd::copyBindingProps(source.getRoot<capnp::AnyPointer>().asReader(), memory);
  }
  KJ_REQUIRE(memory->snapshot()[static_cast<size_t>(coworkerd::NativeExecutionBytes::BINDING)] >= 16384);
  auto bytes = copied->getRoot<capnp::AnyPointer>().getAs<capnp::Data>();
  KJ_REQUIRE(bytes.size() == 16384 && std::all_of(bytes.begin(), bytes.end(), [](auto byte) { return byte == 0x5a; }));
  copied.reset();
  KJ_REQUIRE(memory->snapshot() == coworkerd::NativeExecutionByteBudget::Totals{},
      "props message lifetime must return its byte reservation exactly once");
}
void httpMetadataReservation() {
  using namespace coworkerd;
  auto table = kj::HttpHeaderTable::Builder().build();
  kj::HttpHeaders headers(*table);
  headers.add("X-Fixture", "owned-value");
  const auto expected = sizeof(kj::HttpHeaders) + kj::StringPtr("https://binding.test/path").size() +
      9 + 11 + sizeof(std::pair<std::string, std::string>);
  auto memory = std::make_shared<NativeExecutionByteBudget>(expected);
  auto denied = std::make_shared<NativeExecutionByteBudget>(expected - 1);
  bool refused = false;
  try {
    reserveBindingHttpMetadata(denied, "https://binding.test/path", headers);
  } catch (const BindingMemoryRefused& error) { refused = rpcFailureCode(error.rpcError()) == "OVERLOADED"; }
  KJ_REQUIRE(refused);
  KJ_REQUIRE(denied->snapshot() == NativeExecutionByteBudget::Totals{});
  {
    auto credit = reserveBindingHttpMetadata(memory, "https://binding.test/path", headers);
    const auto totals = memory->snapshot();
    KJ_REQUIRE(totals[static_cast<size_t>(NativeExecutionBytes::BINDING)] == expected);
    KJ_REQUIRE(totals[static_cast<size_t>(NativeExecutionBytes::INGRESS)] == 0);
  }
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{});
}
}  // namespace
int main() {
  directMethod();
  for (auto mode: {Opening::METHOD, Opening::PUSH_FIRST, Opening::CANCEL}) joinedMethod(mode);
  for (auto mode: {Outcome::VALUE, Outcome::EXTERNAL, Outcome::CANCEL}) runningMethod(mode);
  httpMetadataReservation();
  propsReservation();
  retainedCapability(false);
  retainedCapability(true);
}
