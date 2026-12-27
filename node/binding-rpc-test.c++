#include "binding-rpc.h"
#include "binding-memory.h"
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
  auto memory = std::make_shared<NativeExecutionByteBudget>(8192);
  auto denied = std::make_shared<NativeExecutionByteBudget>(4096);
  bool refused = false;
  try {
    reserveBindingHttpMetadata(denied, "https://binding.test/path", headers);
  } catch (const BindingMemoryRefused& error) { refused = rpcFailureCode(error.rpcError()) == "OVERLOADED"; }
  KJ_REQUIRE(refused);
  KJ_REQUIRE(denied->snapshot() == NativeExecutionByteBudget::Totals{});
  {
    auto credit = reserveBindingHttpMetadata(memory, "https://binding.test/path", headers);
    const auto totals = memory->snapshot();
    KJ_REQUIRE(totals[static_cast<size_t>(NativeExecutionBytes::BINDING)] ==
        4096 + kj::StringPtr("https://binding.test/path").size() + 9 + 11 + 256);
    KJ_REQUIRE(totals[static_cast<size_t>(NativeExecutionBytes::INGRESS)] == 0);
  }
  KJ_REQUIRE(memory->snapshot() == NativeExecutionByteBudget::Totals{});
}
}  // namespace
int main() { directMethod(); httpMetadataReservation(); propsReservation(); retainedCapability(false); retainedCapability(true); }
