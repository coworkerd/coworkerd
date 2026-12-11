#include "binding-rpc.h"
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
}  // namespace
int main() { retainedCapability(false); retainedCapability(true); }
