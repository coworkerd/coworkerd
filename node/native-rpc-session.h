#pragma once

#include "coworkerd.capnp.h"
#include "rpc-clock.h"

#include <capnp/membrane.h>
#include <memory>

namespace coworkerd {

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
    KJ_REQUIRE(rpc.get() == nullptr, "native RPC session is already established");
    rpc = kj::heap<CoarseTwoPartyClient>(stream(), options);
    bootstrap = rpc->bootstrap().castAs<v1::rpc::WorkerdBootstrap>();
    return bootstrap;
  }

  v1::rpc::EventDispatcher::Client retainInvocation(v1::rpc::EventDispatcher::Client dispatcher) {
    return capnp::membrane(kj::mv(dispatcher), kj::refcounted<InvocationLifetime>(shared_from_this()));
  }

private:
  NativeRpcSession() = default;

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

  kj::Own<kj::AsyncIoStream> socket;
  kj::Own<CoarseTwoPartyClient> rpc;
  v1::rpc::WorkerdBootstrap::Client bootstrap = nullptr;
};

}  // namespace coworkerd
