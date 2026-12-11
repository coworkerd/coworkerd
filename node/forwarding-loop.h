#pragma once

#include "config.h"
#include "native-resource-plan.h"
#include "selected-ingress.h"
#include "coworkerd.capnp.h"
#include <capnp/compat/http-over-capnp.h>

#include <capnp/rpc-twoparty.h>
#include <kj/async-io.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace coworkerd {

class NativeExecutionOwner;
v1::rpc::ThreadedBootstrap::Client newLoopBindingBootstrap(v1::rpc::SelectedIngress::Client gateway,
    std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
    NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background);

// Bootstrap for a private node-internal channel. Its server and factory stay
// on CONTROL; the shared mailbox contains owned values only.
v1::rpc::SelectedIngress::Client newSelectedIngressGateway(SelectedIngressOwner& gateway,
    capnp::HttpOverCapnpFactory& factory, std::shared_ptr<SelectedIngressMailbox> mailbox,
    std::shared_ptr<NativeExecutionByteBudget> memory, BindingPreparationOwner* bindingOwner = nullptr);

kj::Own<kj::ConnectionReceiver> newInvocationListener(kj::Own<kj::ConnectionReceiver> listener,
    std::optional<ServerConfig::TcpKeepalive> keepalive, kj::Timer& timer,
    std::shared_ptr<InvocationSocketBudget> sockets, InvocationSocket kind);

// The control loop owns the Gateway capability. Each forwarding thread takes
// its listener and one end of a private control channel before accepting.
class ForwardingLoops {
public:
  ForwardingLoops(kj::LowLevelAsyncIoProvider& provider, SelectedIngressOwner& gateway,
      capnp::HttpOverCapnpFactory& factory, const IngressRoutingPublication& routing,
      const std::string& address, unsigned count, ServerConfig::TcpKeepalive keepalive,
      std::shared_ptr<InvocationSocketBudget> sockets,
      std::shared_ptr<NativeExecutionByteBudget> memory, BindingPreparationOwner* bindingOwner = nullptr,
      std::vector<std::string> bindingAddresses = {});
  ~ForwardingLoops() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(ForwardingLoops);

  uint16_t port() const { return boundPort; }
  kj::Promise<void> run(kj::Timer& timer);
  void beginDrain();
  void stopAccepting();
  kj::Promise<void> drain();

private:
  class Loop;
  void collectRefusals();
  kj::Promise<void> observeRefusals(kj::Timer& timer);
  SelectedIngressOwner& gateway;
  std::shared_ptr<SelectedIngressMailbox> mailbox;
  capnp::TwoPartyServer owner;
  uint16_t boundPort = 0;
  std::atomic<bool> draining{false};
  std::vector<std::unique_ptr<Loop>> loops;
};

}  // namespace coworkerd
