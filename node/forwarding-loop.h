#pragma once

#include "config.h"
#include "managed-websocket-delivery.h"
#include "member-directory.h"
#include "native-resource-plan.h"
#include "peer-auth.h"
#include "peer-capabilities.h"
#include "peer-execution.h"
#include "peer-purpose-router.h"
#include "peer-session-budget.h"
#include "peer-session-pool.h"
#include "selected-ingress.h"
#include "coworkerd.capnp.h"
#include <capnp/compat/http-over-capnp.h>

#include <capnp/rpc-twoparty.h>
#include <kj/async-io.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace coworkerd {

class NativeExecutionOwner;
class AssetLayer;
class AssetReader;
class AssetStats;
namespace catalog { class ResidentAssets; }

struct ForwardingAssetConfig {
  AssetReader& reader;
  AssetStats& stats;
  double ttlMs;
  const catalog::ResidentAssets* resident = nullptr;
};

struct BindingFrameRoute {
  v1::rpc::SelectedIngress::Client gateway;
  std::shared_ptr<SelectedIngressMailbox> mailbox;
  const kj::HttpHeaderTable& headers;
  AcceptingWebSocketReports* acceptingReports = nullptr;
};
v1::rpc::ManagedSocketOutput::Client newBindingSocketOwner(std::shared_ptr<ManagedSocketWriteSlot> slot,
    std::weak_ptr<ManagedSocketWriteOwner::Endpoint> endpoint, BindingFrameRoute route,
    std::shared_ptr<NativeExecutionByteBudget> memory, NativeExecutionOwner& native,
    capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background);

v1::rpc::ThreadedBootstrap::Client newLoopBindingBootstrap(v1::rpc::SelectedIngress::Client gateway,
    std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
    NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, kj::Timer& timer, kj::TaskSet& background,
    AcceptingWebSocketReports* socketReports = nullptr, AssetLayer* assets = nullptr);

kj::Promise<DurableSocketResult> openManagedWebSocketFrame(v1::rpc::SelectedIngress::Client gateway,
    std::shared_ptr<SelectedIngressMailbox> mailbox, std::shared_ptr<NativeExecutionByteBudget> memory,
    NativeExecutionOwner& native, capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers,
    kj::Timer& timer, kj::TaskSet& background, std::string id, ParkedWebSocket::Owner owner,
    ManagedSocketInput::Frame input);

std::unique_ptr<IngressAttemptOpener> newControlIngressAttemptOpener(
    v1::rpc::IngressExecutionTransport::Client transport,
    std::shared_ptr<const SelectedIngressRequest> selected, capnp::HttpOverCapnpFactory& factory,
    std::shared_ptr<NativeExecutionByteBudget> memory, bool ownsCallerLease = false);

using ObjectCallerLeaseFactory = kj::Own<CallerLeaseServer>(*)(kj::Timer&, std::shared_ptr<RequestLease>);

// Lives entirely on CONTROL. The caller owns the metadata until admission
// settles. Only a real fallback needs to export a capability to the peer loop.
struct ShortObjectAdmission {
  using Params = v1::rpc::PeerControl::PreparePeerObjectParams;
  virtual kj::Promise<void> admitShort(Params::Reader, v1::rpc::InvocationOpenResult::Builder) = 0;
  virtual ~ShortObjectAdmission() noexcept(false) = default;
};

// Optional peer listener & outbound peer-session configuration for
// ForwardingLoops. When omitted, ForwardingLoops handles only public ingress.
struct ForwardingPeerConfig {
  const MemberDirectoryPublication* memberDirectory = nullptr;
  const PeerAuth* peerAuth = nullptr;
  std::shared_ptr<PeerInboundSessionBudget> inboundBudget;
  std::shared_ptr<PeerPurposeRouter> purposeRouter;
  std::shared_ptr<PeerInvocationMailbox> peerInvocationMailbox;
  std::shared_ptr<SelectedIngressMailbox> peerObjectMailbox;
  std::shared_ptr<PeerCallerLeaseControl::Mailbox> peerCallerLeases;
  ObjectCallerLeaseFactory newObjectCallerLease = nullptr;
  std::function<v1::rpc::PeerControl::Client()> createPeerControl;
  PeerCapabilities advertisedCapabilities = 0;
  std::function<kj::Own<ShortObjectAdmission>()> createShortAdmission;
};

// Bootstrap for a private node-internal channel. Its server and factory stay
// on CONTROL; the shared mailbox contains owned values only.
v1::rpc::SelectedIngress::Client newSelectedIngressGateway(SelectedIngressOwner& gateway,
    capnp::HttpOverCapnpFactory& factory, std::shared_ptr<SelectedIngressMailbox> mailbox,
    std::shared_ptr<NativeExecutionByteBudget> memory, BindingPreparationOwner* bindingOwner = nullptr,
    std::function<v1::rpc::PeerControl::Client()> createPeerControl = {});

kj::Own<kj::ConnectionReceiver> newInvocationListener(kj::Own<kj::ConnectionReceiver> listener,
    std::optional<ServerConfig::TcpKeepalive> keepalive, kj::Timer& timer,
    std::shared_ptr<InvocationSocketBudget> sockets, InvocationSocket kind);

#ifdef __linux__
kj::Maybe<kj::OwnFd> tryReserveListenerPort(uint16_t port);
#endif

// Resolve each endpoint once and hold Linux port reservations for the lifetime of the listeners.
class NodeListenPlan {
public:
  NodeListenPlan(kj::AsyncIoContext& io, const std::string& ingressAddress, const std::string& peerAddress = {});
  void reserveConfiguredPorts();
  uint64_t extraDescriptors(unsigned forwardingLoops) const;

private:
  friend class ForwardingLoops;
  kj::Array<kj::NetworkAddress::UnixListenAddress> ingressAddresses, peerAddresses;
  std::map<uint16_t, kj::OwnFd> reservations;
};

// The control loop owns the Gateway capability. Each forwarding thread takes
// its listener and one end of a private control channel before accepting.
class ForwardingLoops {
public:
  ForwardingLoops(kj::LowLevelAsyncIoProvider& provider, SelectedIngressOwner& gateway,
      capnp::HttpOverCapnpFactory& factory, const IngressRoutingPublication& routing,
      std::unique_ptr<NodeListenPlan> listenPlan, unsigned count, ServerConfig::TcpKeepalive keepalive,
      std::shared_ptr<InvocationSocketBudget> sockets,
      std::shared_ptr<NativeExecutionByteBudget> memory, BindingPreparationOwner* bindingOwner = nullptr,
      std::vector<std::string> bindingAddresses = {},
      std::optional<ForwardingPeerConfig> peerConfig = std::nullopt, bool traceOwnerForTest = false,
      std::optional<ForwardingAssetConfig> assetConfig = std::nullopt,
      std::shared_ptr<DurableSocketFrameBudget> socketFrames = nullptr);
  ~ForwardingLoops() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(ForwardingLoops);

  uint16_t port() const { return boundPort; }
  uint16_t peerPort() const { return boundPeerPort; }
  uint64_t peerMessagesSent() const;
  uint64_t peerMessagesReceived() const;
  std::map<std::string, PeerSessionPool::AggregatedPeerMetrics> peerConnectionMetrics() const;
  std::string peerConnectionsJson() const;
  kj::Promise<void> run(kj::Timer& timer);
  void beginDrain();
  void stopAccepting();
  void cutIngressAssets();
  kj::Promise<void> drain();

private:
  class Loop;
  void collectReports();
  kj::Promise<void> observeReports(kj::Timer& timer);
  SelectedIngressOwner& gateway;
  std::shared_ptr<SelectedIngressMailbox> mailbox;
  uint16_t boundPort = 0;
  uint16_t boundPeerPort = 0;
  std::atomic<bool> draining{false};
  std::unique_ptr<NodeListenPlan> listenPlan;
  std::vector<std::unique_ptr<Loop>> loops;
};

}  // namespace coworkerd
