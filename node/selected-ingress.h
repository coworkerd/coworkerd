#pragma once

#include "ingress-routing.h"
#include "managed-websocket-delivery.h"
#include "invocation-rejection.h"
#include "native-resource-plan.h"
#include "execution-grant-handoff.h"
#include "ingress-execution-control.h"
#include "peer-execution.h"
#include "websocket-policy-reports.h"

#include <kj/compat/http.h>
#include <capnp/message.h>
#include <atomic>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include <variant>

namespace coworkerd {

// The forwarding loop moves this credit into the selection. Only CONTROL may
// finish it after publication. Cancellation before handoff releases it with
// the last reference, even when CONTROL never consumes the mailbox ticket.
class IngressWait {
public:
  IngressWait() = default;
  explicit IngressWait(std::shared_ptr<InvocationSocketBudget> sockets) { begin(std::move(sockets)); }
  IngressWait(IngressWait&&) = default;
  IngressWait& operator=(IngressWait&&) = delete;
  ~IngressWait() { finish(); }
  void begin(std::shared_ptr<InvocationSocketBudget> sockets) {
    KJ_ASSERT(!budget, "ingress wait already started");
    decision = sockets->beginIngressWait();
    if (decision == InvocationSocketBudget::IngressDecision::WAITING) budget = std::move(sockets);
  }
  bool startAsset() {
    if (!budget || !budget->startIngressAsset()) return false;
    servingAsset = true;
    return true;
  }
  void handoffAsset() {
    KJ_ASSERT(budget != nullptr && servingAsset);
    decision = budget->handoffIngressAsset();
    servingAsset = false;
    if (decision != InvocationSocketBudget::IngressDecision::WAITING) budget.reset();
  }
  bool waiting() const {
    return decision == InvocationSocketBudget::IngressDecision::WAITING && budget && !servingAsset;
  }
  bool overBudget() const { return decision == InvocationSocketBudget::IngressDecision::OVER_BUDGET; }
  void finish() const {
    if (budget) {
      if (servingAsset) budget->endIngressAsset();
      else budget->endIngressWait();
      budget.reset();
    }
  }
private:
  InvocationSocketBudget::IngressDecision decision = InvocationSocketBudget::IngressDecision::DRAINING;
  mutable std::shared_ptr<InvocationSocketBudget> budget;
  bool servingAsset = false;
};

// Owned request metadata for CONTROL preparation. The body, response and KJ
// header table stay on the accepting loop; no borrowed StringPtr crosses it.
struct IngressHttpMetadata {
  kj::HttpMethod method;
  std::string url;
  std::vector<std::pair<std::string, std::string>> headers;
  IngressWait wait;
  bool webSocket = false;
};

inline std::string ingressHost(std::string host) {
  if (host.starts_with('[')) {
    const auto close = host.find(']');
    return close == std::string::npos ? host : host.substr(0, close + 1);
  }
  return host.substr(0, host.find(':'));
}

inline std::string ingressPath(const std::string& url) { return url.substr(0, url.find('?')); }

// One in-flight placement attempt. Each retry gets a fresh ticket. Delayed
// replies cannot consume a later candidate's grant. Only the accepting loop
// or cancellation can take ownership of the pending delivery.
class IngressAttemptMailbox {
public:
  // A public local grant may start HTTP as soon as the target accepts it.
  // The only competing decision is withdrawal (e.g. the drain deadline).
  // A refusal never calls commitLocal(): CONTROL can still offer another
  // candidate. Neither side can override a decision that has already won.
  bool commitLocal() noexcept {
    auto expected = Decision::PENDING;
    return decision.compare_exchange_strong(expected, Decision::LOCAL);
  }
  bool endPlacement() noexcept {
    auto expected = Decision::PENDING;
    return decision.compare_exchange_strong(expected, Decision::ENDED) || expected == Decision::ENDED;
  }
  bool pendingPlacement() const noexcept { return decision.load() == Decision::PENDING; }

  std::shared_ptr<ManagedSocketWriteSlot> socketOutput() {
    std::lock_guard lock(mutex);
    if (!output) output = std::make_shared<ManagedSocketWriteSlot>();
    return output;
  }
  uint64_t put(ExecutionGrant grant, const std::shared_ptr<NativeExecutionByteBudget>& budget) {
    KJ_REQUIRE(!grant.direct, "CONTROL-local execution cannot cross owners");
    auto memory = ExecutionGrantHandoff::chargeDelivery(budget, grant);
    KJ_REQUIRE(memory->isAcquired(), "node ingress attempt delivery memory");
    auto delivery = std::make_unique<Delivery>(Delivery{std::move(grant), std::move(memory)});
    std::lock_guard lock(mutex);
    KJ_REQUIRE(!pending && next != UINT64_MAX, "overlapping ingress placement attempts");
    pending = std::move(delivery);
    return ++next;
  }
  std::optional<ExecutionGrantHandoff::Delivery> take(uint64_t ticket) {
    auto delivery = withdraw(ticket);
    if (!delivery) return {};
    return std::move(*delivery);
  }
  void cancel(uint64_t ticket) {
    // Destroy the withdrawn grant (including its return tokens) outside the lock.
    withdraw(ticket);
  }
private:
  enum class Decision : uint8_t { PENDING, LOCAL, ENDED };
  std::atomic<Decision> decision = Decision::PENDING;
  using Delivery = ExecutionGrantHandoff::Delivery;
  std::unique_ptr<Delivery> withdraw(uint64_t ticket) {
    std::lock_guard lock(mutex);
    if (ticket != next) return {};
    return std::move(pending);
  }
  std::mutex mutex;
  uint64_t next = 0;
  std::unique_ptr<Delivery> pending;
  friend struct SelectedIngressRequest;
  std::shared_ptr<ManagedSocketWriteSlot> output;
};

class AssetReader;

struct BindingAssetSelection {
  std::shared_ptr<const VersionDefinition> version;
  double deadline;
  bool assetsOnly;
  // Optional immutable package reader. No loop-local state.
  std::shared_ptr<AssetReader> reader;
};

class BindingAssetHandoff {
public:
  void publish(BindingAssetSelection selected) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(!selection.has_value(), "a Binding may prepare only one asset selection");
    selection = std::move(selected);
  }

  std::optional<BindingAssetSelection> take() {
    std::lock_guard lock(mutex);
    return std::exchange(selection, std::nullopt);
  }

private:
  std::mutex mutex;
  std::optional<BindingAssetSelection> selection;
};

struct PreparedIngressExecution;
struct SelectedIngressRequest;

// CONTROL alone can redeem a local receiver. The request only names a
// forwarding loop and a non-reused number, never the attempt or a KJ client.
class PeerObjectGrants {
public:
  virtual kj::Promise<void> offer(std::shared_ptr<const SelectedIngressRequest> selected,
      PreparedIngressExecution execution) = 0;
  virtual kj::Promise<RemotePeerAttemptResult> forward(
      std::shared_ptr<const SelectedIngressRequest> selected, RemotePeerAttempt attempt,
      kj::Own<IngressExecutionPolicy> policy, std::shared_ptr<RequestLease> caller) = 0;
};

// The credit is acquired before retaining a version and survives owner handoff.
// No event-loop objects or mutable deployment state cross this boundary.
struct SelectedIngressRequest {
  std::string host, path;
  DeploymentState::Selection selection;
  std::unique_ptr<NativeExecutionByteCredit> memory;
  std::optional<IngressHttpMetadata> http;
  std::optional<ExecutionGrantHandoff::Sender> grantReturn;
  // Producer timestamp for cancellation while CONTROL is still placing a
  // remote candidate. No CONTROL timer/lease crosses to the accepting owner.
  std::shared_ptr<std::atomic<int64_t>> releasedAtNanos = std::make_shared<std::atomic<int64_t>>(-1);
  std::shared_ptr<IngressAttemptMailbox> attempts = std::make_shared<IngressAttemptMailbox>();
  // Binding descriptors are owned metadata; native props stay on their loop.
  std::optional<std::string> binding;
  // No Cap'n Proto reader or builder crosses loops with the debit.
  std::unique_ptr<EnqueuedDebit> bindingDebit;
  bool bindingRpc = false;
  // Set before publishing to CONTROL. Count accepted object events, not
  // packets, lease updates or unsuccessful placement attempts.
  enum class Delivery { DISPATCHER, GET, METHOD, BIND };
  Delivery peerDelivery = Delivery::DISPATCHER;
  uint64_t objectReceiver = 0;
  std::weak_ptr<PeerObjectGrants> objectGrants;
  std::optional<WebSocketBindingObservation> bindingSocketObservation;
  bool bindingHasProps = false;
  std::shared_ptr<BindingAssetHandoff> bindingAsset;
  // Share the attempts lock, but keep the peer slot on the request. The
  // socket output can retain 'attempts' after a WebSocket upgrade.
  mutable std::unique_ptr<RemotePeerAttemptMailbox> peer;
  RemotePeerAttemptMailbox& peerAttempts() const {
    std::lock_guard lock(attempts->mutex);
    if (!peer) peer = std::make_unique<RemotePeerAttemptMailbox>();
    return *peer;
  }
  std::shared_ptr<PeerCallerLeaseOffer> callerLease;
  // Set on the accepting loop, before publishing the request to CONTROL.
  bool mayServeAssets = false;
  std::optional<double> assetRouteDeadline;
  std::shared_ptr<WebSocketPolicyReports> socketReports;
  std::optional<ManagedWebSocketDelivery> socketFrame;
  bool isInternalCall() const { return binding.has_value() || socketFrame.has_value(); }
};

inline std::shared_ptr<const SelectedIngressRequest> selectIngressRequest(
    IngressRoutingPublication::Reader& reader, std::shared_ptr<NativeExecutionByteBudget> budget,
    std::string host, std::string path, uint64_t bytes) {
  auto credit = std::make_unique<NativeExecutionByteCredit>(
      std::move(budget), NativeExecutionBytes::INGRESS, std::max<uint64_t>(sizeof(SelectedIngressRequest), bytes));
  if (!credit->isAcquired()) return {};
  const auto* view = reader.get();
  KJ_REQUIRE(view != nullptr, "ingress routing requires a published view");
  return std::make_shared<const SelectedIngressRequest>(SelectedIngressRequest{
      host, path, view->select(host, path), std::move(credit)});
}

// A file deployment selects from the loop's published view. For on-demand
// tenants CONTROL owns selection, including assets. In that case capture
// only the charged request and leave the selection empty until admission.
inline std::shared_ptr<SelectedIngressRequest> captureIngressRequest(
    IngressRoutingPublication::Reader* reader, std::shared_ptr<NativeExecutionByteBudget> budget,
    kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
    std::optional<ExecutionGrantHandoff::Sender> grantReturn = {}, IngressWait wait = {}) {
  std::string host = "localhost";
  KJ_IF_SOME(value, headers.get(kj::HttpHeaderId::HOST)) { host = value.cStr(); }
  host = ingressHost(std::move(host));
  auto path = ingressPath(url.cStr());
  uint64_t bytes = sizeof(SelectedIngressRequest);
  const auto add = [&](uint64_t value) {
    KJ_REQUIRE(value <= UINT64_MAX - bytes, "ingress metadata size overflow");
    bytes += value;
  };
  add(url.size()); add(host.size()); add(path.size());
  size_t headerCount = 0;
  headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    // Account for headers at ingress even when the file route does not need
    // a second copy on CONTROL. Keep the same charge on both routes.
    add(name.size()); add(value.size()); add(sizeof(decltype(IngressHttpMetadata::headers)::value_type));
    ++headerCount;
  });
  auto credit = std::make_unique<NativeExecutionByteCredit>(budget, NativeExecutionBytes::INGRESS, bytes);
  if (!credit->isAcquired()) return {};
  DeploymentState::Selection selection;
  bool mayServeAssets = false;
  if (reader) {
    const auto* view = reader->get();
    KJ_REQUIRE(view != nullptr, "ingress routing requires a published view");
    selection = view->select(host, path);
    mayServeAssets = selection.version && selection.version->assets && view->mayServeAssets(selection.workerId);
  }
  IngressHttpMetadata metadata{method, std::string(url.cStr(), url.size()), {}, std::move(wait)};
  // The published route is already selected. CONTROL needs the upgrade
  // decision, never the full header list. Catalog resolution can still
  // inspect arbitrary headers, so it owns a snapshot across the handoff.
  metadata.webSocket = headers.isWebSocket();
  if (!reader) {
    metadata.headers.reserve(headerCount);
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      metadata.headers.emplace_back(std::string(name.cStr(), name.size()),
          std::string(value.cStr(), value.size()));
    });
  }
  auto request = std::make_shared<SelectedIngressRequest>(SelectedIngressRequest{
      std::move(host), std::move(path), std::move(selection), std::move(credit), std::move(metadata),
      std::move(grantReturn)});
  request->mayServeAssets = mayServeAssets;
  if (request->grantReturn && method == kj::HttpMethod::GET && request->http->webSocket) {
    request->socketReports = WebSocketPolicyReports::reserve(std::move(budget));
  }
  return request;
}

// A ticket is consumed at most once. The sender owns the record while waiting;
// cancellation removes its weak entry without retaining its version or credit.
class SelectedIngressMailbox {
public:
  // Management requests and CONNECT use the private CONTROL service without
  // a route selection. Keep their headers bounded even when CONTROL stalls,
  // independently of tenant pressure so state and drain remain reachable.
  NativeExecutionByteCredit reserveControlHeaders(kj::StringPtr target, const kj::HttpHeaders& headers) const {
    uint64_t bytes = sizeof(kj::HttpHeaders) + target.size();
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      bytes += name.size() + value.size() + sizeof(std::pair<std::string, std::string>);
    });
    return {controlMemory, NativeExecutionBytes::INGRESS, bytes};
  }
  uint64_t put(const std::shared_ptr<const SelectedIngressRequest>& request) {
    std::lock_guard lock(mutex);
    KJ_REQUIRE(next != UINT64_MAX, "selected ingress ticket exhausted");
    const auto id = ++next;
    pending.emplace(id, request);
    return id;
  }
  std::shared_ptr<const SelectedIngressRequest> take(uint64_t id) {
    std::lock_guard lock(mutex);
    auto found = pending.find(id);
    if (found == pending.end()) return {};
    auto request = found->second.lock();
    pending.erase(found);
    return request;
  }
  void cancel(uint64_t id) {
    // Only the winner of take() owns the ticket. The RPC capability can
    // keep the request alive long after cancellation. Release the unclaimed
    // allowance now, outside the mailbox lock.
    if (auto selected = take(id); selected && selected->bindingDebit) selected->bindingDebit->cancel();
  }
  size_t size() const { std::lock_guard lock(mutex); return pending.size(); }
private:
  mutable std::mutex mutex;
  uint64_t next = 0;
  std::map<uint64_t, std::weak_ptr<const SelectedIngressRequest>> pending;
  // One MiB per node across all listeners, including the management URLs.
  const std::shared_ptr<NativeExecutionByteBudget> controlMemory =
      std::make_shared<NativeExecutionByteBudget>(1u << 20);
};

// Created, held and destroyed on CONTROL. Only grant values go through the
// shared handoff; the policy is exported as a capability on the private RPC.
struct PreparedIngressExecution {
  ExecutionGrant grant;
  kj::Own<IngressExecutionPolicy> policy;
};

// Preparation may already have refused or selected a remote execution. This
// service owns that result; invoking it must not repeat routing or admission.
struct PreparedIngressHttp {
  kj::Own<kj::HttpService> service;
};
// The accepting owner already opened the winning placement candidate.
struct PreparedIngressOpened {};
using PreparedIngressResult = std::variant<PreparedIngressExecution, PreparedIngressHttp, PreparedIngressOpened>;

// CONTROL invokes this once per candidate and awaits acceptance before its
// placement policy commits, retries or replaces a process.
class IngressAttemptOpener {
public:
  virtual ~IngressAttemptOpener() noexcept(false) = default;
  virtual kj::Promise<void> open(PreparedIngressExecution execution) = 0;
  virtual bool supportsPeerAttempts() const { return false; }
  virtual kj::Promise<RemotePeerAttemptResult> openPeer(
      RemotePeerAttempt, kj::Own<IngressExecutionPolicy>) {
    KJ_UNIMPLEMENTED("peer attempts not supported by this opener");
  }
};

// The Binding preparation shares the same grant and per-candidate opener.
// Only the remote/compatibility path requests native props across the private
// control channel. Local execution constructs and retains them on its owner.
class BindingPreparationOwner {
public:
  using Props = std::shared_ptr<capnp::MallocMessageBuilder>;
  using FallbackProps = std::function<kj::Promise<Props>()>;
  virtual ~BindingPreparationOwner() noexcept(false) = default;
  virtual void observeRpcFailure(const std::string&) = 0;
  // This capability owns a particular registry claim on CONTROL. It never
  // looks up a replacement socket by name when a late reply arrives.
  class SocketDelivery final: public v1::rpc::SelectedIngress::SocketDelivery::Server {
  public:
    explicit SocketDelivery(std::function<void(DurableSocketResult)> settle): settle(std::move(settle)) {}
    ~SocketDelivery() noexcept(false) {
      if (settle) settle({});
    }
    void complete(DurableSocketResult outcome) {
      KJ_REQUIRE(static_cast<bool>(settle), "socket delivery already settled");
      auto callback = std::exchange(settle, {});
      callback(std::move(outcome));
    }
    kj::Promise<void> finish(FinishContext context) override {
      auto params = context.getParams();
      auto code = params.getTerminalCode();
      complete(params.getDelivered() ? DurableSocketResult{true, {}} :
          managedSocketRefusal(std::string_view(code.begin(), code.size())));
      return kj::READY_NOW;
    }
  private:
    std::function<void(DurableSocketResult)> settle;
  };
  struct SocketAdmission {
    bool opened;
    std::string terminalCode;
    kj::Own<SocketDelivery> delivery;
  };
  virtual kj::Promise<SocketAdmission> prepareSocket(ManagedWebSocketDelivery, IngressAttemptOpener&) {
    KJ_UNIMPLEMENTED("this owner does not prepare managed socket events");
  }
  virtual kj::Promise<v1::rpc::EventDispatcher::Client> prepareBinding(
      std::shared_ptr<const SelectedIngressRequest>, std::shared_ptr<IngressAttemptOpener>, FallbackProps) = 0;
};

// Read only on the control owner; a snapshot selection is not live authority.
inline std::pair<std::string, std::string> selectedIngressRefusal(
    const DeploymentState& deployment, const TenantView* tenants,
    const DeploymentState::Selection& selected) {
  if (selected.kind != DeploymentState::Selection::Kind::SELECTED) return {};
  const auto* worker = deployment.worker(selected.workerId);
  if (worker == nullptr) return {"WORKER_INVALID", "Worker was deleted before ingress admission"};
  if (!worker->valid) return {"WORKER_INVALID", worker->reason};
  if (tenants) {
    auto reason = tenants->unavailable(tenantOf(selected.workerId));
    if (!reason.empty()) return {"TENANT_UNAVAILABLE", std::move(reason)};
  }
  return {};
}

class SelectedIngressOwner: public kj::HttpService {
public:
  // Fixed before listener threads start. Compatibility-only owners keep their
  // existing pipelined path and do not reserve unused grant-return records.
  virtual bool usesNativeIngressPreparation() const { return false; }
  // Never use file routing for catalog ingress. Only a still-valid asset
  // publication from the catalog itself can answer before CONTROL.
  virtual bool selectsIngressOnControl() const { return false; }
  // CONTROL only. nullopt means no admission/preparation side effects: the
  // caller may use the returned compatibility HTTP service exactly once.
  // A prepared result owns either a grant and its CONTROL policy or the
  // already-prepared HTTP response/execution; it must never repeat admission.
  // Implementations return native grants only after CONTROL registration;
  // cancellation of this promise must release any unfinished preparation.
  virtual kj::Promise<std::optional<PreparedIngressResult>> prepareSelected(
      std::shared_ptr<const SelectedIngressRequest>) { return std::optional<PreparedIngressResult>{}; }
  virtual kj::Promise<std::optional<PreparedIngressResult>> prepareSelectedWithTransport(
      std::shared_ptr<const SelectedIngressRequest> selected, IngressAttemptOpener&) {
    return prepareSelected(std::move(selected));
  }
  // Called only on the control owner, including the final drain flush.
  virtual void observeForwardingRefusals(uint64_t count) = 0;
  virtual void observePeerForwardingRefusals(uint64_t ingressCount, uint64_t bindingCount) {
    (void)ingressCount;
    (void)bindingCount;
  }
  virtual kj::Promise<void> requestSelected(std::shared_ptr<const SelectedIngressRequest> selected,
      kj::HttpMethod method, kj::StringPtr url, const kj::HttpHeaders& headers,
      kj::AsyncInputStream& body, Response& response) = 0;
};

}  // namespace coworkerd
