#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"

#include "asset-layer.h"
#include "catalog/gateway-ingress.h"
#include "catalog/worker-loads.h"
#include "invocation-contract.h"
#include "invocation-leases.h"
#include "admission-credits.h"
#include "admission-finish.h"
#include "forwarding-loop.h"
#include "request-counters.h"
#include "placement-contract.h"
#include "node-cpu.h"
#include "reasons.h"
#include "rpc-error.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "native-resource-plan.h"
#include "log-cleaning.h"
#include "membership.h"
#include "durable-log-port.h"
#include "platform-definition.h"
#include "object-state.h"
#include "deployment.h"
#include "desired-state.h"
#include "process-pool.h"
#include "memory-watermark.h"
#include "egress.h"
#include "peer-execution.h"
#include "request-lease.h"
#include "tenancy.h"
#include "tenants.h"
#include "catalog/runtime-consumers.h"
#include "catalog/usage-driver.h"
#include "catalog/worker-source.h"
#include "execution-budget-returns.h"
#include "execution-grant.h"
#include "ingress-routing.h"
#include "outbound-policy.h"
#include "root-objects.h"
#include "secret-dictionary.h"
#include "selected-ingress.h"
#include "websocket-policy-reports.h"

#include <capnp/compat/http-over-capnp.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/one-of.h>
#include <kj/string.h>
#include <kj/time.h>
#include <kj/timer.h>

#include <algorithm>
#include <array>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <fcntl.h>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <unistd.h>
#include <unordered_map>
#include <utility>
#include <vector>

namespace {

class ServerCore final {
  // Control-owned preparation. Only grant is transferable: process, slot,
  // capabilities, timing, and the rollback authority stay on this owner.
  struct PreparedExecution {
    ServerCore* owner;
    std::weak_ptr<int> lifetime;
    coworkerd::ExecutionGrant grant;
    std::shared_ptr<const VersionDefinition> localDefinition;
    const uint64_t leaseGeneration;
    std::shared_ptr<coworkerd::ProcessCall> process;
    std::shared_ptr<AdmissionSlot> slot;
    kj::Maybe<capnp::Capability::Client> durableBudget;
    bool threadedDurable;
    double started;
    SharedPathTiming timing;
    std::function<void(bool)> deferredDecision;

    PreparedExecution(ServerCore& owner, coworkerd::ExecutionGrant grant,
        std::shared_ptr<coworkerd::ProcessCall> process, std::shared_ptr<AdmissionSlot> slot,
        kj::Maybe<capnp::Capability::Client> durableBudget, bool threadedDurable,
        double started, SharedPathTiming timing, std::function<void(bool)> deferredDecision,
        std::shared_ptr<const VersionDefinition> localDefinition = {})
        : owner(&owner), lifetime(owner.executionLifetime), grant(std::move(grant)), localDefinition(std::move(localDefinition)),
          leaseGeneration(this->grant.leaseGeneration),
          process(std::move(process)), slot(std::move(slot)), durableBudget(kj::mv(durableBudget)),
          threadedDurable(threadedDurable), started(started), timing(std::move(timing)),
          deferredDecision(std::move(deferredDecision)) {}
    PreparedExecution(PreparedExecution&& other) noexcept
        : owner(std::exchange(other.owner, nullptr)), lifetime(std::move(other.lifetime)),
          grant(std::move(other.grant)), localDefinition(std::move(other.localDefinition)), leaseGeneration(other.leaseGeneration), process(std::move(other.process)), slot(std::move(other.slot)),
          durableBudget(kj::mv(other.durableBudget)), threadedDurable(other.threadedDurable),
          started(other.started), timing(std::move(other.timing)), deferredDecision(std::move(other.deferredDecision)) {}
    PreparedExecution(const PreparedExecution&) = delete;
    PreparedExecution& operator=(const PreparedExecution&) = delete;
    ~PreparedExecution() noexcept(false) {
      if (owner != nullptr && !lifetime.expired()) owner->cancelPreparedExecution(*this);
    }
  };
  using ExecutionPreparation = kj::OneOf<PreparedExecution, OpenEvent>;

public:
  // A control-owner handle. This includes admission/capabilities and must never
  // be delivered to a forwarding loop; only its owned grant may cross.
  using RootPreparation = ExecutionPreparation;
  static constexpr size_t MAX_EXECUTION_RECORDS = 1024;
  static constexpr uint64_t LEASE_REAPER_INTERVAL_MS = 100;

  ServerCore(
      coworkerd::DesiredState& desiredState,
      coworkerd::ProcessPool& runtime,
      coworkerd::MemoryWatermark& memory,
      LeaseConfig leaseConfig,
      ServerConfig serverConfig,
      coworkerd::Membership& membership,
      capnp::HttpOverCapnpFactory& factory, const kj::HttpHeaderTable& headers, kj::Timer& timer)
      : desiredState(desiredState),
        ingressRouting(desiredState.ingressRoutingReader()),
        runtime(runtime),
        memory(memory),
        leases(timer),
        leaseConfig(leaseConfig),
        serverConfig(std::move(serverConfig)),
        membership(membership), factory(factory), headers(headers), timer(timer) {
    if (this->serverConfig.residentHttpMaxInFlight && !this->leaseConfig.naive())
      httpAdmission = std::make_shared<coworkerd::resident_http::Admission>(
          this->serverConfig.residentHttpMaxInFlight);
    // Every cleaning hides the values of the secrets this Server's deployment view holds.
    auto& redactions = secretRedactions();
    redactions.stamp = [this]() {
      if (tenantCatalog) return std::pair<uint64_t, uint64_t>{tenantCatalog->currentSecrets().revision(), 0};
      const auto& state = this->desiredState.state();
      return std::pair<uint64_t, uint64_t>(state.revision(), state.generation());
    };
    redactions.values = [this]() {
      if (tenantCatalog) return tenantCatalog->currentSecrets().redactions();
      std::vector<std::string> values;
      for (const auto& [worker, names] : this->desiredState.state().secrets())
        for (const auto& [name, secret] : names) if (!secret.value.empty()) values.push_back(secret.value);
      return values;
    };
    redactions.earlierRevision = [this]() { syncSecretDictionary(); return secretDictionary.earlierRevision(); };
    redactions.earlierValues = [this]() { return secretDictionary.earlierValues(); };
    if (leaseConfig.naive()) {
      std::cout << "[server] {\"event\":\"experimental-naive-lease\",\"warning\":\"the test-only naive lease "
                   "requires Binding calls in sequence and skips their subrequest debits\"}" << std::endl;
    }
    std::cout << "[server] lease mode=" << (leaseConfig.naive() ? "naive" : "correct")
              << " default-subrequests=" << leaseConfig.defaultSubrequests
              << " ttl-ms=" << leaseConfig.ttlMs
              << " node-id=" << this->serverConfig.serverId
              << " placements=" << this->serverConfig.placements.size()
              << " membership=" << membership.view().backend
              << " epoch=" << membership.view().epoch
              << " load-check=" << (this->serverConfig.loadCheck ? "on" : "off") << std::endl;
  }

  std::optional<coworkerd::PlatformClassRef> platformClassFor(const std::string& workerId,
      const DurableTarget& target) const {
    const auto owner = namespaceOwner(target.namespaceId);
    return owner ? coworkerd::platformClassFor(*owner, workerId, target.className) : std::nullopt;
  }

  // A platform implementation can replace the code for an active class.
  // Its execution identity never replaces the declaring Worker in the catalog.
  std::optional<coworkerd::DeploymentState::NamespaceOwner> catalogClass(const WorkerSource& source,
      const std::string& workerId, const DurableTarget& target) const;

  const coworkerd::PlatformDefinition* platformDefinition(const std::string& name) const {
    return platformDefinitions.definition(name);
  }
  ~ServerCore() noexcept(false) {
    executionLifetime.reset();
    if (httpAdmission) httpAdmission->ready = false;
    admissionCredits.stop();
    auto& redactions = secretRedactions();
    redactions.stamp = nullptr;
    redactions.values = nullptr;
    redactions.earlierRevision = nullptr;
    redactions.earlierValues = nullptr;
  }

  // ---- Tenants: their records (being deleted, or gone: not served) and their usage here ----
  void setTenancy(coworkerd::TenantView* view, coworkerd::catalog::UsageDriver* counters) { tenants = view; usage = counters; }
  bool tenantDeleting(const std::string& tenant) const { return tenants && tenants->deleting(tenant); }
  // Why a tenant's Workers start nothing here ("" when they may): its record says deleting, or there is none.
  std::string tenantUnavailable(const std::string& tenant) const { return tenants ? tenants->unavailable(tenant) : std::string(); }
  coworkerd::InvocationBudget invocationBudget(const VersionDefinition& version,
      const WorkerSource* source = nullptr) const;
  struct OutboundContext {
    std::shared_ptr<const coworkerd::OutboundPolicyAttachment> attachment;
    std::shared_ptr<const coworkerd::OutboundPolicyInvocation> role;
    std::shared_ptr<const WorkerSource> source;
    bool privateNetwork = false;
    bool unavailable = false;
    std::optional<std::pair<std::string, uint32_t>> durableShard;
  };
  OutboundContext outboundContext(const coworkerd::EgressInvocation& invocation) const;

  // For the raw connections of a tenant whose call was admitted with revision `admitted` of its manifest. An older one here
  // says nothing.
  std::optional<coworkerd::EgressStanding> egressStanding(const std::string& tenant, uint64_t admitted) const;
  coworkerd::EgressCharge chargeEgress(const coworkerd::EgressInvocation& invocation,
      const OutboundContext& context);
  struct OutboundActorRoot {
    std::shared_ptr<AdmissionSlot> slot;
    std::function<void()> release;
    ~OutboundActorRoot() { if (release) release(); }
  };
  struct OutboundSelection {
    std::shared_ptr<const VersionDefinition> version;
    ChildAllocation allocation;
    std::shared_ptr<OutboundActorRoot> actorRoot;
    double headerDeadline;
  };
  OutboundSelection allocateOutbound(const coworkerd::EgressInvocation& invocation,
      const OutboundContext& context,
      std::shared_ptr<coworkerd::OutboundEgressOperation> operation, double deadline,
      const coworkerd::EgressCharge& charged);

  // Each tenant this node knows of: its record's status and log quota, its Workers here (valid of all), whether it
  // is a suspect and which quarantine process is its shard, and the limits its Workers name (their own, else the
  // tenant's default, else this node's).
  // What one Worker's executions are limited to, as the control plane stored it: the Worker's own
  // value, else its tenant's default, and 0 for each limit neither names -- this node's own value applies
  // there. The invocation descriptor applies the ordinary CPU ceiling; durable
  // processes retain the declared limits and their own node default.
  coworkerd::WorkerLimits namedLimits(const std::string& workerId) const;
  std::string tenantsJson() const;
  std::shared_ptr<coworkerd::resident_http::Admission> httpAdmission;
  mutable std::vector<std::shared_ptr<coworkerd::resident_http::Report>> reports;
  mutable uint64_t httpStarts = 0, httpUnconfirmed = 0, httpRefused = 0, httpCpuNs = 0;
  bool directClosed = false;

  void collectResidentHttp() const {
    if (!httpAdmission || !usage || directClosed) return;
    httpAdmission->collect(reports);
    std::erase_if(reports, [&](const auto& row) {
      // Acquire closure before sampling. A last publication cannot race
      // removal, and a new generation never inherits this watermark.
      const bool closed = row->closed.load();
      const auto totals = row->sample();
      const auto starts = totals.starts - row->collected;
      const auto cpu = totals.cpuNs - row->chargedCpu;
      const auto tenant = coworkerd::tenantOf(row->worker);
      if (starts || cpu) {
        usage->chargeResidentHttp(tenant, starts, cpu);
        row->collected = totals.starts;
        row->chargedCpu = totals.cpuNs;
        httpStarts += starts;
        httpCpuNs += cpu;
        runtime.recordInstalledPeak(row->worker, totals.memoryMiB, totals.peak);
      }
      httpRefused += totals.refused - row->refused;
      row->refused = totals.refused;
      row->available = !closed && !tenantDeleting(tenant) && tenantUnavailable(tenant).empty() &&
          !runtime.quarantined(row->worker);
      if (!closed) return false;
      // A disconnected child cannot prove whether an outstanding call ran.
      // Track the gap explicitly. Never replay or invent a billable start.
      httpUnconfirmed += row->sent.load() - totals.starts - totals.refused;
      return true;
    });
  }

  kj::Promise<void> watchDirectHealth() {
    if (!httpAdmission) co_return co_await kj::Promise<void>(kj::NEVER_DONE);
    for (;;) {
      collectResidentHttp();
      httpAdmission->ready = !directClosed && !lastResort() && usage && usage->admitsLoad() &&
          !nodeMemoryRefusal(MemoryWork::ORDINARY);
      co_await timer.afterDelay(25 * kj::MILLISECONDS);
    }
  }

  std::string usageJson() const { collectResidentHttp(); return usage ? usage->json() : "null"; }
  // The last minute's usage, written while this node is still allowed to (the drain's step `usage-flushed`).
  kj::Promise<std::string> flushUsage() {
    if (usage == nullptr) return kj::Promise<std::string>(std::string("null"));
    collectResidentHttp();
    if (httpAdmission) httpAdmission->ready = false;
    directClosed = true;
    return usage->flushNow();
  }

  // ---- The effective configuration and the management token ----
  void setConfiguration(std::string json, std::string launchJson) { configuration = std::move(json); launch = std::move(launchJson); }
  const std::string& configurationJson() const { return configuration; }
  bool managementTokenSet() const { return !serverConfig.managementToken.empty(); }
  // With a token set, every /__coworkerd/ path but ready and probe takes `Authorization: Bearer <token>`.
  // Empty when the request may proceed, else what was wrong: "missing", "malformed" or "wrong".
  std::string managementRefusal(kj::StringPtr url, const kj::HttpHeaders& headers) const {
    if (serverConfig.managementToken.empty()) return {};
    std::string_view path(url.cStr());
    if (auto query = path.find('?'); query != std::string_view::npos) path = path.substr(0, query);
    if (!path.starts_with("/__coworkerd/") || path == "/__coworkerd/ready" || path == "/__coworkerd/probe") return {};
    return bearerRefusal(serverConfig.managementToken, headers);
  }
  // One line per refused request: listener, method, path (no query), what was wrong; never a token.
  void managementRefused(const char* listener, kj::HttpMethod method, kj::StringPtr url, const std::string& kind);
  std::string managementJson() const {
    return "{\"tokenSet\":" + std::string(managementTokenSet() ? "true" : "false") + ",\"unauthorized\":" + countsJson(managementUnauthorized) + "}";
  }

  // The route and the root's closure come from one revision of the state; a hostname registered to a tenant is
  // routed among that tenant's routes only.
  coworkerd::DeploymentState::Selection route(const std::string& host, const std::string& path) const {
    const auto* view = ingressRouting.get();
    KJ_REQUIRE(view != nullptr, "ingress routing requires a published view");
    auto selection = view->select(host, path);
    if (selection.kind != coworkerd::DeploymentState::Selection::Kind::SELECTED) ++routeRejections[selection.kind];
    return selection;
  }

  void noteSelectedRoute(const coworkerd::DeploymentState::Selection& selection) {
    if (selection.kind != coworkerd::DeploymentState::Selection::Kind::SELECTED) ++routeRejections[selection.kind];
  }
  std::pair<std::string, std::string> selectedIngressRefusal(
      const coworkerd::DeploymentState::Selection& selected) const {
    return coworkerd::selectedIngressRefusal(desiredState.state(), tenants, selected);
  }

  std::shared_ptr<const VersionDefinition> exact(const std::string& key, const std::string& hash = {}) const {
    return desiredState.exact(key, hash);
  }

  bool perCallForTest() const {
    return desiredState.config().versionResolutionForTest == "per-call";
  }

  kj::Promise<std::shared_ptr<const VersionDefinition>> availableVersion(
      const std::string& workerId, const SharedVersionPins& pins, std::string& reason, double deadline);

  // Called in the same CONTROL turn as liveAssetPin or allocateChild.
  std::optional<coworkerd::catalog::BoundTarget> bindingTarget(
      const std::string& parentId, const VersionPin& pin, bool assetsOnly) const {
    auto* parent = leases.find(parentId);
    if (!parent || !parent->workerSource || !parent->live(monotonicTimeMs())) return {};
    return parent->workerSource->binding(pin, assetsOnly);
  }

  std::optional<coworkerd::catalog::BoundTarget> loopbackTarget(
      const ChildAllocation& allocation, const VersionPin& loaderPin) const;

  bool pinMatches(const SharedVersionPins& pins, const VersionPin& value) const {
    auto found = pins->find(value.workerId);
    return found != pins->end() && found->second == value;
  }

  // Common to direct roots and every local placement attempt. An admitted
  // catalog closure already owns the verified bytes, including private pins.
  bool prepareResidentCode(const VersionDefinition& version, AdmissionSlot& slot,
      const std::shared_ptr<const WorkerSource>& source);
  kj::Promise<std::string> prepareWorkerCode(const VersionDefinition& version, double deadline,
      AdmissionSlot& slot, const std::shared_ptr<const WorkerSource>& source);

  kj::Promise<std::string> ensureCode(const VersionDefinition& version, double deadline, bool durable = false);
  kj::Promise<std::string> ensurePreparationMemory(VersionDefinition version, double deadline);
  kj::Promise<std::string> preparationMemory(VersionDefinition version, double deadline);

  // The executing Server gives a version its secrets from its own deployment
  // view, whatever the caller saw: without a usable value for every declared
  // name nothing executes (explicit, retryable elsewhere). Names only.
  // `durable`: a call to a Durable Object (its process names no isolates).
  std::optional<InvocationRejection> secretRefusal(const VersionDefinition& version, bool root,
      bool durable = false, const WorkerSource* source = nullptr);
  // The current values of the version's secrets (each one has a value: missingSecrets() is empty).
  std::set<std::string> secretValues(const VersionDefinition& version) const {
    std::set<std::string> values;
    const auto& state = desiredState.state();
    for (const auto& name : version.secrets)
      if (const auto* secret = state.secret(version.workerId, name); secret && !secret->value.empty()) values.insert(secret->value);
    return values;
  }
  void syncSecretDictionary() const;
  // A call (or a trial) that carries the version's secrets may start here: nullopt, or why not on this node.
  // Its values are held until the lease's time to live has passed; the descriptor holds them from then on.
  std::optional<std::string> admitSecrets(const VersionDefinition& version, bool durable = false,
      const WorkerSource* source = nullptr);

  // Static assets: answered by the asset layer without workerd, a lease or
  // placement, for the ingress, Service Bindings to a Worker with assets and the
  // ASSETS Binding.
  coworkerd::AssetLayer assetLayer(const kj::HttpHeaderTable& headers) {
    return coworkerd::AssetLayer(desiredState, assetStats, timer, leaseConfig.ttlMs, headers);
  }
  coworkerd::AssetReader& assetReader() { return desiredState; }
  coworkerd::AssetStats& assetStatistics() { return assetStats; }
  double assetTtlMs() const { return leaseConfig.ttlMs; }
  // A version by its exact identity (the caller's own, for an ASSETS Binding call).
  kj::Promise<std::shared_ptr<const VersionDefinition>> resolveVersion(VersionPin pin, double deadline, std::string& reason) {
    return desiredState.resolve(std::move(pin), deadline - monotonicTimeMs(), reason);
  }
  // ASSETS runs no child invocation and takes no subrequest budget. Check the
  // presented deadline before bounding preparation by the live caller's remaining time.
  std::optional<VersionPin> liveAssetPin(const std::string& treeId, const std::string& parentInvocationId,
      const VersionPin& caller, double& deadline);
  double rootDeadline() const { return monotonicTimeMs() + leaseConfig.ttlMs; }

  std::optional<SocketHandoffParent> socketHandoffParent(const ChildAllocation& allocation) {
    auto* parent = leases.find(allocation.parentInvocationId);
    if (parent == nullptr || parent->treeId != allocation.treeId || parent->depth != 0 || !parent->webSocketUpgrade ||
        !parent->live(monotonicTimeMs())) return std::nullopt;
    return SocketHandoffParent{allocation.parentInvocationId, parent->generation};
  }
  void markSocketHandoffParent(AdmissionSlot& slot);
  bool liveSocketHandoffParent(const SocketHandoffParent& parent) {
    auto* lease = leases.find(parent.invocationId);
    return lease != nullptr && lease->generation == parent.generation && lease->live(monotonicTimeMs());
  }

  const ServerConfig& placementConfig() const {
    return serverConfig;
  }

  const coworkerd::Member* member(const std::string& serverId) const {
    const auto& members = membership.view().members;
    auto found = members.find(serverId);
    return found == members.end() ? nullptr : &found->second;
  }

  const std::string& epoch() const { return membership.view().epoch; }

  bool holdsEpoch(const std::string& candidate) const {
    return membership.view().heldEpochs.contains(candidate);
  }

  std::string invocationId(uint64_t sequence) const {
    return coworkerd::invocationName(serverConfig.serverId, membership.view().epoch, "-invocation-", sequence);
  }

  std::string targetServer(const std::string& workerId) const {
    return serverConfig.targetServer(workerId);
  }

  bool shouldForward(const std::string& workerId, bool alreadyPlaced) const {
    return !alreadyPlaced && targetServer(workerId) != serverConfig.serverId;
  }

  // Placement already holds the selected definition. Catalog definitions
  // belong to that immutable tenant revision and have no global hash index.
  bool hot(const VersionDefinition& version) const {
    return runtime.hot(version.workerId, version.definitionHash, serverConfig.idleMs);
  }

  std::vector<std::string> candidates(const std::string& workerId) const {
    // Draining peers take no new work. If we are draining or our epoch expired,
    // rank this node last so the trees and ingress it still serves can finish.
    return coworkerd::rankPlacementMembers(workerId, membership.view().members, serverConfig.serverId, lastResort());
  }

  // This Server places work on itself only when no other member takes it: draining, or its epoch expired by its own
  // clock (candidates() ranks it last for the same reason).
  bool lastResort() const { return drain.draining || membership.view().selfExpired; }
  std::string processPlacement(const std::vector<std::string>& workers) { return runtime.placementJson(workers); }
  // Ready to take work: the ordinary processes (a quarantine shard restarting after its tenant's crash takes nothing from
  // the others; its state is in the state endpoint's processes and readiness).
  bool processesReady() const { return runtime.ready(); }
  // ---- Inbound WebSocket connections ----
  WebSocketRegistry& webSockets() { return webSocketRegistry; }
  kj::Own<kj::HttpService> openLocalRootHttp(rpc::EventDispatcher::Client& dispatcher,
      std::optional<double> localUpgradeAt);
  void setDurableSocketDispatch(DurableSocketDispatch dispatch) { durableSocketDispatch = std::move(dispatch); }
  const DurableSocketDispatch& socketDispatch() const { return durableSocketDispatch; }
  const kj::HttpHeaderTable& responseHeaders() const { return headers; }
  kj::Timer& clock() { return timer; }

  // ---- Where a stateless subcall executes (placement.subcalls) ----
  // What the policy point knows about the call: the node its caller runs on, and the Worker it is addressed to. A
  // future rule may read a Worker's own preference from the definition; nothing else about the call is needed.
  struct SubcallHint {
    std::string callerNodeId;
    std::string workerId;
  };
  std::vector<std::string> subcallOrder(const SubcallHint& hint, std::vector<std::string> ordered);

  // ---- JS RPC (docs/compatibility.md, section 7) ----
  std::shared_ptr<coworkerd::RequestLease> requestLeaseFor(const std::string& invocationId) {
    auto* found = leases.find(invocationId);
    return found ? leases.shareTaskLease(*found) : nullptr;
  }

  // The call tree's lease, as a promise that fails when it runs out: a capability this node handed a caller for a
  // method call is revoked with it, so a stub or a stream of the target cannot outlive the tree it was made in.
  kj::Promise<void> whenLeaseExpires(double expiresAtMonotonicMs,
      std::shared_ptr<coworkerd::RequestLease> requestLease = {});
  void observeRpcSession(bool durableObject) {
    ++rpcSessions;
    if (durableObject) ++rpcDurableSessions;
  }
  void observeRpcCall(bool durableObject, uint64_t count = 1) {
    rpcCalls += count;
    if (durableObject) rpcDurableCalls += count;
  }
  void observeRpcFailure(const std::string& code, uint64_t count = 1) { rpcFailures[code] += count; }
  // A capability the node proxies for a caller: the target's entrypoint, and everything reached through it, which
  // the same membrane wraps. Held until the caller has let go of all of them.
  void observeRpcProxied() { ++rpcProxied; ++rpcHeld; }
  void observeRpcReleased() { if (rpcHeld) --rpcHeld; }
  std::string jsRpcJson() const;
  void observeRpcProxied(uint64_t capabilities) { rpcProxied += capabilities; }
  // The execution relay owns the connection lease. Each message refills both
  // balances; overlapping callbacks charge the current balance. Every Binding
  // call has a fresh preparation bound and presents the original descriptor.
  void holdLease(const std::string& invocationId, InvocationLeaseGeneration generation) {
    leases.holdSocket(invocationId, generation, monotonicTimeMs() + static_cast<double>(leaseConfig.ttlMs));
  }
  void receiveSocketMessage(const std::string& invocationId, InvocationLeaseGeneration generation,
      coworkerd::WebSocketFrameObservation frame, bool coalesced = false);
  // A connection ends like HTTP: registered work has one bounded drain.
  void releaseLease(const std::string& invocationId, InvocationLeaseGeneration generation,
      kj::TimePoint observedAt, bool abandoned) {
    leases.releaseSocket(invocationId, generation, observedAt, monotonicTimeMs(), abandoned);
  }
  bool holdsSocketLease(const std::string& invocationId, InvocationLeaseGeneration generation) {
    const auto* lease = leases.find(invocationId);
    return lease != nullptr && lease->generation == generation && lease->held;
  }
  void registerSocketReports(const std::string& id,
      const std::shared_ptr<coworkerd::WebSocketPolicyReports>& source, InvocationLeaseGeneration generation) {
    auto* lease = leases.find(id);
    KJ_REQUIRE(lease && lease->generation == generation && lease->held && lease->socketReports.expired());
    if (!leaseConfig.naive()) {
      source->bindAccount(lease->budget, lease->treeId, lease->presentedExpiresAtMonotonicMs,
          lease->depth < MAX_BINDING_DEPTH);
    }
    lease->socketReports = source;
  }
  bool applyPublishedSocketEnd(const std::string& id, InvocationLeaseGeneration expected = {});
  void recordSocketMessage(const std::string& id, InvocationLeaseGeneration generation,
      coworkerd::WebSocketFrameObservation frame, bool coalesced);
  void applySocketBindingObservation(const std::string& id, const coworkerd::WebSocketBindingObservation& observation) {
    auto* lease = leases.find(id);
    if (lease && lease->held && observation.source && lease->socketReports.lock() == observation.source) {
      receiveSocketMessage(id, lease->generation, observation.through, true);
    }
  }

  void observeSocketLogEvents(const std::string& id);
  void advanceSocketLogEvent(const std::string& id, InvocationLeaseGeneration generation, uint64_t through) {
    auto* lease = leases.find(id);
    if (!lease || !lease->held || generation != lease->generation) return;
    if (auto reports = lease->socketReports.lock(); reports && reports->advanceLog(through)) nextLogEvent(id);
  }

  // ---- A Worker's log lines: 256 KB an event ----
  // workerd sends the event's console lines to the node, which
  // keeps the cap, per event: a request, or a message of a WebSocket connection toward the Worker (nextLogEvent, from
  // the connection's relay). An object's events are the object's: workerd records an object's lines under its latest
  // request, whichever of its requests or connections wrote them, so a request to an object (startObjectLogEvent) and a
  // message on any of its connections start the object's next event. The lines of an event past it are cut, one
  // warning line in their place (SourceService::log). A line that names no invocation counts against its post's own
  // budget.
  static constexpr uint64_t LOG_EVENT_BYTES = 256 * 1024;
  struct LogBudget { uint64_t bytes = 0; bool warned = false; double lastAt = 0; };
  // The budget an invocation's lines count against: its object's, or its own.
  std::string logEventKey(const std::string& invocationId) const {
    auto object = logObjects.find(invocationId);
    return object == logObjects.end() ? invocationId : object->second.first;
  }
  void startObjectLogEvent(const std::string& invocationId, const std::string& objectKey) {
    pruneLogEvents();
    const auto now = monotonicTimeMs();
    logObjects[invocationId] = {"object:" + objectKey, now};
    logEvents["object:" + objectKey] = {0, false, now};
  }
  void nextLogEvent(const std::string& invocationId) {
    if (auto found = logEvents.find(logEventKey(invocationId)); found != logEvents.end()) found->second = {0, false, monotonicTimeMs()};
  }
  // Events quiet for ten minutes are over: their invocations ended long ago, or lines no longer come.
  void pruneLogEvents();
  // Whether a line of `bytes` fits in its event's budget; `warn` is set for the first line of an event that does not.
  bool chargeLogLine(const std::string& invocationId, uint64_t bytes, LogBudget& own, bool& warn);
  uint64_t logEventsOverBudgetCount() const { return logEventsOverBudget; }

  // ---- The Server's exit ----
  // Once draining: new roots at the ingress and every invocation arriving from another
  // Server are refused before execution (SERVER_DRAINING, retryable elsewhere); what is in
  // flight continues. The DrainController (run()) drives the steps and keeps the record here.
  struct DrainStep { std::string step; uint64_t atUnixMs; };
  struct DrainRecord {
    bool draining = false, finished = false;
    std::string trigger, phase = "serving", outcome, emergency;
    double startedAt = 0;
    uint64_t startedAtUnixMs = 0, drainedAtUnixMs = 0, processesClosedAtUnixMs = 0, exitAtUnixMs = 0, emergencyAtUnixMs = 0;
    std::string inFlightAtStart = "null", inFlightAtDeadline = "null", inFlightAtEmergency = "null", progress = "null";
    std::string close = "null", usage = "null";
    uint32_t killedCalls = 0, killedProcesses = 0, emergencyKilledCalls = 0, emergencyKilledProcesses = 0;
    uint64_t killedContexts = 0, emergencyKilledContexts = 0, cutIngress = 0;
    // The WebSocket connections at the start, all told to go away (1001) then: those whose client this node's ingress
    // held, and those it executed (a connection of this node's own ingress executed here is in both).
    uint32_t webSocketsIngress = 0, webSocketsExecution = 0, webSocketsToldToGoAway = 0;
    // The Durable Object shards this node let go: how many, the requests to its objects that were in flight, when its
    // durable processes closed, the release markers written (DrainController::releaseShards).
    std::string durableObjects = "null";
    std::map<std::string, uint64_t> refused;
    int exitCode = -1;
    uint64_t deploymentRevisionAtStart = 0, deploymentGenerationAtStart = 0;
    std::vector<DrainStep> steps;
  };
  bool draining() const { return drain.draining; }
  DrainRecord& drainRecord() { return drain; }
  uint32_t drainTimeoutMs() const { return serverConfig.drainTimeoutMs; }
  void onDrainRequested(std::function<void(std::string)> callback) { drainRequested = std::move(callback); }
  void onSummaryChange(std::function<void()> callback) { summaryChangeCallback = std::move(callback); }
  std::string summaryFingerprint() const;
  kj::Promise<coworkerd::BuiltNodeSummary> buildNodeSummary() const;
  // POST /__coworkerd/drain: the same as the first SIGTERM.
  void requestDrain(const std::string& trigger) { if (drainRequested) drainRequested(trigger); }
  uint64_t ingressInFlight() const {
    return ingressRequests + runtime.invocationSocketBudget()->forwardingIngressInFlight();
  }
  uint32_t executionInFlight() const { return admissionCredits.activeTotal() + (httpAdmission ? httpAdmission->running.load() : 0); }
  void ingressBegin() { ++ingressRequests; }
  void ingressEnd() { KJ_ASSERT(ingressRequests > 0, "ingress count underflow"); --ingressRequests; }
  std::string inFlightJson(const std::string& processes) const {
    return "{\"ingress\":" + std::to_string(ingressInFlight()) + ",\"proxyingIngress\":" + std::to_string(proxyingIngress) +
        ",\"roots\":" + std::to_string(admissionCredits.activeRoots()) +
        ",\"nested\":" + std::to_string(admissionCredits.activeNested()) +
        ",\"processes\":" + processes + "}";
  }
  void drainStep(const std::string& step, const std::string& detail = {});
  void beginDrain(const std::string& trigger, const std::string& processes);
  InvocationRejection drainingRefusal(bool root) {
    auto value = refusal("SERVER_DRAINING", "the Server is draining for its exit; nothing new starts here", 503, root);
    // The Server is leaving: other Servers avoid it as long as they may (they also drop it
    // from their candidates once their member table shows it draining).
    value.avoidMs = serverConfig.avoidMaxMs;
    return value;
  }
  void countDrainRefusal(const std::string& source) { ++drain.refused[source]; }
  // At the deadline, the ingress requests still in flight are cut (the ones executing here
  // are lost with their processes first): RESULT_UNCERTAIN, counted apart.
  kj::Promise<void> ingressCutoff() { return cutoff.addBranch(); }
  void cutIngress() { if (cutoffFulfiller) cutoffFulfiller->reject(coworkerd::tagRpcError(KJ_EXCEPTION(DISCONNECTED, DRAIN_CUT), "INGRESS_DRAIN_CUT")); }
  static bool drainCut(const kj::Exception& error) { return rpcFailureCode(error) == "INGRESS_DRAIN_CUT" || error.getDescription().startsWith(DRAIN_CUT); }
  void countCutIngress() { ++drain.cutIngress; }
  uint64_t cutIngressCount() const {
    return drain.cutIngress + runtime.invocationSocketBudget()->ingressAssetsCut();
  }
  // GET /__coworkerd/drain?wait=1 answers once the lease is revoked, just before the exit.
  kj::Promise<std::string> waitForDrainEnd() {
    if (drain.finished) return drainJson();
    auto paf = kj::newPromiseAndFulfiller<std::string>();
    drainWaiters.push_back(kj::mv(paf.fulfiller));
    return kj::mv(paf.promise);
  }
  void releaseDrainWaiters() {
    drain.finished = true;
    for (auto& waiter : drainWaiters) waiter->fulfill(drainJson());
    drainWaiters.clear();
  }
  uint32_t pendingDrainResponses = 0;
  void setServerBinary(std::string path, std::string sha256) { serverBinaryPath = std::move(path); serverBinarySha256 = std::move(sha256); }
  std::string serverJson() const {
    return "{\"binaryPath\":\"" + jsonEscape(serverBinaryPath) + "\",\"binarySha256\":\"" + serverBinarySha256 +
        "\",\"pid\":" + std::to_string(::getpid()) + ",\"startedAtUnixMs\":" + std::to_string(serverStartedAtUnixMs) +
        ",\"drainTimeoutMs\":" + std::to_string(serverConfig.drainTimeoutMs) + "}";
  }
  uint64_t deploymentGeneration() const {
    return tenantCatalog ? tenantCatalog->deploymentStatus(false).generation : desiredState.state().generation();
  }
  std::string drainJson() const;
  std::shared_ptr<coworkerd::ProcessCall> selectProcess(const std::string& worker,
      const coworkerd::ProcessCall* retired = nullptr);

  InvocationRejection refusal(std::string code, std::string reason, uint status = 503, bool = false) {
    return {status, std::move(code), std::move(reason),
        admissionCredits.total(), 0,
        std::min(serverConfig.rejectionAvoidMs, serverConfig.avoidMaxMs)};
  }

  enum class MemoryWork { ORDINARY, OBJECT, FORWARD };
  std::optional<InvocationRejection> nodeMemoryRefusal(MemoryWork work);

  InvocationRejection durableStartRefusal(coworkerd::PreExecutionRefusal reason, std::string capacityReason = {});

  std::optional<InvocationRejection> durableCloseRecoveryRefusal(const std::string& objectKey) {
    if (!runtime.durableCloseRecoveryPending(objectKey)) return std::nullopt;
    auto value = refusal("DO_UNAVAILABLE", "the durable process of this object (" +
        runtime.durableProcessFor(objectKey) + ") is being replaced after an unconfirmed storage close");
    value.notExecuted = value.retryable = true;
    return value;
  }

  void observeRefusal(const InvocationRejection& refusal, const std::string& source = "localBinding",
      uint64_t count = 1);

  void observeLocalRefusal(const InvocationRejection& refusal, const std::string& source,
      uint64_t count = 1) {
    counters.refuse(std::cout, serverConfig.serverId, source, refusal.code,
        monotonicTimeMs(), wallTimeMsForTest(), count);
  }

  InvocationRejection processRefusal(const ProcessUnavailable& error, bool root = false) {
    if (error.completionMemory) return nodeResourceRefusal("node completion memory", root);
    auto value = refusal(error.quarantine ? "QUARANTINE_UNAVAILABLE" : "PROCESS_UNAVAILABLE", !error.reason.empty() ? error.reason :
        error.quarantine ? "no ready quarantine process before dispatch" : "no ready workerd process before dispatch", 503, root);
    value.notExecuted = value.retryable = true;
    return value;
  }

  std::optional<InvocationRejection> admission(const std::string& worker, bool root, double deadline,
      bool record = true, bool forwardedRoot = false, const DurableTarget* durable = nullptr,
      bool checkProcess = true, bool preferIdle = false);

  void sampleNodeCpu() {
    if (!placementCpuFullForTest) nodeCpu.sample(monotonicTimeMs());
  }

  struct Admission {
    std::optional<InvocationRejection> refused;
    std::shared_ptr<AdmissionSlot> slot;
  };
  Admission reserveLocal(const std::string& worker, bool root, double deadline, bool preferIdle);
  std::optional<Admission> tryAdmitResident(const VersionDefinition& version, const std::string& entrypoint,
      bool root, double deadline, const std::shared_ptr<AdmissionSlot>& slot, bool preferIdle);
  Admission finishAdmission(const std::string& worker, bool root, bool record, bool forwardedRoot,
      std::shared_ptr<AdmissionSlot> slot, std::optional<InvocationRejection> failure);
  kj::Promise<Admission> admit(const std::string& worker, bool root, double deadline,
      bool record = true, bool forwardedRoot = false, const DurableTarget* durable = nullptr,
      std::shared_ptr<AdmissionSlot> slot = {}, bool preferIdle = false);

  InvocationRejection nodeResourceRefusal(const char* reason, bool root) {
    auto rejected = refusal("OVERLOADED", reason, 503, root);
    rejected.notExecuted = rejected.retryable = true;
    return rejected;
  }

  kj::Own<coworkerd::NativeExecutionByteCredit> reserveRequestMemory(bool root, uint64_t bytes) {
    auto credit = kj::heap<coworkerd::NativeExecutionByteCredit>(runtime.invocationMemoryBudget(),
        root ? coworkerd::NativeExecutionBytes::INGRESS : coworkerd::NativeExecutionBytes::BINDING, bytes);
    if (!credit->isAcquired()) return {};
    return credit;
  }

  bool requestDescriptorsOverBudget() const {
    return runtime.invocationSocketBudget()->acceptedOverBudget();
  }

  Admission reserve(bool root, const std::string& worker);

  void decision(const std::string& kind, bool ingress = false) {
    ++placementDecisions[kind];
    ++decisionsByKind[ingress ? "ingress" : "binding"][kind];
    std::cout << "[decision] {\"nodeId\":\"" << serverConfig.serverId << "\",\"kind\":\""
              << (ingress ? "ingress" : "binding") << "\",\"decision\":\"" << kind
              << "\",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
  void proxyIngress(bool begin) {
    if (begin) ++proxyingIngress;
    else { KJ_ASSERT(proxyingIngress > 0); --proxyingIngress; }
  }
  void observeAttempt(const std::string& target, bool ingress, const std::optional<InvocationRejection>& failure) {
    observeCounter(ingress ? "ingressAttempt" : "bindingAttempt", target, "");
    if (failure && failure->code != "RESULT_UNCERTAIN")
      observeCounter(ingress ? "ingressRejected" : "bindingRejected", target, failure->code);
  }
  void observeStaticAttempt(const std::string& target, const std::optional<InvocationRejection>& failure) {
    observeAttempt(target, false, failure);
    std::cout << "[static-attempt] {\"nodeId\":\"" << target
              << "\",\"kind\":\"binding\",\"failure\":" << (failure ? failure->json() : "null")
              << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  }
  bool drawHome() { return std::generate_canonical<double, 53>(random) < serverConfig.homeProbability; }
  void decisionTiming(double started) {
    auto us = (monotonicTimeMs() - started) * 1000;
    if (decisionTimes.size() == MAX_EXECUTION_RECORDS) decisionTimes.pop_front();
    decisionTimes.push_back(us);
    std::cout << "[decision-time] " << std::setprecision(17) << us << std::endl;
  }
  std::string nextPlacementId() { return invocationId(nextPlacementSequence++) + "-placement"; }
  ChildAllocation allocateRoot(SharedVersionPins pins, double deadline);
  void reroute(const std::string& code) { ++placementReroutes[code]; }

  std::string debugPlacement(const std::vector<std::string>& workers) const;

  std::string placementJson() const;

  // ---- The load check ----
  // Before a version's first dispatch to a workerd process -- and again once the last check there is
  // older than the placement idle period (bounded by the idle eviction period), so that an isolate
  // evicted meanwhile is checked when it loads again -- the Server loads the version there as a trial
  // load does (the runtime loads it, its bridge reports the exports, no tenant handler runs and no
  // Binding is given) and dispatches the call only if it loads and the entrypoint the call names can be
  // dispatched to. A failure is an explicit refusal before anything of the call executed, LOAD_FAILED,
  // with a category -- package-unavailable (the code package could not be fetched or verified here:
  // another Server, another cache, may have it), evaluation (syntax, imports, a top-level throw, a
  // missing entrypoint, compatibility flags), limit (CPU or memory while loading) or secret-missing --
  // and a reason cleaned as a trial's message is. The check has its own invocation id (its process
  // call, limit rows and culprit are its own, as a trial's) and fetches the code for the call it
  // precedes: that call's sequence is reserved here, and the cold start, if the check loaded the
  // version, is that call's. A process that exits during the check with the check as its culprit is
  // a limit failure; one that exits without a culprit gives RESULT_UNCERTAIN, as without the
  // check: the version may be what killed it, so the call is never tried elsewhere.
  double loadCheckFreshMs() const {
    const auto evict = serverConfig.processPool.idleEvictMs;
    return evict > 0 ? std::min<double>(evict, serverConfig.idleMs) : serverConfig.idleMs;
  }
  std::string loadRevision(const VersionDefinition& version, const WorkerSource* source = nullptr) const {
    if (source) return source->loadRevision(plainPlanCache);
    return plainPlanCache.loadRevision(desiredState.state(), version);
  }
  static std::string loadKey(const std::string& processId, uint64_t generation, const std::string& hash, const std::string& entrypoint) {
    return processId + ":" + std::to_string(generation) + ":" + hash + "#" + (entrypoint.empty() ? "default" : entrypoint);
  }
  static std::string loadKey(const coworkerd::ProcessCall& process, const std::string& hash, const std::string& entrypoint) {
    return loadKey(process.processId, process.generation, hash, entrypoint);
  }
  void confirmLoaded(const coworkerd::ProcessCall& process, const std::string& hash, const std::string& entrypoint) {
    loadConfirmed[loadKey(process, hash, entrypoint)] = monotonicTimeMs();
  }
  std::string beginThreadedColdRoute(const VersionDefinition& version, const WorkerSource* source = nullptr);
  void endThreadedColdRoute(const std::string& key) {
    if (key.empty()) return;
    auto found = threadedColdRoutes.find(key);
    KJ_ASSERT(found != threadedColdRoutes.end() && found->second > 0);
    if (--found->second == 0) threadedColdRoutes.erase(found);
  }
  // One load probe on a selected process: what the runtime reported, or how the probe failed.
  struct LoadProbe {
    std::string checkId, processId, report, failure, culprit, workerId;
    std::string notSent;  // why the probe was not sent (nothing reached the process)
    uint64_t generation = 0;
    bool timedOut = false, exited = false, cpuExceeded = false, memoryExceeded = false;
    bool capacityRejected = false, memoryRefused = false;
    double elapsedMs = 0;
  };
  kj::Promise<LoadProbe> loadProbe(const VersionDefinition& version, std::shared_ptr<coworkerd::ProcessCall> process,
      const std::string& entrypoint, double deadline, const std::string& forInvocation,
      std::shared_ptr<const WorkerSource> source);
  bool loadConfirmedNow(const VersionDefinition& version, const std::string& entrypoint,
      const WorkerSource* source);
  kj::Promise<LoadCheck> loadCheck(std::shared_ptr<const VersionDefinition> version, std::string entrypoint,
      double deadline, bool root, std::optional<uint64_t> replacementSequence = std::nullopt,
      std::shared_ptr<const WorkerSource> source = {});
  // One line per load failure, on the Server that decided what follows: where it failed, its category
  // and cleaned reason, and whether the call was tried on another candidate.
  void loadFailed(const VersionDefinition& version, const InvocationRejection& failure, const std::string& servedBy,
      const std::string& source, bool rerouted);
  void drainExecutionReports() { runtime.drainExecutionReports(); }
  void recordHttpForward(bool direct) {
    ++(direct ? directHttpRequests : bridgedHttpRequests);
  }

  // A backend result that arrived after its ingress response was complete: recorded only.
  void lateBackendFailure(const std::string& target, const kj::Exception& error, uint64_t completedAtUnixMs);

  OpenEvent open(std::shared_ptr<const VersionDefinition> version, std::string kind,
      SharedVersionPins pins, double deadline = 0, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}) {
    return startExecutionPreparation(prepareRequest(std::move(version), std::move(kind), std::move(pins),
        deadline, std::move(slot), check, std::move(requestLease)));
  }

  RootPreparation prepareRequest(std::shared_ptr<const VersionDefinition> version, std::string kind,
      SharedVersionPins pins, double deadline = 0, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}, bool mailbox = false);

  OpenEvent startExecutionPreparation(ExecutionPreparation preparation) {
    if (preparation.is<OpenEvent>()) return kj::mv(preparation.get<OpenEvent>());
    return startPreparedExecution(kj::mv(preparation.get<PreparedExecution>()));
  }

  // Only this owned result may leave CONTROL. The preparation still contains
  // control-only state and must be destroyed here. Refusal/fixture adapters and
  // calls carrying native capabilities are not transferable through this API.
  std::optional<coworkerd::ExecutionGrant> releaseIngressExecution(RootPreparation& preparation) {
    if (!preparation.is<PreparedExecution>()) return {};
    auto& prepared = preparation.get<PreparedExecution>();
    KJ_REQUIRE(prepared.owner == this, "ingress preparation was already released or has another owner");
    if (!transferableIngress(prepared)) return {};
    return releasePreparedIngress(prepared);
  }

  std::optional<coworkerd::ExecutionGrant> releaseBindingExecution(RootPreparation& preparation);

  // A managed frame is a new object event with its own admission. While the
  // relay lives here, consume the same owned grant on the local transport.
  OpenEvent openManagedSocketEvent(RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot);

  void takeBindingHttpOwnership(const std::shared_ptr<AdmissionSlot>& slot);

  std::optional<coworkerd::ExecutionGrant> releasePeerExecution(RootPreparation& preparation);

  // This performs the control-plane part of a root dispatch without opening a
  // native socket or constructing a native capability. It remains control-owned
  // until its owned grant and reserved returns are delivered to a transport.
  ExecutionPreparation prepareRoot(std::shared_ptr<const VersionDefinition> version, std::string kind,
      SharedVersionPins pins, double deadline = 0, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}, bool mailbox = false);

  // ---- Durable Objects ----
  bool durableReady(const std::string& objectKey) { return runtime.durableAvailable(objectKey); }
  bool usesDisposableDurableStorage() const { return serverConfig.processPool.threadedDurableTestStorage; }
  std::string durableProcessFor(const std::string& objectKey) const { return runtime.durableProcessFor(objectKey); }
  std::string durableNotReadyReason(const DurableTarget& target) const {
    return "the durable process of this object (" + durableProcessFor(target.key()) + ") is not ready";
  }
  // How many Durable Object calls led to an object's requests: the most of those in flight, else its latest one's. A call
  // the object makes counts one more (DO_HOP_LIMIT beyond MAX_DURABLE_HOPS): the node's own count, whatever the tenant's
  // code sends.
  struct ObjectActivity { std::multiset<uint16_t> inFlight; uint16_t latest = 0; double lastAt = 0; };
  uint16_t objectHops(const std::string& objectKey) const {
    auto found = objects.find(objectKey);
    if (found == objects.end()) return 0;
    return found->second.inFlight.empty() ? found->second.latest : *found->second.inFlight.rbegin();
  }
  void objectBegin(const std::string& objectKey, uint16_t hops);
  void objectEnd(const std::string& objectKey, uint16_t hops) {
    auto found = objects.find(objectKey);
    if (found == objects.end()) return;
    if (auto at = found->second.inFlight.find(hops); at != found->second.inFlight.end()) found->second.inFlight.erase(at);
    found->second.lastAt = monotonicTimeMs();
  }
  // A tenant's database by name, as the deployment state holds it (null when it has none).
  const coworkerd::DurableObjectNamespace* database(const std::string& tenant, const std::string& name) const {
    return desiredState.state().database(tenant, name);
  }
  const std::map<std::string, coworkerd::DurableObjectNamespace>* databases(const std::string& tenant) const {
    return desiredState.state().databases(tenant);
  }
  // Whose namespace this is: a Worker's class, or a tenant's database (none when no key names it).
  std::optional<coworkerd::DeploymentState::NamespaceOwner> namespaceOwner(const std::string& namespaceId) const;
  std::optional<coworkerd::DeploymentState::NamespaceOwner> databaseNamespace(const DurableTarget& target) const;
  // How many shards the class's namespace has (fixed when it was made).
  uint32_t durableShardCount(const std::string& workerId, const std::string& className) const {
    const auto* space = desiredState.state().durableNamespace(workerId, className);
    return space && space->shards ? space->shards : 1024;
  }
  // The version a request to an object runs: its Worker's active one, whose definition declares the class, with the
  // class's namespace active and the one the request names. Null with a code and a reason.
  std::shared_ptr<const VersionDefinition> durableVersion(const std::string& workerId, const DurableTarget& target,
      std::string& code, std::string& reason) const;
  // The "version" a request to a database's object runs. A database's class is the platform's own SQL Worker class,
  // selected by a platform root plan: there is no tenant code and no package, so this definition
  // carries only the identity the node's accounting, its leases and the runtime's descriptor need. Its Worker name
  // cannot be a tenant's (a Worker name never begins with an underscore), so the databases of a tenant have their
  // own lines, their own usage rows and their own admission.
  std::shared_ptr<const VersionDefinition> databaseVersion(const std::string& tenant) const;

  // A request to an object that needs only its place with the object to go (DurableLogPort::reserveObject).
  struct PreparedDurable {
    std::shared_ptr<coworkerd::ProcessCall> process;
    coworkerd::RootDispatch root;
    std::pair<uint64_t, uint64_t> catalog;  // of which `root` was made
    // Recheck the binding after the log wait. Never give the tenant's
    // source, secrets or bindings to a platform implementation.
    std::shared_ptr<const WorkerSource> platformBinding;
  };
  PreparedDurable prepareDurable(const VersionDefinition& version, const DurableTarget& target, AdmissionSlot& slot,
      const coworkerd::ProcessCall* retired, std::shared_ptr<const WorkerSource> platformBinding);
  std::pair<uint64_t, uint64_t> catalogView() const {
    return {desiredState.state().revision(), desiredState.state().generation()};
  }

  // What the process runs for the object, if the catalog still allows the request.
  coworkerd::RootDispatch durableRoot(const VersionDefinition& version, const DurableTarget& target,
      const coworkerd::ProcessCall& process, const WorkerSource* source, const WorkerSource* platformBinding);

  // In the turn in which the log's answer arrives: what only the node knows is compared once more, and nothing waits
  // from there until the request is handed over.
  // An object event inherits the caller's tree when there is a caller lease. Events without a caller start a tree.
  RootPreparation prepareDurableExecution(std::shared_ptr<const VersionDefinition> version, const DurableTarget& target,
      std::optional<ChildAllocation> allocation, std::shared_ptr<AdmissionSlot> slot, PreparedDurable prepared,
      coworkerd::DurableLogPort::ObjectReservation checked, const coworkerd::ProcessCall* retired = nullptr,
      bool mailbox = false, SharedVersionPins eventPins = {});

  ChildAllocation allocateChild(
      std::string treeId,
      std::string parentInvocationId,
      uint64_t callSequence,
      uint64_t orderSequence,
      double presentedExpiresAtMonotonicMs, SubrequestKind kind = SubrequestKind::worker,
      const coworkerd::EnqueuedDebit* queued = nullptr, const VersionPin* bindingPin = nullptr);

  std::optional<ChildAllocation> allocateActorChild(const std::string& treeId, const std::string& invocationId,
      double presentedDeadline, bool database, const VersionPin& caller, const std::string& callerNamespace,
      std::shared_ptr<const WorkerSource>& eventSource, SharedVersionPins& eventPins);

  OpenEvent executeAllocated(
      std::shared_ptr<const VersionDefinition> version, std::string kind,
      ChildAllocation allocation, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      const coworkerd::ProcessCall* retired = nullptr) {
    return startExecutionPreparation(prepareAllocated(std::move(version), std::move(kind),
        std::move(allocation), std::move(slot), check, retired));
  }

  ExecutionPreparation prepareAllocated(
      std::shared_ptr<const VersionDefinition> version,
      std::string kind,
      ChildAllocation allocation, std::shared_ptr<AdmissionSlot> slot = {}, const LoadCheck& check = {},
      const coworkerd::ProcessCall* retired = nullptr, bool mailbox = false);

  ExecutionPreparation prepareForwarded(
      std::shared_ptr<const VersionDefinition> version,
      std::string treeId,
      std::string parentInvocationId,
      uint16_t depth,
      double expiresAtMonotonicMs,
      uint64_t callSequence,
      uint64_t orderSequence,
      SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot = {},
      bool ingressRoot = false, std::string ingressServerId = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {}, bool mailbox = false);

  OpenEvent openForwarded(
      std::shared_ptr<const VersionDefinition> version,
      std::string treeId,
      std::string parentInvocationId,
      uint16_t depth,
      double expiresAtMonotonicMs,
      uint64_t callSequence,
      uint64_t orderSequence,
      SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot = {},
      bool ingressRoot = false, std::string ingressServerId = {}, const LoadCheck& check = {},
      std::shared_ptr<coworkerd::RequestLease> requestLease = {});

  void recordForward(
      const VersionDefinition& version,
      const ChildAllocation& allocation,
      const std::string& targetServerId);

  void recordRelay(
      const std::string& treeId,
      const std::string& parentInvocationId,
      const std::string& target,
      const std::string& targetServerId,
      uint16_t depth,
      double expiresAtMonotonicMs);

  void observeRemoteInvocationSize(uint64_t bytes, size_t pins) {
    remoteInvocationBytes = bytes;
    remoteInvocationPinCount = pins;
  }

  void rejectPeerUnavailable(std::string detail) {
    ++peerUnavailableRejections;
    lastRejection = std::move(detail);
  }

  void rejectExpiredLease(std::string detail) {
    ++expiredLeaseRejections;
    lastRejection = std::move(detail);
  }

  void rejectVersionUnavailable(std::string detail) {
    ++versionUnavailableRejections;
    if (detail.find(coworkerd::reasons::DEFINITION_UNKNOWN) != std::string::npos) ++versionUnknownRejections;
    else if (detail.find(coworkerd::reasons::DEFINITION_INCONSISTENT) != std::string::npos) ++versionInconsistentRejections;
    else if (detail.find(coworkerd::reasons::CODE_UNAVAILABLE) != std::string::npos) ++versionCodeRejections;
    lastRejection = std::move(detail);
  }

  void rejectPinMismatch(std::string detail) {
    ++versionPinMismatchRejections;
    lastRejection = std::move(detail);
  }

  void rejectPlacementHops(std::string detail) {
    ++placementHopRejections;
    lastRejection = std::move(detail);
  }

private:

  void cancelPreparedExecution(PreparedExecution& prepared);

  bool transferableOrdinary(const PreparedExecution& prepared) const {
    return prepared.owner == this && prepared.grant.nativeStart.has_value() &&
        prepared.slot && !prepared.slot->durable && !prepared.slot->threadedSql &&
        !prepared.slot->nativeProps && !prepared.threadedDurable && prepared.durableBudget == kj::none;
  }

  bool transferableDurable(const PreparedExecution& prepared) const {
    return prepared.owner == this && prepared.grant.nativeStart.has_value() &&
        prepared.grant.budgetReturn.has_value() && prepared.slot && prepared.slot->durable &&
        !prepared.slot->nativeProps && prepared.threadedDurable && prepared.durableBudget == kj::none &&
        prepared.grant.destination && prepared.grant.destination->durableControl;
  }

  bool transferableIngress(const PreparedExecution& prepared) const {
    return transferableOrdinary(prepared) && prepared.slot->root;
  }

  bool transferablePeer(const PreparedExecution& prepared) const {
    return prepared.owner == this && prepared.grant.nativeStart.has_value() &&
        prepared.slot && !prepared.slot->durable &&
        !prepared.slot->threadedSql && !prepared.slot->nativeProps &&
        !prepared.threadedDurable && prepared.durableBudget == kj::none;
  }

  void trackPreparedExecution(PreparedExecution& prepared);

  void bindPreparedHttp(PreparedExecution& prepared);

  coworkerd::ExecutionGrant releasePreparedIngress(PreparedExecution& prepared) {
    KJ_REQUIRE(transferableOrdinary(prepared), "ordinary preparation is not transferable");
    return releasePreparedBinding(prepared);
  }

  coworkerd::ExecutionGrant releasePreparedBinding(PreparedExecution& prepared);

  coworkerd::ExecutionGrant releasePreparedPeer(PreparedExecution& prepared);

  OpenEvent startPreparedExecution(PreparedExecution prepared);

  OpenEvent execute(
      std::shared_ptr<const VersionDefinition> version,
      uint64_t sequence, std::string invocationId, std::string treeId, std::string kind,
      std::string parentInvocationId, uint64_t callSequence, uint64_t orderSequence,
      uint32_t subrequestLimit, uint16_t depth, double expiresAtMonotonicMs,
      SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot, std::shared_ptr<coworkerd::ProcessCall> process,
      std::string ingressServerId = {}, bool coldLoaded = false, const DurableTarget* durable = nullptr,
      const coworkerd::RootDispatch* root = nullptr);

  ExecutionPreparation prepareExecution(
      std::shared_ptr<const VersionDefinition> version,
      uint64_t sequence,
      std::string invocationId,
      std::string treeId,
      std::string kind,
      std::string parentInvocationId,
      uint64_t callSequence,
      uint64_t orderSequence,
      uint32_t subrequestLimit,
      uint16_t depth,
      double expiresAtMonotonicMs,
      SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot, std::shared_ptr<coworkerd::ProcessCall> process,
      std::string ingressServerId = {}, bool coldLoaded = false, const DurableTarget* durable = nullptr,
      const coworkerd::RootDispatch* root = nullptr, bool mailbox = false);

  // The fixture defers a real node decision before sending anything to the
  // child. Only the replacement uses this invocation ID in the child.
  std::optional<OpenEvent> dispatchGenerationForTest(const std::string& invocationId,
      InvocationLeaseGeneration generation, const std::shared_ptr<AdmissionSlot>& slot);

public:

  std::optional<std::string> confirmCapacityRejection(const std::string& invocation, const std::string& receipt,
      const std::string& state, const std::string& reason, const std::string& stage = "", const std::string& codeStage = "");

  InvocationRejection ordinaryOpenFailure(const AdmissionSlot& slot, const kj::Exception& error);

  void reload() {
    desiredState.reload();
  }
  void trackRootNamespace(const std::string& id) {
    if (rootNamespaces.insert(id).second) {
      ++rootNamespaceEpoch;
      if (const auto owner = desiredState.state().namespaceOwner(id)) rootNamespaceTenants[id] = owner->tenant;
      considerRootCleanup(id);
    }
  }
  void considerRootCleanup(const std::string& id);
  std::shared_ptr<const std::vector<std::string>> rootMaintenanceRequest();
  void rootsMaintained(const std::vector<std::string>& ids);

  std::string deploymentJson() const {
    auto deployment = tenantCatalog ? tenantCatalog->deploymentStatus(false).json : desiredState.json(false);
    return "{\"nodeId\":\"" + jsonEscape(serverConfig.serverId) + "\",\"deployment\":" + deployment +
        ",\"routeRejections\":" + routeRejectionsJson() + ",\"assets\":" + assetStats.json() +
        ",\"serverNowUnixMs\":" + std::to_string(static_cast<uint64_t>(wallTimeMsForTest())) + '}';
  }

  void observeSequenceMapSize(uint64_t size) {
    nextChildSequencesSize = size;
  }

  bool requiresChildSequence() const {
    return leaseConfig.naive();
  }

  void expireForState() {
    expireLeases(monotonicTimeMs());
  }

  void reapExpiredLeases();
  void consumeDurableReturns() {
    runtime.drainExecutionReports();
    expireLeases(monotonicTimeMs());
  }

  // The catalog outlives both HTTP and peer admission on CONTROL.
  coworkerd::catalog::GatewayIngress* catalogIngress() const { return tenantCatalog; }

  void useCatalogSources(coworkerd::catalog::GatewayIngress& catalog) {
    KJ_REQUIRE(!workerLoads && leases.records().empty(), "late Worker catalog installation");
    secretDictionary.useCatalog(catalog.currentSecrets().current());
    workerLoads.emplace(leases);
    tenantCatalog = &catalog;
    secretRedactions().builtFor = {UINT64_MAX, UINT64_MAX};
  }

  kj::Promise<std::string> sourceJson(
      const std::string& workerId,
      const std::string& versionId,
      const std::string& expectedHash,
      const std::string& invocationId = {}, const std::string& processId = {},
      const std::string& generation = {}, const std::string& definitionHash = {});

  kj::Promise<std::string> stateJson(std::string peerConnectionsJson, std::string avoidanceJson,
      std::string peerConnectBudgetJson);

  // Sections the state endpoint appends after the ones above, each from its own part of the node (egress,
  // peerAuth, storage). The durable log is asked for its one.
  using StateSection = std::function<kj::Promise<std::string>()>;
  void addStateSection(std::string name, StateSection section) {
    stateSections.emplace_back(std::move(name), std::move(section));
  }
  std::vector<std::pair<std::string, StateSection>> stateSections;
  void setDaemonMemory(std::function<kj::Promise<std::string>()> section) { daemonMemory = std::move(section); }
  void setForwardingPeerConnections(std::function<std::string()> section) { forwardingPeerConnections = std::move(section); }
  bool buildingState = false;
  std::function<kj::Promise<std::string>()> daemonMemory;
  std::function<std::string()> forwardingPeerConnections;
  kj::Promise<std::string> memoryStateJson() const;

  std::string retainedMemoryJson() const;

  std::string lastRejectionReason() const {
    return lastRejection;
  }

  static std::string countsJson(const std::map<std::string, uint64_t>& values);

  void observePeerOrigin(const std::string& originServerId) {
    ++receivedPeerInvocations;
    ++peerOrigins[originServerId];
  }
  void observePeerLoopGrant() { ++peerLoopGrants; }
  void observePeerObjectGrant(coworkerd::SelectedIngressRequest::Delivery delivery) {
    ++peerLoopGrants;
    using Delivery = coworkerd::SelectedIngressRequest::Delivery;
    switch (delivery) {
      case Delivery::GET: ++shortGets; break;
      case Delivery::METHOD: ++shortMethods; break;
      case Delivery::BIND: ++shortBinds; break;
      case Delivery::DISPATCHER: break;
    }
  }
  uint64_t shortGetCount() const { return shortGets; }
  uint64_t shortMethodCount() const { return shortMethods; }
  uint64_t shortBindCount() const { return shortBinds; }
  void observePeerLegacyFallback() { ++peerLegacyFallbacks; }
  uint64_t peerLoopGrantCount() const { return peerLoopGrants; }
  uint64_t peerLegacyFallbackCount() const { return peerLegacyFallbacks; }

  // Trial loads: a deployment asks this Server to load a version before
  // its pointer flips. The probe takes the ordinary process selection
  // (quarantine included) and runtime path, with the ordinary CPU and memory
  // limits and culprit attribution, but it is no tenant request: no admission
  // slot, lease, execution record or placement decision, and nothing it runs
  // can make a subrequest. Trials are counted on their own.
  uint64_t deploymentRevision() const { return desiredState.state().revision(); }
  // The desired state read now (a trial load naming a revision this node has not applied yet).
  kj::Promise<void> refreshDesiredState() { return desiredState.refresh(); }
  std::shared_ptr<const VersionDefinition> definitionByHash(const std::string& hash) const { return desiredState.byHash(hash); }
  std::vector<std::string> missingSecrets(const VersionDefinition& version) const {
    return desiredState.state().missingSecrets(version);
  }
  // What a trial report must not repeat: the values of the version's secrets
  // (this Server's view) and of its variables.
  std::pair<std::vector<std::string>, std::vector<std::string>> trialRedactions(
      const VersionDefinition& version, const WorkerSource* source = nullptr) const;
  uint32_t cpuLimitMs() const { return runtime.cpuLimitMs(); }
  uint32_t memoryLimitMiB() const { return runtime.memoryLimitMiB(); }
  // What a Worker's executions here are limited to: what it or its tenant names, else this node's.
  coworkerd::WorkerLimits effectiveLimits(const std::string& workerId) const { return runtime.effectiveLimits(workerId); }
  // A trial's process: the tenant's quarantine shard, never an ordinary process.
  std::shared_ptr<coworkerd::ProcessCall> trialProcess(const std::string& worker) {
    return runtime.selectTrial(worker);
  }
  kj::Promise<bool> verifyTrial(const coworkerd::catalog::PendingPlacement& placement,
      double deadline);
  bool quarantined(const std::string& worker) const { return runtime.quarantined(worker); }
  bool trialsQuarantined() const { return serverConfig.processPool.quarantineProcesses > 0; }
  std::string nextTrialInvocationId() {
    return serverConfig.serverId + "." + epoch() + "-trial-" + std::to_string(nextTrialSequence++);
  }
  OpenEvent openTrial(const VersionDefinition& version, const std::shared_ptr<coworkerd::ProcessCall>& process,
      const std::string& invocationId, double deadline, const coworkerd::WorkerLimits* limits,
      const std::shared_ptr<const WorkerSource>& source, std::optional<WorkerLoads::Probe>& probe);
  // The culprit a workerd exit or kill confirmed for this invocation.
  std::string culpritOf(const std::string& invocationId);
  void recordTrial(const std::string& category, bool dispatched, bool coldLoad, std::string record);

private:
  const coworkerd::PlatformDefinitions platformDefinitions = coworkerd::loadPlatformDefinitions();
  std::string encodeDescriptor(
      const VersionDefinition& version,
      const std::string& invocationId,
      const std::string& treeId,
      uint32_t subrequestLimit,
      uint64_t orderSequence,
      uint16_t depth,
      double expiresAtMonotonicMs,
      const SharedVersionPins& pins, const coworkerd::ProcessCall& process,
      const std::string& ingressServerId, const std::string& entrypoint, bool trial = false,
      bool loadCheck = false, const std::string& sourceInvocationId = {}, bool coldLoaded = false,
      const DurableTarget* durable = nullptr, const coworkerd::RootDispatch* root = nullptr,
      const std::string& dispatchReceipt = {}, const coworkerd::DurableLogPort* durableLog = nullptr,
      const coworkerd::WorkerLimits* trialLimits = nullptr, const WorkerSource* source = nullptr,
      coworkerd::ExecutionLoad* load = nullptr) const;

  void debitBinding(coworkerd::InvocationBudget& budget, bool database,
      const std::string& treeId, const std::string& invocationId,
      const coworkerd::EnqueuedDebit* queued = nullptr, uint32_t* after = nullptr);

  void releaseExecutionBudget(const std::string& invocation, InvocationLeaseGeneration generation, double now) {
    if (leases.releaseBudget(invocation, generation, now)) ++expiredLeases;
  }

  void expireLeases(double nowMonotonicMs);

  coworkerd::DesiredState& desiredState;
  mutable coworkerd::IngressRoutingPublication::Reader ingressRouting;
  coworkerd::ProcessPool& runtime;
  coworkerd::NodeCpuUse nodeCpu;
  const std::optional<bool> placementCpuFullForTest =
      placementReadingForTest("COWORKERD_NODE_CPU_PERMILLE_FOR_TEST", coworkerd::NODE_CPU_FULL_PERMILLE);
  coworkerd::MemoryWatermark& memory;
  std::deque<std::shared_ptr<ExecutionRecord>> executions;
  struct PendingDispatchDecision {
    InvocationLeaseGeneration generation;
    std::weak_ptr<AdmissionSlot> slot;
    bool nodeCompatibility = false;
  };
  std::map<std::string, PendingDispatchDecision> pendingDispatchDecisions;
  struct DispatchGenerationFixture {
    std::string id;
    std::shared_ptr<AdmissionSlot> oldSlot;
  } dispatchGenerationFixture;
  struct PreparationBytes { uint64_t bytes, used; };
  std::map<std::string, PreparationBytes> preparationBytes;
  mutable coworkerd::PlainPlanCache plainPlanCache;
  mutable coworkerd::OrdinaryDefinitions ordinaryDefinitions;
  uint64_t preparationByteSequence = 0, preparationByteComputations = 0;
  std::map<std::string, std::shared_ptr<kj::ForkedPromise<std::string>>> preparationByteFlights;
  struct PreparationErrors final: kj::TaskSet::ErrorHandler { void taskFailed(kj::Exception&&) override {} } preparationErrors;
  kj::TaskSet preparationByteTasks{preparationErrors};
  std::shared_ptr<int> executionLifetime = std::make_shared<int>(0);
  std::deque<std::shared_ptr<DebitRecord>> debits;
  coworkerd::InvocationLeases leases;
  std::optional<WorkerLoads> workerLoads;
  coworkerd::catalog::GatewayIngress* tenantCatalog = nullptr;
  coworkerd::ExecutionBudgetReturns executionBudgetReturns{runtime.invocationMemoryBudget()};
  std::map<std::string, uint64_t> nextArrivalOrder;
  LeaseConfig leaseConfig;
  ServerConfig serverConfig;
  WebSocketRegistry webSocketRegistry{serverConfig.webSocketAdmissionLimit,
      serverConfig.webSocketsPerNode == 0 || serverConfig.webSocketDescriptorLimit < serverConfig.webSocketsPerNode,
      serverConfig.durableSocketFrameBytesPerNode, runtime.invocationMemoryBudget()};
  capnp::CapabilityServerSet<rpc::EventDispatcher> localDispatchers;
  DurableSocketDispatch durableSocketDispatch;
  // What the forked log writers hide on this node, and which calls with secrets it starts
  // (node/secret-dictionary.h). Mutable: encodeDescriptor() records what each descriptor carries.
  mutable coworkerd::SecretDictionary secretDictionary{[this] {
    coworkerd::SecretDictionary::Limits limits;
    limits.idleEvictMs = serverConfig.processPool.idleEvictMs;
    return limits;
  }(), {coworkerd::appendPlatformLogRedactions, coworkerd::replacePlatformLogRedactions,
      [this](const std::string& processId, uint64_t generation, const std::string& reason) {
        const bool started = runtime.recover(processId, generation, "secret-retention");
        std::cout << "[secret-dictionary] {\"event\":\"recovery-requested\",\"processId\":\"" << jsonEscape(processId)
                  << "\",\"generation\":" << generation << ",\"started\":" << (started ? "true" : "false")
                  << ",\"reason\":\"" << jsonEscape(reason) << "\",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
      }}};
  mutable std::pair<uint64_t, uint64_t> secretDictionaryView{UINT64_MAX, UINT64_MAX};
  double secretDictionaryCollectedMs = 0;
  coworkerd::Membership& membership;
  capnp::HttpOverCapnpFactory& factory;
  const kj::HttpHeaderTable& headers;
  // JS RPC: sessions opened, method calls that crossed this node, the capabilities it proxied, failures by code.
  uint64_t rpcSessions = 0, rpcCalls = 0, rpcDurableSessions = 0, rpcDurableCalls = 0, rpcProxied = 0, rpcHeld = 0;
  std::map<std::string, uint64_t> rpcFailures;
  kj::Timer& timer;
  // The load check: when a version last loaded on a process (process:generation:hash#entrypoint).
  std::map<std::string, double> loadConfirmed;
  std::map<std::string, std::shared_ptr<PendingThreadedLoad>> threadedLoads;
  std::map<std::string, uint> threadedColdRoutes;
  // Durable Objects: each object's requests in flight here and how many calls led to them (objectHops), by its key.
  std::map<std::string, ObjectActivity> objects;
  std::set<std::string> rootNamespaces;
  std::set<std::string> rootCleanupPending;
  std::unordered_map<std::string, std::string> rootNamespaceTenants;
  uint64_t rootNamespaceEpoch = 0, rootMaintenanceCatalog = 0, rootMaintenanceTenants = 0;
  bool rootMaintenanceDiscoveryReady = false, rootMaintenanceListDirty = true;
  std::shared_ptr<const std::vector<std::string>> rootMaintenanceList;
  double lastObjectPrune = 0;
  uint64_t nextLoadCheckSequence = 1, loadChecks = 0, loadCheckColdLoads = 0, loadFailureReroutes = 0, lateBackendFailures = 0;
  uint64_t directHttpRequests = 0, bridgedHttpRequests = 0;
  std::map<std::string, uint64_t> loadFailures, loadFailureDetails;
  coworkerd::AdmissionCredits admissionCredits;
  uint64_t nextPlacementSequence = 1;
  uint64_t nextTreeSequence = 1;
  uint64_t nextTrialSequence = 1;
  uint64_t trialLoads = 0, trialProbes = 0, trialColdLoads = 0;
  std::map<std::string, uint64_t> trialFailures;
  std::deque<std::string> recentTrials;
  uint32_t proxyingIngress = 0;
  std::map<std::string, uint64_t> coldStarts;
  std::map<std::string, std::map<std::string, uint64_t>> decisionsByKind;
  coworkerd::RequestCounters counters;
  void observeCounter(const std::string& category, const std::string& target, const std::string& code) {
    counters.observe(category, target, code, monotonicTimeMs());
  }
  std::string countersJson() const { return counters.json(monotonicTimeMs()); }
  // The hash identifies one Worker version. Keep only its Worker ID for
  // selecting the correct process pool in reports, never the catalog revision.
  struct LastExecution {
    std::string workerId;
    double when;
  };
  std::map<std::string, LastExecution> lastExecution;
  std::map<std::string, uint64_t> placementDecisions, placementReroutes, placementRejections, placementRejectionReasons;
  std::deque<double> decisionTimes;
  std::mt19937_64 random{std::random_device{}()};
  uint64_t droppedExecutions = 0;
  uint64_t nextChildSequencesSize = 0;
  uint64_t expiredLeases = 0;
  uint64_t expiredLeaseRejections = 0;
  uint64_t renewedLeases = 0;
  // The current log event of each invocation or object (nextLogEvent, chargeLogLine), and the object of each request to
  // an object, with when its lines last came.
  std::map<std::string, LogBudget> logEvents;
  std::map<std::string, std::pair<std::string, double>> logObjects;
  double lastLogPrune = 0;
  uint64_t logEventsOverBudget = 0;
  uint64_t leaseReaperRuns = 0;
  uint64_t sourceFetches = 0;
  bool abandonedPreparationForTest = false, abandonedTrackedPreparationForTest = false,
      abandonedReleasedPreparationForTest = false;
  uint64_t nextSequence = 1;
  uint64_t nextDebitSequence = 1;
  uint64_t budgetRejections = 0;
  uint64_t orderRejections = 0;
  uint64_t forwardedInvocations = 0;
  uint64_t peerUnavailableRejections = 0;
  uint64_t versionUnavailableRejections = 0;
  uint64_t secretUnavailableRejections = 0;
  uint64_t secretDictionaryRefusals = 0;  // of them, refused by the secret dictionary's limits
  mutable std::map<coworkerd::DeploymentState::Selection::Kind, uint64_t> routeRejections;
  // The synthetic definition of each tenant's databases (databaseVersion), made once.
  mutable std::map<std::string, std::shared_ptr<const VersionDefinition>> databaseVersions;
  coworkerd::AssetStats assetStats;
  std::string routeRejectionsJson() const {
    using Kind = coworkerd::DeploymentState::Selection::Kind;
    auto count = [&](Kind kind) { auto found = routeRejections.find(kind); return found == routeRejections.end() ? 0 : found->second; };
    return "{\"ROUTE_NOT_FOUND\":" + std::to_string(count(Kind::NOT_FOUND)) + ",\"ROUTE_INVALID\":" +
        std::to_string(count(Kind::ROUTE_INVALID)) + ",\"WORKER_INVALID\":" + std::to_string(count(Kind::WORKER_INVALID)) + '}';
  }
  uint64_t versionUnknownRejections = 0;
  uint64_t versionInconsistentRejections = 0;
  uint64_t versionCodeRejections = 0;
  uint64_t versionPinMismatchRejections = 0;
  uint64_t placementHopRejections = 0;
  uint64_t receivedPeerInvocations = 0;
  uint64_t peerLoopGrants = 0;
  uint64_t shortGets = 0, shortMethods = 0, shortBinds = 0;
  uint64_t peerLegacyFallbacks = 0;
  uint64_t remoteInvocationBytes = 0;
  size_t remoteInvocationPinCount = 0;
  std::map<std::string, uint64_t> peerOrigins;
  std::string lastRejection;
  // The Server's exit.
  static constexpr const char* DRAIN_CUT = "coworkerd server drain deadline: request cut";
  DrainRecord drain;
  std::function<void(std::string)> drainRequested;
  std::function<void()> summaryChangeCallback;
  uint32_t ingressRequests = 0;
  kj::Own<kj::PromiseFulfiller<void>> cutoffFulfiller;
  kj::ForkedPromise<void> cutoff = [this] {
    auto paf = kj::newPromiseAndFulfiller<void>();
    cutoffFulfiller = kj::mv(paf.fulfiller);
    return paf.promise.fork();
  }();
  std::vector<kj::Own<kj::PromiseFulfiller<std::string>>> drainWaiters;
  std::string serverBinaryPath, serverBinarySha256;
  uint64_t serverStartedAtUnixMs = wallTimeMsForTest();
  // The effective configuration (secrets shown as set or not) and the refused management requests.
  std::string configuration = "null", launch = "null";
  // The tenants' records and usage (set by run()).
  coworkerd::TenantView* tenants = nullptr;
  coworkerd::catalog::UsageDriver* usage = nullptr;
  std::map<std::string, uint64_t> managementUnauthorized;
};

void AdmissionSlot::beginObjectActivity(std::string key, uint16_t hops) {
  KJ_ASSERT(!objectActivity);
  server->objectBegin(key, hops);
  objectActivity.emplace(ObjectActivity{std::move(key), hops});
}

void AdmissionSlot::finish() {
  coworkerd::finishAdmissionSlot(*this);
}

}  // namespace
