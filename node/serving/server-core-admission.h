#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.
// These bodies of ServerCore are not marked inline: the namespace is anonymous and each file is included once, and the
// word would change what the compiler inlines.

#include "serving/shared-types.h"
#include "serving/server-core.h"

#include "catalog/gateway-ingress.h"
#include "catalog/worker-loads.h"
#include "data/active-root.h"
#include "invocation-contract.h"
#include "invocation-leases.h"
#include "admission-credits.h"
#include "event-loop.h"
#include "trial-verdict.h"
#include "placement-contract.h"
#include "node-cpu.h"
#include "reasons.h"
#include "rpc-error.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "code-package.h"
#include "platform-definition.h"
#include "deployment.h"
#include "desired-state.h"
#include "process-pool.h"
#include "memory-watermark.h"
#include "egress.h"
#include "egress-lease.h"
#include "json.h"
#include "peer-execution.h"
#include "request-lease.h"
#include "tenancy.h"
#include "tenants.h"
#include "catalog/runtime-consumers.h"
#include "catalog/worker-source.h"
#include "outbound-policy.h"

#include <capnp/compat/http-over-capnp.h>
#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/array.h>
#include <kj/async-io.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/string.h>
#include <kj/time.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <exception>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace {

std::optional<coworkerd::DeploymentState::NamespaceOwner> ServerCore::catalogClass(const WorkerSource& source,
    const std::string& workerId, const DurableTarget& target) const {
  auto owner = coworkerd::data::activeRootOwner(tenantCatalog->installedRuntime(), source,
      workerId, target.className, target.namespaceId);
  if (owner && !platformDefinitions.fixtureClasses.empty())
    owner->platformClass = platformDefinitions.fixtureClassFor(*owner);
  return owner;
}

coworkerd::InvocationBudget ServerCore::invocationBudget(const VersionDefinition& version,
    const WorkerSource* source) const {
  if (source) {
    auto limits = source->bound().limits;
    if (tenantCatalog)
      coworkerd::data::currentAllowance(tenantCatalog->installedRuntime(), *source, leaseConfig.defaultSubrequests, limits);
    return {limits.subrequests, limits.d1Queries};
  }
  const auto* tenant = tenants ? tenants->tenant(coworkerd::tenantOf(version.workerId)) : nullptr;
  return {
    version.subrequestLimit.value_or(tenant && tenant->defaultLimits.subrequests
        ? tenant->defaultLimits.subrequests : leaseConfig.defaultSubrequests),
    tenant && tenant->defaultLimits.d1Queries ? tenant->defaultLimits.d1Queries : coworkerd::DEFAULT_D1_QUERY_LIMIT,
  };
}

ServerCore::OutboundContext ServerCore::outboundContext(const coworkerd::EgressInvocation& invocation) const {
  OutboundContext result;
  const auto* lease = leases.find(invocation.invocationId);
  auto direct = lease ? nullptr : coworkerd::resident_http::DirectCall::lookup(invocation);
  if (direct) lease = direct.get();
  const bool matches = lease && lease->matchesExecution(invocation.execution);
  if (matches) result.durableShard = lease->durableShard;
  if (matches && lease->hasActiveBudget(monotonicTimeMs()) &&
      (!lease->requestLease || !lease->requestLease->isClosed())) result.role = lease->outboundPolicy;
  if (workerLoads) {
    if (matches) result.source = lease->workerSource;
    // A native actor callback may outlive its governing lease. A
    // mismatched lease must still fail the execution identity check.
    if (!lease && invocation.actorOwned && invocation.durable && tenantCatalog)
      result.source = tenantCatalog->actorSource(invocation.execution.worker, invocation.execution.version);
    if (!result.source) {
      result.unavailable = true;
      return result;
    }
    result.privateNetwork = result.source->tenant()->manifest.privateNetwork;
    if (!result.role) {
      result.attachment = result.source->attached();
      result.unavailable = result.source->needsPolicy();
    }
    return result;
  }
  const auto tenant = coworkerd::tenantOf(invocation.execution.worker);
  const auto* record = tenants ? tenants->tenant(tenant) : nullptr;
  result.privateNetwork = record && record->privateNetwork;
  if (!result.role && tenants) result.attachment = tenants->outbound(tenant);
  result.unavailable = tenants && tenants->outboundUnavailable(tenant);
  return result;
}

std::optional<coworkerd::EgressStanding> ServerCore::egressStanding(const std::string& tenant, uint64_t admitted) const {
  if (workerLoads) {
    const auto now = tenantCatalog ? tenantCatalog->installedRuntime().standing(tenant) : std::nullopt;
    if (!now || (!now->deleted && now->revision < admitted)) return std::nullopt;
    return coworkerd::EgressStanding{now->deleted, now->privateNetwork, now->outbound};
  }
  if (!tenants) return std::nullopt;
  if (tenants->deleting(tenant) || tenants->removedFromCatalog(tenant)) return coworkerd::EgressStanding{true};
  const auto* record = tenants->tenant(tenant);
  if (!record) return std::nullopt;
  return coworkerd::EgressStanding{false, record->privateNetwork, tenants->outbound(tenant) || tenants->outboundUnavailable(tenant)};
}

coworkerd::EgressCharge ServerCore::chargeEgress(const coworkerd::EgressInvocation& invocation,
    const OutboundContext& context) {
  const bool attached = context.attachment || context.unavailable;
  if (invocation.actorOwned) {
    std::optional<coworkerd::InvocationBudget> rootBudget;
    if (context.attachment) {
      if (context.source) {
        rootBudget = invocationBudget(context.source->version(), context.source.get());
      } else {
        auto source = desiredState.state().definition(
            invocation.execution.worker + "@" + invocation.execution.version);
        if (source) rootBudget = invocationBudget(*source);
      }
    }
    auto result = coworkerd::debitEgressActor(invocation, leases.find(invocation.invocationId),
        attached, context.unavailable ||
            (!workerLoads && !tenantUnavailable(coworkerd::tenantOf(invocation.execution.worker)).empty()),
        monotonicTimeMs(), rootBudget);
    if (result.result == coworkerd::EgressDebit::exhausted) ++budgetRejections;
    return result;
  }
  const auto* current = leases.find(invocation.invocationId);
  std::optional<coworkerd::EnqueuedDebit> submitted;
  if (current && current->held && current->matchesExecution(invocation.execution)) {
    if (auto source = current->socketReports.lock()) {
      // HTTP and CONNECT already acquired node capacity. Reserve a live
      // ordinary call before log/progress callbacks can admit a new frame.
      // A closed endpoint must go through the retained-budget checks below.
      if (!invocation.durable && !context.unavailable && current->budget.account &&
          source->publishedEnd() == nullptr &&
          !(current->requestLease && current->requestLease->isClosed())) {
        submitted.emplace(current->budget.account, false);
      }
      receiveSocketMessage(invocation.invocationId, current->generation, source->publishedFrame(), true);
    }
  }
  auto* parent = leases.find(invocation.invocationId);
  auto direct = parent ? nullptr : coworkerd::resident_http::DirectCall::lookup(invocation);
  if (direct && direct->workerSource == context.source && !context.role && !attached) parent = direct.get();
  const auto result = coworkerd::debitEgressEvent(invocation, parent,
      attached, context.unavailable, monotonicTimeMs(), submitted ? &*submitted : nullptr);
  if (result == coworkerd::EgressDebit::expired) ++expiredLeaseRejections;
  if (result == coworkerd::EgressDebit::exhausted) ++budgetRejections;
  return result;
}

ServerCore::OutboundSelection ServerCore::allocateOutbound(const coworkerd::EgressInvocation& invocation,
    const OutboundContext& context,
    std::shared_ptr<coworkerd::OutboundEgressOperation> operation, double deadline,
    const coworkerd::EgressCharge& charged) {
  auto unavailable = [](const char* reason) -> void {
    kj::throwFatalException(coworkerd::tagRpcError(KJ_EXCEPTION(FAILED, reason), "OUTBOUND_UNAVAILABLE"));
  };
  const auto now = monotonicTimeMs();
  const auto egressDeadline = deadline;
  const auto& attachment = context.attachment;
  if (!attachment || context.unavailable || context.role || !operation)
    unavailable("missing outbound policy admission");
  auto parentId = invocation.invocationId;
  std::shared_ptr<OutboundActorRoot> actorRoot;
  if (invocation.actorOwned) {
    if (!invocation.durable || !charged.actorBudget) unavailable("invalid actor-owned outbound source");
    std::shared_ptr<const VersionDefinition> source;
    if (workerLoads) {
      if (!context.source) unavailable("the actor has no admitted Worker source");
      source = std::shared_ptr<const VersionDefinition>(context.source, &context.source->version());
    } else {
      const auto tenant = coworkerd::tenantOf(invocation.execution.worker);
      if (!tenantUnavailable(tenant).empty()) unavailable("the outbound source tenant is unavailable");
      source = desiredState.state().definition(invocation.execution.worker + "@" + invocation.execution.version);
      if (!source) unavailable("the outbound source version is unavailable");
    }
    // Do not inspect or debit the named event again: it may have ended since
    // admission, and it never owns or cancels this actor operation.
    auto budget = *charged.actorBudget;
    auto reserved = reserve(true, invocation.execution.worker);
    if (reserved.refused) kj::throwFatalException(coworkerd::tagRpcError(
        KJ_EXCEPTION(OVERLOADED, reserved.refused->reason.c_str()), "OUTBOUND_LIMIT"));
    actorRoot = std::make_shared<OutboundActorRoot>();
    actorRoot->slot = std::move(reserved.slot);
    deadline = std::min(deadline, now + leaseConfig.ttlMs);
    auto sourcePins = std::make_shared<const VersionPins>(
        VersionPins{{source->workerId, coworkerd::versionPin(*source)}});
    auto root = allocateRoot(std::move(sourcePins), deadline);
    parentId = invocationId(nextSequence++);
    InvocationLeaseState lease{root.treeId, budget, 0, deadline, root.pins, root.ingressServerId};
    lease.executionSource = invocation.execution;
    lease.workerSource = context.source;
    lease.requestLease = std::make_shared<coworkerd::RequestLease>(timer);
    const auto generation = leases.add(parentId, std::move(lease));
    KJ_ON_SCOPE_FAILURE(leases.discard(parentId, generation));
    actorRoot->release = [this, lifetime = std::weak_ptr<int>(executionLifetime), parentId, generation] {
      if (!lifetime.expired()) leases.discard(parentId, generation);
    };
  }
  auto* parent = leases.find(parentId);
  if (!parent || !parent->matchesExecution(invocation.execution) || !parent->hasActiveBudget(now) ||
      (parent->requestLease && parent->requestLease->isClosed())) unavailable("the outbound caller has ended");
  if (parent->depth >= MAX_BINDING_DEPTH) {
    kj::throwFatalException(coworkerd::tagRpcError(
        KJ_EXCEPTION(FAILED, "outbound policy exceeds the invocation depth"), "BINDING_HOP_LIMIT"));
  }
  // A policy begins a fresh pinned subtree. The caller has already
  // paid its fetch debit. Never resample a provider after admission.
  std::shared_ptr<const WorkerSource> source;
  std::shared_ptr<const VersionDefinition> version;
  SharedVersionPins pins;
  if (workerLoads) {
    if (!context.source || parent->workerSource != context.source) unavailable("the outbound caller changed");
    auto target = context.source->policyTarget(*attachment);
    if (!target) unavailable("the selected outbound policy is unavailable");
    source = std::move(target->source);
    version = std::shared_ptr<const VersionDefinition>(source, &source->version());
    pins = std::move(target->pins);
  } else {
    const auto* target = desiredState.state().worker(attachment->config.worker);
    if (!target || !target->valid || !target->version || !target->closure ||
        !tenantUnavailable(coworkerd::tenantOf(attachment->config.worker)).empty())
      unavailable("the active outbound policy is unavailable");
    version = target->version;
    pins = target->closure;
  }
  if (coworkerd::outboundBindingCollision(attachment->environmentNames, *version))
    unavailable("the active outbound policy bindings conflict with its parameters");
  const auto depth = static_cast<uint16_t>(parent->depth + 1);
  const auto parentRequest = invocation.actorOwned ? nullptr : leases.shareTaskLease(*parent);
  const auto ingress = parent->ingressServerId;
  const auto deadlines = coworkerd::outboundDeadlines(invocation, *parent, now, leaseConfig.ttlMs, egressDeadline);
  deadline = deadlines.preparation;
  auto allocation = allocateRoot(std::move(pins), deadline);
  allocation.ingressRoot = false;
  allocation.parentInvocationId = parentId;
  allocation.depth = depth;
  allocation.ingressServerId = ingress;
  allocation.workerSource = std::move(source);
  allocation.entrypoint = attachment->config.entrypoint;
  allocation.outboundPolicy = std::make_shared<const coworkerd::OutboundPolicyInvocation>(
      coworkerd::OutboundPolicyInvocation{attachment,
        {coworkerd::tenantOf(invocation.execution.worker), invocation.execution.worker, invocation.execution.version},
        std::move(operation)});
  auto childRequest = std::make_shared<coworkerd::RequestLease>(timer);
  if (parentRequest) {
    std::weak_ptr<coworkerd::RequestLease> weak = childRequest;
    auto closing = parentRequest->whenClosing().then([parentRequest, weak] {
      if (auto child = weak.lock()) child->abandon(
          static_cast<int64_t>(std::min(30'000.0, parentRequest->remainingMs())) * kj::MILLISECONDS);
    });
    // The HTTP preparation can disappear at upgrade. Keep its original
    // deadline until this child is gone or the parent actually closes.
    auto closed = parentRequest->whenClosed().then([weak] {
      if (auto child = weak.lock()) child->close();
    }).attach(kj::cp(parentRequest));
    childRequest->watchCaller(kj::joinPromises(kj::arr(kj::mv(closing), kj::mv(closed))));
  }
  // A fixed event's deadline bounds admission and response headers. Once
  // answered, this operation's body or socket owns the child request lease.
  allocation.requestLease = std::move(childRequest);
  return {std::move(version), std::move(allocation), std::move(actorRoot), deadlines.headers};
}

coworkerd::WorkerLimits ServerCore::namedLimits(const std::string& workerId) const {
  if (tenantCatalog) return tenantCatalog->namedLimits(workerId);
  coworkerd::WorkerLimits named;
  const auto* record = tenants ? tenants->tenant(coworkerd::tenantOf(workerId)) : nullptr;
  if (record) named = record->defaultLimits;
  const auto* worker = desiredState.state().worker(workerId);
  if (worker) {
    if (worker->limits.cpuMs) named.cpuMs = worker->limits.cpuMs;
    if (worker->limits.memoryMiB) named.memoryMiB = worker->limits.memoryMiB;
  }
  return named;
}

kj::Promise<std::shared_ptr<const VersionDefinition>> ServerCore::availableVersion(
    const std::string& workerId, const SharedVersionPins& pins, std::string& reason, double deadline) {
  VersionPin pin;
  if (perCallForTest()) {
    // Control mode: each executing Server resolves its own current pointer.
    const auto* worker = desiredState.state().worker(workerId);
    if (!worker || !worker->valid) { reason = coworkerd::reasons::detail(coworkerd::reasons::DEFINITION_UNKNOWN, "Worker absent from version pins"); co_return nullptr; }
    pin = coworkerd::versionPin(*worker->version);
  } else {
    auto found = pins->find(workerId);
    if (found == pins->end()) { reason = coworkerd::reasons::detail(coworkerd::reasons::DEFINITION_UNKNOWN, "Worker absent from version pins"); co_return nullptr; }
    pin = found->second;
  }
  co_return co_await desiredState.resolve(std::move(pin), deadline - monotonicTimeMs(), reason);
}

std::optional<coworkerd::catalog::BoundTarget> ServerCore::loopbackTarget(
    const ChildAllocation& allocation, const VersionPin& loaderPin) const {
  auto* parent = leases.find(allocation.parentInvocationId);
  if (parent && !parent->live(monotonicTimeMs())) return {};
  // Only an admitted direct self export already carries a Worker source.
  const auto& source = parent ? parent->workerSource : allocation.workerSource;
  if (!source || !source->matchesLoopbackPin(loaderPin) ||
      !allocation.pins || !pinMatches(allocation.pins, source->bound().pin)) return {};
  return coworkerd::catalog::BoundTarget{
      std::shared_ptr<const VersionDefinition>(source, &source->version()), source, nullptr};
}

bool ServerCore::prepareResidentCode(const VersionDefinition& version, AdmissionSlot& slot,
    const std::shared_ptr<const WorkerSource>& source) {
  if (!workerLoads) {
    KJ_REQUIRE(!source, "catalog source on file deployment");
    return desiredState.hasResidentCode(version);
  }
  if (!source || &source->version() != &version) return false;
  slot.workerSource = source;
  return true;
}

kj::Promise<std::string> ServerCore::prepareWorkerCode(const VersionDefinition& version, double deadline,
    AdmissionSlot& slot, const std::shared_ptr<const WorkerSource>& source) {
  if (!workerLoads) {
    KJ_REQUIRE(!source, "catalog source on file deployment");
    return ensureCode(version, deadline);
  }
  if (!prepareResidentCode(version, slot, source)) return std::string("missing admitted Worker source");
  return std::string();
}

kj::Promise<std::string> ServerCore::ensureCode(const VersionDefinition& version, double deadline, bool durable) {
  if (!durable) return desiredState.ensureCode(version, deadline - monotonicTimeMs());
  if (auto known = preparationBytes.find(version.contentHash); known != preparationBytes.end()) {
    known->second.used = ++preparationByteSequence;
    preparationByteFlights.erase(version.contentHash);
    return desiredState.ensureCode(version, deadline - monotonicTimeMs());
  }
  return ensurePreparationMemory(version, deadline);
}

kj::Promise<std::string> ServerCore::ensurePreparationMemory(VersionDefinition version, double deadline) {
  if (deadline <= monotonicTimeMs()) co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "fetch timed out (call deadline)");
  auto found = preparationByteFlights.find(version.contentHash);
  std::shared_ptr<kj::ForkedPromise<std::string>> shared;
  if (found == preparationByteFlights.end()) {
    if (preparationByteFlights.size() >= 16384) co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "package metadata capacity reached");
    shared = std::make_shared<kj::ForkedPromise<std::string>>(preparationMemory(version, monotonicTimeMs() + 30000).fork());
    preparationByteFlights.emplace(version.contentHash, shared);
    // This node-owned branch survives every caller's cancellation. Holding the
    // wrapper also prevents its address being reused before cleanup runs.
    auto finish = [this, hash = version.contentHash, shared] {
      auto current = preparationByteFlights.find(hash);
      if (current != preparationByteFlights.end() && current->second == shared) preparationByteFlights.erase(current);
    };
    preparationByteTasks.add(shared->addBranch().then(
        [finish](std::string&&) { finish(); }, [finish](kj::Exception&&) { finish(); }));
  } else { shared = found->second; }
  co_return co_await shared->addBranch().exclusiveJoin(timer.afterDelay(
      static_cast<int64_t>(std::max(0.0, deadline - monotonicTimeMs()) * 1000) * kj::MICROSECONDS)
      .then([] { return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "fetch timed out (call deadline)"); }));
}

kj::Promise<std::string> ServerCore::preparationMemory(VersionDefinition version, double deadline) {
  try {
    auto unavailable = co_await desiredState.ensureCode(version, deadline - monotonicTimeMs());
    if (!unavailable.empty()) co_return unavailable;
    const auto& config = desiredState.config();
    const bool stored = config.backend == "objectStore";
    uint64_t bytes = 0;
    if (version.format == "v2") {
      const auto path = stored ? config.cache.directory / "packages" / version.contentHash
          : version.packagePath.empty() ? config.codeDirectory / coworkerd::workerNameOf(version.workerId) / version.versionId / "package.json"
          : version.packagePath;
      // Read only the verified manifest, never rebuild/base64/parse the code payload.
      const auto manifest = readFile(path);
      KJ_REQUIRE(coworkerd::deploymentSha256(manifest) == version.contentHash, "package manifest changed after verification");
      for (const auto& module : coworkerd::readCodePackage(manifest)) bytes += 8 * module.bytes;
    } else {
      const auto path = stored ? config.cache.directory / version.contentHash
          : config.codeDirectory / coworkerd::workerNameOf(version.workerId) / version.versionId / version.mainModule;
      // Count the actual JSON representation in bounded pieces. A legal large
      // ASCII v1 package must not be charged as all-control-character input.
      std::ifstream input(path, std::ios::binary);
      KJ_REQUIRE(input.good(), "cannot read package metadata");
      std::array<char, 16384> chunk;
      uint64_t sourceBytes = 0, escapedBytes = 2;
      while (input) {
        input.read(chunk.data(), chunk.size());
        const auto count = input.gcount();
        KJ_REQUIRE(!input.bad(), "cannot read package metadata");
        if (count) {
          sourceBytes += count;
          escapedBytes += jsonEscape(std::string(chunk.data(), static_cast<size_t>(count))).size();
          co_await timer.afterDelay(1 * kj::MICROSECONDS);
          if (monotonicTimeMs() >= deadline) co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "package metadata computation timed out");
        }
      }
      KJ_REQUIRE(input.eof(), "cannot read package metadata");
      bytes = 2 * sourceBytes + 2 * escapedBytes;
    }
    if (preparationBytes.size() == 16384) {
      auto oldest = std::min_element(preparationBytes.begin(), preparationBytes.end(),
          [](const auto& a, const auto& b) { return a.second.used < b.second.used; });
      preparationBytes.erase(oldest);
    }
    ++preparationByteComputations;
    preparationBytes[version.contentHash] = {std::max<uint64_t>(1, bytes), ++preparationByteSequence};
    co_return std::string();
  } catch (const kj::Exception&) {
    co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "package metadata unavailable");
  } catch (const std::exception&) {
    co_return coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "package metadata unavailable");
  }
}

std::optional<InvocationRejection> ServerCore::secretRefusal(const VersionDefinition& version, bool root,
    bool durable, const WorkerSource* source) {
  // bindRuntime already authenticated each declared value in the closure.
  auto missing = source ? std::vector<std::string>() : desiredState.state().missingSecrets(version);
  if (missing.empty()) {
    // Its values must fit in this node's secret dictionary before any descriptor carries them.
    auto refused = admitSecrets(version, durable, source);
    if (!refused) return std::nullopt;
    auto reason = *refused + " (Worker " + version.workerId + ")";
    ++secretUnavailableRejections;
    lastRejection = reason;
    return refusal("SECRET_UNAVAILABLE", std::move(reason), 503, root);
  }
  std::string reason = missing.size() == 1 ? "missing secret on this Server: " : "missing secrets on this Server: ";
  for (size_t i = 0; i < missing.size(); ++i) reason += (i ? ", " : "") + missing[i];
  reason += " (Worker " + version.workerId + ")";
  ++secretUnavailableRejections;
  lastRejection = reason;
  return refusal("SECRET_UNAVAILABLE", std::move(reason), 503, root);
}

void ServerCore::syncSecretDictionary() const {
  // In catalog mode the dictionary observes the resident sets directly.
  if (tenantCatalog) return;
  const auto& state = desiredState.state();
  const std::pair<uint64_t, uint64_t> view{state.revision(), state.generation()};
  if (view == secretDictionaryView) return;
  std::map<std::string, std::set<std::string>> current;
  for (const auto& [worker, names] : state.secrets())
    for (const auto& [name, secret] : names) if (!secret.value.empty()) current[coworkerd::tenantOf(worker)].insert(secret.value);
  secretDictionary.setCurrent(std::move(current));
  secretDictionaryView = view;
}

std::optional<std::string> ServerCore::admitSecrets(const VersionDefinition& version, bool durable,
    const WorkerSource* source) {
  if (version.secrets.empty()) return std::nullopt;
  syncSecretDictionary();
  const auto now = monotonicTimeMs();
  auto refused = secretDictionary.admit(coworkerd::tenantOf(version.workerId),
      source ? source->secretValues() : secretValues(version), now,
      now + std::max<double>(leaseConfig.ttlMs, 30000), durable);
  if (refused) ++secretDictionaryRefusals;
  return refused;
}

std::optional<VersionPin> ServerCore::liveAssetPin(const std::string& treeId, const std::string& parentInvocationId,
    const VersionPin& caller, double& deadline) {
  const auto nowMonotonicMs = monotonicTimeMs();
  expireLeases(nowMonotonicMs);
  auto* parent = leases.find(parentInvocationId);
  if (!coworkerd::validBindingParent(parent, treeId, deadline, nowMonotonicMs)) {
    ++expiredLeaseRejections;
    lastRejection = "lease expired before execution for parent=" + parentInvocationId + " tree=" + treeId +
        " (ASSETS Binding) nowMonotonicMs=" + std::to_string(nowMonotonicMs) +
        " presentedExpiresAtMonotonicMs=" + std::to_string(deadline);
    std::cerr << "[server] reject " << cleanReason(lastRejection) << std::endl;
    KJ_FAIL_REQUIRE(lastRejection.c_str());
  }
  deadline = parent->childDeadline(nowMonotonicMs, leaseConfig.ttlMs);
  if (catalogIngress()) {
    if (!parent->workerSource || !parent->pins) return {};
    return parent->workerSource->assetPin(caller, *parent->pins);
  }
  if (!perCallForTest() && !pinMatches(parent->pins, caller)) return {};
  return caller;
}

std::shared_ptr<coworkerd::ProcessCall> ServerCore::selectProcess(const std::string& worker,
    const coworkerd::ProcessCall* retired) {
  auto started = monotonicTimeMs();
  auto call = retired ? runtime.selectReplacement(*retired) : runtime.select(worker);
  phaseTiming("process-selection", started);
  if (!call) throw ProcessUnavailable{runtime.quarantined(worker)};
  return call;
}

std::optional<InvocationRejection> ServerCore::nodeMemoryRefusal(MemoryWork work) {
  using Pressure = coworkerd::MemoryWatermark;
  // An ingress node can still place work elsewhere while declining local
  // execution. Refuse forwarding itself only in the emergency band.
  const auto cutoff = work == MemoryWork::ORDINARY ? Pressure::NO_ORDINARY : Pressure::NO_OBJECTS;
  if (memory.level() < cutoff) return std::nullopt;
  const auto reason = memory.stale() ? "node memory sample unavailable" : "node memory";
  if (work == MemoryWork::OBJECT)
    return durableStartRefusal(coworkerd::PreExecutionRefusal::CAPACITY, reason);
  auto value = refusal("OVERLOADED", reason);
  value.notExecuted = value.retryable = true;
  return value;
}

InvocationRejection ServerCore::durableStartRefusal(coworkerd::PreExecutionRefusal reason, std::string capacityReason) {
  const auto contract = coworkerd::durableStartRefusalContract(reason);
  auto value = refusal(contract.code, capacityReason.empty() ? contract.reason : std::move(capacityReason),
      contract.status);
  value.notExecuted = contract.notExecuted;
  value.retryable = contract.retryable;
  value.category = contract.category;
  return value;
}

void ServerCore::observeRefusal(const InvocationRejection& refusal, const std::string& source,
    uint64_t count) {
  placementRejections[refusal.code] += count;
  if (refusal.code == "QUARANTINE_UNAVAILABLE") {
    for (uint64_t i = 0; i < count; ++i) {
      decision("quarantineUnavailable", source == "localIngress" || source == "peerIngress");
    }
  }
  placementRejectionReasons[cleanReason(refusal.reason)] += count;
  observeLocalRefusal(refusal, source, count);
}

std::optional<InvocationRejection> ServerCore::admission(const std::string& worker, bool root, double deadline,
    bool record, bool forwardedRoot, const DurableTarget* durable,
    bool checkProcess, bool preferIdle) {
  auto started = monotonicTimeMs();
  auto timing = kj::defer([&] { phaseTiming("admission", started); });
  auto rejected = [&](std::string code, std::string reason, uint status = 503) {
    auto value = refusal(std::move(code), std::move(reason), status, root);
    if (record) observeRefusal(value, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
    return std::optional<InvocationRejection>(std::move(value));
  };
  if (remainingLeaseMs(deadline) <= 0) {
    if (record) rejectExpiredLease("lease expired before admission");
    return rejected("LEASE_EXPIRED", "lease expired before admission", 410);
  }
  if (auto value = nodeMemoryRefusal(durable ? MemoryWork::OBJECT : MemoryWork::ORDINARY)) {
    if (record) observeRefusal(*value, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
    return value;
  }
  if (!checkProcess || (durable ? runtime.durableAvailable(durable->key()) : runtime.available(worker))) {
    if (preferIdle && root && !durable) {
      const auto now = monotonicTimeMs();
      const bool cpuFull = placementCpuFullForTest.value_or(nodeCpu.full(now));
      if (cpuFull) {
        auto value = refusal(coworkerd::NODE_CPU_SATURATED, "node CPU full", 503, root);
        value.avoidMs = 0;
        value.notExecuted = value.retryable = true;
        if (record) observeRefusal(value, forwardedRoot ? "peerIngress" : "localIngress");
        return value;
      }
    }
    return std::nullopt;
  }
  if (durable) if (auto value = durableCloseRecoveryRefusal(durable->key())) {
    if (record) observeRefusal(*value, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
    return value;
  }
  auto value = durable ? refusal("DO_UNAVAILABLE", "the durable process of this object (" +
      runtime.durableProcessFor(durable->key()) + ") is not ready", 503, root) : processRefusal({runtime.quarantined(worker)}, root);
  if (record) observeRefusal(value, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
  return value;
}

kj::Promise<ServerCore::Admission> ServerCore::admit(const std::string& worker, bool root, double deadline,
    bool record, bool forwardedRoot, const DurableTarget* durable,
    std::shared_ptr<AdmissionSlot> slot, bool preferIdle) {
  auto failure = admission(worker, root, deadline, false, forwardedRoot, durable, true, preferIdle);
  co_return finishAdmission(worker, root, record, forwardedRoot, std::move(slot), std::move(failure));
}

ServerCore::Admission ServerCore::reserveLocal(const std::string& worker, bool root, double deadline,
    bool preferIdle) {
  return finishAdmission(worker, root, false, false, {},
      admission(worker, root, deadline, false, false, nullptr, true, preferIdle));
}

std::optional<ServerCore::Admission> ServerCore::tryAdmitResident(const VersionDefinition& version,
    const std::string& entrypoint, bool root, double deadline, const std::shared_ptr<AdmissionSlot>& slot,
    bool preferIdle) {
  const auto* source = slot->workerSource.get();
  if (!loadConfirmedNow(version, entrypoint, source)) return std::nullopt;
  // No event-loop turn separates this cache hit from dispatch. Keep the final
  // pressure and lease checks.
  auto failure = admission(version.workerId, root, deadline, false, false, nullptr, true, preferIdle);
  return finishAdmission(version.workerId, root, false, false, slot, std::move(failure));
}

ServerCore::Admission ServerCore::finishAdmission(const std::string& worker, bool root, bool record,
    bool forwardedRoot, std::shared_ptr<AdmissionSlot> slot, std::optional<InvocationRejection> failure) {
  if (!failure) {
    if (slot) return Admission{std::nullopt, std::move(slot)};
    auto reserved = reserve(root, worker);
    if (reserved.slot) return reserved;
    failure = std::move(reserved.refused);
  }
  if (coworkerd::placementSaturationRefusal(failure->code)) failure->avoidMs = 0;
  else if (failure->category != "process-capacity") failure->category.clear();
  if (record) observeRefusal(*failure, root ? (forwardedRoot ? "peerIngress" : "localIngress") : "localBinding");
  return Admission{std::move(failure), {}};
}

ServerCore::Admission ServerCore::reserve(bool root, const std::string& worker) {
  if (requestDescriptorsOverBudget()) return {nodeResourceRefusal("node descriptors", root), {}};
  // Keep a dispatch's metadata for the lifetime of its slot, even after the
  // foreground response returns its active admission counter.
  auto memory = reserveRequestMemory(root, sizeof(AdmissionSlot) + worker.size());
  if (memory.get() == nullptr) return {nodeResourceRefusal("node invocation memory", root), {}};
  auto slot = std::make_shared<AdmissionSlot>(
      admissionCredits.reserve(root), kj::mv(memory));
  slot->server = this;
  slot->root = root;
  return {std::nullopt, std::move(slot)};
}

ChildAllocation ServerCore::allocateRoot(SharedVersionPins pins, double deadline) {
  auto tree = coworkerd::invocationName(serverConfig.serverId, epoch(), "-tree-", nextTreeSequence++);
  std::cout << "[root] {\"nodeId\":\"" << serverConfig.serverId << "\",\"treeId\":\"" << tree
            << "\",\"remainingMs\":" << remainingLeaseMs(deadline)
            << ",\"expiresAtMonotonicMs\":" << std::setprecision(17) << deadline
            << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  return {tree, {}, 0, 0, 0, 0, 0, deadline,
      std::move(pins), true, serverConfig.serverId};
}

std::string ServerCore::beginThreadedColdRoute(const VersionDefinition& version, const WorkerSource* source) {
  if (!version.hasCode() || !serverConfig.loadCheck ||
      runtime.quarantined(version.workerId)) return {};
  auto process = runtime.threadedGenerationHint(version.workerId);
  if (!process) return {};
  // A scheduling hint only. Actual confirmation and admission select and
  // validate again; the hint itself consumes no process ticket.
  auto key = loadKey(process->first, process->second, loadRevision(version, source), "");
  auto found = loadConfirmed.find(key);
  if (!threadedColdRoutes.contains(key) && found != loadConfirmed.end() &&
      monotonicTimeMs() - found->second <= loadCheckFreshMs()) return {};
  ++threadedColdRoutes[key];
  return key;
}

kj::Promise<ServerCore::LoadProbe> ServerCore::loadProbe(const VersionDefinition& version, std::shared_ptr<coworkerd::ProcessCall> process,
    const std::string& entrypoint, double deadline, const std::string& forInvocation,
    std::shared_ptr<const WorkerSource> source) {
  LoadProbe probe;
  probe.checkId = serverConfig.serverId + "." + epoch() + "-load-" + std::to_string(nextLoadCheckSequence++);
  probe.workerId = version.workerId;
  process->workerId = version.workerId; process->versionId = version.versionId;
  process->invocationId = probe.checkId; process->treeId = probe.checkId;
  probe.processId = process->processId;
  probe.generation = process->generation;
  std::optional<WorkerLoads::Probe> load;
  if (source) {
    KJ_REQUIRE(workerLoads.has_value(), "missing Worker catalog");
    load.emplace(*workerLoads, probe.checkId, forInvocation, probe.processId, probe.generation, deadline, source);
  }
  std::string descriptor;
  try {
    descriptor = encodeDescriptor(version, probe.checkId, probe.checkId, 0, 0, 0, deadline, std::make_shared<const VersionPins>(),
        *process, serverConfig.serverId, entrypoint, true, true, source ? std::string() : forInvocation,
        false, nullptr, nullptr, {}, nullptr, nullptr, source.get());
  } catch (const ProcessUnavailable& error) {
    // The secret dictionary could not take the values: nothing is sent, the call may go elsewhere.
    probe.notSent = error.reason;
    process->finish();
    co_return probe;
  }
  const auto started = monotonicTimeMs();
  auto opened = runtime.open(process, descriptor.c_str(), version.definitionHash);
  // Kept until the probe ends: dropping it would cancel the dispatch.
  auto ready = kj::mv(opened.ready);
  auto remaining = [deadline]() { return static_cast<int64_t>(std::max(0.0, deadline - monotonicTimeMs()) * 1000) * kj::MICROSECONDS; };
  try {
    auto getHttp = opened.dispatcher.getHttpServiceRequest().send();
    auto service = factory.capnpToKj(getHttp.getHttp());
    auto client = kj::newHttpClient(*service);
    kj::HttpHeaders requestHeaders(headers);
    auto call = client->request(kj::HttpMethod::GET, "http://coworkerd-load/", requestHeaders, uint64_t(0));
    auto exit = process->onExit().then([]() -> kj::HttpClient::Response { KJ_UNREACHABLE; });
    auto response = co_await timer.timeoutAfter(remaining(), kj::mv(call.response).exclusiveJoin(kj::mv(exit)));
    auto body = co_await timer.timeoutAfter(remaining(), response.body->readAllText(65536));
    KJ_REQUIRE(response.statusCode == 200, "the runtime answered the load check with an HTTP error", response.statusCode);
    probe.report = body.cStr();
  } catch (const kj::Exception& error) {
    probe.failure = error.getDescription().cStr();
    probe.timedOut = monotonicTimeMs() >= deadline;
    // Only the native pre-execution receipt proves a capacity refusal. A
    // generic transport exception (including OVERLOADED) is not proof.
    probe.capacityRejected = process->preExecutionRefusal == coworkerd::PreExecutionRefusal::CAPACITY;
    probe.memoryRefused = process->memoryRefused;
    // A confirmed registration refusal before the first Open has no
    // execution to wait for. A lost reply or an earlier submission is not
    // sufficient evidence, even when the transport reports the same error.
    if (!probe.timedOut && !process->dispatched &&
        process->preExecutionRefusal == coworkerd::PreExecutionRefusal::UNAVAILABLE)
      probe.notSent = "load check registration unavailable";
  }
  if (!probe.failure.empty() && !probe.timedOut && !probe.capacityRejected && probe.notSent.empty()) {
    // The connection to workerd failed: let the pool observe the exit (it reads the culprit then), bounded.
    std::string ended;
    try { co_await timer.timeoutAfter(1000 * kj::MILLISECONDS, process->onExit()); }
    catch (const kj::Exception& error) { ended = error.getDescription().cStr(); }
    probe.exited = ended.find("exited") != std::string::npos;
    if (probe.exited) probe.culprit = culpritOf(probe.checkId);
  }
  // Rows of this probe's own identity: the limits its load (or its request) hit.
  probe.cpuExceeded = process->cpuLimitExceeded();
  probe.memoryExceeded = process->memoryLimitExceeded();
  process->finish();
  probe.elapsedMs = monotonicTimeMs() - started;
  co_return probe;
}

bool ServerCore::loadConfirmedNow(const VersionDefinition& version, const std::string& entrypoint,
    const WorkerSource* source) {
  if (!serverConfig.loadCheck || !version.hasCode()) return true;
  if (const auto hint = runtime.threadedGenerationHint(version.workerId)) {
    const auto key = loadKey(hint->first, hint->second, loadRevision(version, source), entrypoint);
    // A cached check sends nothing to the process. It must not acquire and
    // immediately release a call ticket, which would wake its tenant queue.
    if (const auto found = loadConfirmed.find(key); found != loadConfirmed.end() &&
        monotonicTimeMs() - found->second <= loadCheckFreshMs()) return true;
  }
  return false;
}

kj::Promise<LoadCheck> ServerCore::loadCheck(std::shared_ptr<const VersionDefinition> version, std::string entrypoint,
    double deadline, bool root, std::optional<uint64_t> replacementSequence,
    std::shared_ptr<const WorkerSource> source) {
  if (loadConfirmedNow(*version, entrypoint, source.get())) co_return LoadCheck{};
  // The process the dispatch will select (the same selection, made again there); none: the
  // dispatch refuses.
  auto process = runtime.select(version->workerId);
  if (!process) co_return LoadCheck{};
  auto key = loadKey(*process, loadRevision(*version, source.get()), entrypoint);
  if (auto found = loadConfirmed.find(key); found != loadConfirmed.end() && monotonicTimeMs() - found->second <= loadCheckFreshMs())
    co_return LoadCheck{};
  std::shared_ptr<PendingThreadedLoad> shared;
  const auto pendingKey = key;
  auto complete = kj::defer([this, &shared, &pendingKey] {
    if (shared) {
      threadedLoads.erase(pendingKey);
      shared->fulfiller->fulfill();
    }
  });
  if (auto found = threadedLoads.find(key); found != threadedLoads.end()) {
    auto pending = found->second;
    // The shared check owns its own process admission. A waiter keeps no
    // extra process ticket, invocation number, or another caller's deadline.
    process.reset();
    bool expired = false;
    try {
      auto remaining = static_cast<int64_t>(std::max(0.0, deadline - monotonicTimeMs()) * 1000) * kj::MICROSECONDS;
      co_await timer.timeoutAfter(remaining, pending->done.addBranch());
      // A completed load can release hundreds of waiters. Let ready I/O
      // and existing RPC continuations run before opening their calls.
      co_await coworkerd::yieldForIngress(timer);
    } catch (const kj::Exception&) { expired = true; }
    if (expired || monotonicTimeMs() >= deadline) {
      LoadCheck result;
      result.refusal = refusal("LEASE_EXPIRED", "lease expired during the load check", 410, root);
      co_return result;
    }
    if (pending->result) {
      const auto& result = *pending->result;
      if (!result.refusal) co_return LoadCheck{};
      if (result.refusal->code != "LEASE_EXPIRED") {
        LoadCheck failed;
        failed.refusal = refusal(result.refusal->code, result.refusal->reason, result.refusal->status, root);
        failed.refusal->category = result.refusal->category;
        failed.refusal->notExecuted = result.refusal->notExecuted;
        failed.refusal->retryable = result.refusal->retryable;
        co_return failed;
      }
    }
    // Cancellation or the initiating caller's deadline cannot poison a
    // later caller's check. Select the current generation again.
    co_return co_await loadCheck(std::move(version), std::move(entrypoint), deadline, root,
        replacementSequence, std::move(source));
  }
  auto signal = kj::newPromiseAndFulfiller<void>();
  shared = std::make_shared<PendingThreadedLoad>(kj::mv(signal.promise), kj::mv(signal.fulfiller));
  threadedLoads.emplace(key, shared);
  LoadCheck result;
  result.sequence = replacementSequence ? *replacementSequence : nextSequence++;
  const auto forInvocation = invocationId(result.sequence);
  const std::string entrypointName = entrypoint.empty() ? "default" : entrypoint;
  std::string category, detail, message;
  bool coldLoad = false;
  auto capacityRefusal = [&](bool memoryRefused = false) {
    auto value = refusal("OVERLOADED", memoryRefused ? "node memory" : "process admission budget is full", 503, root);
    value.notExecuted = value.retryable = true;
    return value;
  };
  LoadProbe probe;
  for (int attempt = 0;; ++attempt) {
    probe = co_await loadProbe(*version, std::move(process), entrypoint, deadline, forInvocation, source);
    category.clear(); detail.clear(); message.clear(); coldLoad = false; result.refusal.reset();
    bool limitWithoutEvidence = false;
    if (!probe.notSent.empty()) {
      result.refusal = processRefusal(ProcessUnavailable{false, probe.notSent}, root);
    } else if (probe.timedOut) {
      result.refusal = refusal("LEASE_EXPIRED", "lease expired during the load check", 410, root);
    } else if (probe.capacityRejected) {
      result.refusal = capacityRefusal(probe.memoryRefused);
    } else if (probe.culprit == "fatal") {
      category = "evaluation"; detail = "V8_FATAL";
      message = "the workerd process ended with a V8 fatal error attributed to this load";
    } else if (!probe.culprit.empty()) {
      category = "limit"; detail = "LIMIT_EXCEEDED";
      message = probe.culprit == "memory"
          ? "memory limit exceeded while loading: the workerd process died of a fatal out-of-memory and this load was its culprit"
          : "CPU limit exceeded while loading: the workerd process was killed and this load was its culprit";
    } else if (!probe.failure.empty()) {
      // Nothing of the call ran, but the cause is unknown: as without the check, never tried elsewhere.
      result.refusal = refusal("RESULT_UNCERTAIN", probe.exited ? "the workerd process exited during the load check (no culprit recorded)"
          : "the load check could not reach the runtime", 503, root);
    } else {
      capnp::MallocMessageBuilder arena;
      auto json = arena.initRoot<capnp::JsonValue>();
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(probe.report.data(), probe.report.size()), json);
      using coworkerd::json::field;
      auto flag = [&](const char* name) { auto value = field(json, name); return value.isBoolean() && value.getBoolean(); };
      auto string = [&](const char* name) { auto value = field(json, name); return value.isString() ? std::string(value.getString().cStr()) : std::string(); };
      coldLoad = flag("coldLoad");
      if (flag("ok")) {
        if (!flag("entrypointUsable")) {
          category = "evaluation"; detail = "ENTRYPOINT_MISSING";
          message = entrypointName == "default" ? (flag("hasDefault") ? "the default export has no fetch handler" : "there is no default export")
              : "the entrypoint " + entrypointName + " is missing or has no fetch handler";
        }
      } else if (flag("capacityRejected")) {
        result.refusal = capacityRefusal();
      } else if (string("stage") == "code") {
        const auto codeStage = string("codeStage"), text = string("message");
        if (codeStage == "secrets") { category = "secret-missing"; detail = "SECRET_MISSING"; message = text; }
        else if (codeStage == "decode") { category = "evaluation"; detail = "INVALID_MODULE"; message = "a module or variable cannot be decoded: " + string("name") + ": " + text; }
        else { category = PACKAGE_UNAVAILABLE; detail = "PACKAGE_UNAVAILABLE"; message = "the code package could not be fetched or verified: " + text; }
      } else if (string("message").starts_with("Trusted ")) {
        // Our own loader failed in a load another call started (they share the isolate): the package.
        category = PACKAGE_UNAVAILABLE; detail = "PACKAGE_UNAVAILABLE"; message = "the code package could not be fetched or verified: " + string("message");
      } else if (auto platform = callPathPlatformFailure(string("stage"), string("message"))) {
        // The process could not get the call's plan from this node: nothing ran, another node may take it, and
        // it is no load failure of the version (no category, so not counted in loadFailures).
        result.refusal = refusal(platform->code, platform->reason, 503, root);
        result.refusal->category = platform->category;
        result.refusal->notExecuted = result.refusal->retryable = true;
      } else {
        const auto applied = runtime.effectiveLimits(probe.workerId);
        auto verdict = classifyLoadRejection(string("stage"), string("name"), string("message"), probe.cpuExceeded, probe.memoryExceeded,
            applied.cpuMs, applied.memoryMiB, coworkerd::nodeCompatibilityEnabled(version->compatibilityDate, version->compatibilityFlags));
        category = verdict.category == "LIMIT_EXCEEDED" ? "limit" : "evaluation";
        detail = verdict.category.empty() ? "LOAD_FAILED" : verdict.category;
        message = verdict.message;
        // A limit without a row of this probe's identity was another request's: the isolate this probe
        // entered had just been condemned. A fresh one is loaded by the next probe.
        limitWithoutEvidence = category == "limit" && !probe.cpuExceeded && !probe.memoryExceeded;
      }
    }
    if (!limitWithoutEvidence || attempt > 0) break;
    process = runtime.select(version->workerId);
    if (!process) break;
    key = loadKey(*process, loadRevision(*version, source.get()), entrypoint);
  }
  if (!category.empty()) {
    auto [secrets, variables] = trialRedactions(*version, source.get());
    auto value = refusal("LOAD_FAILED", trialClean(message, secrets, variables), 503, root);
    value.category = category;
    result.refusal = std::move(value);
    ++loadFailures[category];
    ++loadFailureDetails[detail];
  }
  ++loadChecks;
  if (coldLoad) ++loadCheckColdLoads;
  if (!result.refusal) {
    loadConfirmed[key] = monotonicTimeMs();
    result.coldLoaded = coldLoad;
  } else {
    loadConfirmed.erase(key);
  }
  auto quoted = [](const std::string& value) { return value.empty() ? std::string("null") : "\"" + jsonEscape(value) + "\""; };
  std::cout << std::setprecision(17) << "[load-check] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId) << "\",\"invocationId\":\""
            << probe.checkId << "\",\"forInvocationId\":\"" << forInvocation << "\",\"target\":\"" << jsonEscape(version->key())
            << "\",\"definitionHash\":\"" << version->definitionHash << "\",\"entrypoint\":\"" << jsonEscape(entrypointName)
            << "\",\"processId\":\"" << probe.processId << "\",\"processGeneration\":" << probe.generation
            << ",\"ok\":" << (result.refusal ? "false" : "true") << ",\"code\":" << quoted(result.refusal ? result.refusal->code : "")
            << ",\"category\":" << quoted(category) << ",\"detail\":" << quoted(detail)
            << ",\"reasonBytes\":" << (result.refusal ? result.refusal->reason.size() : 0) << ",\"coldLoad\":" << (coldLoad ? "true" : "false")
            << ",\"elapsedMs\":" << probe.elapsedMs << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  if (shared) shared->result = result;
  co_return result;
}

void ServerCore::loadFailed(const VersionDefinition& version, const InvocationRejection& failure, const std::string& servedBy,
    const std::string& source, bool rerouted) {
  if (rerouted) ++loadFailureReroutes;
  std::cout << "[load-failed] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId) << "\",\"servedBy\":\"" << jsonEscape(servedBy)
            << "\",\"workerId\":\"" << jsonEscape(version.workerId) << "\",\"versionId\":\"" << jsonEscape(version.versionId)
            << "\",\"definitionHash\":\"" << version.definitionHash << "\",\"category\":\"" << jsonEscape(failure.category)
            << "\",\"reason\":\"" << jsonEscape(cleanReason(failure.reason)) << "\",\"source\":\"" << source
            << "\",\"rerouted\":" << (rerouted ? "true" : "false") << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
}

ChildAllocation ServerCore::allocateChild(
    std::string treeId,
    std::string parentInvocationId,
    uint64_t callSequence,
    uint64_t orderSequence,
    double presentedExpiresAtMonotonicMs, SubrequestKind kind, const coworkerd::EnqueuedDebit* queued,
    const VersionPin* bindingPin) {
  const auto nowMonotonicMs = monotonicTimeMs();
  expireLeases(nowMonotonicMs);
  // Coworkerd Servers are assumed to share one trust domain. The trusted runtime
  // descriptor and RemoteInvocation fields are accepted directly. Crossing a
  // trust-domain boundary requires a new authentication and authorization design.
  applyPublishedSocketEnd(parentInvocationId);
  auto* parent = leases.find(parentInvocationId);
  using coworkerd::resident_http::DirectCall;
  DirectCall::Parent direct;
  if (!parent && httpAdmission && bindingPin &&
      (kind == SubrequestKind::worker || (!serverConfig.ingressPlacement && kind == SubrequestKind::object))) {
    direct = DirectCall::bindingParent(parentInvocationId, treeId, *bindingPin,
        presentedExpiresAtMonotonicMs, nowMonotonicMs, serverConfig.serverId, timer,
        kind == SubrequestKind::worker ? DirectCall::Binding::LOOPBACK : DirectCall::Binding::OBJECT);
    parent = direct.root.get();
  }
  if (!coworkerd::validBindingParent(parent, treeId, presentedExpiresAtMonotonicMs, nowMonotonicMs)) {
    if (parent && !parent->live(nowMonotonicMs) &&
        !parent->held && !parent->budgetHeld) {
      leases.discard(parentInvocationId, parent->generation);
    }
    ++expiredLeaseRejections;
    lastRejection = "lease expired before execution for parent=" +
        parentInvocationId + " tree=" + treeId +
        " nowMonotonicMs=" + std::to_string(nowMonotonicMs) +
        " presentedExpiresAtMonotonicMs=" + std::to_string(presentedExpiresAtMonotonicMs);
    std::cerr << "[server] reject " << cleanReason(lastRejection) << std::endl;
    KJ_FAIL_REQUIRE(lastRejection.c_str());
  }
  auto inherited = coworkerd::inheritLease(*parent);
  auto depth = static_cast<uint16_t>(parent->depth + 1);
  KJ_REQUIRE(depth > parent->depth, "invocation depth overflow");
  if (kind == SubrequestKind::worker && depth > MAX_BINDING_DEPTH) {
    KJ_FAIL_REQUIRE("Binding call depth exceeds the hop limit");
  }
  auto& budget = parent->budget;
  uint32_t after;
  uint64_t* nextOrder = nullptr;
  if (leaseConfig.naive()) {
    auto orderKey = treeId + "#" + std::to_string(depth);
    auto& expected = nextArrivalOrder[orderKey];
    if (expected == 0) expected = 1;
    if (orderSequence != expected) {
      ++orderRejections;
      lastRejection = "Binding arrival out of order: expected=" +
          std::to_string(expected) + " presented=" +
          std::to_string(orderSequence) + " tree=" + treeId +
          " depth=" + std::to_string(depth);
      std::cerr << "[server] reject " << cleanReason(lastRejection) << std::endl;
      KJ_FAIL_REQUIRE(lastRejection.c_str());
    }
    nextOrder = &expected;
  }
  debitBinding(budget, kind == SubrequestKind::d1, treeId, parentInvocationId, queued, &after);
  if (nextOrder) ++*nextOrder;

  ChildAllocation allocation{
    std::move(treeId),
    std::move(parentInvocationId),
    callSequence,
    orderSequence,
    leaseConfig.naive() ? 0u : 1u,
    after,
    depth,
    direct.root ? direct.childDeadline(nowMonotonicMs, leaseConfig.ttlMs)
                : parent->childDeadline(nowMonotonicMs, leaseConfig.ttlMs),
    parent->pins,
    false,
    inherited.ingressServerId,
  };
  allocation.requestLease = direct.root ? std::move(direct.scope) : leases.shareTaskLease(*parent);
  if (direct.root || kind == SubrequestKind::object || kind == SubrequestKind::d1)
    allocation.workerSource = parent->workerSource;
  return allocation;
}

std::optional<ChildAllocation> ServerCore::allocateActorChild(const std::string& treeId, const std::string& invocationId,
    double presentedDeadline, bool database, const VersionPin& caller, const std::string& callerNamespace,
    std::shared_ptr<const WorkerSource>& eventSource, SharedVersionPins& eventPins) {
  auto* found = leases.find(invocationId);
  const auto now = monotonicTimeMs();
  if (!found && !database && tenantCatalog) {
    // The timer may still name an event whose lease has gone away.
    // Admit its exact active Worker for a new bounded tree.
    eventSource = tenantCatalog->actorSource(caller.workerId, caller.versionId);
    if (eventSource) eventPins = coworkerd::data::idleActorPins(
        tenantCatalog->installedRuntime(), *eventSource, callerNamespace);
  }
  if (!found || !found->hasActiveBudget(now)) return std::nullopt;
  auto& parent = *found;
  if (parent.treeId != treeId || !parent.presents(presentedDeadline)) {
    ++expiredLeaseRejections;
    lastRejection = "lease expired before execution for parent=" + invocationId + " tree=" + treeId;
    KJ_FAIL_REQUIRE(lastRejection.c_str());
  }
  debitBinding(parent.budget, database, treeId, invocationId);
  if (!parent.live(now) || (!parent.held && !parent.requestLease)) {
    // A finished event can still own the budget for a timer, and a
    // socket event can have a budget without an ingress lease. Keep
    // their admitted pins, but never inherit an expired tree.
    if (!database) {
      eventSource = parent.workerSource;
      eventPins = parent.pins;
    }
    return std::nullopt;
  }
  ChildAllocation allocation{parent.treeId, invocationId, 0, 0, 0, parent.budget.balance().subrequests,
      static_cast<uint16_t>(parent.depth + 1), parent.childDeadline(now, leaseConfig.ttlMs), nullptr, false,
      parent.ingressServerId};
  allocation.requestLease = leases.shareTaskLease(parent);
  // A live actor's namespace call belongs to the same admitted Worker
  // as its budget debit. Keep its stored pins for nested bindings.
  allocation.workerSource = parent.workerSource;
  if (!database && parent.workerSource) allocation.pins = parent.pins;
  return allocation;
}

std::pair<std::vector<std::string>, std::vector<std::string>> ServerCore::trialRedactions(
    const VersionDefinition& version, const WorkerSource* source) const {
  std::pair<std::vector<std::string>, std::vector<std::string>> values;
  for (const auto& name : version.secrets) {
    if (source) values.first.push_back(source->bound().secrets.at(name));
    else if (const auto* secret = desiredState.state().secret(version.workerId, name)) values.first.push_back(secret->value);
  }
  for (const auto& variable : version.variables) values.second.push_back(variable.value);
  return values;
}

kj::Promise<bool> ServerCore::verifyTrial(const coworkerd::catalog::PendingPlacement& placement,
    double deadline) {
  if (!tenantCatalog->trialCurrent(placement)) co_return false;
  const auto remaining = deadline - monotonicTimeMs();
  if (!(remaining > 0)) co_return false;
  try {
    co_return co_await timer.timeoutAfter(int64_t(remaining * 1000) * kj::MICROSECONDS,
        tenantCatalog->verifyTrial(placement));
  } catch (const kj::Exception&) {
    // The caller receives an availability failure without storage details.
  } catch (const std::exception&) {}
  co_return false;
}

OpenEvent ServerCore::openTrial(const VersionDefinition& version, const std::shared_ptr<coworkerd::ProcessCall>& process,
    const std::string& invocationId, double deadline, const coworkerd::WorkerLimits* limits,
    const std::shared_ptr<const WorkerSource>& source, std::optional<WorkerLoads::Probe>& probe) {
  if (source) {
    KJ_REQUIRE(workerLoads.has_value() && !limits && !probe, "invalid catalog trial");
    probe.emplace(*workerLoads, WorkerLoads::Probe::Trial{}, invocationId, process->processId,
        process->generation, deadline, source);
  }
  auto descriptor = encodeDescriptor(version, invocationId, invocationId, 0, 0, 0, deadline,
      std::make_shared<const VersionPins>(), *process, serverConfig.serverId, "", true,
      false, {}, false, nullptr, nullptr, {}, nullptr, limits, source.get());
  process->workerId = version.workerId; process->versionId = version.versionId;
  process->invocationId = invocationId; process->treeId = invocationId;
  return runtime.open(process, descriptor.c_str(), version.definitionHash);
}

void ServerCore::recordTrial(const std::string& category, bool dispatched, bool coldLoad, std::string record) {
  ++trialLoads;
  if (dispatched) ++trialProbes;
  if (coldLoad) ++trialColdLoads;
  if (!category.empty()) ++trialFailures[category];
  if (recentTrials.size() == 32) recentTrials.pop_front();
  recentTrials.push_back(std::move(record));
}

void ServerCore::debitBinding(coworkerd::InvocationBudget& budget, bool database,
    const std::string& treeId, const std::string& invocationId,
    const coworkerd::EnqueuedDebit* queued, uint32_t* after) {
  coworkerd::BudgetDebit debit;
  if (queued) {
    auto decision = queued->take(budget.account.get(), database);
    KJ_REQUIRE(decision.has_value(), "lease expired before execution: stale or reused Binding debit");
    debit = decision->result;
    if (after) *after = decision->remaining;
  } else if (budget.account) {
    auto decision = budget.account->debit(database, !leaseConfig.naive());
    debit = decision.result;
    if (after) *after = decision.remaining;
  } else {
    debit = budget.debit(database, !leaseConfig.naive());
    if (after) *after = budget.remaining;
  }
  if (debit == coworkerd::BudgetDebit::d1Exhausted) {
    lastRejection = "D1 query budget exhausted before execution (limit " + std::to_string(budget.d1Limit) + ")";
    KJ_FAIL_REQUIRE(lastRejection.c_str());
  }
  if (debit == coworkerd::BudgetDebit::subrequestsExhausted) {
    ++budgetRejections;
    lastRejection = "subrequest budget exhausted before execution for parent=" + invocationId + " tree=" + treeId;
    std::cerr << "[server] reject " << cleanReason(lastRejection) << std::endl;
    KJ_FAIL_REQUIRE(lastRejection.c_str());
  }
}

}  // namespace
