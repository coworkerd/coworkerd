#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.
// These bodies of ServerCore are not marked inline: the namespace is anonymous and each file is included once, and the
// word would change what the compiler inlines.

#include "serving/shared-types.h"
#include "serving/websocket-registry.h"
#include "serving/server-core.h"
#include "serving/server-core-admission.h"

#include "catalog/gateway-ingress.h"
#include "data/active-root.h"
#include "invocation-contract.h"
#include "invocation-json.h"
#include "invocation-leases.h"
#include "request-counters.h"
#include "trial-verdict.h"
#include "node-cpu.h"
#include "ordinary-routing.h"
#include "coworkerd.capnp.h"
#include "config.h"
#include "native-resource-plan.h"
#include "support.h"
#include "durable-log.h"
#include "durable-log-port.h"
#include "durable-shards.h"
#include "platform-definition.h"
#include "deployment.h"
#include "desired-state.h"
#include "process-pool.h"
#include "json.h"
#include "peer-execution.h"
#include "request-lease.h"
#include "tenancy.h"
#include "tenants.h"
#include "execution-budget-returns.h"
#include "execution-grant.h"
#include "execution-http-events.h"
#include "managed-websocket-upload.h"
#include "native-execution-state.h"
#include "native-start-reports.h"
#include "outbound-policy.h"
#include "root-objects.h"
#include "websocket-policy-reports.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <kj/async.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/memory.h>
#include <kj/string.h>
#include <kj/time.h>
#include <openssl/rand.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <deque>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace coworkerd {
std::function<void(bool)> deferPreparedCpuUsage(const std::shared_ptr<ProcessCall>& call);
}  // namespace coworkerd

namespace {

void ServerCore::markSocketHandoffParent(AdmissionSlot& slot) {
  const auto& invocation = slot.process->invocationId;
  const auto generation = slot.leaseGeneration;
  auto* lease = leases.find(invocation);
  if (!lease || lease->generation != generation || lease->webSocketUpgrade) return;
  // A preparation can disappear without an explicit decline. Tie the
  // undecided record to its owner, independently of admission credit.
  slot.pendingUpgrade = kj::heap(kj::defer(
      [this, lifetime = std::weak_ptr<int>(executionLifetime), invocation, generation] {
    if (!lifetime.expired()) leases.cancelUpgrade(invocation, generation);
  }));
  lease->webSocketUpgrade = true;
}

std::vector<std::string> ServerCore::subcallOrder(const SubcallHint& hint, std::vector<std::string> ordered) {
  if (serverConfig.subcalls != "local") return ordered;
  const bool known = std::find(ordered.begin(), ordered.end(), hint.callerNodeId) != ordered.end();
  if (!known) return ordered;  // the caller's node takes no calls of this Worker: the order stands
  decision("localSubcall", false);
  ordered.erase(std::remove(ordered.begin(), ordered.end(), hint.callerNodeId), ordered.end());
  ordered.insert(ordered.begin(), hint.callerNodeId);
  return ordered;
}

kj::Promise<void> ServerCore::whenLeaseExpires(double expiresAtMonotonicMs,
    std::shared_ptr<coworkerd::RequestLease> requestLease) {
  const auto remaining = expiresAtMonotonicMs - monotonicTimeMs();
  auto ends = requestLease ? requestLease->whenClosed().attach(std::move(requestLease))
      : timer.afterDelay(static_cast<int64_t>(remaining > 0 ? remaining : 0) * kj::MILLISECONDS);
  return kj::mv(ends)
      .then([]() -> kj::Promise<void> {
    // A failure, not a disconnection: the caller is told why, and `jsg.` is what carries the message through
    // workerd rather than the "Network connection lost." a broken connection gives (docs/guide/errors.md).
    return tagRpcError(KJ_EXCEPTION(FAILED,
        "jsg.Error: LEASE_EXPIRED: the call tree's lease expired, so the capabilities of its method calls are gone"),
        "LEASE_EXPIRED");
  });
}

void ServerCore::receiveSocketMessage(const std::string& invocationId, InvocationLeaseGeneration generation,
    coworkerd::WebSocketFrameObservation frame, bool coalesced) {
  if (coalesced && applyPublishedSocketEnd(invocationId, generation)) return;
  recordSocketMessage(invocationId, generation, frame, coalesced);
}

// This step never erases leases and can also run during a state snapshot.
void ServerCore::recordSocketMessage(const std::string& invocationId, InvocationLeaseGeneration generation,
    coworkerd::WebSocketFrameObservation frame, bool coalesced) {
  const auto delay = kj::max(timer.now() - frame.observedAt, 0 * kj::NANOSECONDS);
  const auto deadline = monotonicTimeMs() - (delay / kj::NANOSECONDS) / 1'000'000.0 + leaseConfig.ttlMs;
  auto startLogEvent = [&] {
    if (coalesced) advanceSocketLogEvent(invocationId, generation, frame.sequence);
    else nextLogEvent(invocationId);
  };
  const auto result = coalesced
      ? leases.receiveSocketProgress(invocationId, generation, frame.sequence, deadline, startLogEvent)
      : leases.receiveSocketMessage(invocationId, generation, frame.sequence, deadline, startLogEvent);
  if (result == coworkerd::InvocationLeases::SocketMessage::RENEWED) ++renewedLeases;
}

bool ServerCore::applyPublishedSocketEnd(const std::string& id, InvocationLeaseGeneration expected) {
  auto* lease = leases.find(id);
  if (!lease || !lease->held || (expected != InvocationLeaseGeneration{} && lease->generation != expected)) return false;
  auto reports = lease->socketReports.lock();
  if (!reports) return false;
  auto generation = lease->generation;
  return leases.applyPublishedSocketEnd(id, generation, *reports, monotonicTimeMs(), [&](uint64_t through) {
    advanceSocketLogEvent(id, generation, through);
  });
}

void ServerCore::observeSocketLogEvents(const std::string& id) {
  const auto* lease = leases.find(id);
  if (!lease || !lease->held || (lease->requestLease && lease->requestLease->isClosed())) return;
  // A log line and a Binding can arrive on independent connections.
  if (auto source = lease->socketReports.lock(); source && source->advanceLog(source->publishedThrough())) {
    nextLogEvent(id);
  }
}

void ServerCore::pruneLogEvents() {
  const auto now = monotonicTimeMs();
  // The lease reaper also calls this while idle. A size threshold left small expired tables alive forever;
  // scanning at most once a second also avoids walking a full table on every request near the old threshold.
  if (now - lastLogPrune < 1000) return;
  lastLogPrune = now;
  std::erase_if(logEvents, [&](const auto& item) { return now - item.second.lastAt > 600000; });
  // A quiet held connection still needs its invocation-to-object attribution when its next message arrives.
  std::erase_if(logObjects, [&](const auto& item) {
    return now - item.second.second > 600000 && !leases.find(item.first);
  });
}

bool ServerCore::chargeLogLine(const std::string& invocationId, uint64_t bytes, LogBudget& own, bool& warn) {
  LogBudget* budget = &own;
  if (!invocationId.empty()) {
    pruneLogEvents();
    const auto now = monotonicTimeMs();
    if (auto object = logObjects.find(invocationId); object != logObjects.end()) object->second.second = now;
    budget = &logEvents[logEventKey(invocationId)];
    budget->lastAt = now;
  }
  warn = false;
  if (budget->bytes + bytes <= LOG_EVENT_BYTES) {
    budget->bytes += bytes;
    return true;
  }
  if (!budget->warned) {
    budget->warned = warn = true;
    ++logEventsOverBudget;
  }
  return false;
}

void ServerCore::drainStep(const std::string& step, const std::string& detail) {
  const auto at = wallTimeMsForTest();
  drain.steps.push_back({step, at});
  std::cout << std::setprecision(17) << "[server-drain] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId)
            << "\",\"event\":\"" << step << "\",\"phase\":\"" << drain.phase << "\",\"atUnixMs\":" << at
            << ",\"sinceStartMs\":" << (drain.startedAt > 0 ? monotonicTimeMs() - drain.startedAt : 0.0)
            << (detail.empty() ? "" : ",") << detail << "}" << std::endl;
  if (summaryChangeCallback) summaryChangeCallback();
}

void ServerCore::beginDrain(const std::string& trigger, const std::string& processes) {
  runtime.invocationSocketBudget()->beginIngressDrain();
  drain.draining = true;
  drain.trigger = trigger;
  drain.phase = "draining";
  drain.startedAt = monotonicTimeMs();
  drain.startedAtUnixMs = wallTimeMsForTest();
  drain.inFlightAtStart = inFlightJson(processes);
  if (!tenantCatalog) drain.deploymentRevisionAtStart = desiredState.state().revision();
  drain.deploymentGenerationAtStart = deploymentGeneration();
  // The WebSocket connections end now, with 1001 (going away): the clients reconnect through the platform's front, which
  // no longer sends them here; a connection forwarded here from another ingress ends there with the same code.
  drain.webSocketsIngress = static_cast<uint32_t>(webSocketRegistry.openCount(WebSocketRegistry::Role::INGRESS));
  drain.webSocketsExecution = static_cast<uint32_t>(webSocketRegistry.openCount(WebSocketRegistry::Role::EXECUTION));
  drain.webSocketsToldToGoAway = webSocketRegistry.goAway("drain");
  drainStep("announce", "\"trigger\":\"" + jsonEscape(trigger) + "\",\"timeoutMs\":" + std::to_string(serverConfig.drainTimeoutMs) +
      ",\"inFlight\":" + drain.inFlightAtStart + ",\"webSockets\":" + std::to_string(drain.webSocketsToldToGoAway));
}

void ServerCore::lateBackendFailure(const std::string& target, const kj::Exception& error, uint64_t completedAtUnixMs) {
  ++lateBackendFailures;
  // Cleaned before it is shortened: a cut must not leave part of a secret value.
  const std::string detail = cleanReason(error.getDescription().cStr());
  std::cout << "[late-backend-failure] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId) << "\",\"target\":\"" << jsonEscape(target)
            << "\",\"type\":\"" << kj::str(error.getType()).cStr() << "\",\"detail\":\"" << jsonEscape(detail)
            << "\",\"responseCompletedAtUnixMs\":" << completedAtUnixMs << ",\"failedAtUnixMs\":" << wallTimeMsForTest()
            << ",\"lateBackendFailures\":" << lateBackendFailures << "}" << std::endl;
}

ServerCore::RootPreparation ServerCore::prepareRequest(std::shared_ptr<const VersionDefinition> version, std::string kind,
    SharedVersionPins pins, double deadline, std::shared_ptr<AdmissionSlot> slot, const LoadCheck& check,
    std::shared_ptr<coworkerd::RequestLease> requestLease, bool mailbox) {
  const bool abandonForTest = !abandonedPreparationForTest && kind == "ingress" &&
      version->workerId == platformDefinitions.abandonPreparationWorkerForTest;
  // Exclude already queued terminal reports from this fixture's baseline.
  if (abandonForTest) runtime.drainExecutionReports();
  const auto reportsBefore = abandonForTest ? runtime.pendingExecutionReports() : 0;
  const auto attemptBytesBefore = abandonForTest ? runtime.invocationMemoryBudget()->snapshot()[
      static_cast<size_t>(coworkerd::NativeExecutionBytes::ATTEMPT)] : 0;
  auto preparation = prepareRoot(std::move(version), std::move(kind), std::move(pins),
      deadline, std::move(slot), check, std::move(requestLease), mailbox);
  if (abandonForTest) {
    abandonedPreparationForTest = true;
    // Only the fixture executable installs this target. Retain the actual
    // call AND admission slot while destroying the untracked preparation:
    // a weak receiver that only works after call destruction misses this.
    auto heldSlot = preparation.get<PreparedExecution>().slot;
    auto heldCall = preparation.get<PreparedExecution>().process;
    auto refused = std::make_shared<bool>(false);
    auto originalRefusal = std::exchange(heldCall->onNativeRefused,
        [refused](auto, auto) { *refused = true; });
    {
      auto abandoned = kj::mv(preparation.get<PreparedExecution>());
    }
    runtime.drainExecutionReports();
    expireLeases(monotonicTimeMs());
    KJ_REQUIRE(heldSlot->process == heldCall && !heldCall->hasExecutionTracking());
    KJ_REQUIRE(!*refused && heldCall->preExecutionRefusal == coworkerd::PreExecutionRefusal::UNAVAILABLE,
        "untracked cancellation keeps its reason without a native refusal callback");
    KJ_REQUIRE(runtime.pendingExecutionReports() == reportsBefore &&
        runtime.invocationMemoryBudget()->snapshot()[static_cast<size_t>(coworkerd::NativeExecutionBytes::ATTEMPT)] ==
            attemptBytesBefore && leases.find(heldCall->invocationId) == nullptr,
        "retained untracked call must leave no report, byte reservation or lease");
    heldCall->onNativeRefused = std::move(originalRefusal);
    throw ProcessUnavailable{false, "execution preparation abandoned before submission"};
  }
  return kj::mv(preparation);
}

std::optional<coworkerd::ExecutionGrant> ServerCore::releaseBindingExecution(RootPreparation& preparation) {
  if (!preparation.is<PreparedExecution>()) return {};
  auto& prepared = preparation.get<PreparedExecution>();
  KJ_REQUIRE(prepared.owner == this, "binding preparation was already released or has another owner");
  if ((!transferableOrdinary(prepared) && !transferableDurable(prepared)) || prepared.slot->root) return {};
  // The subcall cannot report a release or change its parent's deadline.
  // Decide this before creating the corresponding CONTROL observer.
  prepared.grant.reportRequestLease = false;
  return releasePreparedBinding(prepared);
}

OpenEvent ServerCore::openManagedSocketEvent(RootPreparation preparation, std::shared_ptr<AdmissionSlot> slot) {
  KJ_REQUIRE(slot->durable && !slot->requestLease && !slot->threadedSql);
  auto grant = releaseBindingExecution(preparation);
  KJ_REQUIRE(grant.has_value(), "managed socket event requires a native object grant");
  auto opened = runtime.openClaimedExecution(slot->process, std::move(*grant), {}, nullptr);
  opened.dispatcher = trackAdmission(kj::mv(opened.dispatcher), std::move(slot), factory, headers,
      localDispatchers, std::exchange(opened.httpEvents, {}));
  return opened;
}

void ServerCore::takeBindingHttpOwnership(const std::shared_ptr<AdmissionSlot>& slot) {
  auto state = slot->process->executionClientState();
  KJ_REQUIRE(state != nullptr && state->controlOwnsHttp(), "Binding HTTP was not handed off");
  // No await or new allocation between ownership and its CONTROL resources.
  if (slot->pendingObjectHold) {
    slot->objectHold = std::move(*slot->pendingObjectHold);
    slot->pendingObjectHold.reset();
  }
  runtime.detachExecutionHttp(state->identity());
}

std::optional<coworkerd::ExecutionGrant> ServerCore::releasePeerExecution(RootPreparation& preparation) {
  if (!preparation.is<PreparedExecution>()) return {};
  auto& prepared = preparation.get<PreparedExecution>();
  KJ_REQUIRE(prepared.owner == this, "peer preparation was already released or has another owner");
  KJ_REQUIRE(!prepared.grant.direct, "a preparation for another loop needs the mailbox grant");
  if (!transferablePeer(prepared)) return {};
  return releasePreparedPeer(prepared);
}

ServerCore::ExecutionPreparation ServerCore::prepareRoot(std::shared_ptr<const VersionDefinition> version, std::string kind,
    SharedVersionPins pins, double deadline, std::shared_ptr<AdmissionSlot> slot, const LoadCheck& check,
    std::shared_ptr<coworkerd::RequestLease> requestLease, bool mailbox) {
  auto process = selectProcess(version->workerId);
  const auto nowMonotonicMs = monotonicTimeMs();
  expireLeases(nowMonotonicMs);
  auto sequence = check.sequence ? check.sequence : nextSequence++;
  auto id = invocationId(sequence);
  if (slot && kind == "ingress" && version->workerId == platformDefinitions.dispatchGenerationWorkerForTest) {
    if (dispatchGenerationFixture.oldSlot) {
      id = dispatchGenerationFixture.id;
      const auto* previous = leases.find(id);
      KJ_REQUIRE(previous && !dispatchGenerationFixture.oldSlot->decided, "fixture needs the first dispatch pending");
      leases.discard(id, previous->generation);
    } else if (!dispatchGenerationFixture.id.empty()) {
      KJ_REQUIRE(!pendingDispatchDecisions.contains(dispatchGenerationFixture.id),
          "the replacement's normal decision must clear its pending dispatch");
    }
  }
  auto expires = deadline > 0 ? deadline : nowMonotonicMs + static_cast<double>(leaseConfig.ttlMs);
  KJ_REQUIRE(std::isfinite(expires), "lease deadline overflow");
  auto source = slot ? std::move(slot->workerSource) : nullptr;
  const auto budget = invocationBudget(*version, source.get());
  InvocationLeaseState lease{id, budget, 0, expires, pins, serverConfig.serverId};
  lease.workerSource = std::move(source);
  lease.requestLease = std::move(requestLease);
  leases.add(id, std::move(lease));
  return prepareExecution(std::move(version), sequence, id, id, std::move(kind), {}, 0, 0,
      budget.subrequestLimit, 0, expires, pins, std::move(slot), std::move(process), serverConfig.serverId,
      check.coldLoaded, nullptr, nullptr, mailbox);
}

void ServerCore::objectBegin(const std::string& objectKey, uint16_t hops) {
  auto& entry = objects[objectKey];
  entry.inFlight.insert(hops); entry.latest = hops; entry.lastAt = monotonicTimeMs();
  // Bounded: objects without requests in flight are forgotten after ten minutes, or sooner beyond 65536 entries.
  if (objects.size() > 65536 || monotonicTimeMs() - lastObjectPrune > 60000) {
    lastObjectPrune = monotonicTimeMs();
    const double keep = objects.size() > 65536 ? 60000 : 600000;
    std::erase_if(objects, [&](const auto& item) { return item.second.inFlight.empty() && lastObjectPrune - item.second.lastAt > keep; });
  }
}

std::optional<coworkerd::DeploymentState::NamespaceOwner> ServerCore::namespaceOwner(const std::string& namespaceId) const {
  auto owner = desiredState.state().namespaceOwner(namespaceId);
  if (!owner) return std::nullopt;
  if (owner->isDatabase()) {
    if (owner->active())
      owner->platformClass = coworkerd::PlatformClassRef{platformDefinitions.product.name, "SqlDatabase"};
  } else if (!owner->platformClass && !platformDefinitions.fixtureClasses.empty()) {
    owner->platformClass = platformDefinitions.fixtureClassFor(*owner);
  }
  return owner;
}

std::optional<coworkerd::DeploymentState::NamespaceOwner> ServerCore::databaseNamespace(const DurableTarget& target) const {
  if (tenantCatalog) {
    auto count = coworkerd::data::activeDatabaseShards(tenantCatalog->installedRuntime(),
        target.tenant, target.database, target.namespaceId, target.objectId);
    if (!count || target.className != coworkerd::DATABASE_CLASS_NAME) return {};
    return coworkerd::DeploymentState::NamespaceOwner{target.tenant,
        coworkerd::workerFullId(target.tenant, coworkerd::DATABASE_WORKER_NAME), target.className,
        target.database, "active", *count, coworkerd::PlatformClassRef{platformDefinitions.product.name, "SqlDatabase"}};
  }
  auto owner = namespaceOwner(target.namespaceId);
  if (!owner || !owner->active() || !owner->isDatabase() || owner->tenant != target.tenant ||
      owner->database != target.database || owner->className != target.className ||
      target.objectId != coworkerd::durableObjectIdFromName(target.namespaceId, coworkerd::DATABASE_OBJECT_NAME))
    return std::nullopt;
  return owner;
}

std::shared_ptr<const VersionDefinition> ServerCore::durableVersion(const std::string& workerId, const DurableTarget& target,
    std::string& code, std::string& reason) const {
  const auto* worker = desiredState.state().worker(workerId);
  if (!worker || !worker->valid || !worker->version) {
    code = "WORKER_INVALID";
    reason = "Worker " + workerId + " has no valid active version" + (worker && !worker->reason.empty() ? ": " + worker->reason : std::string());
    return nullptr;
  }
  const auto* space = desiredState.state().durableNamespace(workerId, target.className);
  if (!worker->version->declares(target.className) || !space || space->id != target.namespaceId || space->status != "active") {
    code = "DO_NAMESPACE_UNAVAILABLE";
    reason = "Durable Object class " + target.className + " of Worker " + workerId + ": " +
        (!worker->version->declares(target.className) ? "the active version " + worker->version->versionId + " does not declare it"
            : !space ? std::string("it has no namespace")
            : space->id != target.namespaceId ? std::string("the request names another namespace")
            : std::string("its namespace is being deleted"));
    return nullptr;
  }
  return worker->version;
}

std::shared_ptr<const VersionDefinition> ServerCore::databaseVersion(const std::string& tenant) const {
  auto found = databaseVersions.find(tenant);
  if (found != databaseVersions.end()) return found->second;
  auto version = std::make_shared<VersionDefinition>();
  version->workerId = tenant + "/" + coworkerd::DATABASE_WORKER_NAME;
  version->versionId = "databases";
  version->compatibilityDate = "2026-08-27";
  version->format = "v2";
  // Not a content hash of anything: no package is ever fetched for it. It is the identity of "this tenant's
  // databases" and must be the same on every node, so it is derived from the name alone.
  version->contentHash = coworkerd::sha256Hex(version->workerId + "/databases/content");
  version->definitionHash = coworkerd::sha256Hex(version->workerId + "/databases/definition");
  version->declaredClasses.push_back(coworkerd::DATABASE_CLASS_NAME);
  databaseVersions.emplace(tenant, version);
  return version;
}

ServerCore::PreparedDurable ServerCore::prepareDurable(const VersionDefinition& version, const DurableTarget& target, AdmissionSlot& slot,
    const coworkerd::ProcessCall* retired, std::shared_ptr<const WorkerSource> platformBinding) {
  std::shared_ptr<coworkerd::ProcessCall> process;
  if (!retired) process = runtime.selectDurable(target.key());
  else if (runtime.durableProcessFor(target.key()) == retired->processId)
    process = runtime.selectReplacement(*retired);
  if (!process) {
    throw ProcessUnavailable{};
  }
  if (process->threadedDurableRole() &&
      ((target.isDatabase() && !target.platformClass) || (process->threadedDurableTestRole() && target.alarmAtUnixMs))) {
    throw DurableDispatchRefused{{false, 501, "NOT_SUPPORTED", process->threadedDurableTestRole()
        ? "the durable test role supports object requests" : "the threaded durable role supports Worker object requests"}};
  }
  if (target.platformClass && !process->threadedDurableRole())
    throw DurableDispatchRefused{{false, 501, "NOT_SUPPORTED", "platform objects require the threaded durable role"}};
  auto root = durableRoot(version, target, *process, slot.workerSource.get(), platformBinding.get());
  if (process->threadedDurableRole()) {
    slot.durableDefinition = root.fingerprint;
    const auto& binding = target.platformClass ? platformBinding : slot.workerSource;
    if (binding) slot.durablePin = std::shared_ptr<const VersionPin>(binding, &binding->bound().pin);
  }
  if (!process->threadedDurableTestRole()) {
    trackRootNamespace(target.namespaceId);
    if (!target.isDatabase()) {
      // One installation registers every declared class, including classes never opened here.
      for (const auto& name : version.declaredClasses) {
        if (slot.workerSource) {
          auto id = slot.workerSource->namespaceId(name);
          if (!id.empty()) trackRootNamespace(id);
        } else if (const auto* space = desiredState.state().durableNamespace(version.workerId, name);
            space != nullptr && space->status == "active") trackRootNamespace(space->id);
      }
    }
  }
  return {std::move(process), std::move(root), catalogView(), std::move(platformBinding)};
}

coworkerd::RootDispatch ServerCore::durableRoot(const VersionDefinition& version, const DurableTarget& target,
    const coworkerd::ProcessCall& process, const WorkerSource* source, const WorkerSource* platformBinding) {
  // These catalog checks must not leave an open marker when no facet will be started.
  if (target.isDatabase()) {
    const auto owner = databaseNamespace(target);
    if (!owner || owner->platformClass != target.platformClass)
      throw DurableDispatchRefused{{false, 409, "DO_NAMESPACE_UNAVAILABLE", "the database namespace changed"}};
  } else {
    if (tenantCatalog) {
      auto binding = target.platformClass ? platformBinding : source;
      auto owner = binding ? catalogClass(*binding, binding->version().workerId, target) : std::nullopt;
      if (!owner || owner->platformClass != target.platformClass ||
          owner->tenant != coworkerd::tenantOf(version.workerId) ||
          (!target.platformClass && &binding->version() != &version))
        throw DurableDispatchRefused{{false, 409, "DO_NAMESPACE_UNAVAILABLE",
            "the admitted Worker is no longer active for this Durable Object namespace"}};
    } else if (target.platformClass) {
      const auto owner = namespaceOwner(target.namespaceId);
      std::string code, reason;
      if (!owner || platformClassFor(owner->workerId, target) != target.platformClass ||
          !durableVersion(owner->workerId, target, code, reason))
        throw DurableDispatchRefused{{false, 409, "DO_NAMESPACE_UNAVAILABLE", "the platform namespace changed"}};
    } else if (process.threadedDurableRole()) {
      std::string code, reason;
      const auto active = durableVersion(version.workerId, target, code, reason);
      if (!active) throw DurableDispatchRefused{{false, 409, code, reason}};
      if (coworkerd::versionPin(*active) != coworkerd::versionPin(version))
        throw DurableDispatchRefused{{false, 409, "VERSION_UNAVAILABLE",
            "the prepared Durable Object version was superseded"}};
    }
    if (auto missing = secretRefusal(version, false, true, source))
      throw DurableDispatchRefused{{false, missing->status, missing->code, missing->reason}};
  }
  const auto limits = source ? source->bound().limits : namedLimits(version.workerId);
  auto root = target.platformClass
      ? std::optional{coworkerd::preparePlatformRootDispatch(*target.platformClass, version,
          std::min(limits.cpuMs, 30000u), limits.memoryMiB, target.namespaceId, target.objectId,
          target.dataEpoch, target.alarmAtUnixMs, target.alarmFacetId, target.isDatabase())}
      : coworkerd::selectRoot(source ? source->preparedRoot(plainPlanCache, limits.cpuMs, limits.memoryMiB)
          : plainPlanCache.prepareRoot(desiredState.state(), version, limits.cpuMs, limits.memoryMiB),
          target.namespaceId, target.objectId, target.dataEpoch, target.alarmAtUnixMs, target.alarmFacetId);
  if (!root) throw DurableDispatchRefused{{false, 409, "DO_NAMESPACE_UNAVAILABLE",
      "the Durable Object namespace is unavailable or being deleted"}};
  if (process.threadedDurableRole() && !webSocketRegistry.validateSocketDefinition(target, root->fingerprint))
    throw DurableDispatchRefused{{false, 409, "DO_SOCKET_STALE", "the socket lost its pinned definition"}};
  return std::move(*root);
}

ServerCore::RootPreparation ServerCore::prepareDurableExecution(std::shared_ptr<const VersionDefinition> version, const DurableTarget& target,
    std::optional<ChildAllocation> allocation, std::shared_ptr<AdmissionSlot> slot, PreparedDurable prepared,
    coworkerd::DurableLogPort::ObjectReservation checked, const coworkerd::ProcessCall* retired,
    bool mailbox, SharedVersionPins eventPins) {
  auto& process = prepared.process;
  if (!process->threadedDurableTestRole()) {
    const bool takesCalls = runtime.takesCalls(*process);
    // The process ended or retires since: what the log says of it is not said of the one that follows.
    if (!takesCalls && (checked.ready || checked.channelMissing)) {
      static_cast<coworkerd::DurableLog::ObjectReady&>(checked) = {false, 503, coworkerd::durableNotSentCode(false),
          durableNotReadyReason(target)};
      checked.notReady = true;
    }
    if (!checked.ready) {
      if (checked.code == "DO_VERSION_DRAINING") webSocketRegistry.goAwayObject(target);
      std::cout << "[do-dispatch-refused] {\"object\":\"" << jsonEscape(target.key())
                << "\",\"processId\":\"" << jsonEscape(process->processId) << "\",\"generation\":" << process->generation
                << ",\"status\":" << checked.status << ",\"code\":\"" << jsonEscape(checked.code)
                << "\",\"reason\":\"" << jsonEscape(cleanReason(checked.reason)) << "\"}" << std::endl;
      if (takesCalls && (checked.channelMissing || checked.generationMustClose)) {
        runtime.recover(process->processId, process->generation,
            checked.channelMissing ? "channel" : "object-definition-drain");
      }
      throw DurableDispatchRefused{std::move(checked)};
    }
    slot->objectHold = kj::mv(checked.hold);
    if (slot->workerSource || prepared.platformBinding || target.isDatabase() || prepared.catalog != catalogView()) {
      auto root = durableRoot(*version, target, *process, slot->workerSource.get(), prepared.platformBinding.get());
      if (root.fingerprint != prepared.root.fingerprint)
        throw DurableDispatchRefused{{false, 409, "VERSION_UNAVAILABLE",
            "the prepared Durable Object version was superseded"}};
      prepared.root = std::move(root);
    } else if (target.socket && process->threadedDurableRole() &&
        !webSocketRegistry.validateSocketDefinition(target, prepared.root.fingerprint)) {
      throw DurableDispatchRefused{{false, 409, "DO_SOCKET_STALE", "the socket lost its pinned definition"}};
    }
  }
  const auto nowMonotonicMs = monotonicTimeMs();
  expireLeases(nowMonotonicMs);
  const auto sequence = retired ? retired->invocationSequence : nextSequence++;
  auto id = invocationId(sequence);
  // The request is the object's next event for its log lines.
  startObjectLogEvent(id, target.key());
  // The object event has its own allowance, the tenant's D1 allowance
  // included: by the record as it is now, not as its caller was admitted.
  const auto budget = invocationBudget(*version, slot->workerSource.get());
  if (allocation) {
    if (slot) slot->timing = allocation->timing;
    InvocationLeaseState lease{allocation->treeId, budget, allocation->depth,
        allocation->expiresAtMonotonicMs, allocation->pins, allocation->ingressServerId};
    lease.requestLease = allocation->requestLease;
    lease.workerSource = slot->workerSource;
    lease.durableShard = {target.namespaceId, target.shard};
    leases.add(id, std::move(lease));
    return prepareExecution(std::move(version), sequence, std::move(id), allocation->treeId, "durable", allocation->parentInvocationId,
        allocation->callSequence, allocation->orderSequence, budget.subrequestLimit, allocation->depth,
        allocation->expiresAtMonotonicMs, allocation->pins, std::move(slot), std::move(process), allocation->ingressServerId, false, &target,
        &prepared.root, mailbox);
  }
  auto tree = retired ? retired->treeId : coworkerd::invocationName(serverConfig.serverId, epoch(), "-tree-", nextTreeSequence++);
  const auto expires = retired ? retired->invocationDeadlineMonotonicMs : nowMonotonicMs + static_cast<double>(
      target.alarmAtUnixMs ? leaseConfig.alarmWallMs : leaseConfig.ttlMs);
  auto pins = eventPins ? std::move(eventPins)
      : std::make_shared<const VersionPins>(VersionPins{{version->workerId, coworkerd::versionPin(*version)}});
  InvocationLeaseState lease{tree, budget, 0, expires, pins, serverConfig.serverId};
  lease.workerSource = slot->workerSource;
  lease.durableShard = {target.namespaceId, target.shard};
  if (target.alarmAtUnixMs) {
    lease.requestLease = std::make_shared<coworkerd::RequestLease>(timer);
    lease.requestLease->startFixed(leaseConfig.alarmWallMs * kj::MILLISECONDS);
    if (slot) slot->closeLeaseOnFinish = true;
  }
  leases.add(id, std::move(lease));
  return prepareExecution(std::move(version), sequence, std::move(id), tree, "durable", {}, 0, 0, budget.subrequestLimit,
      0, expires, pins, std::move(slot), std::move(process), serverConfig.serverId, false, &target,
      &prepared.root, mailbox);
}

ServerCore::ExecutionPreparation ServerCore::prepareAllocated(
    std::shared_ptr<const VersionDefinition> version,
    std::string kind,
    ChildAllocation allocation, std::shared_ptr<AdmissionSlot> slot, const LoadCheck& check,
    const coworkerd::ProcessCall* retired, bool mailbox) {
  if (slot) { slot->timing = allocation.timing; slot->entrypoint = allocation.entrypoint; slot->nativeProps = allocation.nativeProps; }
  KJ_REQUIRE(!allocation.nativeProps || slot, "loopback props require an invocation admission slot");
  auto process = selectProcess(version->workerId, retired);
  auto sequence = retired ? retired->invocationSequence : check.sequence ? check.sequence : nextSequence++;
  auto invocationId = this->invocationId(sequence);
  auto source = slot ? std::move(slot->workerSource) : nullptr;
  const auto budget = invocationBudget(*version, source.get());
  InvocationLeaseState lease{
    allocation.treeId,
    budget,
    allocation.depth,
    allocation.expiresAtMonotonicMs,
    allocation.pins,
    allocation.ingressServerId,
  };
  lease.workerSource = std::move(source);
  lease.requestLease = allocation.requestLease;
  lease.outboundPolicy = std::move(allocation.outboundPolicy);
  leases.add(invocationId, std::move(lease));
  return prepareExecution(
      std::move(version),
      sequence,
      std::move(invocationId),
      std::move(allocation.treeId),
      std::move(kind),
      std::move(allocation.parentInvocationId),
      allocation.callSequence,
      allocation.orderSequence,
      budget.subrequestLimit,
      allocation.depth,
      allocation.expiresAtMonotonicMs,
      allocation.pins, std::move(slot), std::move(process), allocation.ingressServerId, check.coldLoaded, nullptr, nullptr, mailbox);
}

ServerCore::ExecutionPreparation ServerCore::prepareForwarded(
    std::shared_ptr<const VersionDefinition> version,
    std::string treeId,
    std::string parentInvocationId,
    uint16_t depth,
    double expiresAtMonotonicMs,
    uint64_t callSequence,
    uint64_t orderSequence,
    SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot,
    bool ingressRoot, std::string ingressServerId, const LoadCheck& check,
    std::shared_ptr<coworkerd::RequestLease> requestLease, bool mailbox) {
  auto process = selectProcess(version->workerId);
  const auto nowMonotonicMs = monotonicTimeMs();
  expireLeases(nowMonotonicMs);
  if (expiresAtMonotonicMs <= nowMonotonicMs) {
    ++expiredLeaseRejections;
    lastRejection = "lease expired before remote execution for parent=" +
        parentInvocationId + " tree=" + treeId;
    KJ_FAIL_REQUIRE(lastRejection.c_str());
  }
  auto sequence = check.sequence ? check.sequence : nextSequence++;
  auto invocationId = this->invocationId(sequence);
  auto source = slot ? std::move(slot->workerSource) : nullptr;
  const auto budget = invocationBudget(*version, source.get());
  InvocationLeaseState lease{treeId, budget, depth, expiresAtMonotonicMs, pins, ingressServerId};
  lease.workerSource = std::move(source);
  lease.requestLease = std::move(requestLease);
  leases.add(invocationId, std::move(lease));
  return prepareExecution(
      std::move(version),
      sequence,
      std::move(invocationId),
      std::move(treeId),
      ingressRoot ? "ingress" : "peer",
      std::move(parentInvocationId),
      callSequence,
      orderSequence,
      budget.subrequestLimit,
      depth,
      expiresAtMonotonicMs,
      pins, std::move(slot), std::move(process), std::move(ingressServerId), check.coldLoaded,
      nullptr, nullptr, mailbox);
}

OpenEvent ServerCore::openForwarded(
    std::shared_ptr<const VersionDefinition> version,
    std::string treeId,
    std::string parentInvocationId,
    uint16_t depth,
    double expiresAtMonotonicMs,
    uint64_t callSequence,
    uint64_t orderSequence,
    SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot,
    bool ingressRoot, std::string ingressServerId, const LoadCheck& check,
    std::shared_ptr<coworkerd::RequestLease> requestLease) {
  return startExecutionPreparation(prepareForwarded(
      std::move(version), std::move(treeId), std::move(parentInvocationId), depth, expiresAtMonotonicMs,
      callSequence, orderSequence, std::move(pins), std::move(slot), ingressRoot,
      std::move(ingressServerId), check, std::move(requestLease)));
}

void ServerCore::recordForward(
    const VersionDefinition& version,
    const ChildAllocation& allocation,
    const std::string& targetServerId) {
  ++forwardedInvocations;
  auto sequence = nextDebitSequence++;
  if (debits.size() == MAX_EXECUTION_RECORDS) debits.pop_front();
  debits.push_back(std::make_shared<DebitRecord>(DebitRecord{
    sequence,
    allocation.treeId,
    allocation.parentInvocationId,
    version.key(),
    targetServerId,
    allocation.charged,
    allocation.remainingAfter,
    allocation.depth,
    allocation.expiresAtMonotonicMs,
  }));
}

void ServerCore::recordRelay(
    const std::string& treeId,
    const std::string& parentInvocationId,
    const std::string& target,
    const std::string& targetServerId,
    uint16_t depth,
    double expiresAtMonotonicMs) {
  ++forwardedInvocations;
  auto sequence = nextDebitSequence++;
  if (debits.size() == MAX_EXECUTION_RECORDS) debits.pop_front();
  debits.push_back(std::make_shared<DebitRecord>(DebitRecord{
    sequence, treeId, parentInvocationId, target, targetServerId,
    0, 0, depth, expiresAtMonotonicMs,
  }));
}

void ServerCore::cancelPreparedExecution(PreparedExecution& prepared) {
  // No transport has consumed this preparation. Unlike a dropped native
  // reply, abandonment here is positive proof that nothing was submitted.
  prepared.process->preExecutionRefusal = coworkerd::PreExecutionRefusal::UNAVAILABLE;
  if (prepared.slot && !prepared.slot->decided) {
    prepared.slot->rejectionCode = "PROCESS_UNAVAILABLE";
    prepared.slot->rejectionReason = "execution preparation abandoned before submission";
    prepared.slot->decide(false);
  }
  if (prepared.slot) prepared.slot->objectHold.neverSent();
  if (prepared.deferredDecision) prepared.deferredDecision(false);
  leases.discard(prepared.process->invocationId, InvocationLeaseGeneration(prepared.leaseGeneration));
}

void ServerCore::trackPreparedExecution(PreparedExecution& prepared) {
  KJ_REQUIRE(prepared.owner == this, "execution preparation belongs to another control owner");
  runtime.trackExecution(prepared.process, prepared.grant,
      prepared.localDefinition ? &prepared.localDefinition->definitionHash : nullptr);
  if (!abandonedTrackedPreparationForTest && prepared.process->workerId ==
      platformDefinitions.abandonTrackedPreparationWorkerForTest) {
    abandonedTrackedPreparationForTest = true;
    // Direct terminalization is immediate. Perform the same preparation
    // rollback that precedes consumption of an abandoned mailbox grant.
    if (prepared.grant.direct) {
      cancelPreparedExecution(prepared);
      prepared.owner = nullptr;
    }
    auto withdrawnGrant = std::move(prepared.grant);
    throw ProcessUnavailable{false, "tracked execution abandoned before submission"};
  }
}

void ServerCore::bindPreparedHttp(PreparedExecution& prepared) {
  auto slot = prepared.slot;
  KJ_REQUIRE(slot != nullptr);
  runtime.bindExecutionHttp(prepared.grant, {
    [slot] { slot->decide(true); },
    [slot] { slot->finish(); },
    [weak = std::weak_ptr<AdmissionSlot>(slot)](uint status, kj::StringPtr code) {
      if (auto value = weak.lock()) value->report(status, std::string(code.cStr(), code.size()));
    } // Weak diagnostics do not retain a completed admission.
  }, slot->durable);
}

coworkerd::ExecutionGrant ServerCore::releasePreparedBinding(PreparedExecution& prepared) {
  KJ_REQUIRE(transferableOrdinary(prepared) || transferableDurable(prepared),
      "native preparation is not transferable");
  trackPreparedExecution(prepared);
  if (prepared.slot->durable) {
    // DurableLogPort::ObjectHold stays on CONTROL; DurableLog::ObjectHold
    // stays on the log's loop. Only terminal facts cross the receiving loop.
    // sent() already ran in the reservation turn, before any handoff.
    auto hold = std::make_shared<coworkerd::DurableLogPort::ObjectHold>(std::move(prepared.slot->objectHold));
    prepared.slot->pendingObjectHold = hold;
    runtime.bindExecutionTerminal(prepared.grant.nativeStart->identity(), [hold](bool neverSent) {
      if (neverSent) hold->neverSent(); else hold->finish();
    });
  }
  bindPreparedHttp(prepared);
  // Only a root reports responseEnded/requestReleased. Holding a second
  // lease in the control report reader for a binding would pin the caller
  // until its terminal bookkeeping was drained. Admission and waitUntil
  // retain their own references for exactly as long as they need them.
  runtime.claimTrackedExecution(prepared.process, prepared.grant,
      prepared.grant.reportRequestLease ? prepared.slot->requestLease : nullptr);
  // All CONTROL registration is complete before handing over the owned value.
  // Sender/token destruction returns an abandoned transfer through its exact
  // reserved channels. No ProcessCall, AdmissionSlot or KJ capability moves.
  prepared.owner = nullptr;
  if (prepared.deferredDecision) prepared.deferredDecision(true);
  if (!abandonedReleasedPreparationForTest && prepared.process->workerId ==
      platformDefinitions.abandonReleasedPreparationWorkerForTest) {
    abandonedReleasedPreparationForTest = true;
    // Both CONTROL execution and accepting-loop transfer abandon here, after
    // rollback is disarmed and before a transport can issue a native open.
    auto duplicateClaim = kj::runCatchingExceptions([&] {
      runtime.claimTrackedExecution(prepared.process, prepared.grant, prepared.slot->requestLease);
    });
    KJ_REQUIRE(duplicateClaim != kj::none, "released execution cannot be claimed twice");
    std::thread([owned = std::move(prepared.grant)] {}).join();
    throw ProcessUnavailable{false, "released execution abandoned before submission"};
  }
  return std::move(prepared.grant);
}

coworkerd::ExecutionGrant ServerCore::releasePreparedPeer(PreparedExecution& prepared) {
  KJ_REQUIRE(transferablePeer(prepared), "peer preparation is not transferable");
  trackPreparedExecution(prepared);
  bindPreparedHttp(prepared);
  runtime.claimTrackedExecution(prepared.process, prepared.grant, prepared.slot->requestLease);
  prepared.owner = nullptr;
  if (prepared.deferredDecision) prepared.deferredDecision(true);
  return std::move(prepared.grant);
}

OpenEvent ServerCore::startPreparedExecution(PreparedExecution prepared) {
  auto direct = prepared.grant.direct;
  // Includes exceptions after registration but before transport construction.
  // Only cancellation enqueues cleanup; the successful local path stays direct.
  KJ_ON_SCOPE_FAILURE(runtime.cancelDirectExecution(direct));
  const auto invocationId = prepared.process->invocationId;
  const auto generation = InvocationLeaseGeneration(prepared.leaseGeneration);
  const bool transfer = transferableIngress(prepared);
  // The legacy adapters retain their existing rollback. Released ingress
  // grants settle by reserved returns even when no transport consumes them.
  KJ_ON_SCOPE_FAILURE(if (!transfer) leases.discard(invocationId, generation));
  const bool reportHttp = (prepared.grant.nativeStart.has_value() || prepared.grant.direct) && prepared.slot &&
      prepared.slot->root && !prepared.slot->durable;
  auto grant = [&] {
    if (transfer) return releasePreparedIngress(prepared);
    trackPreparedExecution(prepared);
    prepared.owner = nullptr;
    if (prepared.deferredDecision) prepared.deferredDecision(true);
    if (reportHttp) bindPreparedHttp(prepared);
    return std::move(prepared.grant);
  }();
  auto process = std::move(prepared.process);
  auto slot = std::move(prepared.slot);
  auto timing = std::move(prepared.timing);
  const auto started = prepared.started;
  auto opened = transfer
      ? runtime.openClaimedExecution(process, std::move(grant), {}, slot->requestLease)
      : runtime.openTracked(process, std::move(grant),
          slot ? slot->nativeProps : NativeProps(), kj::mv(prepared.durableBudget),
          slot ? slot->requestLease : nullptr, prepared.threadedDurable ? slot : nullptr);
  opened.dispatcher = rpc::EventDispatcher::Client(
      kj::heap<RpcDescriptorDispatcher>(kj::mv(opened.dispatcher), [slot] { if (slot) slot->decide(true); }));
  pathMark(timing, "open-runtime-send");
  phaseTiming("open-runtime-send", started, process);
  opened.ready = kj::mv(opened.ready).then([started, process, timing] {
    pathMark(timing, "open-runtime-response"); phaseTiming("open-runtime-response", started, process);
  });
  auto httpEvents = std::exchange(opened.httpEvents, {});
  if (slot) opened.dispatcher = trackAdmission(std::move(opened.dispatcher), std::move(slot), factory, headers,
      localDispatchers, reportHttp ? std::move(httpEvents) : coworkerd::ExecutionHttpCallbacks{});
  return opened;
}

OpenEvent ServerCore::execute(
    std::shared_ptr<const VersionDefinition> version,
    uint64_t sequence, std::string invocationId, std::string treeId, std::string kind,
    std::string parentInvocationId, uint64_t callSequence, uint64_t orderSequence,
    uint32_t subrequestLimit, uint16_t depth, double expiresAtMonotonicMs,
    SharedVersionPins pins, std::shared_ptr<AdmissionSlot> slot, std::shared_ptr<coworkerd::ProcessCall> process,
    std::string ingressServerId, bool coldLoaded, const DurableTarget* durable,
    const coworkerd::RootDispatch* root) {
  auto prepared = prepareExecution(std::move(version), sequence, std::move(invocationId), std::move(treeId),
      std::move(kind), std::move(parentInvocationId), callSequence, orderSequence, subrequestLimit, depth,
      expiresAtMonotonicMs, std::move(pins), std::move(slot), std::move(process),
      std::move(ingressServerId), coldLoaded, durable, root);
  return startExecutionPreparation(kj::mv(prepared));
}

ServerCore::ExecutionPreparation ServerCore::prepareExecution(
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
    std::string ingressServerId, bool coldLoaded, const DurableTarget* durable,
    const coworkerd::RootDispatch* root, bool mailbox) {

  auto* lease = leases.find(invocationId);
  KJ_ASSERT(lease != nullptr, "execution requires a published invocation lease");
  const auto generation = lease->generation;
  KJ_ON_SCOPE_FAILURE(leases.discard(invocationId, generation));
  std::optional<coworkerd::ExecutionBudgetReturns::Token> budgetReturn;
  std::optional<coworkerd::NativeStartReports::Sender> nativeStart;
  std::shared_ptr<coworkerd::ControlNativeExecution<coworkerd::ProcessCall>> direct;
  // This fixture explicitly exercises a grant abandoned on another owner.
  mailbox |= version->workerId == platformDefinitions.abandonReleasedPreparationWorkerForTest;
  if (mailbox) {
    budgetReturn = executionBudgetReturns.reserve(invocationId, sequence,
        static_cast<uint64_t>(generation), process->generation);
    if (!budgetReturn) {
      if (slot) slot->notExecuted = true;
      throw ProcessUnavailable{false, {}, false, true};
    }
  }

  lease->executionSource = coworkerd::InvocationExecutionSource{
      version->workerId, version->versionId, process->processId, process->generation};
  if (!parentInvocationId.empty() && version->workerId == platformDefinitions.failChildOpenForTest) {
    KJ_FAIL_REQUIRE("child-open fixture stopped dispatch");
  }
  auto timing = slot ? slot->timing : nullptr;
  if (slot) {
    slot->leaseGeneration = generation;
    slot->deadline = expiresAtMonotonicMs;
    slot->requestLease = lease->requestLease;
    slot->outboundPolicy = lease->outboundPolicy != nullptr;
  }
  if (timing) { timing->invocationId = invocationId; timing->treeId = treeId; timing->target = version->key(); }
  pathMark(timing, "open-execution");
  if (slot && durable == nullptr) {
    std::array<unsigned char, 16> receipt;
    KJ_REQUIRE(RAND_bytes(receipt.data(), receipt.size()) == 1, "dispatch receipt unavailable");
    static constexpr char HEX[] = "0123456789abcdef";
    for (auto byte : receipt) { slot->dispatchReceipt += HEX[byte >> 4]; slot->dispatchReceipt += HEX[byte & 15]; }
  }
  if (durable && durable->platformClass) {
    const auto* definition = platformDefinition(durable->platformClass->definition);
    KJ_REQUIRE(definition != nullptr && definition->matchesCode(*version), "the platform definition is unavailable");
    lease->platformSource = definition;
  }
  coworkerd::ExecutionLoad load;
  auto descriptor = encodeDescriptor(
      *version,
      invocationId,
      treeId,
      subrequestLimit,
      orderSequence,
      depth,
      expiresAtMonotonicMs,
      pins, *process, ingressServerId, slot ? slot->entrypoint : "", false, false, {}, coldLoaded, durable, root,
      slot ? slot->dispatchReceipt : std::string(), slot ? slot->durableLog : nullptr,
      nullptr, lease->workerSource.get(), &load);
  pathMark(timing, "descriptor");
  process->workerId = version->workerId; process->versionId = version->versionId;
  process->invocationId = invocationId; process->treeId = treeId;
  process->invocationSequence = sequence;
  process->invocationDeadlineMonotonicMs = expiresAtMonotonicMs;
  process->nativeOutcomes = std::make_shared<coworkerd::NativeInvocationOutcomes>();
  if (durable == nullptr || mailbox) {
    if (mailbox) nativeStart = runtime.reserveNativeStart(process, static_cast<uint64_t>(generation));
    else direct = runtime.prepareDirectExecution(process, static_cast<uint64_t>(generation));
    if (!nativeStart && !direct) {
      if (slot) slot->notExecuted = true;
      throw ProcessUnavailable{false, {}, false, true};
    }
  }
  if (slot) { slot->process = process; slot->ingressNodeId = ingressServerId; }
  if (executions.size() == MAX_EXECUTION_RECORDS) {
    executions.pop_front();
    ++droppedExecutions;
  }
  executions.push_back(std::make_shared<ExecutionRecord>(ExecutionRecord{
    sequence, process->processId, process->generation,
    treeId,
    invocationId,
    version->key(),
    std::move(kind),
    std::move(parentInvocationId),
    callSequence,
    orderSequence,
    subrequestLimit,
    depth,
    expiresAtMonotonicMs,
    ingressServerId,
    // The load check before this dispatch loaded the version: this call's cold start.
    coldLoaded,
    true,
    generation,
    process->nativeOutcomes,
  }));
  const bool ingress = executions.back()->kind == "ingress";
  const bool peerIngress = ingress && !ingressServerId.empty() && ingressServerId != serverConfig.serverId;
  const auto deferredCpu = slot && durable == nullptr ? coworkerd::deferPreparedCpuUsage(process) : std::function<void(bool)>();
  const bool threadedDurable = durable && process->threadedDurableRole();
  auto decision = [this, lifetime = std::weak_ptr<int>(executionLifetime), slotRef = std::weak_ptr<AdmissionSlot>(slot),
                   version, process, invocationId, generation, treeId = std::move(treeId),
                   ingress, peerIngress, deferredCpu, threadedDurable](bool executed) {
    // Preserve durable accounting on a lost reply. Only the child's explicit pre-execution refusal cancels the charge.
    if (threadedDurable) executed = process->preExecutionRefusal == coworkerd::PreExecutionRefusal::NONE;
    if (deferredCpu) deferredCpu(executed);
    if (lifetime.expired()) return;
    auto pending = pendingDispatchDecisions.find(invocationId);
    if (pending != pendingDispatchDecisions.end() && pending->second.generation == generation)
      pendingDispatchDecisions.erase(pending);
    if (!executed) {
      for (auto& item : executions) if (item->invocationId == invocationId && item->leaseGeneration == generation) {
        if (item.use_count() != 1) item = std::make_shared<ExecutionRecord>(*item);
        item->dispatched = false;
      }
      process->snapshotAfterFailure();
      leases.discard(invocationId, generation);
      const auto current = slotRef.lock();
      const auto refusal = threadedDurable ? this->durableStartRefusal(process->preExecutionRefusal) :
          this->refusal(current && !current->rejectionCode.empty() ? current->rejectionCode : "CODE_UNAVAILABLE",
              current && !current->rejectionReason.empty() ? current->rejectionReason : "Worker unavailable before execution", 503, ingress);
      if (!threadedDurable)
        observeLocalRefusal(refusal, ingress ? (peerIngress ? "peerIngress" : "localIngress") : "localBinding");
      std::cout << "[execution-rejected] {\"invocationId\":\"" << invocationId
                << "\",\"treeId\":\"" << treeId << "\",\"target\":\"" << version->key()
                << "\",\"dispatched\":false,\"code\":\"" << refusal.code << "\",\"observedAtUnixMs\":"
                << wallTimeMsForTest() << "}" << std::endl;
      return;
    }
    if (usage) usage->request(coworkerd::tenantOf(version->workerId));
  };
  std::function<void(bool)> deferredDecision;
  if (slot && (durable == nullptr || threadedDurable)) {
    slot->executionDecision = std::move(decision);
    if (!threadedDurable) pendingDispatchDecisions[invocationId] = {generation, slot,
        coworkerd::nodeCompatibilityEnabled(version->compatibilityDate, version->compatibilityFlags)};
  } else {
    // Preparation alone is not execution. Paths without an admission slot
    // settle this decision when started, or reject it on abandonment.
    deferredDecision = std::move(decision);
  }
  std::cout << "[server] execute target=" << version->key()
            << " kind=" << executions.back()->kind
            << " tree=" << executions.back()->treeId
            << " invocation=" << invocationId << std::endl;
  auto& last = lastExecution[version->definitionHash];
  if (last.workerId.empty()) last.workerId = version->workerId;
  last.when = monotonicTimeMs();
  std::cout << "[execution] {\"nodeId\":\"" << serverConfig.serverId
            << "\",\"processId\":\"" << process->processId << "\",\"processGeneration\":" << process->generation
            << ",\"sequence\":" << sequence << ",\"treeId\":\"" << executions.back()->treeId
            << "\",\"invocationId\":\"" << invocationId << "\",\"target\":\"" << version->key()
            << "\",\"definitionHash\":\"" << version->definitionHash << "\",\"kind\":\"" << executions.back()->kind
            << "\",\"parentInvocationId\":\"" << executions.back()->parentInvocationId
            << "\",\"subrequestLimit\":" << subrequestLimit << ",\"depth\":" << depth
            << ",\"expiresAtMonotonicMs\":" << std::setprecision(17) << expiresAtMonotonicMs
            << ",\"ingressNodeId\":\"" << jsonEscape(ingressServerId) << "\",\"coldStart\":null"
            << ",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
  if (slot && ingress && !peerIngress && version->workerId == platformDefinitions.dispatchGenerationWorkerForTest) {
    if (auto held = dispatchGenerationForTest(invocationId, generation, slot)) return std::move(*held);
  }
  auto started = monotonicTimeMs();
  pathMark(timing, "execution-logs");
  if (slot && !durable) process->onNativeRefused = [this, lifetime = std::weak_ptr<int>(executionLifetime),
      invocation = invocationId, receipt = slot->dispatchReceipt, slotRef = std::weak_ptr<AdmissionSlot>(slot)]
      (auto reason, kj::StringPtr message) {
    if (lifetime.expired()) return;
    if (reason == coworkerd::PreExecutionRefusal::LEASE_EXPIRED) {
      if (auto pending = slotRef.lock(); pending && !pending->decided) {
        pending->notExecuted = true;
        pending->rejectionCode = "LEASE_EXPIRED";
        pending->rejectionReason = message.cStr();
        pending->decide(false);
      }
      return;
    }
    confirmCapacityRejection(invocation, receipt,
        reason == coworkerd::PreExecutionRefusal::UNAVAILABLE || reason == coworkerd::PreExecutionRefusal::RETIRING
            ? "owner-unavailable" : "capacity-rejected",
        std::string(message.cStr()));
  };
  if (slot && durable) process->onNeverSent = [slotRef = std::weak_ptr<AdmissionSlot>(slot)] {
    if (auto pending = slotRef.lock()) pending->objectHold.neverSent();
  };
  const bool threadedSql = durable && durable->sqlDeadline && durable->platformClass && process->threadedDurableRole();
  if (!durable) process->ordinaryCpuHeadroom = !nodeCpu.full(monotonicTimeMs());
  if (slot) slot->threadedSql = threadedSql;
  kj::Maybe<capnp::Capability::Client> token;
  if (!mailbox) {
    // The actual budget capability remains on CONTROL; no return mailbox.
    token = capnp::Capability::Client(kj::heap<InvocationBudgetLifetime>(
        [this, lifetime = std::weak_ptr<int>(executionLifetime), invocationId, generation] {
      if (!lifetime.expired()) releaseExecutionBudget(invocationId, generation, monotonicTimeMs());
    }));
  }
  leases.holdBudget(invocationId, generation);
  coworkerd::ExecutionGrant grant(direct ? std::string() : invocationId, sequence, static_cast<uint64_t>(generation),
      direct ? std::string() : process->processId, process->generation,
      direct ? std::string() : version->definitionHash,
      std::move(descriptor), threadedSql);
  if (slot) slot->objectHold.sent();
  grant.load = std::move(load);
  grant.ordinaryCpuHeadroom = process->ordinaryCpuHeadroom;
  grant.destination = process->executionDestination();
  grant.nodeIncarnation = runtime.executionIncarnationPublication();
  grant.budgetReturn = std::move(budgetReturn);
  grant.nativeStart = std::move(nativeStart);
  grant.clientState = process->executionClientState();
  const bool local = bool(direct);
  grant.direct = std::move(direct);
  return PreparedExecution(*this, std::move(grant), std::move(process), std::move(slot),
      kj::mv(token), threadedDurable, started, std::move(timing), std::move(deferredDecision), local ? version : nullptr);
}

std::optional<OpenEvent> ServerCore::dispatchGenerationForTest(const std::string& invocationId,
    InvocationLeaseGeneration generation, const std::shared_ptr<AdmissionSlot>& slot) {
  auto& fixture = dispatchGenerationFixture;
  if (fixture.id.empty()) {
    fixture.id = invocationId;
    fixture.oldSlot = slot;
    return OpenEvent{rpc::EventDispatcher::Client(kj::Promise<rpc::EventDispatcher::Client>(kj::NEVER_DONE)), kj::READY_NOW};
  }
  if (fixture.oldSlot) {
    auto old = std::move(fixture.oldSlot);
    old->finish();
    auto pending = pendingDispatchDecisions.find(invocationId);
    KJ_REQUIRE(invocationId == fixture.id && pending != pendingDispatchDecisions.end() &&
        pending->second.generation == generation && pending->second.slot.lock() == slot,
        "the stale decision must leave the replacement dispatch pending");
    const auto* lease = leases.find(invocationId);
    KJ_REQUIRE(lease && lease->generation == generation, "the stale decision must leave the replacement lease active");
  }
  return std::nullopt;
}

std::optional<std::string> ServerCore::confirmCapacityRejection(const std::string& invocation, const std::string& receipt,
    const std::string& state, const std::string& reason, const std::string& stage, const std::string& codeStage) {
  auto found = pendingDispatchDecisions.find(invocation);
  if (found == pendingDispatchDecisions.end()) return std::nullopt;
  auto slot = found->second.slot.lock();
  if (!slot || slot->decided || receipt != slot->dispatchReceipt ||
      (state != "capacity-rejected" && state != "load-rejected" && state != "owner-unavailable")) return std::nullopt;
  auto refused = refusal(state == "owner-unavailable" ? "PROCESS_UNAVAILABLE" : "OVERLOADED",
      reason, 503, slot->root);
  if (state == "load-rejected") {
    refused.code = "LOAD_FAILED";
    if (stage == "code") {
      refused.category = codeStage == "secrets" ? "secret-missing" : codeStage == "decode" ? "evaluation" : PACKAGE_UNAVAILABLE;
      refused.reason = codeStage == "decode" ? "a module or variable cannot be decoded: Error: " + reason : reason;
    } else if (auto platform = callPathPlatformFailure(stage, reason)) {
      refused.code = platform->code; refused.category = platform->category; refused.reason = platform->reason;
    } else {
      auto limits = runtime.effectiveLimits(slot->process->workerId);
      auto verdict = classifyLoadRejection(stage, "Error", reason, false, false, limits.cpuMs, limits.memoryMiB,
          found->second.nodeCompatibility);
      refused.category = verdict.category == "LIMIT_EXCEEDED" ? "limit" : "evaluation";
      refused.reason = verdict.message;
    }
    refused.retryable = refused.category == PACKAGE_UNAVAILABLE || refused.code == "PROCESS_UNAVAILABLE";
  } else refused.retryable = true;
  refused.reason = cleanReason(refused.reason).substr(0, 1000);
  refused.notExecuted = true;
  slot->rejectionReason = refused.reason; slot->rejectionCode = refused.code; slot->rejectionCategory = refused.category;
  slot->capacityRejected = state == "capacity-rejected";
  slot->decide(false);
  return refusalBody(refused, slot->deadline);
}

InvocationRejection ServerCore::ordinaryOpenFailure(const AdmissionSlot& slot, const kj::Exception& error) {
  if (!slot.notExecuted || slot.rejectionCode.empty())
    return refusal("RESULT_UNCERTAIN", error.getDescription().cStr());
  auto value = refusal(slot.rejectionCode, slot.rejectionReason, slot.rejectionCode == "LEASE_EXPIRED" ? 410 : 503);
  value.category = slot.rejectionCategory;
  value.notExecuted = true;
  value.retryable = slot.rejectionCode == "PROCESS_UNAVAILABLE" || slot.rejectionCode == "OVERLOADED" ||
      slot.rejectionCategory == PACKAGE_UNAVAILABLE;
  return value;
}

void ServerCore::considerRootCleanup(const std::string& id) {
  const auto owner = desiredState.state().namespaceOwner(id);
  const auto remembered = rootNamespaceTenants.find(id);
  const auto tenant = owner ? owner->tenant : remembered != rootNamespaceTenants.end() ? remembered->second : std::string();
  if ((owner && owner->status == "deleting") || (!tenant.empty() &&
      (tenantDeleting(tenant) || (tenants && tenants->removedFromCatalog(tenant))))) {
    if (rootCleanupPending.insert(id).second) rootMaintenanceListDirty = true;
  }
}

std::shared_ptr<const std::vector<std::string>> ServerCore::rootMaintenanceRequest() {
  const auto catalog = desiredState.state().namespaceEpoch();
  const auto tenantEpoch = tenants ? tenants->epoch() : 0;
  if (!rootMaintenanceDiscoveryReady || rootMaintenanceCatalog != catalog || rootMaintenanceTenants != tenantEpoch) {
    for (const auto& id : rootNamespaces) considerRootCleanup(id);
    rootMaintenanceCatalog = catalog;rootMaintenanceTenants = tenantEpoch;
    rootMaintenanceDiscoveryReady = true;
  }
  if (!rootMaintenanceList || rootMaintenanceListDirty) {
    rootMaintenanceList = std::make_shared<const std::vector<std::string>>(
        rootCleanupPending.begin(), rootCleanupPending.end());
    rootMaintenanceListDirty = false;
  }
  return rootMaintenanceList;
}

void ServerCore::rootsMaintained(const std::vector<std::string>& ids) {
  for (const auto& id : ids) {
    if (rootNamespaces.erase(id)) {
      rootNamespaceTenants.erase(id);++rootNamespaceEpoch;
    }
    if (rootCleanupPending.erase(id)) rootMaintenanceListDirty = true;
  }
}

void ServerCore::reapExpiredLeases() {
  expireLeases(monotonicTimeMs());
  if (const auto now = monotonicTimeMs(); now - secretDictionaryCollectedMs >= 1000) {
    secretDictionaryCollectedMs = now;
    syncSecretDictionary();
    secretDictionary.collectFrom(now, [this] { return runtime.residentPlans(); });
  }
  pruneLogEvents();
  counters.prune(monotonicTimeMs());
  const auto heatNow = monotonicTimeMs();
  std::erase_if(lastExecution, [&](const auto& entry) { return heatNow - entry.second.when > serverConfig.idleMs; });
  if (leaseReaperRuns % 50 == 0) {
    const auto stale = 2 * loadCheckFreshMs();
    std::erase_if(loadConfirmed, [&](const auto& entry) { return monotonicTimeMs() - entry.second > stale; });
  }
  ++leaseReaperRuns;
}

std::string ServerCore::encodeDescriptor(
    const VersionDefinition& version,
    const std::string& invocationId,
    const std::string& treeId,
    uint32_t subrequestLimit,
    uint64_t orderSequence,
    uint16_t depth,
    double expiresAtMonotonicMs,
    const SharedVersionPins& pins, const coworkerd::ProcessCall& process,
    const std::string& ingressServerId, const std::string& entrypoint, bool trial,
    bool loadCheck, const std::string& sourceInvocationId, bool coldLoaded,
    const DurableTarget* durable, const coworkerd::RootDispatch* root,
    const std::string& dispatchReceipt, const coworkerd::DurableLogPort* durableLog,
    const coworkerd::WorkerLimits* trialLimits, const WorkerSource* source,
    coworkerd::ExecutionLoad* load) const {
  auto* ordinaryLoad = load && !durable ? &load->emplace<coworkerd::OrdinaryLoad>() : nullptr;
  const bool tenantObject = load && durable && root && root->durablePlan &&
      process.threadedDurableRole() && !trial && !loadCheck && !durable->platformClass &&
      !durable->isDatabase() && !durable->sqlDeadline && !durable->alarmAtUnixMs &&
      !durable->clearAlarm && !durable->socket;
  // Warm execution can skip the source endpoint. Check the deployment
  // here as well, before reading any file-backed dispatch state.
  const bool tenantWorker = workerLoads.has_value() && !(durable && durable->platformClass);
  KJ_REQUIRE((source != nullptr) == tenantWorker, "wrong Worker deployment for descriptor");
  auto encodeJson = [&](rpc::InvocationDescriptor::Reader descriptor,
                        const coworkerd::PlainPlanCache::Plan* plan = nullptr) {
    auto value = coworkerd::encodeInvocation(descriptor);
    value.pop_back();
    value += ",\"nativeNamespaces\":";
    if (plan) {
      value += plan->nativeNamespaces;
    } else if (root && root->durablePlan) {
      value += root->durablePlan->nativeNamespaces;
    } else {
      value += coworkerd::ordinaryNamespaceList(version.declaredClasses, [&](const std::string& name) {
        if (source) return source->namespaceId(name);
        const auto* space = desiredState.state().durableNamespace(version.workerId, name);
        return space && space->status == "active" ? space->id : std::string();
      });
    }
    value += '}';
    return value;
  };
  capnp::MallocMessageBuilder message;
  auto descriptor = message.initRoot<rpc::InvocationDescriptor>();
  descriptor.setServerId(serverConfig.serverId.c_str());
  descriptor.setProcessId(process.processId.c_str());
  descriptor.setProcessGeneration(process.generation);
  descriptor.setIngressServerId(ingressServerId.c_str());
  WorkerLoads::describe(descriptor, version, source, source ? nullptr : &desiredState.state(),
      ordinaryLoad || tenantObject ? WorkerLoads::Definition::REFERENCED : WorkerLoads::Definition::INLINE);
  descriptor.setEntrypoint(entrypoint.c_str());
  if (const auto* owned = leases.find(invocationId); owned && owned->outboundPolicy) {
    KJ_REQUIRE(!trial && !loadCheck && durable == nullptr,
        "outbound policy values belong to a stateless fetch invocation");
    const auto& call = *owned->outboundPolicy;
    KJ_REQUIRE(call.attachment != nullptr && call.attachment->config.worker == version.workerId,
        "outbound policy descriptor names a different Worker");
    auto policy = descriptor.initOutboundPolicy();
    policy.setParamsJson(call.attachment->config.params.c_str());
    auto caller = policy.initSource();
    caller.setTenant(call.source.tenant.c_str());
    caller.setWorker(call.source.worker.c_str());
    caller.setVersion(call.source.version.c_str());
  }
  auto setEnvironment = [&](rpc::InvocationDescriptor::Builder target) {
    auto flags = target.initCompatibilityFlags(version.compatibilityFlags.size());
    for (size_t i = 0; i < version.compatibilityFlags.size(); ++i) flags.set(i, version.compatibilityFlags[i].c_str());
    auto variables = target.initVariables(version.variables.size());
    for (size_t i = 0; i < version.variables.size(); ++i) {
      variables[i].setName(version.variables[i].name.c_str());
      variables[i].setType(version.variables[i].type.c_str());
      variables[i].setValue(version.variables[i].value.c_str());
    }
  };
  // Only the fallback for an ordinary Worker supplies rootPlan. The object
  // plan participates in every event's trusted routing and stays inline.
  auto staticFields = [&](const coworkerd::RootDispatch& dispatch) {
    KJ_REQUIRE(!dispatch.fingerprint.empty(), "missing pinned execution definition");
    auto build = [&] {
      capnp::MallocMessageBuilder storage;
      auto definition = storage.initRoot<rpc::InvocationDescriptor>();
      setEnvironment(definition);
      capnp::JsonCodec codec;
      std::string result;
      if (!tenantObject) result = ",\"rootPlan\":" + dispatch.encodedPlan();
      return result +
          ",\"compatibilityDate\":" + coworkerd::json::quote(version.compatibilityDate) +
          ",\"mainModule\":" + coworkerd::json::quote(version.mainModule) +
          ",\"compatibilityFlags\":" + codec.encode(definition.getCompatibilityFlags().asReader()).cStr() +
          ",\"variables\":" + codec.encode(definition.getVariables().asReader()).cStr();
    };
    return tenantObject ? ordinaryDefinitions.get("durable\n" + dispatch.fingerprint, build)
                        : ordinaryDefinitions.get(dispatch.fingerprint, build);
  };
  if (!ordinaryLoad && !tenantObject) {
    setEnvironment(descriptor);
  } else if (ordinaryLoad) {
    KJ_REQUIRE(!trial && !durable);
    // Keep the same secret source and dictionary admission on every call.
    // Never memoize plaintext values. Only the full fallback consumes them.
    if (descriptor.hasSecrets()) {
      auto values = capnp::JsonCodec().encode(descriptor.getSecrets().asReader());
      ordinaryLoad->secrets = std::string(",\"secrets\":") + values.cStr();
      (void)descriptor.disownSecrets();
    }
  }
  // The shared dictionary holds every value a descriptor carries before the descriptor is returned (and so before
  // it can reach a runtime), for as long as the process it goes to may hold them (node/secret-dictionary.h).
  auto holdSecrets = [&](const std::string& plan) {
    if (version.secrets.empty()) return;
    syncSecretDictionary();
    auto revision = coworkerd::plainPlanFingerprint(plan);
    if (revision.empty()) revision = version.definitionHash;
    // Its values changed after the call was admitted and the region cannot take them: nothing is sent.
    if (!secretDictionary.sent(coworkerd::tenantOf(version.workerId),
            source ? source->secretValues() : secretValues(version), process.processId,
            process.generation, std::string(revision), true, monotonicTimeMs(), expiresAtMonotonicMs))
      throw ProcessUnavailable{false, "this node's secret dictionary cannot take this call's secret values now", true};
  };
  descriptor.setInvocationId(invocationId.c_str());
  descriptor.setTreeId(treeId.c_str());
  auto lease = descriptor.initLease();
  lease.setRemainingSubrequests(subrequestLimit);
  lease.setSubrequestLimit(subrequestLimit);
  lease.setExpiresAtMonotonicMs(expiresAtMonotonicMs);
  descriptor.setOrderSequence(orderSequence);
  descriptor.setDepth(depth);
  descriptor.setRequiresChildSequence(leaseConfig.naive());
  descriptor.setColdLoaded(coldLoaded);
  // The threaded loader uses these limits when identifying and creating the isolate.
  // A zero limit selects the process default.
  // An activating deployment supplies its prospective limits without changing live Worker state.
  auto limits = trialLimits ? *trialLimits :
      (source ? source->bound().limits : namedLimits(version.workerId));
  if (process.threadedDurableRole()) {
    limits.cpuMs = std::min(limits.cpuMs, coworkerd::ProcessPoolConfig::DURABLE_CPU_CEILING_MS);
  }
  else if (limits.cpuMs > 300000) limits.cpuMs = 300000;
  descriptor.setCpuLimitMs(limits.cpuMs);
  descriptor.setMemoryLimitMiB(limits.memoryMiB);
  if (trial) {
    // The threaded loader verifies the trial's declared Durable Object classes against the module exports.
    descriptor.setTrial(true);
    descriptor.setLoadCheck(loadCheck);
    if (!sourceInvocationId.empty()) descriptor.setSourceInvocationId(sourceInvocationId.c_str());
    if (!version.declaredClasses.empty()) {
      auto classes = descriptor.initDurableObjectClasses(version.declaredClasses.size());
      for (size_t i = 0; i < version.declaredClasses.size(); ++i) classes.set(i, version.declaredClasses[i].c_str());
    }
    const coworkerd::VersionPins emptyPins;
    const auto plain = source ? source->preparedDispatch(plainPlanCache, limits.cpuMs, limits.memoryMiB) :
        plainPlanCache.prepare(desiredState.state(), version, emptyPins, limits.cpuMs, limits.memoryMiB);
    auto encoded = encodeJson(descriptor.asReader(), plain.get());
    encoded.pop_back();
    if (!dispatchReceipt.empty()) encoded += ",\"dispatchReceipt\":\"" + dispatchReceipt + '"';
    encoded += '}';
    holdSecrets(plain->plan);
    return plain->descriptor(std::move(encoded));
  }
  if (durable) {
    auto target = descriptor.initDurableObject();
    target.setNamespaceId(durable->namespaceId.c_str());
    target.setObjectId(durable->objectId.c_str());
    if (const auto& name = durable->actorName) target.setActorName(kj::StringPtr(name->c_str(), name->size()));
    const auto& className = durable->platformClass ? durable->platformClass->name : durable->className;
    target.setDatabase(durable->database.c_str());
    if (root) holdSecrets(root->encodedPlan()); else holdSecrets({});
    if (root != nullptr) {
      auto encoded = root->descriptor(encodeJson(descriptor.asReader()));
      if (process.threadedDurableRole()) {
        KJ_REQUIRE(!root->fingerprint.empty(), "missing pinned durable definition");
        const auto storage = coworkerd::makeRootStorageRef(durable->namespaceId, durable->objectId, durable->dataEpoch);
        KJ_REQUIRE(std::isfinite(expiresAtMonotonicMs) && expiresAtMonotonicMs > 0 &&
            expiresAtMonotonicMs < double(INT64_MAX) / 1000000, "invalid durable dispatch deadline");
        std::ostringstream route;
        route << "{\"namespaceId\":\"" << jsonEscape(durable->namespaceId)
              << "\",\"objectId\":\"" << jsonEscape(durable->objectId) << "\",\"className\":\""
              << jsonEscape(className) << "\",\"definition\":\"" << jsonEscape(root->fingerprint)
              << "\",\"invocationId\":\"" << jsonEscape(invocationId) << "\",\"generation\":\"" << process.generation
              << "\",";
        storage.writeHomeFields(route, durable->shardEpoch);
        coworkerd::LoadFallback fallback;
        route << ",\"queuedBytes\":\"";
        if (tenantObject) {
          fallback.definition = staticFields(*root);
          fallback.prefixBytes = encoded.size() - 1;
          fallback.queuedBegin = static_cast<size_t>(route.tellp());
        }
        route << encoded.size() + (durable->socket ? durable->socket->metadata.bytes : 0);
        if (tenantObject) fallback.queuedEnd = static_cast<size_t>(route.tellp());
        route << "\",\"expiresMonotonicNs\":\""
              << uint64_t(expiresAtMonotonicMs * 1000000) << "\"}}";
        encoded.pop_back();
        if (durableLog && durable->isDatabase() && durable->platformClass) {
          encoded += ",\"sqlWalFrameLimitBytes\":\"" +
              std::to_string(durableLog->sqlWalFrameLimitBytes(storage)) + "\"";
        }
        if (durable->sqlDeadline && durable->platformClass) {
          encoded += ",\"sqlDeadlineMonotonicNs\":\"" +
              std::to_string(uint64_t(*durable->sqlDeadline * 1000000)) + "\"";
        }
        if (durable->alarmAtUnixMs) {
          // The pinned kernel accepts 0..6. The owner keeps the full count for backoff and diagnostics.
          const auto retryCount = durable->clearAlarm ? 0u : std::min(durable->alarmRetryCount, 6u);
          encoded += ",\"durableAlarm\":{\"scheduledTime\":\"" + std::to_string(durable->alarmAtUnixMs) +
              "\",\"retryCount\":\"" + std::to_string(retryCount) +
              "\",\"clear\":" + (durable->clearAlarm ? "true" : "false") + "}";
        }
        if (!webSocketRegistry.managedObject(durable->namespaceId, durable->objectId).empty())
          encoded += ",\"hasNodeSockets\":true";
        if (const auto& socket = durable->socket) {
          encoded += ",\"durableSocket\":{\"id\":\"" + jsonEscape(socket->id) +
              "\",\"frame\":\"" + std::to_string(socket->frame) +
              "\",\"facet\":\"" + std::to_string(socket->facet) +
              "\",\"kind\":\"" + socket->metadata.kindName() + "\",\"bytes\":\"" + std::to_string(socket->metadata.bytes) + "\"";
          if (socket->autoResponseTime) {
            encoded += ",\"autoResponseUnixMs\":\"" + std::to_string(*socket->autoResponseTime) + "\"";
          }
          if (socket->metadata.kind == coworkerd::ManagedWebSocketFrame::Kind::CLOSE) {
            encoded += ",\"code\":\"" + std::to_string(socket->metadata.closeCode) +
                "\",\"wasClean\":" + (socket->metadata.wasClean ? "true" : "false");
          }
          encoded += '}';
        }
        encoded += ",\"durableTestRoute\":";
        if (load) {
          // The registration key uses the two immutable storage epochs from
          // writeHomeFields(), never the mutable dispatch term.
          const auto epoch = std::to_string(storage.dataEpoch);
          auto key = "\"" + jsonEscape(storage.namespaceId) + "\"\n\"" + jsonEscape(storage.objectId) +
              "\"\n\"" + epoch + "\"\n\"" + epoch + "\"\n\"1\"\n\"" + jsonEscape(root->fingerprint) + "\"";
          if (tenantObject) {
            fallback.queuedBegin += encoded.size();
            fallback.queuedEnd += encoded.size();
          }
          load->emplace<coworkerd::DurableOpen>(coworkerd::DurableOpen{
              std::move(key), encoded.size(), expiresAtMonotonicMs, durable->alarmAtUnixMs != 0,
              bool(durable->socket), std::move(fallback)});
        }
        encoded += route.str();
      }
      return encoded;
    }
    return encodeJson(descriptor.asReader());
  }
  auto bindingPins = pins;
  if (!source && perCallForTest()) {
    const auto* worker = desiredState.state().worker(version.workerId);
    if (worker && worker->valid) bindingPins = worker->closure;
  }
  const coworkerd::VersionPins emptyPins;
  const auto plain = source ? source->preparedDispatch(plainPlanCache, limits.cpuMs, limits.memoryMiB) :
      plainPlanCache.prepare(desiredState.state(), version, bindingPins ? *bindingPins : emptyPins,
          limits.cpuMs, limits.memoryMiB);
  auto encoded = encodeJson(descriptor.asReader(), plain.get());
  encoded.pop_back();
  if (!dispatchReceipt.empty()) encoded += ",\"dispatchReceipt\":\"" + dispatchReceipt + '"';
  encoded += '}';
  holdSecrets(plain->plan);
  if (ordinaryLoad != nullptr) {
    const auto& revision = plain->fingerprint;
    ordinaryLoad->definition = staticFields(*plain);
    encoded.pop_back();
    encoded += ",\"rootSelection\":";
    encoded += plain->selection;
    ordinaryLoad->route = plain->route;
    ordinaryLoad->expiresAtMonotonicMs = expiresAtMonotonicMs;
    ordinaryLoad->prefixBytes = encoded.size();
    encoded += ",\"rootPlan\":{\"versionFingerprint\":" + coworkerd::json::quote(revision) + "}}";
    return encoded;
  }
  return plain->descriptor(std::move(encoded));
}

void ServerCore::expireLeases(double nowMonotonicMs) {
  // Foreign native callbacks publish bounded values. Both entrances use the
  // same CONTROL budget release, including while no requests are arriving.
  while (auto returned = executionBudgetReturns.take()) {
    releaseExecutionBudget(returned->invocation,
        InvocationLeaseGeneration(returned->id.leaseGeneration), nowMonotonicMs);
  }
  expiredLeases += leases.expire(nowMonotonicMs);
}

}  // namespace
