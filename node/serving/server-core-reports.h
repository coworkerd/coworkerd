#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.
// These bodies of ServerCore are not marked inline: the namespace is anonymous and each file is included once, and the
// word would change what the compiler inlines.

#include "serving/shared-types.h"
#include "serving/server-core.h"

#include "asset-layer.h"
#include "catalog/gateway-ingress.h"
#include "catalog/worker-loads.h"
#include "invocation-contract.h"
#include "invocation-leases.h"
#include "admission-credits.h"
#include "forwarding-loop.h"
#include "request-counters.h"
#include "event-loop-trace.h"
#include "coworkerd.capnp.h"
#include "log-sink.h"
#include "membership.h"
#include "platform-definition.h"
#include "object-state.h"
#include "deployment.h"
#include "desired-state.h"
#include "process-pool.h"
#include "memory-watermark.h"
#include "memory-observation.h"
#include "json.h"
#include "tenancy.h"
#include "tenants.h"
#include "native-execution-state.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>
#include <capnp/schema.h>
#include <kj/async.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/string.h>
#include <kj/time.h>

#include <algorithm>
#include <array>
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
#include <tuple>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

std::string ServerCore::tenantsJson() const {
  struct Summary { size_t workers = 0, valid = 0; std::vector<std::string> limits; };
  std::map<std::string, Summary> summary;
  auto add = [&](const std::string& id, const coworkerd::WorkerLimits& own, bool valid) {
    auto& entry = summary[coworkerd::tenantOf(id)];
    ++entry.workers;
    if (valid) ++entry.valid;
    if (entry.limits.size() >= 256) return;
    const auto named = namedLimits(id);
    if (!named.cpuMs && !named.memoryMiB) return;
    const auto source = own.cpuMs || own.memoryMiB ? "worker" : "tenant";
    const coworkerd::WorkerLimits effective{named.cpuMs ? named.cpuMs : runtime.cpuLimitMs(),
        named.memoryMiB ? named.memoryMiB : runtime.memoryLimitMiB()};
    // The pool applies the ordinary CPU ceiling to the installed limits.
    const auto applied = runtime.effectiveLimits(id);
    entry.limits.push_back(R"({"workerId":")" + jsonEscape(id) + R"(","named":)" + coworkerd::workerLimitsJson(effective) +
        R"(,"source":")" + source + R"(","applied":)" + coworkerd::workerLimitsJson(applied) +
        R"(,"namedByWorkerOrTenant":)" + coworkerd::workerLimitsJson(named) + "}");
  };
  if (tenantCatalog) {
    tenantCatalog->installedRuntime().visitActiveWorkers([&](const auto& id, const auto& limits) {
      add(id, limits, true);
    });
  } else {
    for (const auto& [id, worker]: desiredState.state().workers()) add(id, worker.limits, worker.valid);
  }
  std::string out = "{\"view\":" + (tenants ? tenants->json() : std::string("null")) + ",\"tenants\":{";
  size_t index = 0;
  for (const auto& [tenant, entry] : summary) {
    const bool suspect = runtime.quarantined(tenant + "/-");
    out += std::string(index++ ? "," : "") + "\"" + jsonEscape(tenant) + "\":{\"workers\":" + std::to_string(entry.workers) +
        ",\"validWorkers\":" + std::to_string(entry.valid) + ",\"deleting\":" + (tenantDeleting(tenant) ? "true" : "false") +
        ",\"suspect\":" + (suspect ? "true" : "false") + ",\"quarantineShard\":\"" + runtime.quarantineShard(tenant) + "\"" +
        ",\"workerLimits\":[";
    for (size_t i = 0; i < entry.limits.size(); ++i) out += (i ? "," : "") + entry.limits[i];
    out += "]}";
  }
  return out + "}}";
}

void ServerCore::managementRefused(const char* listener, kj::HttpMethod method, kj::StringPtr url, const std::string& kind) {
  ++managementUnauthorized[kind];
  std::string path = url.cStr();
  if (auto query = path.find('?'); query != std::string::npos) path.resize(query);
  if (path.size() > 200) path.resize(200);
  std::cout << "[management] {\"nodeId\":\"" << jsonEscape(serverConfig.serverId) << "\",\"event\":\"unauthorized\",\"listener\":\""
            << listener << "\",\"method\":\"" << kj::str(method).cStr() << "\",\"path\":\"" << jsonEscape(path)
            << "\",\"authorization\":\"" << kind << "\",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
}

std::string ServerCore::jsRpcJson() const {
  std::ostringstream out;
  out << "{\"sessions\":" << rpcSessions << ",\"calls\":" << rpcCalls
      << ",\"durableObjectSessions\":" << rpcDurableSessions << ",\"durableObjectCalls\":" << rpcDurableCalls
      << ",\"proxiedCapabilities\":" << rpcProxied << ",\"heldCapabilities\":" << rpcHeld
      << ",\"failures\":{";
  size_t index = 0;
  for (const auto& [code, count] : rpcFailures) {
    if (index++) out << ',';
    out << '"' << jsonEscape(code) << "\":" << count;
  }
  out << "}}";
  return out.str();
}

std::string ServerCore::summaryFingerprint() const {
  std::ostringstream out;
  out << serverBinarySha256 << '|';
  if (tenantCatalog) {
    // A cold writer advance and an outstanding refresh both matter,
    // even when neither changed a single loaded Worker.
    auto deployment = tenantCatalog->memberDeployment(0);
    out << "catalog:" << (deployment ? coworkerd::deploymentSha256(*deployment) : "stopped");
  } else {
    const auto& ds = desiredState.state();
    out << ds.revision() << ':' << ds.generation() << ':' << ds.workers().size() << ':'
        << ds.validCount() << ':' << ds.invalidWorkerCount() << ':' << ds.routes().size() << ':'
        << ds.effectiveRouteCount() << ':' << (desiredState.watchConnected() ? 1 : 0);
  }
  out << '|' << (drain.draining ? 1 : 0) << ':' << drain.phase << '|' << runtime.summaryFingerprint();
  return out.str();
}

kj::Promise<coworkerd::BuiltNodeSummary> ServerCore::buildNodeSummary() const {
  auto proc = co_await runtime.summarySnapshot();
  const auto& mv = membership.view();
  std::string fp = summaryFingerprint();
  std::ostringstream body;
  body << "{\"nodeId\":\"" << jsonEscape(serverConfig.serverId)
       << "\",\"epoch\":" << mv.epoch
       << ",\"instance\":\"" << jsonEscape(mv.instance)
       << "\",\"version\":" << versionJson()
       << ",\"storage\":{\"appliedTenantsRevision\":"
       << (tenantCatalog ? "null" : "\"" + std::to_string(desiredState.state().revision()) + "\"") << "}"
       << ",\"server\":{\"binarySha256\":\"" << serverBinarySha256
       << "\",\"pid\":" << ::getpid()
       << ",\"startedAtUnixMs\":" << serverStartedAtUnixMs << "}"
       << ",\"drain\":{\"draining\":" << (drain.draining ? "true" : "false")
       << ",\"phase\":\"" << jsonEscape(drain.phase) << "\"}"
       << ",\"deployment\":";
  // Keep the legacy empty object for mixed-version /v1 readers.
  std::string tail = ",\"processes\":" + proc.processesJson + ",\"configuration\":" + proc.configurationJson +
      ",\"sandbox\":" + proc.sandboxJson + ",\"rotation\":{}}";
  if (tenantCatalog) {
    auto deployment = tenantCatalog->memberDeployment(body.view().size() + tail.size());
    KJ_REQUIRE(deployment.has_value(), "node summary cannot report catalog progress");
    body << *deployment;
  } else {
    const auto& ds = desiredState.state();
    body << "{\"revision\":\"" << ds.revision()
         << "\",\"generation\":" << ds.generation()
         << ",\"workerCount\":" << ds.workers().size()
         << ",\"validWorkerCount\":" << ds.validCount()
         << ",\"invalidWorkerCount\":" << ds.invalidWorkerCount()
         << ",\"routeCount\":" << ds.routes().size()
         << ",\"effectiveRouteCount\":" << ds.effectiveRouteCount()
         << ",\"watchConnected\":" << (desiredState.watchConnected() ? "true" : "false") << "}";
  }
  body << tail;
  KJ_REQUIRE(body.view().size() <= coworkerd::NODE_SUMMARY_MAX_BYTES, "node summary exceeds size limit");
  co_return coworkerd::BuiltNodeSummary{std::move(fp), std::move(body).str()};
}

std::string ServerCore::drainJson() const {
  const auto& r = drain;
  std::ostringstream out;
  out << std::setprecision(17) << "{\"draining\":" << (r.draining ? "true" : "false") << ",\"phase\":\"" << r.phase
      << "\",\"trigger\":\"" << jsonEscape(r.trigger) << "\",\"timeoutMs\":" << serverConfig.drainTimeoutMs
      << ",\"startedAtUnixMs\":" << r.startedAtUnixMs << ",\"announce\":{\"status\":\"" << jsonEscape(membership.view().drainAnnounce)
      << "\",\"announcedAtUnixMs\":" << membership.view().drainAnnouncedAtUnixMs << ",\"attempts\":" << membership.view().drainAnnounceAttempts
      << "},\"outcome\":\"" << r.outcome << "\",\"drainedAtUnixMs\":" << r.drainedAtUnixMs
      << ",\"inFlightAtStart\":" << r.inFlightAtStart << ",\"inFlightNow\":" << inFlightJson(r.progress)
      << ",\"inFlightAtDeadline\":" << r.inFlightAtDeadline << ",\"killedCalls\":" << r.killedCalls
      << ",\"killedContexts\":" << r.killedContexts << ",\"killedProcesses\":" << r.killedProcesses
      << ",\"cutIngress\":" << cutIngressCount() << ",\"webSockets\":{\"ingress\":" << r.webSocketsIngress
      << ",\"execution\":" << r.webSocketsExecution << ",\"toldToGoAway\":" << r.webSocketsToldToGoAway << "},\"durableObjects\":"
      << r.durableObjects << ",\"refused\":{";
  size_t n = 0;
  for (const auto& [source, count] : r.refused) out << (n++ ? "," : "") << "\"" << source << "\":" << count;
  out << "},\"processesClosedAtUnixMs\":" << r.processesClosedAtUnixMs << ",\"close\":" << r.close << ",\"usage\":" << r.usage
      << ",\"revokeStatus\":\"" << jsonEscape(membership.view().revokeStatus) << "\",\"revokedAtUnixMs\":" << membership.view().revokedAtUnixMs
      << ",\"exitAtUnixMs\":" << r.exitAtUnixMs << ",\"exitCode\":" << r.exitCode
      << ",\"deployment\":{\"revisionAtStart\":" << (tenantCatalog ? "null" : std::to_string(r.deploymentRevisionAtStart))
      << ",\"generationAtStart\":" << r.deploymentGenerationAtStart
      << ",\"revisionNow\":" << (tenantCatalog ? "null" : std::to_string(desiredState.state().revision()))
      << ",\"generationNow\":" << deploymentGeneration() << "}"
      << ",\"emergency\":";
  if (r.emergency.empty()) out << "null";
  else out << "{\"trigger\":\"" << jsonEscape(r.emergency) << "\",\"atUnixMs\":" << r.emergencyAtUnixMs
           << ",\"inFlight\":" << r.inFlightAtEmergency << ",\"killedCalls\":" << r.emergencyKilledCalls
           << ",\"killedContexts\":" << r.emergencyKilledContexts << ",\"killedProcesses\":" << r.emergencyKilledProcesses << "}";
  out << ",\"steps\":[";
  for (size_t i = 0; i < r.steps.size(); ++i)
    out << (i ? "," : "") << "{\"step\":\"" << r.steps[i].step << "\",\"atUnixMs\":" << r.steps[i].atUnixMs << "}";
  out << "]}";
  return out.str();
}

std::string ServerCore::debugPlacement(const std::vector<std::string>& workers) const {
  std::ostringstream out; out << "[";
  size_t n = 0;
  for (const auto& worker : workers) {
    auto order = candidates(worker);
    if (n++) out << ',';
    out << "{\"workerId\":\"" << jsonEscape(worker) << "\",\"home\":\""
        << (order.empty() ? "" : order.front()) << "\",\"candidates\":[";
    for (size_t i = 0; i < order.size(); ++i) { if (i) out << ','; out << "\"" << order[i] << "\""; }
    out << "]}";
  }
  out << "]"; return out.str();
}

std::string ServerCore::placementJson() const {
  std::ostringstream out; out << std::setprecision(17) << "{\"inFlight\":{\"roots\":" << admissionCredits.roots()
      << ",\"nested\":" << admissionCredits.nested() << ",\"total\":" << admissionCredits.total()
      << "},\"active\":{\"roots\":" << admissionCredits.activeRoots()
      << ",\"nested\":" << admissionCredits.activeNested()
      << "}"
      << ",\"p\":" << serverConfig.homeProbability
      << ",\"idleMs\":" << serverConfig.idleMs << ",\"hotVersions\":[";
  size_t n = 0;
  for (const auto& [hash, last] : lastExecution) {
    // File deployments filter out removed versions. Catalog deployments
    // have no global version list. Report recent use in the eligible pool.
    if (!catalogIngress() && !desiredState.byHash(hash)) continue;
    if (!runtime.hot(last.workerId, hash, serverConfig.idleMs)) continue;
    if (n++) out << ',';
    out << "{\"definitionHash\":\"" << hash << "\",\"lastExecutionMonotonicMs\":" << last.when << "}";
  }
  out << "],\"hotVersionCount\":" << n << ",\"lastExecutionSize\":" << lastExecution.size();
  auto counts = [&out](const char* key, const auto& values) {
    out << ",\"" << key << "\":{"; size_t n = 0;
    // Keys are codes, decisions and refusal reasons; a reason may hold any text (a load failure's).
    for (const auto& [k, v] : values) { if (n++) out << ','; out << "\"" << jsonEscape(k) << "\":" << v; }
    out << "}";
  };
  counts("decisions", placementDecisions); counts("reroutes", placementReroutes); counts("rejections", placementRejections); counts("rejectionsByReason", placementRejectionReasons);
  out << ",\"ingressPlacement\":" << (serverConfig.ingressPlacement ? "true" : "false")
      << ",\"proxyingIngress\":" << proxyingIngress
      << ",\"observability\":" << countersJson()
      << ",\"coldStarts\":{";
  size_t coldIndex = 0;
  for (const auto& [key, count] : coldStarts) {
    if (coldIndex++) out << ',';
    out << "\"" << jsonEscape(key) << "\":" << count;
  }
  out << "},\"decisionsByKind\":{";
  size_t kindIndex = 0;
  for (const auto& [kind, decisions] : decisionsByKind) {
    if (kindIndex++) out << ',';
    out << "\"" << kind << "\":{"; size_t decisionIndex = 0;
    for (const auto& [name, count] : decisions) {
      if (decisionIndex++) out << ',';
      out << "\"" << name << "\":" << count;
    }
    out << '}';
  }
  out << '}';
  out << ",\"decisionMicros\":[";
  for (size_t i = 0; i < decisionTimes.size(); ++i) { if (i) out << ','; out << decisionTimes[i]; }
  out << "]}"; return out.str();
}

kj::Promise<std::string> ServerCore::sourceJson(
    const std::string& workerId,
    const std::string& versionId,
    const std::string& expectedHash,
    const std::string& invocationId, const std::string& processId,
    const std::string& generation, const std::string& definitionHash) {
  if (workerId.ends_with(coworkerd::PLATFORM_WORKER_SUFFIX) ||
      coworkerd::workerNameOf(workerId) == coworkerd::DATABASE_WORKER_NAME) {
    const auto* found = leases.find(invocationId);
    const VersionPin requested{workerId, versionId, expectedHash, definitionHash};
    KJ_REQUIRE(found && found->platformSource && found->executionSource, "platform source requires an admitted event");
    const auto& owner = *found->executionSource;
    KJ_REQUIRE(owner.worker == workerId && owner.version == versionId && owner.processId == processId &&
        std::to_string(owner.processGeneration) == generation, "platform source authority mismatch");
    // The admitted definition checks the version and both hashes, including
    // when two platform definitions use the same release name.
    auto source = found->platformSource->sourceJson(requested);
    ++sourceFetches;
    co_return source;
  }
  KJ_REQUIRE(coworkerd::workerFullName(workerId), "invalid source workerId");
  KJ_REQUIRE(safeName(versionId), "invalid source versionId");
  KJ_REQUIRE(validSha256(expectedHash), "invalid source contentHash");
  auto coldStart = [&](const std::string& observed) {
    const auto key = processId + ":" + generation + ":" + definitionHash;
    if (coldStarts.emplace(key, 1).second) {
      for (auto& execution : executions) if (execution->invocationId == observed) {
        if (execution.use_count() != 1) execution = std::make_shared<ExecutionRecord>(*execution);
        execution->coldStart = true;
      }
      std::cout << "[cold-start] {\"nodeId\":\"" << serverConfig.serverId << "\",\"processId\":\""
                << processId << "\",\"processGeneration\":" << generation << ",\"invocationId\":\"" << observed
                << "\",\"target\":\"" << workerId << "@" << versionId << "\",\"definitionHash\":\"" << definitionHash
                << "\",\"observedAtUnixMs\":" << wallTimeMsForTest() << "}" << std::endl;
    }
  };
  if (workerLoads) {
    const VersionPin requested{workerId, versionId, expectedHash, definitionHash};
    auto reply = workerLoads->fetch(invocationId, requested, processId, generation, monotonicTimeMs());
    auto body = co_await reply.source->sourceJson(requested, monotonicTimeMs() + 30000);
    coldStart(reply.invocationId);
    ++sourceFetches;
    co_return body;
  }
  // Identity is the definition hash; the label alone may name several.
  auto version = exact(workerId + "@" + versionId, validSha256(definitionHash) ? definitionHash : std::string());
  KJ_REQUIRE(version->contentHash == expectedHash, "source contentHash mismatch");
  if (!invocationId.empty()) {
    KJ_REQUIRE(safeName(invocationId) && safeName(processId) && validSha256(definitionHash) &&
        version->definitionHash == definitionHash, "invalid loader observation");
    coldStart(invocationId);
  }
  auto source = co_await desiredState.source(*version);
  ++sourceFetches;
  std::ostringstream output;
  output << "{\"workerId\":\"" << jsonEscape(version->workerId)
         << "\",\"versionId\":\"" << jsonEscape(version->versionId)
         << "\",\"contentHash\":\"" << jsonEscape(version->contentHash)
         << "\",\"source\":\"" << jsonEscape(source) << "\"}";
  co_return output.str();
}

kj::Promise<std::string> ServerCore::stateJson(std::string peerConnectionsJson, std::string avoidanceJson,
    std::string peerConnectBudgetJson) {
  while (buildingState) co_await timer.afterDelay(1 * kj::MILLISECONDS);
  buildingState = true;
  const auto release = kj::defer([this]() { buildingState = false; });
  const auto started = coworkerd::eventLoopTrace::trace ? coworkerd::eventLoopTrace::clockNs(CLOCK_MONOTONIC) : 0;
  coworkerd::eventLoopTrace::Span expiry(coworkerd::eventLoopTrace::STATE_EXPIRY);
  expireForState();
  expiry.finish();
  coworkerd::eventLoopTrace::Span snapshot(coworkerd::eventLoopTrace::STATE_SNAPSHOT);
  std::set<const VersionPins*> pinTables;
  size_t pinReferences = 0;
  std::vector<std::pair<std::string, InvocationLeaseState>> stateLeases;
  stateLeases.reserve(leases.records().size());
  for (const auto& [id, lease] : leases.records()) {
    // Sample a shared account's published position before copying its row.
    // A closing socket is handled by the terminal path outside this traversal.
    if (lease.held) {
      if (auto source = lease.socketReports.lock(); source && source->sharedProgress() &&
          source->publishedThrough() > lease.socketMessageSequence && !source->publishedEnd()) {
        recordSocketMessage(id, lease.generation, source->publishedFrame(), true);
      }
    }
    pinTables.insert(lease.pins.get());
    pinReferences += lease.pins->size();
    stateLeases.emplace_back(id, lease);
  }
  // The two bounded histories share their immutable records with the response. A later execution update
  // replaces its record while a response holds this snapshot.
  const auto stateDebits = debits;
  const auto stateExecutions = executions;
  // Native replies can settle while stateJson yields between slices.
  std::vector<coworkerd::NativeInvocationOutcomes> stateNativeOutcomes;
  stateNativeOutcomes.reserve(stateExecutions.size());
  for (const auto& execution: stateExecutions) stateNativeOutcomes.push_back(*execution->nativeOutcomes);
  const auto capturedDropped = droppedExecutions;
  const auto capturedUnix = wallTimeMsForTest();
  const auto capturedMonotonic = monotonicTimeMs();
  snapshot.finish(stateLeases.size()+stateDebits.size()+stateExecutions.size());
  std::ostringstream output;
  output << std::setprecision(17);
  output << "{\"nodeId\":\"" << jsonEscape(serverConfig.serverId)
         << "\",\"peerListenAddress\":\""
         << jsonEscape(serverConfig.peerListenAddress)
         << "\",\"membership\":" << membership.view().json()
         << ",\"server\":" << serverJson() << ",\"version\":" << versionJson()
         << ",\"launch\":" << launch << ",\"configuration\":" << configuration << ",\"management\":" << managementJson()
         << ",\"drain\":" << drainJson()
         << ",\"tenants\":" << tenantsJson()
         << ",\"usage\":" << usageJson();
  if (httpAdmission) {
    output << ",\"residentHttp\":{\"limit\":" << httpAdmission->limit
           << ",\"inFlight\":" << httpAdmission->running.load()
           << ",\"registrations\":" << httpAdmission->registrations.load()
           << ",\"sent\":" << httpAdmission->attempted.load()
           << ",\"responses\":" << httpAdmission->responses.load()
           << ",\"rejected\":" << httpAdmission->rejected.load()
           << ",\"failed\":" << httpAdmission->failures.load()
           << ",\"unconfirmed\":" << httpUnconfirmed << ",\"refused\":" << httpRefused
           << ",\"starts\":" << httpStarts << ",\"cpuNs\":" << httpCpuNs << ",\"sessions\":[";
    bool first = true;
    for (const auto& item: reports) {
      if (!first) output << ',';
      first = false;
      output << "{\"worker\":\"" << jsonEscape(item->worker)
             << "\",\"process\":\"" << jsonEscape(item->process)
             << "\",\"generation\":" << item->generation << ",\"resident\":" << item->resident
             << ",\"starts\":" << item->collected << ",\"cpuNs\":" << item->chargedCpu
             << ",\"ready\":" << (item->available.load() ? "true" : "false") << "}";
    }
    output << "]}";
  }
  co_await timer.afterDelay(1 * kj::MICROSECONDS);
  auto processes = co_await runtime.stateJson(serverConfig.idleMs, timer);
  output << ",\"processes\":" << processes;
  co_await timer.afterDelay(1 * kj::MICROSECONDS);
  auto memorySection = co_await memoryStateJson();
  output << ",\"memory\":" << memorySection;
  co_await timer.afterDelay(1 * kj::MICROSECONDS);
  coworkerd::eventLoopTrace::Span coreFields(coworkerd::eventLoopTrace::STATE_CORE_FIELDS);
  output << ",\"logging\":" << coworkerd::AsyncLog::stateJson()
         << ",\"cpuLimitMs\":" << runtime.cpuLimitMs()
         << ",\"memoryLimitMiB\":" << runtime.memoryLimitMiB()
         << ",\"bundles\":" << desiredState.bundlesJson()
         << ",\"preparationMemory\":{\"computations\":" << preparationByteComputations
         << ",\"entries\":" << preparationBytes.size() << ",\"pending\":" << preparationByteFlights.size() << '}'
         << ",\"deployment\":";
  if (tenantCatalog) {
    auto deployment = tenantCatalog->deploymentStatus(true);
    output << deployment.json << ",\"generation\":" << deployment.generation;
  } else {
    output << desiredState.json() << ",\"generation\":" << desiredState.state().generation();
  }
  output << ",\"routeRejections\":" << routeRejectionsJson()
         << ",\"jsRpc\":" << jsRpcJson()
         << ",\"assets\":" << assetStats.json()
         << ",\"maxExecutionRecords\":" << MAX_EXECUTION_RECORDS
         << ",\"droppedExecutions\":" << capturedDropped
         << ",\"leaseCount\":" << stateLeases.size()
         << ",\"leaseVersionPinTables\":" << pinTables.size()
         << ",\"leaseVersionPinReferences\":" << pinReferences
         << ",\"remoteInvocationObjectBytes\":" << remoteInvocationBytes
         << ",\"remoteInvocationPinCount\":" << remoteInvocationPinCount
         << ",\"nextChildSequencesSize\":" << nextChildSequencesSize
         << ",\"leaseMode\":\"" << (leaseConfig.naive() ? "naive" : "correct") << "\""
         << ",\"leaseTtlMs\":" << leaseConfig.ttlMs
         << ",\"clockOffsetMsForTest\":" << serverConfig.clockOffsetMsForTest
         << ",\"serverNowUnixMs\":" << capturedUnix
         << ",\"serverNowMonotonicMs\":" << capturedMonotonic
         << ",\"expiredLeases\":" << expiredLeases
         << ",\"expiredLeaseRejections\":" << expiredLeaseRejections
         << ",\"renewedLeases\":" << renewedLeases
         << ",\"leaseReaperIntervalMs\":" << LEASE_REAPER_INTERVAL_MS
         << ",\"leaseReaperRuns\":" << leaseReaperRuns
         << ",\"defaultSubrequests\":" << leaseConfig.defaultSubrequests
         << ",\"budgetRejections\":" << budgetRejections
         << ",\"orderRejections\":" << orderRejections
         << ",\"forwardedInvocations\":" << forwardedInvocations
         << ",\"httpForwarder\":{\"direct\":" << directHttpRequests
         << ",\"bridge\":" << bridgedHttpRequests << "}"
         << ",\"peerUnavailableRejections\":" << peerUnavailableRejections
         << ",\"placement\":" << [&]() { auto value = placementJson(); value.pop_back(); return value + ",\"avoidance\":" + avoidanceJson + "}"; }()
         << ",\"peerConnections\":" << peerConnectionsJson
         << ",\"forwardingPeerConnections\":" << (forwardingPeerConnections ? forwardingPeerConnections() : "{}")
         << ",\"peerConnectBudget\":" << peerConnectBudgetJson
         << ",\"versionUnavailableRejections\":" << versionUnavailableRejections
         << ",\"versionUnavailableByReason\":{\"definitionUnknown\":" << versionUnknownRejections
         << ",\"definitionInconsistent\":" << versionInconsistentRejections
         << ",\"codeUnavailable\":" << versionCodeRejections << "}"
         << ",\"versionPinMismatchRejections\":" << versionPinMismatchRejections
         << ",\"secretUnavailableRejections\":" << secretUnavailableRejections
         << ",\"secretDictionaryRefusals\":" << secretDictionaryRefusals
         << ",\"secretDictionary\":" << secretDictionary.json(monotonicTimeMs())
         << ",\"placementHopRejections\":" << placementHopRejections
         << ",\"receivedPeerInvocations\":" << receivedPeerInvocations
         << ",\"lastRejection\":\"" << jsonEscape(cleanReason(lastRejection)) << "\""
         << ",\"sourceFetches\":" << sourceFetches
         << ",\"trialLoads\":" << trialLoads << ",\"trialFailures\":" << [&] {
              std::string out = "{";
              for (const auto& [category, count] : trialFailures) {
                if (out.size() > 1) out += ',';
                out += "\"" + jsonEscape(category) + "\":" + std::to_string(count);
              }
              return out + '}';
            }()
         << ",\"trialProbes\":" << trialProbes << ",\"trialColdLoads\":" << trialColdLoads << ",\"recentTrials\":[" << [&] {
              std::string out;
              for (const auto& record : recentTrials) { if (!out.empty()) out += ','; out += record; }
              return out;
            }() << ']'
         << ",\"loadCheck\":{\"enabled\":" << (serverConfig.loadCheck ? "true" : "false") << ",\"freshMs\":" << loadCheckFreshMs()
         << ",\"checks\":" << loadChecks << ",\"coldLoads\":" << loadCheckColdLoads << ",\"confirmed\":" << loadConfirmed.size() << "}"
         << ",\"loadFailures\":" << countsJson(loadFailures) << ",\"loadFailureDetails\":" << countsJson(loadFailureDetails)
         << ",\"loadFailureReroutes\":" << loadFailureReroutes << ",\"lateBackendFailures\":" << lateBackendFailures
         << ",\"ingressPlacement\":" << (serverConfig.ingressPlacement ? "true" : "false")
         << ",\"proxyingIngress\":" << proxyingIngress
         << ",\"leases\":[";
  coreFields.finish(static_cast<uint64_t>(output.tellp()));
  co_await timer.afterDelay(1 * kj::MICROSECONDS);
  constexpr size_t RECORD_SLICE = 32;
  for (size_t begin = 0; begin < stateLeases.size(); begin += RECORD_SLICE) {
    coworkerd::eventLoopTrace::Span span(coworkerd::eventLoopTrace::STATE_SLICE);
    for (size_t index = begin; index < std::min(stateLeases.size(), begin + RECORD_SLICE); ++index) {
      const auto& [invocationId, lease] = stateLeases[index];
      const auto remaining = lease.budget.balance();
      if (index > 0) output << ',';
      output << "{\"treeId\":\"" << jsonEscape(lease.treeId)
           << "\",\"invocationId\":\"" << jsonEscape(invocationId)
           << "\",\"subrequestLimit\":" << lease.budget.subrequestLimit
           << ",\"remainingSubrequests\":" << remaining.subrequests
           << ",\"remainingD1Queries\":" << remaining.d1
           << ",\"depth\":" << lease.depth
           << ",\"expiresAtMonotonicMs\":" << lease.expiresAtMonotonicMs << "}";
    }
    span.finish(1);
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
  }
  output << "],\"debits\":[";
  for (size_t begin = 0; begin < stateDebits.size(); begin += RECORD_SLICE) {
    coworkerd::eventLoopTrace::Span span(coworkerd::eventLoopTrace::STATE_SLICE);
    for (size_t index = begin; index < std::min(stateDebits.size(), begin + RECORD_SLICE); ++index) {
    if (index > 0) output << ',';
    const auto& record = *stateDebits[index];
    output << "{\"sequence\":" << record.sequence
           << ",\"treeId\":\"" << jsonEscape(record.treeId)
           << "\",\"parentInvocationId\":\""
           << jsonEscape(record.parentInvocationId)
           << "\",\"target\":\"" << jsonEscape(record.target)
           << "\",\"targetNodeId\":\""
           << jsonEscape(record.targetServerId)
           << "\",\"charged\":" << record.charged
           << ",\"remainingAfter\":" << record.remainingAfter
           << ",\"depth\":" << record.depth
           << ",\"expiresAtMonotonicMs\":" << record.expiresAtMonotonicMs << "}";
    }
    span.finish(2);
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
  }
  output << "],\"peerOrigins\":{";
  size_t originIndex = 0;
  for (const auto& [origin, count] : peerOrigins) {
    if (originIndex++ > 0) output << ',';
    output << "\"" << jsonEscape(origin) << "\":" << count;
  }
  output << "},\"executions\":[";
  using OpenRefusal = rpc::NativeExecutionRefusal;
  const auto openRefusals = capnp::Schema::from<OpenRefusal>().getEnumerants();
  for (size_t begin = 0; begin < stateExecutions.size(); begin += RECORD_SLICE) {
    coworkerd::eventLoopTrace::Span span(coworkerd::eventLoopTrace::STATE_SLICE);
    for (size_t index = begin; index < std::min(stateExecutions.size(), begin + RECORD_SLICE); ++index) {
    if (index > 0) output << ',';
    const auto& record = *stateExecutions[index];
    output << "{\"sequence\":" << record.sequence
           << ",\"processId\":\"" << record.processId << "\",\"processGeneration\":" << record.processGeneration
           << ",\"treeId\":\"" << jsonEscape(record.treeId)
           << "\",\"invocationId\":\"" << jsonEscape(record.invocationId)
           << "\",\"target\":\"" << jsonEscape(record.target)
           << "\",\"kind\":\"" << jsonEscape(record.kind)
           << "\",\"parentInvocationId\":\"" << jsonEscape(record.parentInvocationId)
           << "\",\"callSequence\":" << record.callSequence
           << ",\"orderSequence\":" << record.orderSequence
           << ",\"subrequestLimit\":" << record.subrequestLimit
           << ",\"depth\":" << record.depth
           << ",\"ingressNodeId\":\"" << jsonEscape(record.ingressServerId)
           << "\",\"coldStart\":" << (record.coldStart ? "true" : "false")
           << ",\"dispatched\":" << (record.dispatched ? "true" : "false")
           << ",\"expiresAtMonotonicMs\":" << record.expiresAtMonotonicMs;
    const auto& native = stateNativeOutcomes[index];
    if (native.openCount != 0) {
      output << ",\"openAttempts\":[";
      for (size_t i = 0; i < native.openCount; ++i) {
        if (i > 0) output << ',';
        const auto& attempt = native.opens[i];
        output << "{\"outcome\":\"" << nativeOpenOutcomeName(attempt.outcome) << '"';
        if (attempt.sequence != 0)
          output << ",\"nodeOwner\":" << attempt.nodeOwner
                 << ",\"owner\":" << attempt.owner << ",\"ownerIncarnation\":" << attempt.ownerIncarnation
                 << ",\"session\":" << attempt.session << ",\"sequence\":" << attempt.sequence
                 << ",\"reservedOpenBytes\":" << attempt.reservedOpenBytes;
        if (attempt.refusal != OpenRefusal::UNSPECIFIED)
          output << ",\"refusal\":\"" << openRefusals[static_cast<uint16_t>(attempt.refusal)].getProto().getName().cStr() << '"';
        output << '}';
      }
      output << ']';
      if (native.httpStatus != 0)
        output << ",\"httpStatus\":" << native.httpStatus
               << ",\"resultUncertain\":" << (native.resultUncertain ? "true" : "false");
    }
    output << '}';
    }
    span.finish(3);
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
  }
  output << "]";
  uint64_t index = 0;
  for (const auto& [name, section] : stateSections) {
    const auto partStart = coworkerd::eventLoopTrace::trace ? output.tellp() : std::streampos{};
    // The durable log answers in a later turn: its span holds whatever ran until then (STATE_JSON is its own).
    coworkerd::eventLoopTrace::Span partTrace(coworkerd::eventLoopTrace::STATE_SECTION_BASE + index++);
    const auto part = co_await section();
    output << ",\"" << name << "\":" << part;
    if (coworkerd::eventLoopTrace::trace) partTrace.finish(static_cast<uint64_t>(output.tellp() - partStart));
    co_await timer.afterDelay(1 * kj::MICROSECONDS);
  }
  output << "}";
  coworkerd::eventLoopTrace::Span flatten(coworkerd::eventLoopTrace::STATE_FLATTEN);
  auto result = output.str();
  flatten.finish(result.size());
  if (started) coworkerd::eventLoopTrace::record(coworkerd::eventLoopTrace::STATE_ASYNC, started,
      coworkerd::eventLoopTrace::clockNs(CLOCK_MONOTONIC), 0, result.size());
  co_return result;
}

kj::Promise<std::string> ServerCore::memoryStateJson() const {
  auto result = memory.json();
  if (daemonMemory) {
    auto section = co_await daemonMemory();
    result.pop_back(); result += ",\"daemon\":" + section + '}';
  }
  co_return result;
}

std::string ServerCore::retainedMemoryJson() const {
  coworkerd::MemoryContainers out;
  uint64_t logObjectBytes = 0, logEventBytes = 0;
  for (const auto& [key, value] : logObjects) logObjectBytes += key.size() + value.first.size();
  for (const auto& [key, value] : logEvents) logEventBytes += key.size();
  out.count("logObjects", logObjects.size(), logObjectBytes);  // Expire after ten quiet minutes, except live invocation leases.
  out.count("logEvents", logEvents.size(), logEventBytes);  // The same ten-minute quiet expiry; checked each second.
  out.count("counterEvents", counters.eventCount(), counters.eventKeyBytes());  // Only the last 60 seconds; reaped even when idle.
  out.count("executions", executions.size());  // Latest MAX_EXECUTION_RECORDS (1024) executions.
  out.count("debits", debits.size());  // Latest MAX_EXECUTION_RECORDS (1024) debits.
  out.count("decisionTimes", decisionTimes.size());  // Latest MAX_EXECUTION_RECORDS (1024) placement timings.
  out.count("recentTrials", recentTrials.size());  // Latest 32 trial records.
  out.count("leases", leases.records().size());  // Held connections, or unheld invocations until their lease deadline.
  out.count("leaseExpiries", leases.expiryCount());  // Only live deadlines, removed on renewal or early release.
  out.count("nextArrivalOrder", nextArrivalOrder.size());  // Naive-order mode only; retained for the daemon lifetime.
  out.count("loadConfirmed", loadConfirmed.size());  // Old process/version confirmations reaped every 50 reaper runs.
  out.count("objects", objects.size());  // Recent object activity; objectBegin prunes quiet, inactive entries after ten minutes.
  out.count("lastExecution", lastExecution.size());  // Process/version execution times expire after idleMs.
  out.count("counterTotals", counters.totals().size());  // One lifetime total per category/target/code, not per invocation.
  out.count("coldStarts", coldStarts.size());  // Lifetime totals per process/version identity.
  out.count("databaseVersions", databaseVersions.size());  // One synthetic database version per seen tenant.
  out.count("assetStats", assetStats.size());  // Lifetime counters per seen Worker identity.
  return out.json();
}

std::string ServerCore::countsJson(const std::map<std::string, uint64_t>& values) {
  std::string out = "{";
  for (const auto& [name, count] : values) {
    if (out.size() > 1) out += ',';
    out += "\"" + jsonEscape(name) + "\":" + std::to_string(count);
  }
  return out + '}';
}

std::string ServerCore::culpritOf(const std::string& invocationId) {
  auto text = runtime.culpritRecordsJson();
  capnp::MallocMessageBuilder message;
  auto json = message.initRoot<capnp::JsonValue>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(text.data(), text.size()), json);
  for (auto [list, kind] : {std::pair{"recentMemoryCrashes", "memory"}, std::pair{"recentKills", "cpu"},
      std::pair{"recentFatalExits", "fatal"}}) {
    auto entries = coworkerd::json::field(json, list);
    if (!entries.isArray()) continue;
    for (auto entry : entries.getArray()) {
      auto culprit = entry.isObject() ? coworkerd::json::field(entry, "culprit") : capnp::JsonValue::Reader();
      if (!culprit.isObject()) continue;
      auto id = coworkerd::json::field(culprit, "invocationId");
      if (id.isString() && id.getString() == invocationId.c_str()) return kind;
    }
  }
  return {};
}

}  // namespace
