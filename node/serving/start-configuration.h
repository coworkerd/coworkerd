#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/launch.h"

#include "cpu-capacity.h"
#include "config.h"
#include "native-resource-plan.h"
#include "object-store.h"
#include "process-pool.h"
#include "peer-session-budget.h"
#include "state/usage-retention.h"
#include "ingress-descriptors.h"
#include "shutdown-signals.h"

#include <kj/debug.h>

#include <algorithm>
#include <charconv>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <sys/resource.h>
#include <system_error>
#include <vector>

namespace {

// Budget the configured slots, other ingress traffic, and the open WebSockets together.
void applyNodeDescriptorLimit(ServerConfig& config, unsigned forwardingLoops, uint64_t listenerDescriptors) {
  const auto& pool = config.processPool;
  const auto nativeGenerations = uint64_t(pool.count) + pool.quarantineProcesses;
  const auto poolDescriptors = coworkerd::poolDescriptors(nativeGenerations, pool.durableProcesses);
  const auto listenerFixed = coworkerd::forwardingFixedDescriptors(forwardingLoops) + listenerDescriptors;
  rlimit limits;
  KJ_SYSCALL(getrlimit(RLIMIT_NOFILE, &limits));
  auto soft = limits.rlim_cur == RLIM_INFINITY ? UINT64_MAX : uint64_t(limits.rlim_cur);
  const auto hard = nodeHardDescriptorLimit(limits.rlim_max);
  soft = std::min(soft, hard);
  const uint64_t minimumOrdinaryDescriptors = pool.count + pool.quarantineProcesses;
  const auto plan = coworkerd::planIngressDescriptors(
      soft, hard, poolDescriptors + minimumOrdinaryDescriptors + listenerFixed, config.webSocketsPerNode);
  const auto fixedDescriptors = poolDescriptors + coworkerd::OTHER_INGRESS_DESCRIPTORS + listenerFixed;
  const auto minimum = fixedDescriptors + minimumOrdinaryDescriptors + coworkerd::DESCRIPTORS_PER_WEBSOCKET;
  KJ_REQUIRE(hard >= minimum, "insufficient host descriptor hard limit for a native session and ingress traffic",
      "required", minimum, "hard limit", hard);
  const auto desired = plan.softLimit;
  config.processPool.ordinaryNodeDescriptors = coworkerd::invocationSocketLimit(desired, fixedDescriptors);
  if (soft < desired) {
    limits.rlim_cur = static_cast<rlim_t>(desired);
    KJ_SYSCALL(setrlimit(RLIMIT_NOFILE, &limits), "cannot set node descriptor soft limit", desired);
  }
  config.webSocketAdmissionLimit = plan.webSockets;
  config.webSocketDescriptorLimit = plan.descriptorWebSockets;
  if (config.webSocketsPerNode > plan.webSockets) {
    std::cout << "[server] {\"event\":\"warning\",\"subject\":\"ingress-websocket-capacity\",\"requested\":" << config.webSocketsPerNode
              << ",\"effective\":" << plan.webSockets << ",\"hardDescriptorLimit\":" << hard
              << ",\"poolDescriptors\":" << poolDescriptors << '}' << std::endl;
  }
}

// The shortest text that reads back as the same double (0.05, not 0.050000000000000003).
std::string shortestNumber(double value) {
  char buffer[64];
  auto [end, error] = std::to_chars(buffer, buffer + sizeof(buffer), value);
  KJ_REQUIRE(error == std::errc(), "cannot format a number");
  return std::string(buffer, end);
}

// The configuration this Server runs with, after defaults and environment overrides, as one
// JSON object: printed at startup and shown by the state endpoint. Credentials and the token appear
// only as whether and where they are set.
std::string configurationJson(const Launch& launch, const ServerConfig& c, const LeaseConfig& lease) {
  auto q = [](const std::string& value) { return "\"" + jsonEscape(value) + "\""; };
  auto b = [](bool value) { return value ? "true" : "false"; };
  const auto& m = c.membership;
  const auto& d = c.desiredState;
  const auto retentionHours = m.backend == "objectStore"
      ? coworkerd::state::effectiveUsageRetentionHours(c.usage.retentionHours) : c.usage.retentionHours;
  const auto& o = d.objectStore;
  const auto& p = c.processPool;
  const std::string credentials = !c.storageCredentialsFile.empty() ? "file" : !o.accessKey.empty() ? "inline"
      : std::getenv("AWS_ACCESS_KEY_ID") ? "environment" : "none";
  std::ostringstream out;
  out << std::setprecision(17) << "{\"nodeId\":" << q(c.serverId) << ",\"stackDirectory\":" << q(launch.stackDirectory.string())
      << ",\"threadedExecutable\":" << q(p.threadedExecutable)
      << ",\"listenAddress\":" << q(launch.listenAddress) << ",\"peerListenAddress\":" << q(c.peerListenAddress)
      << ",\"advertisedAddress\":" << q(m.advertisedAddress)
      << ",\"membership\":{\"backend\":" << q(m.backend) << ",\"ttlSeconds\":" << m.ttlSeconds
      << ",\"requestTimeoutMs\":" << m.requestTimeoutMs << ",\"startupTimeoutMs\":" << m.startupTimeoutMs << ",\"retryMs\":" << m.retryMs
      << (m.backend == "objectStore" ? ",\"heartbeatIntervalMs\":" + std::to_string(m.heartbeatIntervalMs) + ",\"listIntervalMs\":" +
          std::to_string(m.listIntervalMs) + ",\"livenessGraceMs\":" + std::to_string(m.livenessGraceMs) + ",\"clockSkewToleranceMs\":" +
          std::to_string(m.clockSkewToleranceMs) + ",\"createSettleMs\":" + std::to_string(m.createSettleMs) : std::string())
      << "},\"desiredState\":{\"backend\":" << q(d.backend) << ",\"endpoint\":" << q(d.endpoint)
      << ",\"codeDirectory\":" << q(d.codeDirectory.string()) << ",\"requestTimeoutMs\":" << d.requestTimeoutMs
      << ",\"startupTimeoutMs\":" << d.startupTimeoutMs << ",\"retryMs\":" << d.retryMs
      << ",\"tenantCacheMaxBytes\":" << d.tenantCacheMaxBytes << ",\"packageCacheMaxBytes\":" << d.packageCacheMaxBytes
      << ",\"manifestCacheMaxBytes\":" << d.manifestCacheMaxBytes
      << "},\"storage\":{\"backend\":" << q(o.backend) << ",\"directory\":" << q(o.directory.string()) << ",\"endpoint\":" << q(o.endpoint)
      << ",\"bucket\":" << q(o.bucket) << ",\"region\":" << q(o.region) << ",\"timeoutMs\":" << o.timeoutMs
      << ",\"credentials\":" << q(credentials) << ",\"credentialsFile\":" << q(c.storageCredentialsFile)
      << ",\"cacheDirectory\":" << q(d.cache.directory.string()) << ",\"cacheMaxBytes\":" << d.cache.maxBytes
      << ",\"prefetchConcurrency\":" << d.cache.prefetchConcurrency
      << "},\"hostCheck\":{\"intervalMs\":" << c.hostCheck.intervalMs << ",\"sampleMiB\":" << c.hostCheck.sampleMiB
      << "},\"processPool\":{\"count\":" << p.count << ",\"quarantineProcesses\":" << p.quarantineProcesses
      << ",\"inFlightLimit\":" << p.inFlightLimit
      << ",\"memoryPressure\":{\"stopExpansionPercent\":" << shortestNumber(p.memoryPressure.stopExpansionPercent)
      << ",\"stopOrdinaryPercent\":" << shortestNumber(p.memoryPressure.stopOrdinaryPercent)
      << ",\"stopObjectsPercent\":" << shortestNumber(p.memoryPressure.stopObjectsPercent) << "}"
      << ",\"threadedMemoryBytes\":" << p.threadedMemoryBytes
      << ",\"executionPoolBytes\":" << p.executionPoolBytes << ",\"probeIntervalMs\":" << p.probeIntervalMs
      << ",\"stuckTimeoutMs\":" << p.stuckTimeoutMs << ",\"restartBackoffMs\":" << p.restartBackoffMs << ",\"restartMaxMs\":" << p.restartMaxMs
      << ",\"watchdog\":" << b(p.watchdog) << ",\"idleEvictMs\":" << p.idleEvictMs
      << "},\"limits\":{\"cpuLimitMs\":" << p.cpuLimitMs << ",\"memoryLimitMiB\":" << p.memoryLimitMiB
      << "},\"sandbox\":{\"mode\":" << q(p.sandboxMode) << ",\"launcherPath\":" << q(p.launcherPath)
      << ",\"protectionKeys\":" << q(p.protectionKeys)
      << ",\"v8Sandbox\":" << (p.sandboxPlanJson.empty() ? std::string("null") : p.sandboxPlanJson)
      << ",\"syscalls\":{\"mode\":" << q(p.syscallsMode) << ",\"allowlistPath\":" << q(p.allowlistPath)
      << ",\"steady\":{\"mode\":" << q(p.steadySyscallsMode) << ",\"allowlistPath\":" << q(p.steadyAllowlistPath) << "}}"
      << "},\"placement\":{\"ingressPlacement\":" << b(c.ingressPlacement)
      << ",\"subcalls\":" << q(c.subcalls)
      << ",\"idleMs\":" << c.idleMs << ",\"homeProbability\":" << shortestNumber(c.homeProbability) << ",\"avoidMaxMs\":" << c.avoidMaxMs
      << ",\"rejectionAvoidMs\":" << c.rejectionAvoidMs << ",\"connectBackoffMs\":" << c.connectBackoffMs
      << ",\"initialPlacementHops\":" << unsigned(c.initialPlacementHops) << ",\"peerTimeoutMs\":" << c.peerTimeoutMs
      << ",\"staticPeers\":" << c.peers.size() << ",\"staticPlacements\":" << c.placements.size()
      << "},\"memoryBudget\":{\"budgetBytes\":" << c.memoryBudgetBytes
      << "},\"suspects\":{\"baseMs\":" << c.suspectBaseMs << ",\"maxMs\":" << c.suspectMaxMs
      << ",\"probation\":" << b(c.suspectProbation)
      << "},\"drainTimeoutMs\":" << c.drainTimeoutMs << ",\"loadCheck\":" << b(c.loadCheck)
      << ",\"ingress\":{\"webSocketsPerNode\":" << c.webSocketAdmissionLimit
      << ",\"tcpKeepalive\":{\"idleSeconds\":" << c.ingressKeepalive.idleSeconds
      << ",\"intervalSeconds\":" << c.ingressKeepalive.intervalSeconds << ",\"probes\":" << c.ingressKeepalive.probes << "}}"
      << ",\"durableObjects\":{\"processes\":" << c.processPool.durableProcesses
      << ",\"socketFrameBytesPerNode\":" << c.durableSocketFrameBytesPerNode << "}"
      << ",\"lease\":{\"mode\":" << q(lease.naive() ? "naive" : "correct") << ",\"ttlMs\":" << lease.ttlMs
      << ",\"defaultSubrequests\":" << lease.defaultSubrequests
      << "},\"logs\":{\"tenantBufferBytes\":" << c.logs.tenantBufferBytes << ",\"totalBufferBytes\":" << c.logs.totalBufferBytes
      << ",\"linesPerSecond\":" << c.logs.linesPerSecond << ",\"maxLineBytes\":" << c.logs.maxLineBytes
      << ",\"workerdLogMaxBytes\":" << c.logs.sinkMaxBytes << ",\"workerdLogFiles\":" << c.logs.sinkFiles
      << "},\"usage\":{\"flushIntervalMs\":" << c.usage.flushIntervalMs << ",\"retentionHours\":" << retentionHours
      << ",\"sampleIntervalMs\":" << c.usage.sampleIntervalMs
      << "},\"management\":{\"token\":" << q(c.managementToken.empty() ? "unset" : "set")
      << "},\"egress\":{\"mode\":" << q(c.egress.mode) << ",\"defaultPolicy\":" << q(c.egress.defaultPolicy) << ",\"publicPorts\":["
      << [&] { std::string out; for (auto port : c.egress.publicPorts) out += (out.empty() ? "" : ",") + std::to_string(port); return out; }()
      << "],\"timeoutMs\":" << c.egress.timeoutMs << ",\"concurrency\":" << c.egress.concurrency
      << ",\"requestsPerSecond\":" << c.egress.requestsPerSecond << ",\"dnsCacheMs\":" << c.egress.dnsCacheMs
      << ",\"caFile\":" << q(c.egress.caFile) << ",\"systemTrustStore\":" << b(c.egress.systemTrustStore)
      << ",\"clusterAddresses\":" << c.egress.clusterAddresses.size()
      << ",\"tcpPublicPorts\":" << q(coworkerd::portListText(c.egress.tcpPublicPorts))
      << ",\"tcpPrivatePorts\":" << q(coworkerd::portListText(c.egress.tcpPrivatePorts))
      << ",\"tcpIdleMs\":" << c.egress.tcpIdleMs << ",\"tcpConcurrency\":" << c.egress.tcpConcurrency
      << ",\"tcpConnectsPerSecond\":" << c.egress.tcpConnectsPerSecond
      << "},\"peerAuth\":{\"keyFile\":" << q(c.peerAuth.keyFile) << ",\"windowMs\":" << c.peerAuth.windowMs
      << "},\"forTest\":{\"clockOffsetMs\":" << c.clockOffsetMsForTest << ",\"disableAlreadyPlaced\":" << b(c.disableAlreadyPlacedForTest)
      << ",\"versionResolution\":" << q(d.versionResolutionForTest) << ",\"deploymentApplyDelayMs\":" << d.deploymentApplyDelayMsForTest
      << ",\"drainAnnounceDelayMs\":" << c.drainAnnounceDelayMsForTest << "}}";
  return out.str();
}

// SIGTERM and SIGINT (main() sets this before run()).
coworkerd::ShutdownSignals* shutdownSignals = nullptr;

const std::string& fillDefaultPeerListenAddress(ServerConfig& config) {
  if (config.peerListenAddress.empty()) config.peerListenAddress = "127.0.0.1:0";
  return config.peerListenAddress;
}

constexpr auto NODE_FORWARDING_LOOPS_OVERRIDE = "COWORKERD_FORWARDING_LOOPS_FOR_TEST";

unsigned nodeForwardingLoopCount() {
  const auto configured = environmentUnsigned(
      NODE_FORWARDING_LOOPS_OVERRIDE, UINT64_MAX, coworkerd::MAX_NODE_FORWARDING_LOOPS);
  KJ_REQUIRE(configured != 0, "at least one forwarding loop is required", NODE_FORWARDING_LOOPS_OVERRIDE);
  if (configured != UINT64_MAX) return configured;
  return std::min(coworkerd::availableProcessCpus(), coworkerd::MAX_NODE_FORWARDING_LOOPS);
}

}  // namespace
