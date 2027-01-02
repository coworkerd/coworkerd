#pragma once

// A part of main.c++. Its names are in an anonymous namespace: only main.c++ and the other parts include it.

#include "serving/shared-types.h"
#include "serving/launch.h"
#include "serving/start-configuration.h"

#include "forwarding-loop.h"
#include "config.h"
#include "object-state.h"
#include "object-store.h"
#include "state/keys.h"
#include "state/node-bucket.h"
#include "process-pool.h"
#include "egress.h"
#include "peer-auth.h"
#include "tenancy.h"
#include "tenant-manifest.h"
#include "root-objects.h"
#include "state/bucket-marker.h"
#include "suspects.h"

#include <kj/async-io.h>
#include <kj/compat/http.h>
#include <kj/debug.h>
#include <kj/exception.h>

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

// `coworkerd check --config FILE`: the node's self-check, against the configuration `coworkerd --config FILE`
// starts with -- the configuration itself, the object store (with this node's identity), the
// desired state there (the cluster's marker, the secrets key) and the sandbox's prerequisites: the process pool's startup check, which runs the
// launcher's --check when the sandbox is on (it prints its own [sandbox] line). One [check] line per check, then the
// result. Only the membership probe writes to the bucket. The startup check runs in a
// temporary directory, not in the node's stack. `coworkerd check storage ENDPOINT BUCKET` is the object store's own
// self-check.
int runSelfCheck(const std::vector<std::string>& args) {
  const std::vector<std::string> options(args.begin() + 1, args.end());
  KJ_REQUIRE(!options.empty() && (options[0] == "--config" || options[0].starts_with("--config=")),
      "usage: coworkerd check --config FILE, coworkerd check storage ENDPOINT BUCKET, or coworkerd check host [MiB]");
  bool ok = true;
  auto report = [&ok](const std::string& check, bool passed, const std::string& fields) {
    ok = ok && passed;
    std::cout << "[check] {\"check\":\"" << check << "\",\"ok\":" << (passed ? "true" : "false") << fields << "}" << std::endl;
  };
  std::optional<Launch> launch;
  auto io = kj::setupAsyncIo();
  try {
    launch = serveLaunch(options, false);
    const auto forwardingCount = nodeForwardingLoopCount();
    coworkerd::NodeListenPlan listeners(io, launch->listenAddress, fillDefaultPeerListenAddress(launch->config));
    applyProcessPoolEnvironment(launch->config);
    applyNodeDescriptorLimit(launch->config, forwardingCount, listeners.extraDescriptors(forwardingCount));
    report("configuration", true, ",\"configFile\":\"" + jsonEscape(launch->configFile.string()) + "\",\"nodeId\":\"" +
        jsonEscape(launch->config.serverId) + "\",\"webSocketsPerNode\":" + std::to_string(launch->config.webSocketAdmissionLimit));
  } catch (const kj::Exception& error) {
    report("configuration", false, ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    std::cout << "[check] {\"event\":\"result\",\"ok\":false}" << std::endl;
    return 1;
  }
  auto& c = launch->config;
  auto& timer = io.provider->getTimer();
  auto headerTable = kj::HttpHeaderTable::Builder().build();
  // The management token (management.token, else COWORKERD_MANAGEMENT_TOKEN): without one the node does not start,
  // unless management.allowWithoutToken says it may (development).
  {
    std::string token = c.managementToken, source = token.empty() ? "unset" : "config";
    std::string problem;
    if (const char* value = std::getenv("COWORKERD_MANAGEMENT_TOKEN"); value != nullptr && *value) {
      token = value;
      source = "environment";
      try { ServerConfig::checkToken(token, "COWORKERD_MANAGEMENT_TOKEN"); }
      catch (const kj::Exception& error) { problem = cleanReason(error.getDescription().cStr()); }
    }
    if (problem.empty() && token.empty() && !c.managementAllowWithoutToken)
      problem = "no management token (management.token or COWORKERD_MANAGEMENT_TOKEN): the node would not start "
          "(management.allowWithoutToken: true starts a development node without one)";
    report("management", problem.empty(), std::string(",\"tokenSet\":") + (token.empty() ? "false" : "true") + ",\"tokenSource\":\"" +
        source + "\",\"allowWithoutToken\":" + (c.managementAllowWithoutToken ? "true" : "false") +
        (problem.empty() ? std::string() : ",\"reason\":\"" + jsonEscape(problem) + "\""));
  }
  // The outbound rules and the peer key file, with the node's environment overrides.
  if (const char* mode = std::getenv("COWORKERD_EGRESS_MODE"); mode != nullptr && *mode) c.egress.mode = mode;
  if (const char* policy = std::getenv("COWORKERD_EGRESS_DEFAULT_POLICY"); policy != nullptr && *policy) c.egress.defaultPolicy = policy;
  if (const char* file = std::getenv("COWORKERD_PEER_KEY_FILE"); file != nullptr && *file) c.peerAuth.keyFile = file;
  try {
    coworkerd::applyEgressEnvironment(c.egress, std::getenv);
    KJ_REQUIRE(c.egress.mode == "on" || c.egress.mode == "off", "egress.mode must be on or off");
    KJ_REQUIRE(c.egress.defaultPolicy == "public" || c.egress.defaultPolicy == "deny", "egress.defaultPolicy must be public or deny");
    coworkerd::EgressService::check(c.egress);
    report("egress", true, ",\"mode\":\"" + jsonEscape(c.egress.mode) + "\",\"defaultPolicy\":\"" +
        jsonEscape(c.egress.defaultPolicy) + "\",\"tcpPublicPorts\":\"" + coworkerd::portListText(c.egress.tcpPublicPorts) +
        "\",\"tcpPrivatePorts\":\"" + coworkerd::portListText(c.egress.tcpPrivatePorts) + "\"");
  } catch (const kj::Exception& error) {
    report("egress", false, ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
  }
  try {
    coworkerd::PeerAuth keys(c.peerAuth, c.serverId, timer);
    report("peer-auth", true, std::string(",\"enabled\":") + (keys.enabled() ? "true" : "false") + ",\"keyFile\":\"" +
        jsonEscape(c.peerAuth.keyFile) + "\"");
  } catch (const kj::Exception& error) {
    report("peer-auth", false, ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
  }
  const auto& store = c.desiredState.objectStore;
  // Use the node reader's format and features, but leave a fresh directory
  // unbound. Never probe under a different cluster id later in this check.
  std::optional<coworkerd::state::Bucket> bucket;
  {
    const auto& d = c.desiredState;
    std::string fields = ",\"backend\":\"" + jsonEscape(d.backend) + "\",\"pollIntervalMs\":" + std::to_string(d.pollIntervalMs) +
        ",\"secretsKeyFile\":\"" + jsonEscape(d.secretsKeyFile) + "\"";
    try {
      auto key = coworkerd::SecretsKey::load(d.secretsKeyFile);
      fields += ",\"secretsKey\":\"" + key.fingerprint() + "\"";
      coworkerd::ObjectStore storage(store, io.provider->getNetwork(), timer);
      auto inspected = coworkerd::state::integration::inspectNodeBucket(
          storage, c.serverId, launch->stackDirectory).wait(io.waitScope);
      coworkerd::checkRootStorageFormat(launch->stackDirectory, false);
      bucket = std::move(inspected);
      report("desiredState", true, fields + ",\"clusterFormat\":true");
    } catch (const kj::Exception& error) {
      report("desiredState", false, fields + ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    }
  }
  try {
    KJ_REQUIRE(bucket.has_value(), "no checked node bucket");
    coworkerd::ObjectStore storage(store, io.provider->getNetwork(), timer);
    // An object that does not exist: the store answers, and accepts this node's identity, without a write.
    auto name = coworkerd::state::key(coworkerd::state::CodeKey{
        coworkerd::DEFAULT_TENANT, coworkerd::state::CodeKey::MODULE, std::string(64, '0')});
    const bool found = storage.exists(std::move(name)).wait(io.waitScope);
    report("storage", true, ",\"backend\":\"" + jsonEscape(store.backend) + "\",\"endpoint\":\"" + jsonEscape(store.endpoint) +
        "\",\"bucket\":\"" + jsonEscape(store.bucket) + "\",\"probeFound\":" + (found ? "true" : "false"));
  } catch (const kj::Exception& error) {
    report("storage", false, ",\"backend\":\"" + jsonEscape(store.backend) + "\",\"endpoint\":\"" + jsonEscape(store.endpoint) +
        "\",\"bucket\":\"" + jsonEscape(store.bucket) + "\",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
  }
  // The membership's backend; on the object store also what the node's start needs: a listing of members/ (List)
  // whose Date header is near this machine's clock, and a write and removal below the node's own prefix.
  {
    const auto& m = c.membership;
    std::string fields = ",\"backend\":\"" + jsonEscape(m.backend) + "\",\"ttlSeconds\":" + std::to_string(m.ttlSeconds);
    if (m.backend != "objectStore") {
      report("membership", true, fields);
    } else try {
      fields += ",\"heartbeatIntervalMs\":" + std::to_string(m.heartbeatIntervalMs) + ",\"listIntervalMs\":" +
          std::to_string(m.listIntervalMs) + ",\"livenessGraceMs\":" + std::to_string(m.livenessGraceMs) +
          ",\"clockSkewToleranceMs\":" + std::to_string(m.clockSkewToleranceMs) + ",\"createSettleMs\":" + std::to_string(m.createSettleMs);
      coworkerd::ObjectStore storage(store, io.provider->getNetwork(), timer);
      KJ_REQUIRE(bucket.has_value(), "no checked node bucket");
      auto recheck = [&] {
        coworkerd::state::integration::inspectNodeBucket(
            storage, c.serverId, launch->stackDirectory, bucket).wait(io.waitScope);
      };
      coworkerd::ClockSample sample;
      sample.sentUnixMs = coworkerd::realClockUnixMs();
      auto listing = storage.list(coworkerd::MEMBERS_PREFIX).wait(io.waitScope);
      sample.receivedUnixMs = coworkerd::realClockUnixMs();
      sample.dateUnixMs = listing.dateUnixMs;
      const auto clock = coworkerd::checkClock(sample, m.clockSkewToleranceMs);
      const auto live = coworkerd::liveMembers(coworkerd::readMemberListing(listing), m.ttlSeconds, m.livenessGraceMs);
      const auto key = coworkerd::state::key(coworkerd::state::ProbeKey{c.serverId,
          coworkerd::state::ProbeKey::MEMBER, coworkerd::state::checkStamp(sample.sentUnixMs, getpid())});
      recheck();
      const auto created = storage.createOnce(key, "coworkerd check --config\n").wait(io.waitScope);
      if (created.created) {
        recheck();
        storage.remove(key).wait(io.waitScope);
      }
      const bool clockOk = clock.readable && !clock.exceeds;
      fields += ",\"liveMembers\":" + std::to_string(live.size()) + ",\"dateHeader\":" + (clock.readable ? "true" : "false") +
          ",\"clockSkewMs\":" + std::to_string(clock.skewMs) + ",\"ownPrefixWritable\":" + (created.created ? "true" : "false");
      if (!clockOk) fields += ",\"reason\":\"" + std::string(clock.readable
          ? "this machine's clock differs from the object store's by more than membership.clockSkewToleranceMs: the node would refuse to start"
          : "the object store's answers carry no Date header: the node would refuse to start") + "\"";
      else if (!created.created) fields += ",\"reason\":\"a new key below members/" + jsonEscape(c.serverId) + "/ was reported as existing\"";
      report("membership", clockOk && created.created, fields);
    } catch (const kj::Exception& error) {
      report("membership", false, fields + ",\"reason\":\"" + jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
    }
  }
  const char* temporary = std::getenv("TMPDIR");
  std::string pattern = (fs::path(temporary && *temporary ? temporary : "/tmp") / "coworkerd-check-XXXXXX").string();
  KJ_REQUIRE(mkdtemp(pattern.data()) != nullptr, "cannot create the check's temporary directory", strerror(errno));
  const fs::path directory = pattern;
  try {
    coworkerd::Suspects suspects(nullptr, c.serverId, c.suspectBaseMs, c.suspectMaxMs, timer,
        c.suspectProbation && c.processPool.quarantineProcesses > 0);
    c.processPool.heatIdleMs = c.idleMs;
    const auto run = directory / "run";
    coworkerd::MemoryWatermark memory(c.memoryBudgetBytes, c.processPool.memoryPressure);
    coworkerd::ProcessPool pool(c.processPool, directory.string(),
        "unix:" + (run / "binding.sock").string(), "unix:" + (run / "source.sock").string(), *io.provider, io.unixEventPort,
        *headerTable, suspects, memory);
    report("sandbox", true, ",\"mode\":\"" + jsonEscape(c.processPool.sandboxMode) + "\",\"syscalls\":\"" +
        jsonEscape(c.processPool.syscallsMode) + "\",\"threadedExecutable\":\"" +
        jsonEscape(c.processPool.threadedExecutable) + "\"");
  } catch (const kj::Exception& error) {
    report("sandbox", false, ",\"mode\":\"" + jsonEscape(c.processPool.sandboxMode) + "\",\"reason\":\"" +
        jsonEscape(cleanReason(error.getDescription().cStr())) + "\"");
  }
  std::error_code ignored;
  fs::remove_all(directory, ignored);
  std::cout << "[check] {\"event\":\"result\",\"ok\":" << (ok ? "true" : "false") << "}" << std::endl;
  return ok ? 0 : 1;
}

}  // namespace
