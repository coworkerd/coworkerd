#pragma once

// Shared request and response types for the tenant-scoped HTTP handlers.
// Worker names in the deployment operations are full names, <tenant>/<worker>.
#include "deployment.h"
#include "json.h"
#include "manifests.h"
#include "object-store.h"
#include "tenancy.h"

#include <kj/async-io.h>
#include <kj/compat/http.h>

#include <filesystem>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace coworkerd {

struct ControlContext {
  ObjectStore& storage;
  ManifestStore& state;
  kj::Timer& timer;
  kj::Network& network;
  const kj::HttpHeaderTable& headers;
  std::string token;  // the nodes' management token (trial loads)
  // The members trial loads go to: the heartbeats under members/ in `storage`, live within ttlSeconds + livenessGraceMs
  // of the listing's Date.
  uint32_t memberTtlSeconds = 15, memberGraceMs = 10000;
  // control.cleanupGraceMs: a deletion's cleanup removes only objects older than this (deployment-tool.c++).
  uint64_t cleanupGraceMs = 3600000;
};

// ---- deployment-tool.c++ ----
kj::Promise<std::string> controlActivate(ControlContext& context, std::string workerId, std::string versionId,
    std::optional<std::vector<RouteDefinition>> routes, std::optional<WorkerLimits> limits = std::nullopt);
kj::Promise<std::string> controlLimits(ControlContext& context, std::string workerId, WorkerLimits limits);
int runDeploymentTool(int argc, char** argv);

// ---- HTTP responses and caller scope ----
// A /v1 answer: 200 with a JSON body, or an error status with its code and reason (main.c++ cleans the reason).
struct ApiAnswer {
  uint status = 200;
  std::string code, reason, body;
  static ApiAnswer ok(std::string body) { return {200, {}, {}, std::move(body)}; }
  static ApiAnswer error(uint status, std::string code, std::string reason) { return {status, std::move(code), std::move(reason), {}}; }
};
// Who a request is: the administrator (the configured credential), or a tenant (a credential of its own).
struct Caller {
  bool admin = false;
  std::string tenant, keyId;
  bool mayAct(const std::string& on) const { return admin || tenant == on; }
};
struct Authenticated { std::optional<Caller> caller; ApiAnswer refusal; std::string kind; };

// ---- rotation-tool.c++ ----
int runRotationTool(int argc, char** argv);

}  // namespace coworkerd
