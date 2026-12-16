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
// A tenant's Workers (or one of them): versions in upload order, the active version, validity, limits, routes,
// secrets' names and lengths.
kj::Promise<std::string> controlWorkers(ManifestStore& state, std::string tenant, std::optional<std::string> workerId = std::nullopt);
// PUT a version: `manifest` holds exactly that version of that Worker. Trial-loaded when activated; its definition is
// published only once it loads; `activate` also flips the pointer (the manifest's routes, or the Worker's current
// ones when it lists none).
kj::Promise<std::string> controlDeploy(ControlContext& context, std::filesystem::path manifest, std::string workerId,
    std::string versionId, bool activate);
kj::Promise<std::string> controlActivate(ControlContext& context, std::string workerId, std::string versionId,
    std::optional<std::vector<RouteDefinition>> routes, std::optional<WorkerLimits> limits = std::nullopt);
kj::Promise<std::string> controlRemove(ControlContext& context, std::string workerId);
kj::Promise<std::string> controlLimits(ControlContext& context, std::string workerId, WorkerLimits limits);
kj::Promise<std::string> controlDeleteVersion(ControlContext& context, std::string workerId, std::string versionId);
kj::Promise<std::string> controlSecretPut(ControlContext& context, std::string workerId, std::string name, std::string value);
kj::Promise<std::string> controlSecretDelete(ControlContext& context, std::string workerId, std::string name);
kj::Promise<std::string> controlSecretList(ControlContext& context, std::string workerId);
// A tenant's deletion cascade over the store's objects (idempotent): the objects no other tenant's definition
// references -- definitions, packages, modules, bundles; a removal the store refuses fails it ({"ok":false}).
kj::Promise<std::string> controlDeleteTenantObjects(ControlContext& context, std::string tenant);
// The cleanups deferred below cluster/cleanup/ that are due, taken up (the control plane runs it every minute); "" when
// none was due, else what it did.
kj::Promise<std::string> controlSweepCleanup(ControlContext& context);

// What a tenant's quotas are checked against (one read): its Workers, each Worker's versions, its secrets.
struct TenantCounts {
  uint64_t revision = 0;
  std::map<std::string, std::set<std::string>> versions;  // full name -> its versions (every Worker the state names)
  std::map<std::string, std::set<std::string>> secrets;   // full name -> its secrets' names
  uint64_t secretTotal = 0;
  bool hasWorker(const std::string& workerId) const { return versions.contains(workerId); }
};
TenantCounts tenantCounts(const ManifestStore& state, const std::string& tenant);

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
