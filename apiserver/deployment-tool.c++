#include "control.h"
#include "deployment.h"
#include "deployment-limits.h"
#include "coworkerd.capnp.h"
#include "manifests.h"
#include "object-store.h"
#include "object-state.h"
#include "state/activation-trial.h"
#include "state/tool-init.h"
#include "state/inventory-requests.h"
#include "state/worker-requests.h"
#include "state/tenant-ids.h"
#include "state/tenant-trial.h"
#include "code-package.h"
#include "support.h"

#include <capnp/message.h>

#include <termios.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <functional>
#include <fstream>
#include <iostream>
#include <random>
#include <sstream>

namespace coworkerd {
void activateWorker(TenantManifest& manifest, const std::string& worker,
    const VersionPin& pin, std::optional<WorkerLimits> requested) {
  if (requested && manifest.record) {
    const auto reason = workerLimitsRefusal(*manifest.record, *requested);
    if (!reason.empty()) kj::throwFatalException(kj::Exception(kj::Exception::Type::FAILED,
        __FILE__, __LINE__, kj::str(reason.c_str())));
  }
  auto& entry = manifest.workers[workerNameOf(worker)];
  const auto limits = requested.value_or(entry.active ? entry.active->limits : WorkerLimits{});
  entry.active = ManifestPointer{pin.versionId, pin.definitionHash, limits};
}

namespace {
using namespace json;
namespace rpc = v1::rpc;

uint64_t nowUnixMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
}

// A secret's value of fewer bytes than this occurs in reasons by chance ("1" in a revision number): only a longer one
// found in a failure's reason withholds the reason.
constexpr size_t WITHHELD_MIN_BYTES = 8;
// Publishing immutable objects precedes the manifest and cannot apply a deployment.
// Only uncertainty at/after that manifest boundary reaches the deployment API.
constexpr kj::Exception::DetailTypeId DEPLOYMENT_OUTCOME_UNKNOWN_DETAIL = 0x636f776b2d64756eull;
void markDeploymentOutcomeUnknown(kj::Exception& error) {
  error.setDetail(DEPLOYMENT_OUTCOME_UNKNOWN_DETAIL, kj::heapArray<kj::byte>(0));
}


// ---------------------------------------------------------------------------
// Deployment tool: one tenant's manifest at a time (common/tenant-manifest.h), its next revision written only if
// absent (manifests.h); a change of a tenant is one write, whatever it touches.

// A refusal reads as one sentence: "coworkerd-apiserver failed: <reason>".
[[noreturn]] void refuse(const std::string& reason) {
  kj::throwFatalException(kj::Exception(kj::Exception::Type::FAILED, __FILE__, __LINE__, kj::str(reason.c_str())));
}

// Run on the preview and on each proposed revision. Only the tool may
// publish the system tenant. Its first write also makes the record visible
// to administrators, without an ordinary tenant creation request.
void prepareWrite(const std::string& tenant, TenantManifest& manifest, bool controlPlane) {
  if (tenant == DEFAULT_TENANT) {
    if (controlPlane) refuse("only the internal tool can change the system tenant");
    if (!manifest.record) {
      auto& record = manifest.record.emplace();
      record.name = tenant;
      record.createdAtUnixMs = record.updatedAtUnixMs = nowUnixMs();
    }
  }
  if (!manifest.record) {
    if (controlPlane) refuse("there is no tenant " + tenant);
    return;
  }
  if (manifest.record->status != "active") refuse("tenant " + tenant + " is being deleted; nothing written");
}

TenantManifest currentOf(const ManifestStore& state, const std::string& tenant) {
  if (const auto* found = state.tenant(tenant)) return *found;
  TenantManifest empty;
  empty.tenant = tenant;
  return empty;
}

enum class Operation { APPLY, UPSERT, REMOVE };

struct ToolOptions {
  // The tenant whose Workers the change names; the manifest's names are read in it.
  std::string tenant = DEFAULT_TENANT;
  std::filesystem::path manifest, codeRoot;
  uint64_t pauseMs = 0;
  uint32_t maxRetries = 0;
  std::vector<std::string> workers;  // remove
  // Trial loads: on unless --no-trial. A named Server (--trial-server
  // URL) or else the cluster's members, Home first; a member's advertised
  // address may be mapped to the address this tool dials (--trial-address-map).
  bool trial = true;
  std::string trialServer;
  uint32_t trialTimeoutMs = 5000;
  std::map<std::string, std::string> trialAddressMap;
  // Where the members are: the heartbeats under members/ in `memberStore`, live within the TTL and grace of the
  // listing's Date.
  uint32_t memberTtlSeconds = 15, memberGraceMs = 10000;
  ObjectStore* memberStore = nullptr;
  // The Servers' management token, sent with every trial load: --token, else
  // COWORKERD_MANAGEMENT_TOKEN.
  std::string token;
  // The control plane (controlOptions): its writes need the tenant's record (active), and a route under the default
  // host * is written as defaultHostPrefix gives it. An upload publishes the manifest's version (objects and the
  // version's entry) and moves no pointer; an activation moves a Worker's pointer to a version published before.
  bool controlPlane = false;
  bool publishOnly = false;
  // An activating upload whose manifest lists no routes keeps the Worker's current ones.
  bool keepRoutes = false;
  // The cleanup's grace (control.cleanupGraceMs): an object found there that is older than half of it is written again.
  uint64_t cleanupGraceMs = 3600000;
  struct Activation {
    // An empty versionId is the version the Worker's pointer names at each attempt (PUT routes).
    std::string workerId, versionId;
    // The Worker's routes after the change; unset keeps the routes it has.
    std::optional<std::vector<RouteDefinition>> routes;
    std::optional<WorkerLimits> limits;
  };
  std::optional<Activation> activation;
};

struct Plan {
  std::vector<std::string> workers;                                 // Workers whose pointers this change writes
  std::vector<std::shared_ptr<const VersionDefinition>> published;  // versions new to the tenant's version tables
  std::set<std::string> removed;                                    // Workers whose pointers and routes this change removes
  std::map<std::string, WorkerLimits> trialLimits;
  std::set<std::string> trialLoaded;
};

// Every Worker valid before the change stays valid unless the change removes it.
void requireNoCollateral(const DeploymentState& before, const DeploymentState& after,
    const std::set<std::string>& removed, const char* operation) {
  for (const auto& [id, worker] : before.workers()) {
    if (!worker.valid || removed.contains(id) || after.valid(id)) continue;
    const auto* now = after.worker(id);
    refuse(std::string(operation) + " would make valid Worker " + id + " invalid: " +
        (now ? now->reason : std::string("its active pointer would be removed")));
  }
}

// ---- Durable Object namespaces (common/tenant-manifest.h, ManifestNamespace) ----
// A class's namespace, made when an uploaded version first declares the class -- unless a rename in that version will
// give it the namespace of the class it was called before, which happens when the version is activated. A class whose
// namespace is being deleted is never declared again.
void declareNamespaces(ManifestWorker& worker, const VersionDefinition& version, uint64_t revision) {
  for (const auto& className : version.declaredClasses) {
    if (auto found = worker.namespaces.find(className); found != worker.namespaces.end()) {
      if (found->second.status != "active")
        refuse("Durable Object class " + className + " of Worker " + version.workerId + " is being deleted (deleted_classes); version " +
            version.versionId + " cannot declare or bind it again");
      continue;
    }
    const bool renamedHere = std::any_of(version.renamedClasses.begin(), version.renamedClasses.end(), [&](const auto& rename) {
      return rename.to == className && worker.namespaces.contains(rename.from);
    });
    if (!renamedHere) worker.namespaces.emplace(className, ManifestNamespace{newNamespaceId(), revision, "active", 1024});
  }
}
// The version's migrations when it becomes the active one: its renames in order (a namespace moves to its new name), its
// deletions (the namespace is marked deleting: its data stays until a later release cleans it), a namespace for every
// declared class that has none yet, and every Binding's class with an active namespace.
// A version's database Bindings: each names one of the tenant's databases, which must exist and not be deleting.
void requireDatabases(const TenantManifest& manifest, const VersionDefinition& version) {
  for (const auto& binding : version.durableObjects) {
    if (binding.database.empty()) continue;
    auto found = manifest.databases.find(binding.database);
    if (found == manifest.databases.end() || found->second.status != "active")
      refuse("database Binding " + binding.binding + " of " + version.key() + " names database " + binding.database +
          ", which " + (found == manifest.databases.end() ? "does not exist" : "is being deleted"));
  }
}
void activateNamespaces(ManifestWorker& worker, const VersionDefinition& version, uint64_t revision) {
  for (const auto& rename : version.renamedClasses) {
    auto from = worker.namespaces.find(rename.from);
    if (from == worker.namespaces.end() || worker.namespaces.contains(rename.to)) continue;
    if (from->second.status != "active")
      refuse("Durable Object class " + rename.from + " of Worker " + version.workerId + " is being deleted; it cannot be renamed to " + rename.to);
    auto entry = from->second;
    worker.namespaces.erase(from);
    worker.namespaces.emplace(rename.to, std::move(entry));
  }
  for (const auto& className : version.deletedClasses)
    if (auto found = worker.namespaces.find(className); found != worker.namespaces.end()) found->second.status = "deleting";
  declareNamespaces(worker, version, revision);
  for (const auto& binding : version.durableObjects) {
    if (!binding.database.empty()) continue;  // a database Binding: checked against the tenant's databases
    auto found = worker.namespaces.find(binding.className);
    if (found == worker.namespaces.end() || found->second.status != "active")
      refuse("Durable Object Binding " + binding.binding + " of " + version.key() + " names class " + binding.className +
          ", whose namespace " + (found == worker.namespaces.end() ? std::string("does not exist") : "is being deleted"));
  }
}
// The tenant's quota of namespaces (durableObjectNamespaces), over all its Workers, deleting ones included: a change that
// adds namespaces beyond it is refused.
void requireNamespaceQuota(const TenantManifest& base, const TenantManifest& next) {
  auto count = [](const TenantManifest& manifest) {
    size_t total = manifest.databases.size();  // a database is a namespace of its own
    for (const auto& [name, worker] : manifest.workers) total += worker.namespaces.size();
    return total;
  };
  const auto quota = next.record ? next.record->quotas.durableObjectNamespaces : TenantQuotas{}.durableObjectNamespaces;
  const auto after = count(next);
  if (after > count(base) && after > quota)
    refuse("durableObjectNamespaces: tenant " + next.tenant + " would have " + std::to_string(after) +
        " Durable Object namespaces, its quota is " + std::to_string(quota));
}

// The change, made on `next` (a copy of the tenant's current manifest), and validated with the evaluation the nodes
// use: the state after the change against the state before it -- the tenant's own keys and every tenant's routes.
Plan plan(Operation operation, TenantManifest& next, const ManifestStore& state, const DeploymentInput& desired,
    const ToolOptions& options) {
  Plan result;
  const auto& tenant = options.tenant;
  const TenantManifest base = next;
  const auto before = state.stateOf(tenant, &base);
  if (options.publishOnly && !desired.limits.empty())
    refuse("an upload without activation takes no limits; name them on an activating upload or :activate");
  auto& removed = result.removed;
  const char* name = operation == Operation::APPLY ? "apply" : operation == Operation::UPSERT ? "upsert" : "remove";
  if (operation == Operation::REMOVE) {
    for (const auto& id : options.workers) {
      auto found = next.workers.find(workerNameOf(id));
      if (found == next.workers.end() || (!found->second.active && found->second.routes.empty()))
        refuse("Worker " + id + " is not deployed");
      found->second.active.reset();
      found->second.routes.clear();
      removed.insert(id);
    }
  } else {
    // Versions are immutable: a label names one definition for as long as it exists.
    for (const auto& [label, version] : desired.versions) {
      auto& worker = next.workers[workerNameOf(version->workerId)];
      if (auto existing = worker.versions.find(version->versionId); existing != worker.versions.end()) {
        if (existing->second.definitionHash != version->definitionHash)
          refuse("deployment label conflict: existing definition bytes differ for " + label + "; publish changes under a new versionId");
        continue;
      }
      worker.versions.emplace(version->versionId, ManifestVersion{version->definitionHash, base.revision + 1});
      result.published.push_back(version);
    }
    for (const auto& version : result.published) declareNamespaces(next.workers[workerNameOf(version->workerId)], *version, base.revision + 1);
    if (options.publishOnly) { requireNamespaceQuota(base, next); return result; }
    std::map<std::string, std::vector<ManifestRoute>> routes;
    std::map<std::string, std::set<std::string>> claimed;
    std::set<std::string> keys;
    for (const auto& route : desired.routes) {
      if (route.host.empty() || route.host.find('/') != std::string::npos)
        refuse("route host must be non-empty and contain no '/': " + route.host);
      if (!route.pathPrefix.starts_with('/')) refuse("route pathPrefix must start with /: " + route.pathPrefix);
      if (!keys.insert(route.host + route.pathPrefix).second) refuse("duplicate route " + route.host + route.pathPrefix);
      if (!desired.active.contains(route.workerId))
        refuse(std::string(operation == Operation::UPSERT ? "route names a Worker that this upsert does not activate: "
                                                          : "route Worker has no active version: ") + route.workerId);
      routes[route.workerId].push_back({route.host, route.pathPrefix});
      claimed[route.workerId].insert(route.host + route.pathPrefix);
    }
    std::set<std::string> batch;
    for (const auto& [id, pin] : desired.active) batch.insert(id);
    if (operation == Operation::APPLY) {
      if (desired.routes.empty()) refuse("at least one route is required");
      // The tenant's whole state: its Workers outside the manifest lose their pointers and routes (their versions and
      // secrets stay, as a remove leaves them).
      for (auto& [workerName, worker] : next.workers) {
        const auto id = workerFullId(tenant, workerName);
        if (batch.contains(id) || (!worker.active && worker.routes.empty())) continue;
        worker.active.reset();
        worker.routes.clear();
        removed.insert(id);
      }
    }
    for (const auto& id : batch) {
      const auto& pin = desired.active.at(id);
      auto& worker = next.workers[workerNameOf(id)];
      auto requested = desired.limits.find(id);
      activateWorker(next, id, pin, requested == desired.limits.end()
          ? std::nullopt : std::optional(requested->second));
      result.trialLimits.emplace(id, activationTrialLimits(next, id));
      if (auto version = desired.versions.find(id + "@" + pin.versionId); version != desired.versions.end()) {
        activateNamespaces(worker, *version->second, base.revision + 1);
        requireDatabases(next, *version->second);
      }
      auto list = routes[id];
      std::sort(list.begin(), list.end());
      worker.routes = std::move(list);
      result.workers.push_back(id);
    }
    requireNamespaceQuota(base, next);
    // A route keeps its owner unless the owner is part of this change and no longer lists it, or is removed by it. An
    // unreadable value has no owner and may be repaired. Routes are every tenant's: another tenant's is never taken.
    for (const auto& [id, list] : routes) {
      for (const auto& route : list) {
        const auto relative = route.host + route.pathPrefix;
        auto existing = before.routes().find(relative);
        if (existing == before.routes().end()) continue;
        const auto& owner = existing->second.value.workerId;
        if (!(owner.empty() || owner == id || removed.contains(owner) || (batch.contains(owner) &&
            !(claimed.contains(owner) && claimed.at(owner).contains(relative)))))
          refuse("route " + relative + " belongs to Worker " + owner + "; include that Worker in the same upsert to move it");
      }
    }
  }
  // Validate exactly what will be written, with the shared evaluation.
  const auto after = state.stateOf(tenant, &next);
  if (operation == Operation::APPLY) {
    auto problem = after.firstProblem(tenant);
    if (!problem.empty()) refuse("apply rejected: " + problem);
  } else {
    for (const auto& [id, pin] : desired.active) {
      const auto* worker = after.worker(id);
      if (!worker || !worker->valid) refuse("Worker " + id + " would be invalid after upsert: " + (worker ? worker->reason : std::string()));
    }
    for (const auto& route : desired.routes) {
      auto found = after.routes().find(route.host + route.pathPrefix);
      if (found == after.routes().end() || !found->second.effective)
        refuse("route " + route.host + route.pathPrefix + " would not be effective: " +
            (found != after.routes().end() ? found->second.reason : std::string()));
    }
    requireNoCollateral(before, after, removed, name);
  }
  return result;
}

// The immutable objects first (then the trial loads, then the manifest that names them -- a version exists in the
// desired state only once it loads). Content objects are written where missing; a definition is created only if
// absent, and one that exists must hold the same bytes. An object found there that is older than half the cleanup's
// grace is written again (its key is its content's hash): a deletion's cleanup removes only objects older than the grace,
// so none that this upload relies on goes before its manifest names it -- and `reused` lists the keys found there, which
// are checked once more after the manifest is written. A failed PUT leaves only immutable objects, never a partly
// published deployment.
kj::Promise<void> publishObjects(ObjectStore& storage, const DeploymentInput& desired, const DeploymentCode& code,
    uint64_t graceMs, std::ostream& report, std::map<std::string, std::string>* reused = nullptr) {
  const auto uploadStartedAtUnixMs = nowUnixMs();
  uint64_t uploaded = 0, skipped = 0, uploadedModules = 0, skippedModules = 0, uploadedAssets = 0, skippedAssets = 0, refreshed = 0;
  auto stale = [graceMs](const ObjectResponse& found) {
    return found.dateUnixMs && found.lastModifiedUnixMs && found.dateUnixMs > found.lastModifiedUnixMs + graceMs / 2;
  };
  std::map<std::string, std::string> definitions;
  for (const auto& [label, version] : desired.versions)
    definitions.emplace("definitions/" + version->definitionHash, definitionJson(*version));
  for (const auto& [key, bytes] : definitions) {
    auto existing = co_await storage.get(key);
    if (existing.status == 404) {
      auto created = co_await storage.create(key, bytes);
      if (created.created) { ++uploaded; continue; }
      existing = co_await storage.get(key);
    }
    requireStorage(existing.status == 200, "object store read failed: HTTP " + std::to_string(existing.status) + " (" + key + ")");
    if (existing.bytes != bytes)
      refuse(key + " holds other bytes than this definition (a damaged object); nothing published");
    if (stale(existing)) { co_await storage.put(key, bytes); ++refreshed; }
    if (reused) (*reused)[key] = bytes;
    ++skipped;
  }
  // The manifest's code objects: bundles/, packages/ and modules/ (code module
  // and static asset bytes share modules/<SHA-256>).
  for (const auto& [key, bytes] : code.objects) {
    const bool module = key.starts_with("modules/"), asset = code.assetObjects.contains(key);
    auto head = co_await storage.request(kj::HttpMethod::HEAD, key);
    requireStorage(head.status == 200 || head.status == 404, "object HEAD failed: HTTP " + std::to_string(head.status));
    if (head.status == 200) {
      if (stale(head)) { co_await storage.put(key, bytes); ++refreshed; }
      if (reused) (*reused)[key] = bytes;
      ++skipped; skippedModules += module; skippedAssets += asset;
    }
    else { co_await storage.put(key, bytes); ++uploaded; uploadedModules += module; uploadedAssets += asset; }
  }
  const auto uploadFinishedAtUnixMs = nowUnixMs();
  report << ",\"uploadStartedAtUnixMs\":" << uploadStartedAtUnixMs << ",\"uploadFinishedAtUnixMs\":" << uploadFinishedAtUnixMs
         << ",\"uploadedObjects\":" << uploaded << ",\"skippedObjects\":" << skipped << ",\"refreshedObjects\":" << refreshed
         << ",\"uploadedModules\":" << uploadedModules << ",\"skippedModules\":" << skippedModules;
  // Asset objects are reported only for deployments with assets, so the output
  // of code-only deployments keeps its fields.
  if (!code.assetObjects.empty()) report << ",\"uploadedAssets\":" << uploadedAssets << ",\"skippedAssets\":" << skippedAssets;
}

// ---------------------------------------------------------------------------
// Trial loads: after the immutable parts are published and before the
// flip, one Server loads each new version (POST /__coworkerd/trial-load). A
// version that does not load stops the change: nothing is flipped, the
// published objects stay (immutable, harmless).

struct TrialContext {
  kj::Network& network;
  const kj::HttpHeaderTable& headers;
  std::string token;
};

// Both views belong to one write attempt. A retry must re-plan and
// trial against the new base, even if the Worker label is unchanged.
struct TenantTrials {
  const state::Manifest& before;
  const state::Manifest& edit;
  state::ManifestLimits limits;
  const std::function<bool()>& admitted;
  control::TrialResult& result;

  void checkAdmission() const {
    requireStorage(admitted && admitted(), "control admission expired during trial");
  }
};
struct IndexTrials {
  const DeploymentState& before;
  uint64_t revision;
};
using TrialViews = std::variant<IndexTrials, TenantTrials>;

struct TrialAttempt {
  bool answered = false;
  uint status = 0;
  std::string body, error;
  double elapsedMs = 0;
};

double millisecondsSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
}

// Awaited at once by postTrial, which owns the referenced values.
kj::Promise<void> exchangeTrial(TrialContext& context, kj::Timer& timer, const std::string& url, const std::string& body,
    const char* mediaType, TrialAttempt& attempt) {
  auto http = kj::newHttpClient(timer, context.headers, context.network, kj::none);
  kj::HttpHeaders headers(context.headers);
  headers.setPtr(kj::HttpHeaderId::CONTENT_TYPE, mediaType);
  headers.setPtr(kj::HttpHeaderId::CONNECTION, "close");
  if (!context.token.empty()) headers.addPtr("Authorization", kj::str("Bearer ", context.token.c_str()));
  auto call = http->request(kj::HttpMethod::POST, url.c_str(), headers, body.size());
  co_await call.body->write(kj::arrayPtr(body.data(), body.size()).asBytes());
  call.body = nullptr;
  auto response = co_await call.response;
  auto text = co_await response.body->readAllText(1 << 20);
  attempt.status = response.statusCode;
  attempt.body.assign(text.begin(), text.size());
  attempt.answered = true;
}

kj::Promise<TrialAttempt> postTrial(TrialContext& context, kj::Timer& timer, std::string url,
    const std::string& body, const char* mediaType, uint32_t timeoutMs) {
  const auto started = std::chrono::steady_clock::now();
  TrialAttempt attempt;
  try {
    co_await timer.timeoutAfter(timeoutMs * kj::MILLISECONDS, exchangeTrial(context, timer, url, body, mediaType, attempt));
  } catch (const kj::Exception& error) {
    attempt.answered = false;
    attempt.error = error.getDescription().cStr();
  }
  attempt.elapsedMs = millisecondsSince(started);
  co_return attempt;
}

struct TrialMember { std::string id, address; };

// The cluster's nodes: the live heartbeats on the object store.
kj::Promise<std::vector<TrialMember>> trialMembers(const ToolOptions& options, bool activeOnly) {
  KJ_REQUIRE(options.memberStore != nullptr, "the members are on the object store: the trial loads need it (--storage-endpoint)");
  std::vector<TrialMember> live;
  for (auto& member : co_await readStoreMembers(*options.memberStore, options.memberTtlSeconds, options.memberGraceMs)) {
    if (activeOnly && member.state != "active") continue;
    live.push_back({member.id, member.address});
  }
  co_return live;
}

// The verdict's JSON as the Server sent it, re-encoded (so a damaged answer
// cannot break this tool's output), and its outcome.
struct TrialVerdict { bool valid = false, ok = false; std::string category, message, serverId, json; };

TrialVerdict readTrialVerdict(const std::string& body, const VersionDefinition& version, const TenantTrials* tenant) {
  TrialVerdict verdict;
  try {
    capnp::MallocMessageBuilder message;
    auto json = message.initRoot<Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), json);
    if (tenant) {
      KJ_REQUIRE(json.isObject(), "invalid trial verdict");
      std::set<std::string_view> fields;
      for (auto entry: json.getObject()) {
        auto name = entry.getName();
        auto text = std::string_view(name.begin(), name.size());
        KJ_REQUIRE(text.find('\0') == text.npos && fields.insert(text).second, "ambiguous trial verdict");
      }
    }
    auto ok = field(json, "ok");
    KJ_REQUIRE(ok.isBoolean(), "trial verdict without ok");
    verdict.ok = ok.getBoolean();
    auto category = field(json, "category"), detail = field(json, "message"), server = field(json, "nodeId");
    if (category.isString()) verdict.category = category.getString().cStr();
    if (detail.isString()) verdict.message = detail.getString().cStr();
    if (server.isString()) verdict.serverId.assign(server.getString().begin(), server.getString().size());
    KJ_REQUIRE(verdict.ok == verdict.category.empty(), "inconsistent trial verdict");
    if (tenant && verdict.category != "UNAVAILABLE") {
      auto matches = [&](const char* name, const std::string& expected) {
        auto value = field(json, name);
        return value.isString() && value.getString() == kj::StringPtr(expected.data(), expected.size());
      };
      auto base = std::to_string(tenant->before.revision);
      KJ_REQUIRE(matches("workerId", version.workerId) && matches("versionId", version.versionId) &&
          matches("definitionHash", version.definitionHash) && matches("requestedRevision", base) &&
          matches("viewRevision", base), "trial verdict for another target");
    }
    verdict.json = capnp::JsonCodec().encodeRaw(json).cStr();
    verdict.valid = true;
  } catch (const kj::Exception&) {}
  return verdict;
}

// Trials of every version whose pointer this change moves; adds the "trial"
// field to the report, or writes the refusal's record to `out` and refuses.
kj::Promise<void> runTrials(kj::Timer& timer, TrialContext& context, const char* operation,
    const DeploymentInput& desired, TrialViews views, Plan& plan, const ToolOptions& options,
    std::ostream& report, std::ostream& out) {
  if (!options.trial) { report << ",\"trial\":{\"enabled\":false}"; co_return; }
  const auto phaseStarted = nowUnixMs();
  std::string records;
  size_t skipped = 0;
  auto* tenant = std::get_if<TenantTrials>(&views);
  if (tenant) {
    tenant->checkAdmission();
    const auto& old = tenant->before;
    const auto& next = tenant->edit;
    KJ_REQUIRE(old.status == "active" && next.status == "active" && old.tenantId == options.tenant &&
        old.tenantId == next.tenantId && old.revision == next.revision &&
        old.computation == next.computation && old.outbound == next.outbound, "trial base changed");
  }
  std::vector<std::shared_ptr<const VersionDefinition>> versions;
  for (const auto& id : plan.workers) {
    const auto& version = desired.versions.at(id + "@" + desired.active.at(id).versionId);
    if (tenant) {
      auto name = workerNameOf(id);
      const auto& pointer = tenant->edit.workers.at(name).active;
      KJ_REQUIRE(tenantOf(id) == tenant->edit.tenantId && id == version->workerId && pointer &&
          pointer->versionId == version->versionId && pointer->definitionHash == version->definitionHash &&
          desired.active.at(id) == versionPin(*version), "trial target changed");
      auto was = tenant->before.workers.find(name);
      if (was != tenant->before.workers.end() && was->second.active == pointer &&
          tenant->before.defaultLimits == tenant->edit.defaultLimits) continue;
    } else {
      const auto* current = std::get<IndexTrials>(views).before.worker(id);
      if (current && current->pointerError.empty() && current->definitionHash == version->definitionHash &&
          (!desired.limits.contains(id) || current->limits == desired.limits.at(id))) continue;
    }
    if (!version->hasCode()) { ++skipped; continue; }  // static assets only: nothing to load
    versions.push_back(version);
  }
  std::vector<TrialMember> members;
  if (!options.trialServer.empty()) members.push_back({"", options.trialServer});
  else if (!versions.empty()) members = co_await trialMembers(options, tenant != nullptr);
  if (tenant) tenant->checkAdmission();
  auto fail = [&](const std::string& reason, const std::string& record, bool rejected = false) {
    if (tenant) {
      tenant->result.refusal = rejected
          ? control::TenantRefusal{422, "LOAD_FAILED", "node rejected the proposed Worker"}
          : control::TenantRefusal{503, "TRIAL_UNAVAILABLE", "no node could try the proposed Worker"};
    }
    out << "{\"operation\":\"" << operation << "\",\"flipped\":false,\"trial\":{\"enabled\":true,\"server\":"
        << (options.trialServer.empty() ? std::string("\"members\"") : quote(options.trialServer))
        << ",\"timeoutMs\":" << options.trialTimeoutMs << ",\"versions\":[" << records
        << (records.empty() || record.empty() ? "" : ",") << record << "],\"startedAtUnixMs\":" << phaseStarted
        << ",\"finishedAtUnixMs\":" << nowUnixMs() << "},\"reason\":" << quote(reason) << '}' << std::endl;
    refuse(reason);
  };
  if (!versions.empty() && members.empty())
    fail(options.controlPlane ? "no member of the cluster can run the trial load (no node has registered); start a node first"
        : "no member of the cluster can run the trial load (no node has registered); deploy with --no-trial "
        "(for example the initial deployment, before any node runs) or name a node with --trial-server URL", "");
  for (const auto& version : versions) {
    bool routed = false;
    std::string body;
    if (tenant) {
      routed = !tenant->edit.workers.at(workerNameOf(version->workerId)).routes.empty();
      body = state::ActivationTrial::encode(versionPin(*version), options.trialTimeoutMs,
          tenant->edit, tenant->limits);
    } else {
      for (const auto& route : desired.routes) routed = routed || route.workerId == version->workerId;
      body = "{\"workerId\":" + quote(version->workerId) + ",\"versionId\":" + quote(version->versionId) +
          ",\"definitionHash\":" + quote(version->definitionHash) + ",\"contentHash\":" + quote(version->contentHash) +
          ",\"revision\":\"" + std::to_string(std::get<IndexTrials>(views).revision) + "\",\"timeoutMs\":" + std::to_string(options.trialTimeoutMs) +
          ",\"routed\":" + (routed ? "true" : "false") + ",\"limits\":" +
          workerLimitsJson(plan.trialLimits.at(version->workerId)) + "}";
    }
    // Home first, as the Servers place this Worker: the isolate the trial
    // leaves behind is where its requests go.
    std::vector<TrialMember> order = members;
    if (options.trialServer.empty()) {
      std::vector<std::string> ids;
      for (const auto& member : members) ids.push_back(member.id);
      order.clear();
      for (const auto& id : rendezvousOrder(version->workerId, ids))
        for (const auto& member : members) if (member.id == id) order.push_back(member);
    }
    std::string attempts, problems;
    TrialVerdict decided;
    double elapsedMs = 0;
    std::string chosen;
    for (const auto& member : order) {
      auto address = member.address;
      if (auto mapped = options.trialAddressMap.find(address); mapped != options.trialAddressMap.end()) address = mapped->second;
      const auto url = options.trialServer.empty() ? "http://" + address + "/__coworkerd/trial-load"
          : (address.ends_with("/__coworkerd/trial-load") ? address : address + "/__coworkerd/trial-load");
      if (tenant) tenant->checkAdmission();
      auto attempt = co_await postTrial(context, timer, url, body,
          tenant ? state::ActivationTrial::MEDIA_TYPE : "application/json", options.trialTimeoutMs + 2000);
      if (tenant) tenant->checkAdmission();
      auto verdict = attempt.answered && attempt.status == 200 ?
          readTrialVerdict(attempt.body, *version, tenant) : TrialVerdict();
      std::string problem = !attempt.answered ? "unreachable: " + attempt.error
          : attempt.status == 401 ? "HTTP 401: the node requires the management token (--token or COWORKERD_MANAGEMENT_TOKEN)"
          : attempt.status != 200 ? "HTTP " + std::to_string(attempt.status)
          : (!verdict.valid || (tenant && !member.id.empty() && verdict.serverId != member.id)) ? "unreadable answer"
          : verdict.category == "UNAVAILABLE" ? "could not try: " + verdict.message : "";
      attempts += std::string(attempts.empty() ? "" : ",") + "{\"server\":" + quote(member.id.empty() ? url : member.id) +
          ",\"url\":" + quote(url) + ",\"elapsedMs\":" + std::to_string(attempt.elapsedMs) +
          ",\"status\":" + std::to_string(attempt.status) + ",\"problem\":" + (problem.empty() ? "null" : quote(problem)) + "}";
      if (!problem.empty()) {
        problems += std::string(problems.empty() ? "" : "; ") + (member.id.empty() ? url : member.id) + ": " + problem;
        continue;
      }
      decided = verdict;
      elapsedMs = attempt.elapsedMs;
      chosen = member.id.empty() ? url : member.id;
      break;
    }
    const auto label = version->workerId + "@" + version->versionId;
    auto record = "{\"workerId\":" + quote(version->workerId) + ",\"versionId\":" + quote(version->versionId) +
        ",\"definitionHash\":" + quote(version->definitionHash) + ",\"routed\":" + (routed ? "true" : "false") +
        ",\"server\":" + (chosen.empty() ? std::string("null") : quote(chosen)) + ",\"elapsedMs\":" + std::to_string(elapsedMs) +
        ",\"attempts\":[" + attempts + "],\"verdict\":" + (decided.valid ? decided.json : std::string("null")) + "}";
    if (!decided.valid) {
      fail(options.trialServer.empty()
          ? "none of the " + std::to_string(members.size()) + " members could run the trial load of " + label +
              " (" + problems + "); nothing flipped" + (options.controlPlane ? std::string()
              : ". Name a reachable node with --trial-server URL, or deploy with --no-trial")
          : "the trial node could not run the trial load of " + label + " (" + problems + "); nothing flipped", record);
    }
    if (!decided.ok) {
      if (tenant) {
        tenant->result.category = decided.category;
        tenant->result.message = decided.message;
      }
      fail("trial load of " + label + " failed on node " + decided.serverId + ": " + decided.category + ": " + decided.message +
          "; nothing flipped (the version was not published: it does not load)", record, true);
    }
    records += std::string(records.empty() ? "" : ",") + record;
    plan.trialLoaded.insert(version->workerId);
  }
  report << ",\"trial\":{\"enabled\":true,\"server\":" << (options.trialServer.empty() ? std::string("\"members\"") : quote(options.trialServer))
         << ",\"timeoutMs\":" << options.trialTimeoutMs << ",\"versions\":[" << records << "],\"skippedWithoutCode\":" << skipped
         << ",\"startedAtUnixMs\":" << phaseStarted << ",\"finishedAtUnixMs\":" << nowUnixMs() << "}";
}

// Activation: the input that moves a Worker's pointer to a version published before -- its definition as stored --
// with the Worker's current usable routes, or the routes the activation names. Built from each attempt's manifest, so
// a retry sees the routes as they are then.
kj::Promise<DeploymentInput> activationInput(ManifestStore& state, const TenantManifest& manifest, const DeploymentState& before,
    ToolOptions::Activation activation) {
  if (activation.versionId.empty()) {
    const auto* worker = before.worker(activation.workerId);
    if (!worker || !worker->pointerError.empty()) refuse("Worker " + activation.workerId + " is not deployed (it has no active version)");
    activation.versionId = worker->versionId;
  }
  auto worker = manifest.workers.find(workerNameOf(activation.workerId));
  if (worker == manifest.workers.end() || !worker->second.versions.contains(activation.versionId))
    refuse("version " + activation.versionId + " of Worker " + activation.workerId + " was never uploaded");
  const auto hash = worker->second.versions.at(activation.versionId).definitionHash;
  co_await state.fetchDefinitions({hash});
  auto version = state.definition(hash);
  if (!version || version->key() != activation.workerId + "@" + activation.versionId) {
    auto failure = state.definitionFailures().find(hash);
    refuse("version " + activation.versionId + " of Worker " + activation.workerId + " has an unusable definition: " +
        (failure != state.definitionFailures().end() ? "definitions/" + hash.substr(0, 12) + " " + failure->second
            : std::string("its definition names another version")));
  }
  DeploymentInput input;
  input.versions.emplace(version->key(), version);
  input.active.emplace(activation.workerId, versionPin(*version));
  if (activation.limits) input.limits.emplace(activation.workerId, *activation.limits);
  if (activation.routes) input.routes = *activation.routes;
  else if (auto owned = before.routesByWorker().find(activation.workerId); owned != before.routesByWorker().end()) {
    for (const auto& key : owned->second) {
      auto route = before.routes().find(key);
      if (route != before.routes().end() && route->second.error.empty()) input.routes.push_back(route->second.value);
    }
  }
  co_return input;
}

// The generation the nodes report once they applied the index this write named: the sum over the tenants.
uint64_t clusterGeneration(const ManifestStore& state) {
  uint64_t sum = 0;
  for (const auto& [tenant, manifest] : state.tenants()) sum += manifest.generation;
  return sum;
}

std::string conflictWaits(const std::vector<uint64_t>& waits) {
  std::string out = "[";
  for (size_t i = 0; i < waits.size(); ++i) out += (i ? "," : "") + std::to_string(waits[i]);
  return out + ']';
}

// The tool's writes. The record of a change goes to `out` (the tool's standard output); a refusal is an exception with
// one sentence, after a refused trial's record. The order: a dry run of the change on the current manifest (its
// refusals come first), the immutable objects, the trial loads, then the manifest's next revision -- the flip, computed
// again on the manifest as it is then, retried on a newer one, never published or tried again (a version exists in the
// desired state only once it loads).
kj::Promise<void> write(Operation operation, kj::Timer& timer, ManifestStore& state, ObjectStore* storage,
    const ToolOptions& options, TrialContext& trials, std::ostream& out) {
  const auto startedAtUnixMs = nowUnixMs();
  const auto& tenant = options.tenant;
  DeploymentInput desired;
  DeploymentCode code;
  if (operation != Operation::REMOVE && !options.activation) {
    desired = readDeploymentManifest(options.manifest, tenant);
    code = readDeploymentCode(desired, options.codeRoot.empty() ? options.manifest.parent_path() : options.codeRoot);
    for (const auto& [label, version] : desired.versions) state.rememberDefinition(*version);
  }
  const bool manifestRoutes = !desired.routes.empty();
  // The change's input as one manifest reads: an activation's version and routes, the routes an activating upload keeps,
  // the default host's prefixes as the control plane writes them.
  auto input = [&](const TenantManifest& manifest, const DeploymentState& before) -> kj::Promise<DeploymentInput> {
    DeploymentInput result = desired;
    if (options.activation) result = co_await activationInput(state, manifest, before, *options.activation);
    else if (options.keepRoutes && !manifestRoutes) {
      result.routes.clear();
      for (const auto& [id, pin] : result.active) {
        auto owned = before.routesByWorker().find(id);
        if (owned == before.routesByWorker().end()) continue;
        for (const auto& key : owned->second) {
          auto route = before.routes().find(key);
          if (route != before.routes().end() && route->second.error.empty()) result.routes.push_back(route->second.value);
        }
      }
    }
    if (options.controlPlane)
      for (auto& route : result.routes)
        if (route.host == "*") route.pathPrefix = defaultHostPrefix(tenantOf(route.workerId), route.pathPrefix);
    co_return result;
  };
  const char* name = options.activation ? "activate" : options.publishOnly ? "upload"
      : operation == Operation::APPLY ? "apply" : operation == Operation::UPSERT ? "upsert" : "remove";
  // The dry run: the tenant as the mirror holds it now.
  const auto readStarted = std::chrono::steady_clock::now();
  if (!state.tenant(tenant)) co_await state.reloadTenant(tenant);
  auto current = currentOf(state, tenant);
  prepareWrite(tenant, current, options.controlPlane);
  co_await state.fetchDefinitions(namedDefinitions(current));
  const auto readRevision = state.index().revision;
  auto before = state.stateOf(tenant, &current);
  auto previewInput = co_await input(current, before);
  Plan preview;
  {
    TenantManifest dry = current;
    preview = plan(operation, dry, state, previewInput, options);
  }
  const auto plannedAt = std::chrono::steady_clock::now();
  std::ostringstream report;
  std::map<std::string, std::string> reused;
  if (operation == Operation::REMOVE) report << ",\"publishedDefinitions\":0";
  else {
    // An activated version was published when it was uploaded: its objects are in the store.
    if (!options.activation) co_await publishObjects(*storage, desired, code, options.cleanupGraceMs, report, &reused);
    // Every new version loads on a node before anything flips (before the manifest names it). An upload without
    // activation moves no pointer: its versions are tried when one is activated.
    if (options.publishOnly) report << ",\"trial\":{\"enabled\":false,\"atActivation\":true}";
    else co_await runTrials(timer, trials, name, previewInput, IndexTrials{before, readRevision},
        preview, options, report, out);
    report << ",\"publishedDefinitions\":" << preview.published.size();
  }
  if (options.pauseMs) {
    std::cerr << "deployment paused before write; trial-loaded-workers: " << preview.trialLoaded.size() << std::endl;
    co_await timer.afterDelay(options.pauseMs * kj::MILLISECONDS);
  }
  Plan planned;
  const auto submittedAtUnixMs = nowUnixMs();
  ManifestStore::Written written;
  try {
    written = co_await state.writeTenant(tenant, [&](TenantManifest& next) -> kj::Promise<void> {
      prepareWrite(tenant, next, options.controlPlane);
      co_await state.fetchDefinitions(namedDefinitions(next));
      const TenantManifest base = next;
      auto attemptInput = co_await input(base, state.stateOf(tenant, &base));
      planned = plan(operation, next, state, attemptInput, options);
      // A concurrent PATCH/default update must not commit a budget different from the successful trial's.
      for (const auto& worker : preview.trialLoaded) {
        const auto current = planned.trialLimits.find(worker);
        if (current == planned.trialLimits.end() || current->second != preview.trialLimits.at(worker))
          failConflict("activation limits changed during trial load; retry the activation");
      }
    }, !options.publishOnly, options.maxRetries + 1);
  } catch (kj::Exception& error) {
    if (isWriteOutcomeUnknown(error)) markDeploymentOutcomeUnknown(error);
    throw;
  }
  // The objects this write found there, once more now that its manifest names them: one a cleanup removed meanwhile is
  // written again.
  uint64_t rewritten = 0;
  try {
    for (const auto& [key, bytes] : reused) {
      if (co_await storage->exists(key)) continue;
      co_await storage->put(key, bytes);
      ++rewritten;
    }
  } catch (kj::Exception& error) {
    // The manifest has committed; repairing a reused object cannot turn that
    // into a deployment that definitely left nothing applied.
    if (isStorageFailure(error)) {
      state::markTenantRevisionUnknown(error, {tenant, written.manifest.revision});
      markDeploymentOutcomeUnknown(error);
    }
    throw;
  }
  if (rewritten) report << ",\"rewrittenAfterCommit\":" << rewritten;
  if (options.publishOnly) {
    out << "{\"operation\":\"upload\",\"flipped\":false,\"tenant\":" << quote(tenant) << ",\"revision\":\"" << state.index().revision
        << "\",\"readRevision\":\"" << readRevision << "\",\"manifestRevision\":" << written.manifest.revision
        << ",\"changed\":" << (written.changed ? "true" : "false") << ",\"attempts\":" << written.attempts << ",\"versions\":[";
    size_t index = 0;
    for (const auto& [label, version] : desired.versions) out << (index++ ? "," : "") << quote(label);
    out << "],\"startedAtUnixMs\":" << startedAtUnixMs << ",\"finishedAtUnixMs\":" << nowUnixMs() << report.str() << '}' << std::endl;
    co_return;
  }
  out << "{\"operation\":\"" << name << "\",\"tenant\":" << quote(tenant) << ",\"generation\":" << clusterGeneration(state)
      << ",\"tenantGeneration\":" << written.manifest.generation << ",\"revision\":\"" << state.index().revision
      << "\",\"readRevision\":\"" << readRevision << "\",\"manifestRevision\":" << written.manifest.revision
      << ",\"changed\":" << (written.changed ? "true" : "false") << ",\"indexed\":" << (written.indexed ? "true" : "false")
      << ",\"attempts\":" << written.attempts << ",\"retries\":" << written.attempts - 1
      << ",\"conflictWaitsMs\":" << conflictWaits(written.conflictWaitsMs) << ",\"workers\":[";
  for (size_t i = 0; i < planned.workers.size(); ++i) out << (i ? "," : "") << quote(planned.workers[i]);
  out << "],\"removed\":[";
  size_t index = 0;
  for (const auto& id : planned.removed) out << (index++ ? "," : "") << quote(id);
  out << "],\"startedAtUnixMs\":" << startedAtUnixMs << ",\"submittedAtUnixMs\":" << submittedAtUnixMs
      << ",\"committedAtUnixMs\":" << (written.committedAtUnixMs ? written.committedAtUnixMs : nowUnixMs())
      << ",\"readMicros\":" << std::chrono::duration_cast<std::chrono::microseconds>(plannedAt - readStarted).count()
      << report.str() << '}' << std::endl;
}

// ---------------------------------------------------------------------------
// Secrets: secret put <worker> <name> (value on standard input), secret delete
// <worker> <name>, secret list <worker>. A value is sealed with the cluster's secrets key before it is written into
// the tenant's manifest. Nothing here prints, logs or reports a value: output carries names, lengths and times.

// The value as `wrangler secret put` reads it: a line typed without echo on a
// terminal, otherwise all of standard input; trailing whitespace removed.
std::string readSecretValue() {
  std::string value;
  if (isatty(STDIN_FILENO)) {
    std::cerr << "Enter the secret value: " << std::flush;
    termios saved{};
    const bool terminal = tcgetattr(STDIN_FILENO, &saved) == 0;
    if (terminal) { auto quiet = saved; quiet.c_lflag &= ~static_cast<tcflag_t>(ECHO); tcsetattr(STDIN_FILENO, TCSAFLUSH, &quiet); }
    std::getline(std::cin, value);
    if (terminal) tcsetattr(STDIN_FILENO, TCSAFLUSH, &saved);
    std::cerr << std::endl;
  } else {
    // Bounded: anything longer than the limit is refused without being kept.
    char buffer[4096];
    while (true) {
      const auto count = ::read(STDIN_FILENO, buffer, sizeof(buffer));
      if (count < 0 && errno == EINTR) continue;
      KJ_REQUIRE(count >= 0, "cannot read the secret value from standard input");
      if (count == 0) break;
      value.append(buffer, static_cast<size_t>(count));
      if (value.size() > 64 * 1024) { value.clear(); refuse("secret value exceeds 5 KiB"); }
    }
  }
  while (!value.empty() && (value.back() == ' ' || value.back() == '\t' || value.back() == '\n' ||
      value.back() == '\r' || value.back() == '\v' || value.back() == '\f')) value.pop_back();
  return value;
}

[[noreturn]] void refuseSecretUsage(const std::string& operation) {
  // Never echo the arguments: a value passed by mistake must not reach the output.
  if (operation == "put")
    refuse("secret put reads the value from standard input and takes no value argument or option; usage: "
        "coworkerd-apiserver tool secret put <worker> <name> [--tenant T] [--storage-endpoint URL] [--secrets-key-file FILE] "
        "< value-file (or type it when prompted)");
  refuse("usage: coworkerd-apiserver tool secret put|delete <worker> <name> [--tenant T] [--storage-endpoint URL] "
      "[--storage-bucket B] [--secrets-key-file FILE] [--max-retries N], or coworkerd-apiserver tool secret list <worker> "
      "[--tenant T] [--storage-endpoint URL] (--endpoint URL is accepted and unused)");
}

kj::Promise<void> secretPut(ManifestStore& state, std::string worker, std::string name, std::string value, uint32_t maxRetries,
    std::ostream& out, bool controlPlane = false) {
  if (auto problem = secretValueProblem(value); !problem.empty()) { value.clear(); refuse(problem + " (" + worker + "/" + name + ")"); }
  if (!state.secretsKey())
    refuse("a secret's value is sealed with the cluster's secrets key: set secrets.keyFile (or COWORKERD_SECRETS_KEY_FILE, "
        "--secrets-key-file)");
  const auto tenant = tenantOf(worker), workerName = workerNameOf(worker);
  bool existed = false, declared = false;
  uint64_t setAtUnixMs = 0;
  const auto readRevision = state.index().revision;
  auto written = co_await state.writeTenant(tenant, [&](TenantManifest& next) -> kj::Promise<void> {
    prepareWrite(tenant, next, controlPlane);
    auto& entry = next.workers[workerName];
    existed = entry.secrets.contains(name);
    setAtUnixMs = nowUnixMs();
    entry.secrets[name] = state.secretsKey()->seal(secretAad(tenant, workerName, name), value, setAtUnixMs);
    // The active version, as read: whether it declares the name (a typo shows here).
    declared = false;
    if (entry.active) {
      const auto hash = entry.active->definitionHash;
      co_await state.fetchDefinitions({hash});
      if (auto version = state.definition(hash))
        declared = std::find(version->secrets.begin(), version->secrets.end(), name) != version->secrets.end();
    }
  }, true, maxRetries + 1);
  out << "{\"operation\":\"secret put\",\"workerId\":" << quote(worker) << ",\"name\":" << quote(name)
      << ",\"bytes\":" << value.size() << ",\"created\":" << (existed ? "false" : "true")
      << ",\"declaredByActiveVersion\":" << (declared ? "true" : "false")
      << ",\"setAtUnixMs\":" << setAtUnixMs << ",\"revision\":\"" << state.index().revision
      << "\",\"readRevision\":\"" << readRevision << "\",\"manifestRevision\":" << written.manifest.revision
      << ",\"attempts\":" << written.attempts << '}' << std::endl;
}

kj::Promise<void> secretDelete(ManifestStore& state, std::string worker, std::string name, uint32_t maxRetries, std::ostream& out,
    bool controlPlane = false) {
  const auto tenant = tenantOf(worker), workerName = workerNameOf(worker);
  const auto readRevision = state.index().revision;
  auto written = co_await state.writeTenant(tenant, [&](TenantManifest& next) -> kj::Promise<void> {
    prepareWrite(tenant, next, controlPlane);
    auto entry = next.workers.find(workerName);
    if (entry == next.workers.end() || !entry->second.secrets.contains(name))
      refuse("secret " + name + " of Worker " + worker + " is not set");
    co_await state.fetchDefinitions(namedDefinitions(next));
    const TenantManifest base = next;
    next.workers[workerName].secrets.erase(name);
    // The shared evaluation decides: a delete must leave every valid Worker
    // valid (the active version must not declare the name). The Worker's own
    // reason first, then any Worker that binds it.
    const auto before = state.stateOf(tenant, &base), after = state.stateOf(tenant, &next);
    if (before.valid(worker) && !after.valid(worker))
      refuse("secret delete would make valid Worker " + worker + " invalid: " + after.worker(worker)->reason +
          "; deploy a version that does not declare " + name + " first");
    requireNoCollateral(before, after, {}, "secret delete");
  }, true, maxRetries + 1);
  out << "{\"operation\":\"secret delete\",\"workerId\":" << quote(worker) << ",\"name\":" << quote(name)
      << ",\"revision\":\"" << state.index().revision << "\",\"readRevision\":\"" << readRevision
      << "\",\"manifestRevision\":" << written.manifest.revision << ",\"attempts\":" << written.attempts << '}' << std::endl;
}

// The object store and the secrets key of a tool invocation: the options' values, else the environment's.
struct StoreArguments {
  ObjectStoreConfig config;
  std::string keyFile;
};
StoreArguments storeArguments() {
  StoreArguments arguments;
  if (auto value = std::getenv("COWORKERD_STORAGE_ENDPOINT")) arguments.config.endpoint = value;
  if (auto value = std::getenv("COWORKERD_STORAGE_BUCKET")) arguments.config.bucket = value;
  if (auto value = std::getenv("COWORKERD_OBJECT_DIRECTORY")) {
    arguments.config.backend = "directory";
    arguments.config.directory = value;
  }
  if (auto value = std::getenv("COWORKERD_SECRETS_KEY_FILE"); value != nullptr && *value) arguments.keyFile = value;
  return arguments;
}
std::optional<SecretsKey> loadKey(const std::string& file) {
  if (file.empty()) return std::nullopt;
  return SecretsKey::load(file);
}

// A command binds one object client to the marker it reads. Only init
// has permission to create the marker. No tool advertises features in 0.7.
kj::Promise<void> inspectDeployment(ObjectStore& storage, const std::string& bucket,
    std::optional<SecretsKey> key, std::optional<std::string> tenant, std::optional<std::string> secretsOf) {
  using namespace control;
  state::MemberFeatures local{state::newChangeWriter().writer, {}, {}, state::MemberFeatures::TOOL};
  state::integration::SetupStore markers(storage);
  auto error = co_await state::checkBucket(markers, state::integration::FORMAT, std::nullopt, state::Access::READ, local);
  if (error) refuse("cannot read bucket " + bucket + ": missing or incompatible format");
  local.clusterId = *markers.localClusterId();
  state::Bucket expected{state::integration::FORMAT, local.clusterId};
  BucketWriter<ObjectStore> writer(storage, expected, local,
      {"*", {}, ToolOptions{}.cleanupGraceMs, state::ManifestLimits{}.encodedBytes, [] { return false; },
          [](state::NamespaceRegistration) -> kj::Promise<void> { KJ_UNREACHABLE; }});
  co_await writer.check();
  std::span<const SecretsKey> keys;
  if (key) keys = {&*key, 1};
  if (secretsOf) {
    auto head = co_await writer.read(*tenant);
    if (!head) refuse("no such tenant");
    auto answer = inspectSecrets(*head, keys, *secretsOf);
    if (answer.status != 200) refuse(answer.reason);
    std::cout << answer.body << std::endl;
    co_return;
  }

  // Spool the public result, one tenant at a time. A failed later page
  // must not present the first page as a complete inventory.
  auto file = std::tmpfile();
  KJ_REQUIRE(file != nullptr, "cannot open the temporary inventory");
  KJ_DEFER(std::fclose(file));
  ControlReports reports;
  WorkerRequests workers(writer, storage, keys, true);
  bool first = true;
  co_await InventoryRequests<ObjectStore, ControlReports>::visitTool(writer, reports, std::move(tenant),
      [&](const state::Manifest& m) -> kj::Promise<void> {
    auto answer = co_await workers.show(m);
    if (answer.status != 200) refuse(answer.reason);
    if (!first) { KJ_REQUIRE(std::fputc(',', file) != EOF, "cannot write the inventory"); }
    first = false;
    KJ_REQUIRE(std::fwrite(answer.body.data(), 1, answer.body.size(), file) == answer.body.size(),
        "cannot write the inventory");
  });
  KJ_REQUIRE(std::fseek(file, 0, SEEK_SET) == 0, "cannot rewind the inventory");
  std::cout << R"({"tenants":[)";
  char buffer[16384];
  while (auto n = std::fread(buffer, 1, sizeof(buffer), file)) std::cout.write(buffer, n);
  KJ_REQUIRE(!std::ferror(file), "cannot read the inventory");
  std::cout << "]}" << std::endl;
}

int runSecretTool(int argc, char** argv) {
  if (argc < 1) refuseSecretUsage("");
  const std::string operation = argv[0];
  if (operation != "put" && operation != "delete" && operation != "list") refuseSecretUsage("");
  const size_t positionals = operation == "list" ? 1 : 2;
  std::vector<std::string> names;
  std::string tenant = DEFAULT_TENANT;
  auto arguments = storeArguments();
  uint32_t maxRetries = 8;
  for (int index = 1; index < argc; ++index) {
    const std::string argument = argv[index];
    // The address of the store 0.3 kept the deployment state in: accepted, unused.
    if (argument == "--endpoint" && index + 1 < argc) { ++index; continue; }
    if (argument == "--storage-endpoint" && index + 1 < argc) { arguments.config.endpoint = argv[++index]; continue; }
    if (argument == "--storage-bucket" && index + 1 < argc) { arguments.config.bucket = argv[++index]; continue; }
    if (argument == "--storage-region" && index + 1 < argc) { arguments.config.region = argv[++index]; continue; }
    if (argument == "--secrets-key-file" && index + 1 < argc) { arguments.keyFile = argv[++index]; continue; }
    if (argument == "--tenant" && index + 1 < argc) {
      tenant = argv[++index];
      if (!tenantName(tenant)) refuse("expected a lowercase DNS label as the tenant id");
      continue;
    }
    if (argument == "--max-retries" && index + 1 < argc) {
      const std::string text = argv[++index];
      if (text.empty() || text.size() > 3 || !std::all_of(text.begin(), text.end(), [](unsigned char c) { return std::isdigit(c); }))
        refuseSecretUsage(operation);
      maxRetries = static_cast<uint32_t>(std::stoul(text));
      continue;
    }
    if (argument.starts_with("-") || names.size() == positionals) refuseSecretUsage(operation);
    names.push_back(argument);
  }
  if (names.size() != positionals || arguments.config.endpoint.empty()) refuseSecretUsage(operation);
  // Not echoed either: a value typed in place of a name must not reach the output.
  if (!deploymentSafeName(names[0])) refuse("invalid workerId (letters, digits, '-', '_' and '.')");
  if (positionals == 2 && !environmentName(names[1]))
    refuse("invalid secret name (a JavaScript identifier of ASCII letters, digits, '_' and '$')");
  std::string value;
  if (operation == "put") value = readSecretValue();
  auto io = kj::setupAsyncIo();
  ObjectStore storage(arguments.config, io.provider->getNetwork(), io.provider->getTimer());
  if (operation == "list") {
    inspectDeployment(storage, arguments.config.bucket, loadKey(arguments.keyFile), tenant, names[0]).wait(io.waitScope);
    return 0;
  }
  ManifestStore state(storage, io.provider->getTimer(), loadKey(arguments.keyFile), std::cerr);
  const auto worker = workerFullId(tenant, names[0]);
  try {
    state.load(false, false).wait(io.waitScope);
    if (operation == "put") secretPut(state, worker, names[1], value, maxRetries, std::cout).wait(io.waitScope);
    else secretDelete(state, worker, names[1], maxRetries, std::cout).wait(io.waitScope);
  } catch (const kj::Exception& error) {
    // Defence in depth: a failure description never quotes the value.
    std::string description = error.getDescription().cStr();
    if (operation == "put" && value.size() >= WITHHELD_MIN_BYTES && (description.find(value) != std::string::npos ||
        description.find(base64(value)) != std::string::npos))
      refuse("secret put failed (detail withheld: it would quote the value)");
    throw;
  }
  return 0;
}
}  // namespace

// ---------------------------------------------------------------------------
// The control plane (`coworkerd-apiserver`, served by main.c++; declared in control.h): the
// tool's own operations behind an HTTP API -- the same reads, plans, publication, trial loads, flips
// and secret writes, with the tool's retries. Each answers {"ok":true,"record":<the tool's record>}
// or {"ok":false,"kind":<exception kind>,"reason":<the refusal or failure>,"record":<a refused trial's
// record, or null>}; the caller cleans a reason before it leaves the control plane.

namespace {
std::string controlSuccess(const std::string& printed) {
  auto record = printed;
  while (!record.empty() && (record.back() == '\n' || record.back() == ' ')) record.pop_back();
  return "{\"ok\":true,\"record\":" + (record.empty() ? std::string("null") : record) + '}';
}
std::string controlFailure(const kj::Exception& error, const std::string& printed, const std::string& withheld = {},
    bool deployment = false) {
  std::string reason = error.getDescription().cStr();
  // A secret's value never leaves in a reason (as the secret tool withholds it).
  if (withheld.size() >= WITHHELD_MIN_BYTES &&
      (reason.find(withheld) != std::string::npos || reason.find(base64(withheld)) != std::string::npos))
    reason = "secret put failed (detail withheld: it would quote the value)";
  auto record = printed;
  while (!record.empty() && (record.back() == '\n' || record.back() == ' ')) record.pop_back();
  // Only a refused trial prints before it refuses: its record is the last line.
  if (auto line = record.rfind('\n'); line != std::string::npos) record = record.substr(line + 1);
  // The failure's kind decides its answer (main.c++), never its reason's words: the store's, another writer's, or else.
  auto attempted = deployment ? state::tenantWriteAttempt(error) : std::nullopt;
  const char* kind = deployment && (attempted || error.getDetail(DEPLOYMENT_OUTCOME_UNKNOWN_DETAIL) != kj::none)
      ? "deployment-outcome-unknown"
      : isStorageFailure(error) ? "storage" : isWriteConflict(error) ? "conflict"
      : error.getType() == kj::Exception::Type::DISCONNECTED ? "disconnected"
      : error.getType() == kj::Exception::Type::OVERLOADED ? "overloaded" : "failed";
  std::string identity;
  if (attempted) {
    identity = ",\"tenantId\":" + quote(attempted->tenantId);
    if (attempted->revision) identity += ",\"attemptedRevision\":" + quote(std::to_string(*attempted->revision));
  }
  return "{\"ok\":false,\"kind\":\"" + std::string(kind) + "\",\"reason\":" + quote(reason) + identity +
      ",\"record\":" + (record.starts_with("{") ? record : std::string("null")) + '}';
}
ToolOptions controlOptions(ControlContext& context) {
  ToolOptions options;
  options.controlPlane = true;
  options.maxRetries = 8;
  options.token = context.token;
  options.memberTtlSeconds = context.memberTtlSeconds;
  options.memberGraceMs = context.memberGraceMs;
  options.memberStore = &context.storage;
  options.cleanupGraceMs = context.cleanupGraceMs;
  return options;
}
}  // namespace

kj::Promise<control::TrialResult> control::tryActivation(TrialService& service,
    const state::Manifest& base, const state::Manifest& proposed,
    std::shared_ptr<const VersionDefinition> target, state::ManifestLimits limits) {
  KJ_REQUIRE(target.get() != nullptr && base.tenantId != DEFAULT_TENANT, "invalid API trial target");
  ToolOptions options;
  options.tenant = base.tenantId;
  options.controlPlane = true;
  options.memberStore = &service.storage;
  options.memberTtlSeconds = service.ttlSeconds;
  options.memberGraceMs = service.graceMs;
  TrialContext transport{service.network, service.headers, service.managementToken};
  DeploymentInput input;
  input.versions.emplace(target->key(), target);
  input.active.emplace(target->workerId, versionPin(*target));
  Plan plan;
  plan.workers.push_back(target->workerId);
  std::ostringstream report, failure;
  TrialResult result;
  try {
    co_await runTrials(service.timer, transport, "activate", input,
        TenantTrials{base, proposed, limits, service.admitted, result}, plan, options, report, failure);
  } catch (const kj::Exception&) {
    if (!result.refusal) throw;
    result.record = failure.str();
    co_return result;
  }
  result.loaded = !plan.trialLoaded.empty();
  result.record = R"({"operation":"activate")" + report.str() + '}';
  co_return result;
}

// Activate a version uploaded before (a rollback is the activation of an older one); the Worker keeps
// its routes unless `routes` is given (PUT routes is the activation of the active version with new routes).
// A version already active, with no routes to change, answers {"unchanged":true}.
kj::Promise<std::string> controlActivate(ControlContext& context, std::string workerId, std::string versionId,
    std::optional<std::vector<RouteDefinition>> routes, std::optional<WorkerLimits> limits) {
  std::ostringstream out;
  try {
    if (!workerFullName(workerId) || (!versionId.empty() && !deploymentSafeName(versionId))) refuse("invalid workerId or versionId");
    if (versionId.empty() && !routes) refuse("an activation names its version");
    if (routes) for (const auto& route : *routes)
      if (route.workerId != workerId) refuse("the routes may only name Worker " + workerId);
    if (!routes) {
      const auto manifest = currentOf(context.state, tenantOf(workerId));
      co_await context.state.fetchDefinitions(namedDefinitions(manifest));
      auto state = context.state.stateOf(tenantOf(workerId), &manifest);
      const auto* worker = state.worker(workerId);
      if (worker && worker->valid && worker->versionId == versionId && (!limits || worker->limits == *limits)) {
        // The mirror can already hold the pointer while its hint/index write
        // failed. A same-version retry must finish that publication too.
        try {
          co_await context.state.writeTenant(tenantOf(workerId), [&](TenantManifest& next) -> kj::Promise<void> {
            prepareWrite(tenantOf(workerId), next, true);
            co_return;
          }, true);
        } catch (kj::Exception& error) {
          if (isWriteOutcomeUnknown(error)) markDeploymentOutcomeUnknown(error);
          throw;
        }
        co_return controlSuccess("{\"operation\":\"activate\",\"unchanged\":true,\"workerId\":" + quote(workerId) +
            ",\"versionId\":" + quote(versionId) + ",\"readRevision\":\"" + std::to_string(context.state.index().revision) + "\"}");
      }
    }
    auto options = controlOptions(context);
    options.tenant = tenantOf(workerId);
    options.activation = ToolOptions::Activation{workerId, versionId, routes, limits};
    TrialContext trials{context.network, context.headers, context.token};
    co_await write(Operation::UPSERT, context.timer, context.state, nullptr, options, trials, out);
  } catch (const kj::Exception& error) {
    co_return controlFailure(error, out.str(), {}, true);
  }
  co_return controlSuccess(out.str());
}

// A Worker's own limits: its pointer rewritten with them.
kj::Promise<std::string> controlLimits(ControlContext& context, std::string workerId, WorkerLimits limits) {
  std::ostringstream out;
  try {
    if (!workerFullName(workerId)) refuse("invalid workerId");
    const auto tenant = tenantOf(workerId);
    std::string versionId;
    WorkerLimits previous;
    auto written = co_await context.state.writeTenant(tenant, [&](TenantManifest& next) -> kj::Promise<void> {
      prepareWrite(tenant, next, true);
      auto entry = next.workers.find(workerNameOf(workerId));
      if (entry == next.workers.end() || !entry->second.active)
        refuse("Worker " + workerId + " is not deployed (its limits travel with its active version)");
      // The request's earlier check can precede an administrator lowering a ceiling.
      // Recheck the record of this write, including after a manifest conflict/retry.
      if (auto reason = workerLimitsRefusal(*next.record, limits); !reason.empty()) refuse(reason);
      versionId = entry->second.active->versionId;
      previous = entry->second.active->limits;
      entry->second.active->limits = limits;
      co_return;
    }, true);
    out << "{\"operation\":\"limits\",\"workerId\":" << quote(workerId) << ",\"versionId\":" << quote(versionId)
        << ",\"limits\":" << workerLimitsJson(limits) << ",\"previous\":" << workerLimitsJson(previous)
        << ",\"revision\":\"" << context.state.index().revision << "\",\"manifestRevision\":" << written.manifest.revision
        << ",\"attempts\":" << written.attempts << '}';
  } catch (const kj::Exception& error) {
    co_return controlFailure(error, out.str());
  }
  co_return controlSuccess(out.str());
}

int runDeploymentTool(int argc, char** argv) {
  KJ_REQUIRE(argc > 0, "usage: coworkerd-apiserver tool <init|apply|upsert|remove|show|compile> [--storage-endpoint URL] "
      "[--storage-bucket B] [--setup-file FILE] [--tenant T] [--manifest PATH] [--worker ID]... [--no-trial | --trial-server URL] "
      "[--trial-timeout-ms N] [--trial-address-map ADVERTISED=DIALED]... [--membership objectStore [--membership-ttl-seconds N] "
      "[--membership-grace-ms N]] [--token TOKEN], or coworkerd-apiserver tool secret <put|delete|list> ...");
  const std::string operation = argv[0];
  // Its own parser: no argument of a secret command is ever echoed.
  if (operation == "secret") return runSecretTool(argc - 1, argv + 1);
  ToolOptions options;
  bool tenantGiven = false;
  std::optional<std::filesystem::path> setupFile;
  std::optional<uint32_t> maxRetries;
  auto arguments = storeArguments();
  auto& objectConfig = arguments.config;
  if (auto value = std::getenv("COWORKERD_MANAGEMENT_TOKEN")) options.token = value;
  auto number = [](const char* text, uint64_t limit, const char* name) {
    size_t end = 0;
    auto value = std::stoull(text, &end);
    KJ_REQUIRE(end == std::string(text).size() && value <= limit, "invalid numeric option", name);
    return value;
  };
  for (int index = 1; index < argc; index += 2) {
    std::string flag = argv[index];
    if (flag == "--no-trial") { options.trial = false; --index; continue; }
    KJ_REQUIRE(index + 1 < argc, "missing deployment option value", argv[index]);
    // The address of the store 0.3 kept the members in: accepted, unused (the members are on the object store).
    if (flag == "--endpoint") continue;
    else if (flag == "--membership") {
      KJ_REQUIRE(std::string(argv[index + 1]) == "objectStore", "--membership takes objectStore (the members are on the object store)",
          argv[index + 1]);
    }
    else if (flag == "--membership-ttl-seconds")
      options.memberTtlSeconds = static_cast<uint32_t>(number(argv[index + 1], 86400, "membership-ttl-seconds"));
    else if (flag == "--membership-grace-ms")
      options.memberGraceMs = static_cast<uint32_t>(number(argv[index + 1], 3600000, "membership-grace-ms"));
    else if (flag == "--tenant") {
      // The tenant whose Workers the manifest names; without it, the default tenant.
      options.tenant = argv[index + 1];
      KJ_REQUIRE(tenantName(options.tenant), "expected a lowercase DNS label as the tenant id", argv[index + 1]);
      tenantGiven = true;
    }
    else if (flag == "--setup-file") {
      KJ_REQUIRE(operation == "init" && !setupFile && *argv[index + 1], "--setup-file requires init and one file");
      setupFile = argv[index + 1];
    }
    else if (flag == "--manifest") options.manifest = argv[index + 1];
    else if (flag == "--code-directory") options.codeRoot = argv[index + 1];
    else if (flag == "--storage-endpoint") objectConfig.endpoint = argv[index + 1];
    else if (flag == "--storage-bucket") objectConfig.bucket = argv[index + 1];
    else if (flag == "--storage-region") objectConfig.region = argv[index + 1];
    else if (flag == "--secrets-key-file") arguments.keyFile = argv[index + 1];
    else if (flag == "--object-directory") {
      objectConfig.backend = "directory";
      objectConfig.directory = argv[index + 1];
    }
    else if (flag == "--pause-before-flip-ms") options.pauseMs = number(argv[index + 1], 60000, "pause-before-flip-ms");
    else if (flag == "--max-retries") maxRetries = number(argv[index + 1], 100, "max-retries");
    // The transaction size of 0.3's deployment state: a tenant's change is one object now, whatever its size. Accepted, unused.
    else if (flag == "--max-txn-ops") number(argv[index + 1], 100000, "max-txn-ops");
    else if (flag == "--token") options.token = argv[index + 1];
    else if (flag == "--trial-server") {
      const std::string url = argv[index + 1];
      KJ_REQUIRE(url.starts_with("http://") && url.size() > 7, "--trial-server takes an http:// URL", url.c_str());
      options.trialServer = url.ends_with('/') ? url.substr(0, url.size() - 1) : url;
    } else if (flag == "--trial-timeout-ms") {
      options.trialTimeoutMs = static_cast<uint32_t>(number(argv[index + 1], 60000, "trial-timeout-ms"));
      KJ_REQUIRE(options.trialTimeoutMs > 0, "--trial-timeout-ms must be positive");
    } else if (flag == "--trial-address-map") {
      // ADVERTISED=DIALED: a member advertises an address this tool cannot
      // dial (another network, a port forward); the trial goes to DIALED.
      const std::string pair = argv[index + 1];
      const auto equals = pair.find('=');
      KJ_REQUIRE(equals != std::string::npos && equals > 0 && equals + 1 < pair.size(),
          "--trial-address-map takes ADVERTISED=DIALED", pair.c_str());
      options.trialAddressMap[pair.substr(0, equals)] = pair.substr(equals + 1);
    }
    else if (flag == "--worker") {
      KJ_REQUIRE(deploymentSafeName(argv[index + 1]), "invalid workerId", argv[index + 1]);
      options.workers.push_back(argv[index + 1]);
    } else KJ_FAIL_REQUIRE("unknown deployment option", flag.c_str());
  }
  // A Worker's name on the command line is its name in the tenant.
  for (auto& worker : options.workers) worker = workerFullId(options.tenant, worker);
  if (operation == "compile") {
    KJ_REQUIRE(!options.manifest.empty(), "compile requires --manifest");
    auto input = readDeploymentManifest(options.manifest, options.tenant);
    readDeploymentCode(input, options.codeRoot.empty() ? options.manifest.parent_path() : options.codeRoot);
    // A manifest names secrets but holds no values; their presence is checked when deploying.
    auto state = DeploymentState::fromInput(input, 0, 0, false);
    auto problem = state.firstProblem();
    KJ_REQUIRE(problem.empty(), problem.c_str());
    KJ_REQUIRE(!state.routes().empty(), "at least one route is required");
    std::cout << "{\"definitions\":[";
    size_t index = 0;
    for (const auto& [label, version] : input.versions) {
      if (index++) std::cout << ',';
      std::cout << definitionJson(*version);
    }
    std::cout << "]}" << std::endl;
    return 0;
  }
  KJ_REQUIRE(!objectConfig.endpoint.empty() || objectConfig.backend == "directory",
      "the desired state is in the object store: --storage-endpoint URL (or COWORKERD_STORAGE_ENDPOINT)");
  auto io = kj::setupAsyncIo();
  auto headers = kj::HttpHeaderTable::Builder().build();
  auto& timer = io.provider->getTimer();
  ObjectStore storage(objectConfig, io.provider->getNetwork(), timer);
  if (operation == "init") {
    KJ_REQUIRE(objectConfig.backend == "s3", "cluster setup requires an object store");
    // Only this explicit command asserts the operator's setup window.
    // A negative read cannot release it after an uncertain create.
    try {
      control::SetupProposal proposal(setupFile, std::cerr);
      const bool resume = proposal.dispatched();
      control::ToolInit init(storage, proposal);
      init.run(options.cleanupGraceMs).wait(io.waitScope);
      std::cout << "{\"operation\":\"init\",\"bucket\":" << quote(objectConfig.bucket)
                << ",\"format\":\"" << (resume ? "present" : "created") << "\",\"clusterId\":"
                << quote(proposal.bucket().clusterId) << ",\"client\":" << storage.stats().json() << "}" << std::endl;
      return 0;
    } catch (const kj::Exception& error) {
      refuse("bucket " + objectConfig.bucket + " stays reserved. Finish the same setup or discard the bucket and "
          "the setup file together. " + error.getDescription().cStr());
    }
  }
  if (operation == "show") {
    inspectDeployment(storage, objectConfig.bucket, loadKey(arguments.keyFile),
        tenantGiven ? std::optional(options.tenant) : std::nullopt, {}).wait(io.waitScope);
    return 0;
  }
  ManifestStore state(storage, timer, loadKey(arguments.keyFile), std::cerr);
  options.memberStore = &storage;
  if (operation == "apply" || operation == "upsert") {
    KJ_REQUIRE(!options.manifest.empty(), "apply and upsert require --manifest");
    KJ_REQUIRE(options.workers.empty(), "--worker is only for remove");
    // apply keeps the original whole-state contract: a conflict fails without retry.
    options.maxRetries = maxRetries.value_or(operation == "apply" ? 0 : 8);
    // Only init makes a bucket a cluster's: a write to one without the marker is refused, naming the bucket.
    state.load(false, false).wait(io.waitScope);
    TrialContext trials{io.provider->getNetwork(), *headers, options.token};
    write(operation == "apply" ? Operation::APPLY : Operation::UPSERT, timer, state, &storage, options, trials,
        std::cout).wait(io.waitScope);
  } else if (operation == "remove") {
    KJ_REQUIRE(!options.workers.empty(), "remove requires --worker");
    options.maxRetries = maxRetries.value_or(8);
    state.load(false, false).wait(io.waitScope);
    TrialContext trials{io.provider->getNetwork(), *headers, options.token};
    write(Operation::REMOVE, timer, state, nullptr, options, trials, std::cout).wait(io.waitScope);
  } else KJ_FAIL_REQUIRE("unknown deployment operation", operation.c_str());
  return 0;
}
}  // namespace coworkerd
