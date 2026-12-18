#include "../root-objects.h"
#include "../durable-shards.h"
#include "json.h"
#include "state/manifest.h"
#include "support.h"
#include "tenancy.h"

#include <kj/debug.h>

#include <sstream>

namespace coworkerd {

std::string_view plainPlanFingerprint(std::string_view plan) {
  constexpr std::string_view field = ",\"versionFingerprint\":\"";
  if (const auto at = plan.rfind(field); at != std::string_view::npos) {
    const auto begin = at + field.size();
    return plan.substr(begin, plan.find('"', begin) - begin);
  }
  return {};
}

std::string plainEnvironmentRevision(const DeploymentState& catalog, const VersionDefinition& version) {
  std::ostringstream revisions;
  for (const auto& value : version.variables)
    revisions << json::quote(value.name) << ':' << json::quote(value.type) << ':' << json::quote(value.value) << ',';
  for (const auto& name : version.secrets) {
    const auto* value = catalog.secret(version.workerId, name);
    revisions << json::quote(name) << ':' << (value ? std::to_string(value->setAtUnixMs) : "null") << ',';
  }
  return sha256Hex(revisions.str());
}

namespace {
// Binding and activation metadata are local to the admitted revision.
// A forwarded definition can be ahead of this Worker or absent locally.
struct TenantPlan {
  const state::Manifest& tenant;
  const state::Worker* worker;

  TenantPlan(const state::Manifest& tenant, const VersionDefinition& version)
      : tenant(tenant), worker(nullptr) {
    KJ_REQUIRE(tenant.status == "active" && tenantOf(version.workerId) == tenant.tenantId,
        "invalid dispatch tenant");
    auto it = tenant.workers.find(workerNameOf(version.workerId));
    if (it != tenant.workers.end()) worker = &it->second;
  }

  const ManifestNamespace* durableNamespace(const std::string&, const std::string& name) const {
    if (!worker) return nullptr;
    auto it = worker->namespaces.find(name);
    return it == worker->namespaces.end() ? nullptr : &it->second;
  }

  const ManifestNamespace* database(const std::string&, const std::string& name) const {
    auto it = tenant.databases.find(name);
    return it == tenant.databases.end() ? nullptr : &it->second;
  }
};

bool isActive(const DeploymentState& catalog, const VersionDefinition& version) {
  const auto* active = catalog.worker(version.workerId);
  return active && active->valid && active->versionId == version.versionId &&
      active->definitionHash == version.definitionHash;
}

bool isActive(const TenantPlan& catalog, const VersionDefinition& version) {
  return catalog.worker && catalog.worker->active && catalog.worker->active->versionId == version.versionId &&
      catalog.worker->active->definitionHash == version.definitionHash;
}

std::string plainEnvironmentRevision(const TenantPlan& catalog, const VersionDefinition& version) {
  std::ostringstream revisions;
  for (const auto& value: version.variables)
    revisions << json::quote(value.name) << ':' << json::quote(value.type) << ':' << json::quote(value.value) << ',';
  // Two writes may share a timestamp. Bind the isolate to the sealed
  // record without passing plaintext or its digest to the runtime.
  for (const auto& name: version.secrets) {
    KJ_REQUIRE(catalog.worker && catalog.worker->secrets.contains(name), "missing dispatch secret");
    const auto& sealed = catalog.worker->secrets.at(name);
    revisions << json::quote(name) << ':' << sealed.value.setAtUnixMs << ':'
        << json::quote(sealed.keyFingerprint) << ':' << json::quote(sealed.value.nonce) << ':'
        << json::quote(sealed.value.ciphertext) << ',';
  }
  return sha256Hex(revisions.str());
}

// The kernel installs a global for each plan entry, even with an empty ID.
// Resolve against the admitted revision before emitting either half of a binding.
template <typename Catalog>
const auto* activeBinding(const Catalog& catalog, const std::string& workerId,
    const DurableObjectBindingDefinition& binding) {
  const auto* space = binding.database.empty() ? catalog.durableNamespace(workerId, binding.className)
      : catalog.database(tenantOf(workerId), binding.database);
  return space && space->status == "active" ? space : nullptr;
}

template <typename Catalog>
RootDispatch plainDispatch(const Catalog& catalog, const VersionDefinition& version,
    const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib, PlainPlanCache* cache) {
  using json::quote;
  const PlainPlanCache::Key key{version.workerId, version.versionId, version.definitionHash, cpuLimitMs, memoryLimitMib};
  const std::string* cached = nullptr;
  if (cache) {
    const auto found = cache->plans.find(key);
    if (found != cache->plans.end()) cached = &found->second;
  }
  auto target = [&](const std::string& entrypoint, const std::string& props) {
    return "{\"service\":\"runtime\",\"entrypoint\":"+quote(entrypoint)+",\"props\":"+props+'}';
  };
  std::ostringstream plan, services, objects;
  if (!cached) {
    const auto tenant = tenantOf(version.workerId);
    const auto identity = "{\"workerId\":"+quote(version.workerId)+",\"versionId\":"+quote(version.versionId)+'}';
    plan << "{\"kind\":\"tenant\",\"tenant\":" << quote(tenant)
      << ",\"workerId\":" << quote(version.workerId) << ",\"versionId\":" << quote(version.versionId)
      << ",\"compatibilityDate\":" << quote(version.compatibilityDate)
      << ",\"compatibilityFlags\":[],\"modules\":[],\"namespaces\":[],\"structuredProps\":"
      << (version.format == "v2" ? "true" : "false")
      << ",\"creationRecord\":{\"present\":true,\"tenant\":" << quote(tenant)
      << ",\"workerId\":" << quote(version.workerId) << ",\"versionId\":" << quote(version.versionId)
      << ",\"cpuLimitMs\":" << cpuLimitMs << ",\"memoryLimitMib\":" << memoryLimitMib << '}'
      << ",\"globalOutbound\":" << target("Egress", identity)
      << ",\"streamingTail\":" << target("TenantLog", identity) << ",\"serviceBindings\":[";
  }
  bool first = true;
  for (const auto& binding : version.bindings) {
    if (!cached) {
      const auto props = "{\"workerId\":"+quote(binding.assets ? version.workerId : binding.workerId)+
          ",\"entrypoint\":"+quote(binding.entrypoint)+(binding.assets ? ",\"assets\":true}" : "}");
      plan << (first ? "" : ",") << "{\"metadata\":{\"name\":" << quote(binding.name)
          << "},\"target\":" << target("BoundWorker", props) << '}';
    }
    // Trials do not dispatch bindings and may not have acquired a call-tree lease yet.
    auto resolved = binding.assets ? std::optional<VersionPin>(versionPin(version)) :
        pins.contains(binding.workerId) ? std::optional<VersionPin>(pins.at(binding.workerId)) : std::nullopt;
    if (resolved) {
      if (services.tellp() > 0) services << ',';
      services << quote(binding.name) << ":{\"workerId\":" << quote(resolved->workerId)
          << ",\"versionId\":" << quote(resolved->versionId) << ",\"contentHash\":" << quote(resolved->contentHash)
          << ",\"definitionHash\":" << quote(resolved->definitionHash) << '}';
    }
    first = false;
  }
  if (!cached) plan << "],\"durableObjects\":[";
  first = true;
  for (const auto& binding : version.durableObjects) {
    const auto* space = activeBinding(catalog, version.workerId, binding);
    if (!space) continue;
    if (!cached) {
      const auto metadata = "{\"binding\":"+quote(binding.binding)+",\"className\":"+quote(binding.className)+
          ",\"database\":"+quote(binding.database)+'}';
      const auto props = "{\"workerId\":"+quote(version.workerId)+",\"versionId\":"+quote(version.versionId)+
          ",\"contentHash\":"+quote(version.contentHash)+",\"definitionHash\":"+quote(version.definitionHash)+
          ",\"className\":"+quote(binding.className)+",\"database\":"+quote(binding.database)+'}';
      plan << (first ? "" : ",") << "{\"metadata\":" << metadata << ",\"target\":" << target("DurableNamespace", props) << '}';
    }
    const auto& ns = space->id;
    const auto id = binding.database.empty() ? "" : durableObjectIdFromName(ns, DATABASE_OBJECT_NAME);
    objects << (first ? "" : ",") << quote(binding.binding) << ":{\"namespaceId\":" << quote(ns)
        << ",\"objectId\":" << quote(id) << '}';
    first = false;
  }
  std::string encodedPlan;
  if (cached) encodedPlan = *cached;
  else {
    plan << ']';
    plan << ",\"versionFingerprint\":" << quote(version.definitionHash+":"+
        sha256Hex(plan.str()+plainEnvironmentRevision(catalog, version))) << '}';
    encodedPlan = plan.str();
    if (cache) {
      if (cache->plans.size() == 16384) cache->plans.clear();
      cache->plans.emplace(key, encodedPlan);
    }
  }
  const bool current = isActive(catalog, version);
  return RootDispatch{std::move(encodedPlan), "{\"kind\":\"plain\",\"dispatchChecked\":true,\"activePlan\":"+
      std::string(current ? "true" : "false")+
      ",\"serviceVersions\":{"+services.str()+"},\"durableObjectBindings\":{"+objects.str()+"}}"};
}

template <typename Catalog>
std::optional<RootDispatch> rootDispatch(const Catalog& catalog,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib,
    const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
    uint64_t alarmAtUnixMs, uint32_t alarmFacetId) {
  using json::quote;
  std::ostringstream namespaceRevision;
  bool selected = false;
  for (const auto& name : version.declaredClasses) {
    const auto* space = catalog.durableNamespace(version.workerId, name);
    const auto id = space && space->status == "active" ? space->id : "";
    selected |= !id.empty() && id == namespaceId;
    namespaceRevision << quote(name) << ':' << quote(id) << ',';
  }
  if (!selected) return std::nullopt;

  std::ostringstream plan;
  plan << "{\"kind\":\"tenant\",\"durableObjects\":[";
  bool first = true;
  for (const auto& binding : version.durableObjects) {
    const auto* space = activeBinding(catalog, version.workerId, binding);
    if (!space) continue;
    const auto& ns = space->id;
    const auto id = binding.database.empty() ? "" : durableObjectIdFromName(ns, DATABASE_OBJECT_NAME);
    plan << (first ? "" : ",") << "{\"metadata\":{\"binding\":" << quote(binding.binding)
        << ",\"className\":" << quote(binding.className) << ",\"namespaceId\":" << quote(ns)
        << ",\"database\":" << quote(binding.database) << ",\"objectId\":" << quote(id) << "}}";
    first = false;
  }
  plan << ']';
  // Bind the copy to local namespace and secret revisions as well as its code and limits.
  auto fingerprint = version.definitionHash + ":" + sha256Hex(plan.str() + namespaceRevision.str() +
      std::to_string(cpuLimitMs) + '\n' + std::to_string(memoryLimitMib) + '\n' +
      plainEnvironmentRevision(catalog, version));
  plan << ",\"versionFingerprint\":" << quote(fingerprint) << '}';
  std::ostringstream selection;
  selection << "{\"namespaceId\":" << quote(namespaceId) << ",\"objectId\":" << quote(objectId)
      << ",\"dataEpoch\":" << quote(std::to_string(dataEpoch)) << ",\"dispatchChecked\":true";
  if (alarmAtUnixMs) selection << ",\"alarmFacetId\":" << alarmFacetId;
  selection << '}';
  return {RootDispatch{plan.str(), selection.str(), std::move(fingerprint)}};
}

}  // namespace

RootDispatch preparePlainDispatch(const DeploymentState& catalog, const VersionDefinition& version,
    const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib, PlainPlanCache* cache) {
  if (cache && (cache->generation != catalog.generation() || cache->revision != catalog.revision())) {
    cache->plans.clear();
    cache->generation = catalog.generation();
    cache->revision = catalog.revision();
  }
  return plainDispatch(catalog, version, pins, cpuLimitMs, memoryLimitMib, cache);
}

std::optional<RootDispatch> prepareRootDispatch(const DeploymentState& catalog,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib,
    const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
    uint64_t alarmAtUnixMs, uint32_t alarmFacetId) {
  return rootDispatch(catalog, version, cpuLimitMs, memoryLimitMib, namespaceId, objectId,
      dataEpoch, alarmAtUnixMs, alarmFacetId);
}

RootDispatch preparePlainDispatch(const state::Manifest& tenant, const VersionDefinition& version,
    const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib) {
  // Never share the global generation cache across independent tenant revisions.
  return plainDispatch(TenantPlan(tenant, version), version, pins, cpuLimitMs, memoryLimitMib, nullptr);
}

std::optional<RootDispatch> prepareRootDispatch(const state::Manifest& tenant,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib,
    const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
    uint64_t alarmAtUnixMs, uint32_t alarmFacetId) {
  return rootDispatch(TenantPlan(tenant, version), version, cpuLimitMs, memoryLimitMib, namespaceId, objectId,
      dataEpoch, alarmAtUnixMs, alarmFacetId);
}

std::string RootDispatch::descriptor(std::string encoded) const {
  KJ_REQUIRE(!encoded.empty() && encoded.back() == '}', "an invocation descriptor is a JSON object");
  encoded.pop_back();
  encoded += ",\"rootPlan\":";
  encoded += plan;
  encoded += ",\"rootSelection\":";
  encoded += selection;
  encoded += '}';
  return encoded;
}

}  // namespace coworkerd
