#include "../root-objects.h"
#include "../ordinary-routing.h"
#include "../durable-shards.h"
#include "runtime-consumers.h"
#include "json.h"
#include "state/manifest.h"
#include "support.h"
#include "tenancy.h"

#include <kj/debug.h>

#include <algorithm>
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
PlainPlanCache::Plan plainDispatch(const Catalog& catalog, const VersionDefinition& version,
    const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib) {
  using json::quote;
  auto target = [&](const std::string& entrypoint, const std::string& props) {
    return "{\"service\":\"runtime\",\"entrypoint\":"+quote(entrypoint)+",\"props\":"+props+'}';
  };
  std::ostringstream plan, services, objects;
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
  bool first = true;
  for (const auto& binding : version.bindings) {
    const auto props = "{\"workerId\":"+quote(binding.assets ? version.workerId : binding.workerId)+
        ",\"entrypoint\":"+quote(binding.entrypoint)+(binding.assets ? ",\"assets\":true}" : "}");
    plan << (first ? "" : ",") << "{\"metadata\":{\"name\":" << quote(binding.name)
        << "},\"target\":" << target("BoundWorker", props) << '}';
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
  plan << "],\"durableObjects\":[";
  first = true;
  for (const auto& binding : version.durableObjects) {
    const auto* space = activeBinding(catalog, version.workerId, binding);
    if (!space) continue;
    const auto metadata = "{\"binding\":"+quote(binding.binding)+",\"className\":"+quote(binding.className)+
        ",\"database\":"+quote(binding.database)+'}';
    const auto props = "{\"workerId\":"+quote(version.workerId)+",\"versionId\":"+quote(version.versionId)+
        ",\"contentHash\":"+quote(version.contentHash)+",\"definitionHash\":"+quote(version.definitionHash)+
        ",\"className\":"+quote(binding.className)+",\"database\":"+quote(binding.database)+'}';
    plan << (first ? "" : ",") << "{\"metadata\":" << metadata << ",\"target\":" << target("DurableNamespace", props) << '}';
    const auto& ns = space->id;
    const auto id = binding.database.empty() ? "" : durableObjectIdFromName(ns, DATABASE_OBJECT_NAME);
    objects << (first ? "" : ",") << quote(binding.binding) << ":{\"namespaceId\":" << quote(ns)
        << ",\"objectId\":" << quote(id) << '}';
    first = false;
  }
  // The existing loader identity hashes the serialized prefix through
  // the colon, before the fingerprint value itself is written.
  plan << "],\"versionFingerprint\":";
  auto fingerprint = version.definitionHash + ":" + sha256Hex(plan.str() + plainEnvironmentRevision(catalog, version));
  plan << quote(fingerprint) << '}';
  const bool current = isActive(catalog, version);
  auto namespaces = ordinaryNamespaceList(version.declaredClasses, [&](const std::string& name) {
    const auto* space = catalog.durableNamespace(version.workerId, name);
    return space && space->status == "active" ? space->id : std::string();
  });
  // Use the very same compact JSON fields that the runtime will verify.
  // Service pins belong to the call tree, not to the resident copy.
  auto bindings = '{' + objects.str() + '}';
  auto route = ordinaryRoutingKey(quote(version.workerId).c_str(), quote(version.versionId).c_str(),
      quote(version.definitionHash).c_str(), quote(fingerprint).c_str(), bindings.c_str(), namespaces.c_str());
  auto selection = "{\"kind\":\"plain\",\"dispatchChecked\":true,\"activePlan\":" +
      std::string(current ? "true" : "false") +
      ",\"serviceVersions\":{" + services.str() + "},\"durableObjectBindings\":" + bindings + '}';
  return {{plan.str(), std::move(selection), std::move(fingerprint)}, std::move(namespaces), std::move(route)};
}

template <typename Catalog>
DurablePlan rootPlan(const Catalog& catalog,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib) {
  using json::quote;
  std::ostringstream namespaceRevision;
  std::vector<std::string> active;
  auto namespaces = ordinaryNamespaceList(version.declaredClasses, [&](const std::string& name) {
    const auto* space = catalog.durableNamespace(version.workerId, name);
    const auto id = space && space->status == "active" ? space->id : "";
    if (!id.empty()) active.push_back(id);
    namespaceRevision << quote(name) << ':' << quote(id) << ',';
    return id;
  });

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
  return {plan.str(), std::move(fingerprint), std::move(namespaces), std::move(active)};
}

std::optional<std::string> rootSelection(const DurablePlan& plan,
    const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
    uint64_t alarmAtUnixMs, uint32_t alarmFacetId) {
  using json::quote;
  if (std::find(plan.namespaces.begin(), plan.namespaces.end(), namespaceId) == plan.namespaces.end())
    return std::nullopt;
  std::ostringstream selection;
  selection << "{\"namespaceId\":" << quote(namespaceId) << ",\"objectId\":" << quote(objectId)
      << ",\"dataEpoch\":" << quote(std::to_string(dataEpoch)) << ",\"dispatchChecked\":true";
  if (alarmAtUnixMs) selection << ",\"alarmFacetId\":" << alarmFacetId;
  selection << '}';
  return selection.str();
}

template <typename Catalog>
std::optional<RootDispatch> rootDispatch(const Catalog& catalog,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib,
    const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
    uint64_t alarmAtUnixMs, uint32_t alarmFacetId) {
  auto plan = rootPlan(catalog, version, cpuLimitMs, memoryLimitMib);
  auto selection = rootSelection(plan, namespaceId, objectId, dataEpoch, alarmAtUnixMs, alarmFacetId);
  if (!selection) return std::nullopt;
  return RootDispatch{std::move(plan.plan), std::move(*selection), std::move(plan.fingerprint)};
}

}  // namespace

std::optional<RootDispatch> selectRoot(std::shared_ptr<const DurablePlan> plan,
    const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
    uint64_t alarmAtUnixMs, uint32_t alarmFacetId) {
  auto selection = rootSelection(*plan, namespaceId, objectId, dataEpoch, alarmAtUnixMs, alarmFacetId);
  if (!selection) return std::nullopt;
  return RootDispatch{{}, std::move(*selection), plan->fingerprint, std::move(plan)};
}

void PlainPlanCache::sync(const DeploymentState& view) {
  const auto current = std::tuple{view.generation(), view.revision(), view.namespaceEpoch()};
  if (publication == current) return;
  insertionOrder.clear();
  plans.clear();
  bytes = 0;
  fileRevisions.clear();
  publication = current;
}

std::string PlainPlanCache::loadRevision(const DeploymentState& view, const VersionDefinition& version) {
  sync(view);
  if (auto it = fileRevisions.find(version.definitionHash); it != fileRevisions.end()) return it->second;
  auto value = version.definitionHash + ":" + plainEnvironmentRevision(view, version);
  if (fileRevisions.size() == MAX_ENTRIES) fileRevisions.clear();
  fileRevisions.emplace(version.definitionHash, value);
  return value;
}

template <typename Catalog, typename Lookup>
PlainPlanCache::Prepared PlainPlanCache::acquire(const Catalog& view, const VersionDefinition& version,
    uint32_t cpuLimitMs, uint32_t memoryLimitMib, const std::shared_ptr<const catalog::RuntimeRevision>& tenant,
    Lookup&& lookup) {
  constexpr auto kind = Kind::PLAIN;
  const auto key = std::tie(version.workerId, version.versionId, version.definitionHash, cpuLimitMs, memoryLimitMib, kind);
  auto found = plans.find(key);
  // Two call trees on the same publication can pin different versions of
  // a service. Check every declared edge, including missing pins in trials.
  // An asset edge always points to the admitted definition itself.
  auto matches = [&](const Entry& entry) {
    if (!entry.matches(tenant)) return false;
    for (const auto& binding: version.bindings) {
      if (binding.assets) continue;
      const auto* requested = lookup(binding.workerId);
      auto it = entry.services.find(binding.workerId);
      if (requested ? it == entry.services.end() || it->second != *requested : it != entry.services.end()) return false;
    }
    return true;
  };
  if (found != plans.end() && matches(found->second)) return found->second.dispatch;

  VersionPins services;
  for (const auto& binding: version.bindings) {
    if (binding.assets) continue;
    if (const auto* pin = lookup(binding.workerId)) services.try_emplace(binding.workerId, *pin);
  }
  auto dispatch = std::make_shared<const Plan>(
      plainDispatch(view, version, services, cpuLimitMs, memoryLimitMib));
  // Retain just one selection per version and limit pair. No closure, secret
  // value or request is held. Eviction cannot change an already borrowed plan.
  size_t amount = sizeof(Plan) + dispatch->plan.capacity() +
      dispatch->nativeNamespaces.capacity() + dispatch->route.capacity() +
      dispatch->selection.capacity() + dispatch->fingerprint.capacity();
  for (const auto& [name, pin]: services) {
    amount += sizeof(VersionPins::value_type) + name.capacity() + pin.workerId.capacity() +
        pin.versionId.capacity() + pin.definitionHash.capacity() + pin.contentHash.capacity();
  }
  Entry entry{dispatch, {}, {}, std::move(services), amount};
  if (tenant) entry.tenant.emplace(tenant);
  remember(found, key, std::move(entry));
  return dispatch;
}

template <typename Catalog>
std::shared_ptr<const DurablePlan> PlainPlanCache::acquireRoot(const Catalog& view,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib,
    const std::shared_ptr<const catalog::RuntimeRevision>& tenant) {
  constexpr auto kind = Kind::DURABLE;
  const auto key = std::tie(version.workerId, version.versionId, version.definitionHash, cpuLimitMs, memoryLimitMib, kind);
  auto found = plans.find(key);
  if (found != plans.end() && found->second.matches(tenant)) return found->second.durable;
  auto plan = std::make_shared<const DurablePlan>(rootPlan(view, version, cpuLimitMs, memoryLimitMib));
  size_t amount = sizeof(DurablePlan) + plan->plan.capacity() + plan->fingerprint.capacity() +
      plan->nativeNamespaces.capacity() + plan->namespaces.capacity() * sizeof(std::string);
  for (const auto& id: plan->namespaces) amount += id.capacity();
  Entry entry{{}, plan, {}, {}, amount};
  if (tenant) entry.tenant.emplace(tenant);
  remember(found, key, std::move(entry));
  return plan;
}

// A single eviction order and byte bound cover both kinds of plan.
void PlainPlanCache::remember(Plans::iterator found, Key key, Entry entry) {
  entry.bytes += sizeof(Plans::value_type) + std::get<0>(key).capacity() +
      std::get<1>(key).capacity() + std::get<2>(key).capacity();
  const auto amount = entry.bytes;
  if (amount > MAX_BYTES) return;
  if (found == plans.end()) {
    auto it = plans.emplace(std::move(key), std::move(entry)).first;
    try {
      insertionOrder.push_back(it);
    } catch (...) {
      plans.erase(it);
      throw;
    }
  } else {
    bytes -= found->second.bytes;
    found->second = std::move(entry);
  }
  bytes += amount;
  while (bytes > MAX_BYTES || plans.size() > MAX_ENTRIES) {
    auto victim = insertionOrder.front();
    insertionOrder.pop_front();
    bytes -= victim->second.bytes;
    plans.erase(victim);
  }
}

std::shared_ptr<const DurablePlan> PlainPlanCache::prepareRoot(const DeploymentState& view,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib) {
  sync(view);
  return acquireRoot(view, version, cpuLimitMs, memoryLimitMib, {});
}

std::shared_ptr<const DurablePlan> PlainPlanCache::prepareRoot(const catalog::RuntimeClosure& closure,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib) {
  return acquireRoot(TenantPlan(closure.revision->view()->manifest, version), version,
      cpuLimitMs, memoryLimitMib, closure.revision);
}

PlainPlanCache::Prepared PlainPlanCache::prepare(const DeploymentState& view, const VersionDefinition& version,
    const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib) {
  sync(view);
  return acquire(view, version, cpuLimitMs, memoryLimitMib, {}, [&](const std::string& id) -> const VersionPin* {
    auto it = pins.find(id);
    return it == pins.end() ? nullptr : &it->second;
  });
}

PlainPlanCache::Prepared PlainPlanCache::prepare(const catalog::RuntimeClosure& closure,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib) {
  return acquire(TenantPlan(closure.revision->view()->manifest, version), version, cpuLimitMs, memoryLimitMib,
      closure.revision, [&](const std::string& id) {
    auto it = closure.workers.find(id);
    KJ_REQUIRE(it != closure.workers.end() && it->second.pin.workerId == id, "missing service pin");
    return &it->second.pin;
  });
}

RootDispatch preparePlainDispatch(const DeploymentState& catalog, const VersionDefinition& version,
    const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib) {
  return plainDispatch(catalog, version, pins, cpuLimitMs, memoryLimitMib);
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
  return plainDispatch(TenantPlan(tenant, version), version, pins, cpuLimitMs, memoryLimitMib);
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
  encoded += encodedPlan();
  encoded += ",\"rootSelection\":";
  encoded += selection;
  encoded += '}';
  return encoded;
}

}  // namespace coworkerd
