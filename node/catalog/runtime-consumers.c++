#include "runtime-consumers.h"

#include "../data/keys.h"
#include "../durable-shards.h"
#include "../root-objects.h"
#include "deployment.h"
#include "state/route-rule.h"

#include <kj/debug.h>

#include <utility>

namespace coworkerd::catalog {

kj::Promise<RuntimeSelection> selectRuntimeRoute(std::string authority, std::string path,
    std::string defaultHost, std::optional<Lookup> checked, RouteLookup lookup) {
  Lookup result;
  if (checked) result = std::move(*checked);
  else result = co_await lookup(authority, path);
  if (auto error = std::get_if<LookupError>(&result)) co_return *error;

  auto tenant = std::get<Tenant>(std::move(result));
  if (!tenant) co_return LookupError::STORAGE_UNAVAILABLE;
  const auto host = runtimeHostname(std::move(authority));
  if (checked) {
    // A stale retained proof must not expose even a wildcard path on
    // this tenant. Never retry a rejected proof through the path lookup.
    const state::Claim* latest = nullptr;
    for (const auto& claim : tenant->verified)
      if (claim.hostname == host && (!latest || claim.sequence > latest->sequence)) latest = &claim;
    if (!latest || !state::ownsHostname(*latest, tenant->manifest)) co_return LookupError::NOT_FOUND;
  }

  // TenantCatalog already ranked the candidates. Resolve the Worker
  // against just the winner, without looking up its id again.
  if (auto query = path.find('?'); query != std::string::npos) path.resize(query);
  const state::RouteCandidate candidate{tenant->manifest, tenant->verified};
  auto hit = state::selectRoute(host, path, {&candidate, 1}, runtimeHostname(std::move(defaultHost)));
  if (!hit) co_return LookupError::NOT_FOUND;
  co_return RuntimeRoute{std::move(tenant), std::move(hit->worker)};
}

namespace {
bool sameRevision(const Tenant& a, const Tenant& b) {
  return a == b || (a->manifest.tenantId == b->manifest.tenantId &&
      a->manifest.revision == b->manifest.revision && a->manifest.computation == b->manifest.computation);
}
}  // namespace

RuntimeRequest::RuntimeRequest(const RuntimeConsumers& runtime, RuntimeRoute selected,
    RequestTenants resolved, Revision selectedIndex)
    : prospective(selected.prospective), locks(std::move(selected.forwarded)),
      pair(std::move(resolved)), name(std::move(selected.worker)) {
  KJ_REQUIRE(pair.source != nullptr && pair.source == selected.source, "source changed during resolution");
  const auto& source = pair.source->manifest;
  if (locks) {
    auto id = workerFullId(source.tenantId, name);
    auto pin = locks->find(id);
    KJ_REQUIRE(pin != locks->end() && pin->second.workerId == id, "missing forwarded Worker pin");
  } else {
    KJ_REQUIRE(source.workers.contains(name), "missing selected Worker");
  }
  KJ_REQUIRE(source.outbound.has_value() == pair.outbound.has_value(), "incomplete policy resolution");
  if (source.outbound) {
    const auto& target = *pair.outbound;
    KJ_REQUIRE(target != nullptr && target->manifest.tenantId == tenantOf(source.outbound->worker),
        "wrong outbound tenant");
    KJ_REQUIRE(target->manifest.tenantId != source.tenantId || target == pair.source,
        "mixed revisions of one tenant");
  }
  sourceIndex = selectedIndex ? std::move(selectedIndex) : runtime.retain(pair.source);
  KJ_REQUIRE(sameRevision(sourceIndex->view(), pair.source), "wrong source index");
  if (pair.outbound)
    policyIndex = *pair.outbound == pair.source ? sourceIndex : runtime.retain(*pair.outbound);
}

RuntimeRevision::RuntimeRevision(Tenant snapshot): tenant(std::move(snapshot)) {
  KJ_REQUIRE(tenant != nullptr && tenant->content != nullptr, "missing runtime snapshot");
  const auto& m = tenant->manifest;
  KJ_REQUIRE(m.status == "active", "inactive runtime snapshot");
  size_t index = 0;
  for (const auto& object : *tenant->content) {
    KJ_REQUIRE(object.key.tenantId == m.tenantId, "foreign content");
    auto inserted = objects.emplace(std::pair{object.key.kind, object.key.hash}, index++).second;
    KJ_REQUIRE(inserted, "duplicate content");
    if (object.key.kind != state::CodeKey::DEFINITION) continue;
    auto v = state::readDefinition(object);
    auto name = workerNameOf(v.workerId);
    auto label = std::pair{name, v.versionId};
    KJ_REQUIRE(m.workers.at(name).versions.at(v.versionId).definitionHash == v.definitionHash,
        "definition does not match label");
    versions.emplace(std::move(label), IndexedVersion{std::move(v), {}});
  }
  for (const auto& [name, worker] : m.workers) {
    if (!worker.active) continue;
    const auto& active = *worker.active;
    auto v = version(name, active.versionId);
    KJ_REQUIRE(v != nullptr && v->definitionHash == active.definitionHash, "active definition unavailable");
    maximum = std::max(maximum, active.limits.memoryMiB ? active.limits.memoryMiB : m.defaultLimits.memoryMiB);
  }
}

const VersionDefinition* RuntimeRevision::version(const std::string& worker, const std::string& label) const {
  auto it = versions.find({worker, label});
  return it == versions.end() ? nullptr : &it->second.definition;
}

std::shared_ptr<DispatchPlans> RuntimeRevision::dispatchPlans(const VersionDefinition& version) const {
  auto it = versions.find({workerNameOf(version.workerId), version.versionId});
  if (it == versions.end() || &it->second.definition != &version) return std::make_shared<DispatchPlans>();
  auto& plans = it->second.plans;
  if (!plans) plans = std::make_shared<DispatchPlans>();
  return plans;
}

const state::CodeObject* RuntimeRevision::content(const state::CodeKey& key) const {
  if (key.tenantId != tenant->manifest.tenantId) return nullptr;
  auto it = objects.find({key.kind, key.hash});
  return it == objects.end() ? nullptr : &tenant->content->at(it->second);
}

const state::CodeObject* RuntimeClosure::content(const state::CodeKey& key) const {
  if (key.tenantId != revision->view()->manifest.tenantId) return nullptr;
  auto it = fetched.find({key.kind, key.hash});
  return it == fetched.end() ? revision->content(key) : &it->second;
}

SharedDirectory RuntimeRevision::directory(const state::CodeKey& key) const {
  auto object = key.kind == state::CodeKey::PACKAGE ? content(key) : nullptr;
  if (!object) return nullptr;
  auto& known = directories[key.hash];
  if (!known) known = decodeDirectory(*object);
  return known;
}

SharedDirectory RuntimeClosure::directory(const state::CodeKey& key) const {
  if (key.tenantId != revision->view()->manifest.tenantId || key.kind != state::CodeKey::PACKAGE) return nullptr;
  auto it = directories.find(key.hash);
  return it == directories.end() ? revision->directory(key) : it->second;
}

const VersionDefinition& RuntimeClosure::definition(const std::string& workerId) const {
  auto it = locked.find(workerId);
  if (it != locked.end()) return it->second;
  const auto& pin = workers.at(workerId).pin;
  return *revision->version(workerNameOf(workerId), pin.versionId);
}

namespace {
// Read only the missing part of the locked closure. The cutover supplies
// a reader over prefetched bytes, never blocking the node loop on storage.
const VersionDefinition& fetchLocked(RuntimeClosure& result, const VersionPin& pin,
    const state::ReadContent& read) {
  const auto& tenant = result.revision->view()->manifest.tenantId;
  auto get = [&](state::CodeKey key) -> const state::CodeObject& {
    if (auto known = result.content(key)) return *known;
    KJ_REQUIRE(bool(read), "missing locked content reader");
    auto object = read(key);
    KJ_REQUIRE(object.has_value() && object->key == key && state::verifyContent(*object), "invalid locked content");
    return result.fetched.emplace(std::pair{key.kind, key.hash}, std::move(*object)).first->second;
  };
  auto v = state::readDefinition(get({tenant, state::CodeKey::DEFINITION, pin.definitionHash}));
  KJ_REQUIRE(v.workerId == pin.workerId && v.versionId == pin.versionId && v.contentHash == pin.contentHash,
      "inconsistent locked definition");
  const state::CodeKey name{tenant, state::CodeKey::PACKAGE, v.contentHash};
  auto package = result.directory(name);
  if (!package) package = result.directories.emplace(v.contentHash, decodeDirectory(get(name))).first->second;
  bool main = v.mainModule.empty();
  for (const auto& module : package->modules) {
    if (module.name == v.mainModule && (module.type == "esm" || module.type == "cjs")) main = true;
  }
  KJ_REQUIRE(main && v.assets == !package->assets.byPath.empty(), "incomplete locked package");
  return result.locked.emplace(pin.workerId, std::move(v)).first->second;
}
}  // namespace

RuntimeClosure bindRuntime(Revision revision, std::string worker, WorkerLimits node,
    const OpenSecret& open, const VersionPins& pins,
    const state::ReadContent& read) {
  const auto& m = revision->view()->manifest;
  auto logs = std::make_shared<RuntimeLogs>(RuntimeLogs{
      m.tenantId, m.quotas.logLinesPerSecond, m.quotas.logBufferBytes, {}});
  RuntimeClosure result{revision, {}, logs, {}, {}};
  // Missing Workers have no local overrides or secrets. Only a verified
  // pin can supply their definition. Never insert them into the view.
  const state::Worker absent;
  std::vector<std::string> pending{workerFullId(m.tenantId, worker)};
  while (!pending.empty()) {
    auto id = std::move(pending.back());
    pending.pop_back();
    if (result.workers.contains(id)) continue;
    KJ_REQUIRE(tenantOf(id) == m.tenantId, "foreign binding");
    const auto name = workerNameOf(id);
    KJ_REQUIRE(result.workers.size() < MAX_DEPLOYMENT_CLOSURE, "binding closure too large");
    const auto pin = pins.find(id);
    KJ_REQUIRE(pins.empty() || pin != pins.end(), "incomplete forwarded closure");
    auto found = m.workers.find(name);
    const auto& w = found == m.workers.end() ? absent : found->second;
    KJ_REQUIRE(pin != pins.end() || w.active.has_value(), "inactive binding target");
    auto label = pin != pins.end() ? pin->second.versionId : w.active->versionId;
    auto v = revision->version(name, label);
    if (!v) {
      KJ_REQUIRE(pin != pins.end() && pin->second.workerId == id, "unknown version");
      auto known = w.versions.find(label);
      KJ_REQUIRE(known == w.versions.end() || known->second.definitionHash == pin->second.definitionHash,
          "inconsistent version label");
      v = &fetchLocked(result, pin->second, read);
    }
    VersionPin selected{id, label, v->contentHash, v->definitionHash};
    KJ_REQUIRE(pin == pins.end() || pin->second == selected, "version pin mismatch");
    KJ_REQUIRE(result.content({m.tenantId, state::CodeKey::PACKAGE, v->contentHash}) != nullptr,
        "missing package");

    validateStoredWorkerSettings(*v);
    auto limits = m.defaultLimits;
    if (w.active) {
      if (w.active->limits.cpuMs) limits.cpuMs = w.active->limits.cpuMs;
      if (w.active->limits.memoryMiB) limits.memoryMiB = w.active->limits.memoryMiB;
    }
    if (!limits.cpuMs) limits.cpuMs = node.cpuMs;
    if (!limits.memoryMiB) limits.memoryMiB = node.memoryMiB;
    limits.subrequests = v->subrequestLimit.value_or(limits.subrequests ? limits.subrequests : node.subrequests);
    if (!limits.d1Queries) limits.d1Queries = DEFAULT_D1_QUERY_LIMIT;
    BoundWorker bound{std::move(selected), limits, {}};
    for (const auto& key : v->secrets) {
      auto sealed = w.secrets.find(key);
      KJ_REQUIRE(sealed != w.secrets.end(), "missing secret");
      auto value = open({m.tenantId, name, key}, sealed->second);
      KJ_REQUIRE(value.has_value(), "unavailable secret");
      logs->redactions.push_back(*value);
      bound.secrets.emplace(key, std::move(*value));
    }
    for (const auto& binding : v->bindings)
      if (!binding.assets) pending.push_back(binding.workerId);
    result.workers.emplace(id, std::move(bound));
  }
  return result;
}

RuntimeTicket RuntimeConsumers::current(const std::string& id) const {
  auto it = loaded.find(id);
  return it == loaded.end() ? nullptr : it->second;
}

std::optional<RuntimeConsumers::Standing> RuntimeConsumers::standing(const std::string& id) const {
  if (gone.contains(id)) return Standing{true};
  auto ticket = current(id);
  if (!ticket) return std::nullopt;
  const auto& manifest = ticket->revision->view()->manifest;
  return Standing{false, manifest.revision, manifest.privateNetwork, manifest.outbound.has_value()};
}

Revision RuntimeConsumers::retain(const Tenant& view) const {
  auto found = current(view->manifest.tenantId);
  if (found && sameRevision(found->revision->view(), view)) return found->revision;
  // A prepared request may finish resolution after an eviction or refresh.
  // Never install its older view back into the resident set.
  return std::make_shared<RuntimeRevision>(view);
}

bool RuntimeTrial::current(const RuntimeConsumers& runtime) const {
  if (!base || !proposed.source || proposed.forwarded || !sameRevision(base->view(), proposed.source)) return false;
  auto ticket = runtime.current(base->view()->manifest.tenantId);
  if (!ticket || ticket->revision != base) return false;
  const auto& workers = proposed.source->manifest.workers;
  auto it = workers.find(proposed.worker);
  return it != workers.end() && it->second.active.has_value();
}

RuntimeExecution RuntimeConsumers::bind(const RuntimeRequest& request, WorkerLimits node,
    const OpenSecret& open, const state::ReadContent& read) const {
  const VersionPins empty;
  const auto& pins = request.locks ? *request.locks : empty;
  const auto& views = request.views();
  auto& source = request.sourceIndex;
  RuntimeExecution result{bindRuntime(source, request.worker(), node, open, pins, read), {}};
  if (views.outbound) {
    const auto& policy = *views.source->manifest.outbound;
    auto& target = request.policyIndex;
    // The policy starts its own pinned subtree. Never reuse caller pins.
    result.outbound = bindRuntime(target, workerNameOf(policy.worker), node, open);
  }
  return result;
}

void RuntimeConsumers::refresh(std::vector<RuntimeTicket>& work, const std::string& id,
    std::span<const std::string> callers) {
  std::set<std::string> seen{id};
  for (const auto& caller : callers) {
    auto it = loaded.find(caller);
    if (it == loaded.end() || !seen.insert(caller).second) continue;
    const auto& policy = it->second->revision->view()->manifest.outbound;
    if (!policy || tenantOf(policy->worker) != id) continue;
    it->second = std::make_shared<RuntimeUpdate>(RuntimeUpdate{it->second->revision, {}});
    work.push_back(it->second);
  }
}

std::vector<RuntimeTicket> RuntimeConsumers::publish(Tenant view, std::span<const std::string> callers) {
  const auto& m = view->manifest;
  auto old = current(m.tenantId);
  // The immutable manifest revision determines the runtime inputs.
  // A new view with different host proofs only affects route selection.
  if (old && (sameRevision(old->revision->view(), view) ||
      old->revision->view()->manifest.revision > m.revision)) return {};
  auto next = std::make_shared<RuntimeUpdate>(RuntimeUpdate{retain(view), {}});
  if (old) evict(m.tenantId);
  gone.erase(m.tenantId);
  loaded.emplace(m.tenantId, next);
  maxima.insert(next->revision->maxMemoryMiB());
  std::vector<RuntimeTicket> work{next};
  refresh(work, m.tenantId, callers);
  return work;
}

void RuntimeConsumers::evict(const std::string& id) {
  auto it = loaded.find(id);
  if (it == loaded.end()) return;
  maxima.erase(maxima.find(it->second->revision->maxMemoryMiB()));
  loaded.erase(it);
}

std::vector<RuntimeTicket> RuntimeConsumers::deleted(const std::string& id,
    std::span<const std::string> callers) {
  evict(id);
  gone.insert(id);
  std::vector<RuntimeTicket> work;
  refresh(work, id, callers);
  return work;
}

bool RuntimeConsumers::finish(const RuntimeTicket& ticket, std::optional<std::string> error, bool retry) {
  auto it = loaded.find(ticket->revision->view()->manifest.tenantId);
  if (it == loaded.end() || it->second != ticket) return false;
  it->second = std::make_shared<RuntimeUpdate>(RuntimeUpdate{ticket->revision, std::move(error), retry});
  return true;
}

uint32_t RuntimeConsumers::maxNamedMemoryMiB() const {
  return maxima.empty() ? 0 : *maxima.rbegin();
}

namespace {
uint32_t clampMemory(uint32_t value, uint32_t sandbox) {
  return sandbox && (!value || value > sandbox) ? sandbox : value;
}

bool covers(uint32_t cap, uint32_t required) {
  return cap == 0 || cap >= required;
}
}  // namespace

uint32_t generationCap(uint32_t nodeMiB, uint32_t maximumMiB, uint32_t sandboxMiB) {
  return clampMemory(std::max(nodeMiB, maximumMiB), sandboxMiB);
}

GenerationGate::GenerationGate(uint32_t retryMs): interval(std::max(1u, retryMs)) {}

Placement GenerationGate::check(uint64_t nowMs, uint64_t deadlineMs, uint32_t requiredMiB,
    std::span<const uint32_t> eligibleCaps, uint32_t nextCap, bool rotating) {
  // Run this after ordinary capacity checks and again immediately before
  // dispatch with only the selected generation. Never delay an eligible fit.
  if (nowMs >= deadlineMs) return Placement::REFUSE;
  for (auto cap : eligibleCaps)
    if (covers(cap, requiredMiB)) return Placement::COVERED;
  if (rotating || !covers(nextCap, requiredMiB)) return Placement::WAIT;
  if (last && (nowMs < *last || nowMs - *last < interval)) return Placement::WAIT;
  last = nowMs;
  return Placement::REQUEST_ROTATION;
}

Residency::Residency(TenantAccess& catalog, const Tenant& view)
    : catalog(catalog), tenantId(view->manifest.tenantId) {
  catalog.pin(view);
}

Residency::~Residency() {
  catalog.unpin(std::move(tenantId));
}

std::unique_ptr<PendingPlacement> PendingPlacement::admit(TenantAccess& catalog, RuntimeRequest request) {
  try {
    return std::unique_ptr<PendingPlacement>(new PendingPlacement(catalog, std::move(request)));
  } catch (const kj::Exception&) {
    // A failed second pin also unwinds the first. Do not reload a new
    // revision or dispatch an unpinned pair, even on a covering slot.
    return nullptr;
  }
}

PendingPlacement::PendingPlacement(TenantAccess& catalog, RuntimeRequest request)
    : prepared(std::move(request)), source(catalog, prepared.views().source) {
  const auto& pair = prepared.views();
  if (pair.outbound && *pair.outbound != pair.source) outbound.emplace(catalog, *pair.outbound);
}

uint32_t PendingPlacement::requiredMiB(uint32_t nodeMiB, uint32_t sandboxMiB) const {
  auto worker = prepared.definition();
  const auto* active = worker && worker->active ? &*worker->active : nullptr;
  KJ_REQUIRE(active || prepared.forwarded(), "placement requires an active Worker or pin");
  uint32_t limit = active ? active->limits.memoryMiB : 0;
  if (!limit) limit = prepared.views().source->manifest.defaultLimits.memoryMiB;
  if (!limit) limit = nodeMiB;
  // A sandbox ceiling bounds a named minimum. It never creates one.
  return limit ? clampMemory(limit, sandboxMiB) : 0;
}

uint32_t PendingPlacement::nextCap(const RuntimeConsumers& runtime, uint32_t nodeMiB,
    uint32_t sandboxMiB) const {
  auto maximum = runtime.maxNamedMemoryMiB();
  if (prepared.prospective) maximum = std::max(maximum, requiredMiB(nodeMiB, sandboxMiB));
  return generationCap(nodeMiB, maximum, sandboxMiB);
}

namespace {
bool eligibleOwner(const NamespaceOwner& owner, bool dispatch) {
  const auto& r = owner.registration;
  if (!owner.tenant || owner.tenant->manifest.status != "active" ||
      r.tenantId != owner.tenant->manifest.tenantId) return false;
  const auto& m = owner.tenant->manifest;
  auto matches = [&](const ManifestNamespace& entry) {
    return entry.status == "active" && entry.id == r.namespaceId && entry.shards == r.shards;
  };
  if (owner.worker.contains('/') && tenantOf(owner.worker) != r.tenantId) return false;
  if (r.kind == state::NamespaceRegistration::DATABASE) {
    auto it = m.databases.find(owner.classOrDatabase);
    return workerNameOf(owner.worker) == DATABASE_WORKER_NAME &&
        it != m.databases.end() && matches(it->second) && !it->second.restore;
  }
  auto it = m.workers.find(workerNameOf(owner.worker));
  if (it == m.workers.end() || (dispatch && !it->second.active)) return false;
  auto ns = it->second.namespaces.find(owner.classOrDatabase);
  return ns != it->second.namespaces.end() && matches(ns->second);
}
}  // namespace

kj::Promise<OwnerLookup> runtimeOwner(std::string id, uint32_t shard, ResolveOwner resolve,
    std::optional<std::string> objectId) {
  auto result = co_await resolve(id);
  if (auto owner = std::get_if<NamespaceOwner>(&result)) {
    if (owner->registration.namespaceId != id || shard >= owner->registration.shards ||
        !eligibleOwner(*owner, objectId.has_value()))
      co_return LookupError::NOT_FOUND;
    if (owner->registration.kind == state::NamespaceRegistration::DATABASE) {
      if (id.size() != 64 || id.find_first_not_of("0123456789abcdef") != std::string::npos)
        co_return LookupError::NOT_FOUND;
      auto root = durableObjectIdFromName(id, DATABASE_OBJECT_NAME);
      if (objectId && *objectId != root) co_return LookupError::NOT_FOUND;
      objectId = std::move(root);
    }
    if (objectId) {
      try {
        if (data::shardOf(*objectId, owner->registration.shards) != shard)
          co_return LookupError::NOT_FOUND;
      } catch (const std::invalid_argument&) {
        co_return LookupError::NOT_FOUND;
      }
    }
  }
  co_return result;
}

kj::Promise<std::unique_ptr<RuntimeOwnership>> acquireRuntimeTerm(state::NamespaceReader& reader,
    TenantAccess& catalog, NamespaceOwner owner, std::function<kj::Promise<bool>()> create,
    std::function<bool(const NamespaceOwner&)> current) {
  if (!eligibleOwner(owner, false)) co_return nullptr;
  auto grant = std::make_unique<RuntimeOwnership>(catalog, owner.tenant);
  const auto& r = owner.registration;
  bool confirmed = co_await reader.confirm(r.namespaceId, r.tenantId,
      [&]() -> kj::Promise<bool> {
    if (!current(owner)) return false;
    return create();
  }, r);
  if (!confirmed || !current(owner)) co_return nullptr;
  co_return std::move(grant);
}

kj::Promise<bool> tryRuntimeSeedWrite(state::NamespaceReader& reader, CatalogSource& store,
    RuntimeSeed request,
    std::optional<RuntimeSeed> registered, std::function<Tenant()> currentReservation,
    FencedSeedWrite writeIfReserved) {
  if (!writeIfReserved || !registered || *registered != request ||
      request.operation.empty() || request.intent.sourceNamespaceId == request.destination)
    co_return false;
  auto reservedShards = [&](const state::Manifest& m) -> std::optional<uint32_t> {
    if (m.status != "active" || m.tenantId != request.tenant) return {};
    auto it = m.databases.find(request.database);
    if (it == m.databases.end() || it->second.id != request.destination ||
        it->second.status != "restoring" || it->second.restore != request.intent) return {};
    return it->second.shards;
  };
  auto reservation = [&]() -> std::optional<uint32_t> {
    auto snapshot = currentReservation();
    return snapshot ? reservedShards(snapshot->manifest) : std::nullopt;
  };
  auto shards = reservation();
  if (!shards) co_return false;
  auto live = co_await reader.registration(request.destination);
  if (!live || live->kind != state::NamespaceRegistration::DATABASE ||
      live->shards != *shards || live->tenantId != request.tenant ||
      live->namespaceId != request.destination) co_return false;
  if (!(co_await reader.confirm(request.destination, request.tenant, {}, live))) co_return false;
  // A peer can commit activation without announcing it. Then recheck
  // local invalidation as well, since the storage read itself can yield.
  auto fresh = co_await store.read(request.tenant);
  if (!fresh || reservedShards(*fresh) != shards) co_return false;
  if (reservation() != shards) co_return false;
  // Activation can still win after both checks. Only the restore writer
  // can admit the write against the same fence used by the publisher.
  co_return co_await writeIfReserved(std::move(request));
}

}  // namespace coworkerd::catalog
