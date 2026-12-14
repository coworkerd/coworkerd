#include "runtime-consumers.h"

#include "deployment.h"
#include "state/route-rule.h"

#include <kj/debug.h>

#include <utility>

namespace coworkerd::catalog {

std::string runtimeHostname(std::string authority) {
  const auto colon = authority.find(':');
  if (colon != std::string::npos && colon + 1 < authority.size() &&
      authority.find_first_not_of("0123456789", colon + 1) == std::string::npos)
    authority.resize(colon);
  return requestHost(authority);
}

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

RuntimeRequest::RuntimeRequest(RuntimeRoute selected, RequestTenants resolved)
    : pair(std::move(resolved)), name(std::move(selected.worker)) {
  KJ_REQUIRE(pair.source != nullptr && pair.source == selected.source, "source changed during resolution");
  const auto& source = pair.source->manifest;
  KJ_REQUIRE(source.workers.contains(name), "missing selected Worker");
  KJ_REQUIRE(source.outbound.has_value() == pair.outbound.has_value(), "incomplete policy resolution");
  if (source.outbound) {
    const auto& target = *pair.outbound;
    KJ_REQUIRE(target != nullptr && target->manifest.tenantId == tenantOf(source.outbound->worker),
        "wrong outbound tenant");
    KJ_REQUIRE(target->manifest.tenantId != source.tenantId || target == pair.source,
        "mixed revisions of one tenant");
  }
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
    versions.emplace(std::move(label), std::move(v));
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
  return it == versions.end() ? nullptr : &it->second;
}

const state::CodeObject* RuntimeRevision::content(const state::CodeKey& key) const {
  if (key.tenantId != tenant->manifest.tenantId) return nullptr;
  auto it = objects.find({key.kind, key.hash});
  return it == objects.end() ? nullptr : &tenant->content->at(it->second);
}

RuntimeClosure bindRuntime(Revision revision, std::string worker, WorkerLimits node,
    const OpenSecret& open, const VersionPins& pins, std::optional<std::string> trial) {
  const auto& m = revision->view()->manifest;
  auto logs = std::make_shared<RuntimeLogs>(RuntimeLogs{
      m.tenantId, m.quotas.logLinesPerSecond, m.quotas.logBufferBytes, {}});
  RuntimeClosure result{revision, {}, logs};
  std::vector<std::string> pending{workerFullId(m.tenantId, worker)};
  while (!pending.empty()) {
    auto id = std::move(pending.back());
    pending.pop_back();
    if (result.workers.contains(id)) continue;
    KJ_REQUIRE(tenantOf(id) == m.tenantId, "foreign binding");
    const auto name = workerNameOf(id);
    const auto& w = m.workers.at(name);
    const auto pin = pins.find(id);
    const bool isTrial = trial && name == worker;
    KJ_REQUIRE(isTrial || pin != pins.end() || w.active.has_value(), "inactive binding target");
    auto label = isTrial ? *trial : pin != pins.end() ? pin->second.versionId : w.active->versionId;
    auto v = revision->version(name, label);
    KJ_REQUIRE(v != nullptr, "unknown version");
    VersionPin selected{id, label, v->contentHash, v->definitionHash};
    KJ_REQUIRE(pin == pins.end() || pin->second == selected, "version pin mismatch");
    KJ_REQUIRE(revision->content({m.tenantId, state::CodeKey::PACKAGE, v->contentHash}) != nullptr,
        "missing package");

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

Revision RuntimeConsumers::retain(const Tenant& view) const {
  auto found = current(view->manifest.tenantId);
  if (found && found->revision->view() == view) return found->revision;
  // A prepared request may finish resolution after an eviction or refresh.
  // Never install its older view back into the resident set.
  return std::make_shared<RuntimeRevision>(view);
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
  if (old && (old->revision->view() == view || old->revision->view()->manifest.revision > m.revision))
    return {};
  auto next = std::make_shared<RuntimeUpdate>(RuntimeUpdate{retain(view), {}});
  if (old) evict(m.tenantId);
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
  return cap == 0 || (required != 0 && cap >= required);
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

PendingPlacement::PendingPlacement(TenantAccess& catalog, RuntimeRequest request)
    : prepared(std::move(request)), source(catalog, prepared.views().source) {
  const auto& pair = prepared.views();
  if (pair.outbound && *pair.outbound != pair.source) outbound.emplace(catalog, *pair.outbound);
}

uint32_t PendingPlacement::requiredMiB(uint32_t nodeMiB, uint32_t sandboxMiB) const {
  const auto& active = prepared.definition().active;
  KJ_REQUIRE(active.has_value(), "placement requires an active Worker");
  uint32_t limit = active->limits.memoryMiB;
  if (!limit) limit = prepared.views().source->manifest.defaultLimits.memoryMiB;
  return clampMemory(limit ? limit : nodeMiB, sandboxMiB);
}

}  // namespace coworkerd::catalog
