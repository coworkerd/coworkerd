#include "dependencies.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <map>
#include <set>
#include <stdexcept>
#include <string_view>

namespace coworkerd::catalog {
namespace {

// The catalog already verified the tenant-local package and asset graph.
// Follow only active Service Bindings from the configured Worker. A policy
// invocation never recursively selects the provider's own outbound policy.
class PolicyView {
public:
  explicit PolicyView(const LoadedTenant& tenant): manifest(tenant.manifest) {
    if (tenant.content) {
      for (auto& object : *tenant.content) {
        auto& key = object.key;
        if (key.kind == state::CodeKey::DEFINITION && key.tenantId == manifest.tenantId)
          definitions.emplace(key.hash, &object);
      }
    }
  }

  bool accepts(const std::string& worker, const std::set<std::string>& environment) {
    try {
      auto target = active(worker);
      if (!target || outboundBindingCollision(environment, *target)) return false;
      std::set<std::string> seen;
      return visit(*target, seen);
    } catch (const kj::Exception&) {
      return false;
    } catch (const std::invalid_argument&) {
      return false;
    }
  }

private:
  const state::Manifest& manifest;
  std::map<std::string_view, const state::CodeObject*> definitions;
  std::map<std::string, VersionDefinition> decoded;

  const VersionDefinition* active(const std::string& id) {
    if (tenantOf(id) != manifest.tenantId) return nullptr;
    if (auto it = decoded.find(id); it != decoded.end()) return &it->second;
    auto it = manifest.workers.find(workerNameOf(id));
    if (it == manifest.workers.end() || !it->second.active) return nullptr;
    auto& worker = it->second;
    auto& pointer = *worker.active;
    auto version = worker.versions.find(pointer.versionId);
    if (version == worker.versions.end() || version->second.definitionHash != pointer.definitionHash)
      return nullptr;

    auto object = definitions.find(pointer.definitionHash);
    if (object == definitions.end()) return nullptr;
    auto definition = state::readDefinition(*object->second);
    if (!definition.hasCode() || definition.workerId != id || definition.versionId != pointer.versionId)
      return nullptr;
    for (auto& secret : definition.secrets) {
      if (!worker.secrets.contains(secret)) return nullptr;
    }
    for (auto& binding : definition.durableObjects) {
      if (binding.database.empty()) {
        auto entry = worker.namespaces.find(binding.className);
        if (!definition.declares(binding.className) || entry == worker.namespaces.end() ||
            entry->second.status != "active") return nullptr;
      } else {
        auto entry = manifest.databases.find(binding.database);
        if (binding.className != DATABASE_CLASS_NAME || entry == manifest.databases.end() ||
            entry->second.status != "active") return nullptr;
      }
    }
    return &decoded.emplace(id, std::move(definition)).first->second;
  }

  bool visit(const VersionDefinition& definition, std::set<std::string>& seen) {
    if (!seen.insert(definition.workerId).second) return true;
    if (seen.size() > MAX_DEPLOYMENT_CLOSURE) return false;
    for (auto& binding : definition.bindings) {
      if (binding.assets) continue;
      auto child = active(binding.workerId);
      if (!child || !visit(*child, seen)) return false;
    }
    return true;
  }
};

// The manifest decoder already rejects duplicate names, NULs and non-finite
// numbers. Apply the tighter policy limits to the parameter object itself.
// A valid overlay always includes the trusted source, even with no params.
std::set<std::string> environmentNames(const TenantOutbound& policy) {
  if (!state::validTenantId(tenantOf(policy.worker)) || !deploymentSafeName(workerNameOf(policy.worker)) ||
      policy.entrypoint.contains('\0') || policy.params.size() > MAX_OUTBOUND_PARAMS_BYTES) return {};
  try {
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec codec;
    codec.setMaxNestingDepth(MAX_OUTBOUND_PARAMS_DEPTH);
    codec.decodeRaw(kj::arrayPtr(policy.params.data(), policy.params.size()), root);
    if (!root.isObject()) return {};
    std::set<std::string> names{OUTBOUND_SOURCE_BINDING};
    for (auto field : root.getObject()) {
      auto name = field.getName();
      if (!names.emplace(name.begin(), name.size()).second) return {};
    }
    return names;
  } catch (const kj::Exception&) {
    return {};
  }
}

}  // namespace

struct Dependencies::State final: TenantAccess::WithdrawalObserver {
  explicit State(TenantAccess& catalog): WithdrawalObserver(catalog) {}
  using WithdrawalObserver::catalog;

  struct Caller {
    uint64_t revision;
    state::ComputationId computation;
    std::optional<TenantOutbound> policy;
    std::string provider;
    std::set<std::string> environment;
    std::optional<bool> valid;
    uint64_t validations = 0;
    size_t waiters = 0;
    bool linked = false;
    kj::Own<kj::PromiseFulfiller<Lookup>> stop;
    kj::ForkedPromise<Lookup> stopped = nullptr;

    bool matches(const state::Manifest& m) const {
      return revision == m.revision && computation == m.computation && policy == m.outbound;
    }

    // The signal belongs to this attachment, not the catalog's shared
    // load. Waking the waiter drops only its branch on the event loop.
    kj::Promise<Lookup> waitFor(kj::Promise<Lookup> read) {
      if (!stop) {
        auto signal = kj::newPromiseAndFulfiller<Lookup>();
        stop = kj::mv(signal.fulfiller);
        stopped = signal.promise.fork();
      }
      return read.exclusiveJoin(stopped.addBranch());
    }

    void wake() noexcept {
      if (stop) {
        stop->fulfill(LookupError::STORAGE_UNAVAILABLE);
        stop = nullptr;
      }
    }

    void validate(PolicyView& view) {
      ++validations;
      valid = view.accepts(policy->worker, environment);
    }
  };
  struct Provider {
    std::map<std::string, std::shared_ptr<Caller>> callers;
    std::weak_ptr<const LoadedTenant> checked;
    uint64_t revision = 0;
    state::ComputationId computation{};
    // Starting or cancelling a recheck says nothing about the resident.
    // A confirmed withdrawal fences even replies already captured by byId.
    uint64_t issued = 0, applied = 0, fenced = 0;

    void invalidate(uint64_t through) noexcept {
      fenced = through;
      checked.reset();
      for (auto& [caller, link] : callers) link->valid.reset();
    }
  };
  std::map<std::string, std::shared_ptr<Caller>> callers;
  std::map<std::string, std::shared_ptr<Provider>> providers;

  void invalidateProvider(const std::string& id) noexcept {
    if (auto it = providers.find(id); it != providers.end()) {
      it->second->invalidate(it->second->issued);
      for (auto& [caller, link] : it->second->callers) link->wake();
    }
  }

  void withdrawn(const std::string& id) noexcept override {
    invalidateProvider(id);
    unlink(id);
  }

  void replaced(const state::Manifest& m) noexcept override {
    auto it = callers.find(m.tenantId);
    if (it != callers.end() && !it->second->matches(m)) unlink(m.tenantId);
  }

  bool current(const std::string& id, const std::shared_ptr<Caller>& link) const {
    auto it = callers.find(id);
    return it != callers.end() && it->second == link;
  }

  // Catalog callbacks only retire edges and signal waiters. In that
  // case the last waking request gives back the pin outside the callback.
  std::shared_ptr<Caller> unlink(const std::string& id) noexcept {
    auto it = callers.find(id);
    if (it == callers.end()) return {};
    auto link = it->second;
    if (link->linked) {
      auto p = providers.find(link->provider);
      p->second->callers.erase(id);
      if (p->second->callers.empty()) providers.erase(p);
    }
    callers.erase(it);
    link->wake();
    return link;
  }

  void detach(const std::string& id) {
    // Explicit detach is outside a notification and can release immediately.
    if (auto link = unlink(id); link && link->waiters) {
      catalog.unpin(id);
      link->waiters = 0;
    }
  }

  void release(const std::string& id, const std::shared_ptr<Caller>& link) {
    if (!link->waiters || --link->waiters) return;
    catalog.unpin(id);
    if (!link->linked && current(id, link)) callers.erase(id);
  }

  std::shared_ptr<Caller> attach(const state::Manifest& source) {
    auto& id = source.tenantId;
    if (auto it = callers.find(id); it != callers.end()) {
      auto& prior = *it->second;
      if (prior.revision > source.revision) return nullptr;
      if (prior.revision == source.revision) {
        if (!prior.matches(source)) return nullptr;
        return it->second;
      }
      detach(id);
    }
    auto link = std::make_shared<Caller>(source.revision, source.computation, source.outbound);
    callers.emplace(id, link);
    if (source.outbound) link->environment = environmentNames(*source.outbound);
    if (!link->environment.empty()) link->provider = tenantOf(source.outbound->worker);
    return link;
  }

  bool connect(const std::string& id, const std::shared_ptr<Caller>& link, const Lookup& resident) {
    auto view = std::get_if<Tenant>(&resident);
    if (!current(id, link) || !view || !*view) return false;
    auto& m = (*view)->manifest;
    if (m.tenantId != id || m.status != "active" || !link->matches(m)) return false;
    auto& provider = providers[link->provider];
    if (!provider) provider = std::make_shared<Provider>();
    provider->callers.emplace(id, link);
    link->linked = true;
    return true;
  }

  // Every request passes the catalog's withdrawal check. The catalog
  // shares cold work below that check, never a previously captured hit.
  kj::Promise<Lookup> read(const std::string& id, std::shared_ptr<TenantAccess::Admission> admission = {}) {
    return kj::evalLater([this, id, admission] { return startLookup(id, admission); })
        .catch_([](kj::Exception&&) -> Lookup { return LookupError::STORAGE_UNAVAILABLE; });
  }

  std::optional<LookupError> apply(const std::string& id, Provider& provider,
      uint64_t ticket, const Lookup& result) {
    if (auto error = std::get_if<LookupError>(&result)) {
      // Admission refusals describe this request and publish no state.
      if (*error != LookupError::NOT_FOUND) return *error;
      if (ticket <= provider.fenced || ticket < provider.applied) return LookupError::STORAGE_UNAVAILABLE;
      provider.invalidate(ticket);
      return *error;
    }
    if (ticket <= provider.fenced) return LookupError::STORAGE_UNAVAILABLE;
    auto& tenant = std::get<Tenant>(result);
    if (!tenant) return LookupError::STORAGE_UNAVAILABLE;
    auto& m = tenant->manifest;
    if (m.tenantId != id || !m.revision || m.revision < provider.revision ||
        (m.revision == provider.revision && m.computation != provider.computation))
      return LookupError::STORAGE_UNAVAILABLE;

    // A periodic recheck can finish first with the identical revision.
    // Serve that request without replacing the more recent observation.
    if (ticket < provider.applied) {
      if (m.status == "active" && m.revision == provider.revision) return std::nullopt;
      return LookupError::STORAGE_UNAVAILABLE;
    }
    provider.applied = ticket;
    provider.revision = m.revision;
    provider.computation = m.computation;
    if (m.status != "active") {
      provider.invalidate(ticket);
      return m.status == "deleting" ? LookupError::NOT_FOUND : LookupError::STORAGE_UNAVAILABLE;
    }
    if (provider.checked.lock() != tenant) {
      PolicyView view(*tenant);
      for (auto& [caller, link] : provider.callers) link->validate(view);
      provider.checked = tenant;
    }
    return std::nullopt;
  }
};

Dependencies::Dependencies(TenantAccess& catalog): state(std::make_unique<State>(catalog)) {}
Dependencies::~Dependencies() = default;

kj::Promise<ResolvedTenants> Dependencies::resolve(Tenant source) {
  if (!source || !state::validTenantId(source->manifest.tenantId) || !source->manifest.revision ||
      source->manifest.status != "active")
    co_return LookupError::STORAGE_UNAVAILABLE;
  auto& id = source->manifest.tenantId;
  auto link = state->attach(source->manifest);
  if (!link) co_return LookupError::STORAGE_UNAVAILABLE;
  if (!link->policy) co_return RequestTenants{source, std::nullopt};
  if (link->provider.empty()) co_return LookupError::NOT_FOUND;
  if (link->provider == id) {
    if (!link->valid) {
      PolicyView view(*source);
      link->validate(view);
    }
    if (!*link->valid) co_return LookupError::NOT_FOUND;
    co_return RequestTenants{source, source};
  }

  // Loading the provider may itself need a slot. Keep the selected caller
  // resident during that wait, without creating idle A -> B -> A pins.
  if (!link->waiters) {
    try {
      state->catalog.pin(source);
    } catch (const kj::Exception&) {
      state->detach(id);
      co_return LookupError::STORAGE_UNAVAILABLE;
    }
  }
  ++link->waiters;
  KJ_DEFER(state->release(id, link));
  if (!link->linked) {
    // Pinning is by id. Before installing a reverse edge, check the
    // identity in that pinned slot. This is a resident hit, never a
    // second route selection or a replacement for the winning snapshot.
    auto resident = co_await link->waitFor(kj::evalNow([&] { return state->catalog.byId(id); })
        .catch_([](kj::Exception&&) -> Lookup { return LookupError::STORAGE_UNAVAILABLE; }));
    if (!state->connect(id, link, resident)) co_return LookupError::STORAGE_UNAVAILABLE;
  }
  auto provider = state->providers.at(link->provider);
  auto ticket = ++provider->issued;
  auto admission = std::make_shared<TenantAccess::Admission>();
  auto result = co_await link->waitFor(state->read(link->provider, admission));
  // Withdrawal can win the race with delivery, even for an already
  // refused request. Its admission error cannot publish provider state.
  if (admission->refusal) co_return *admission->refusal;
  if (!state->current(id, link)) co_return LookupError::STORAGE_UNAVAILABLE;
  if (auto error = state->apply(link->provider, *provider, ticket, result)) co_return *error;
  auto& target = std::get<Tenant>(result);
  // A new caller may have joined an already checked provider.
  if (!link->valid) {
    PolicyView view(*target);
    link->validate(view);
  }
  if (!*link->valid) co_return LookupError::NOT_FOUND;
  co_return RequestTenants{source, target};
}

std::optional<RequestTenants> Dependencies::resident(const Tenant& source) const {
  if (!source || source->manifest.status != "active" || !state->catalog.isCurrent(source)) return {};
  const auto& m = source->manifest;
  if (!m.outbound) return RequestTenants{source, std::nullopt};
  auto it = state->callers.find(m.tenantId);
  if (it == state->callers.end()) return {};
  const auto& link = *it->second;
  if (!link.matches(m) || !link.valid.value_or(false)) return {};
  if (link.provider == m.tenantId) return RequestTenants{source, source};
  if (!link.linked) return {};
  auto provider = state->providers.at(link.provider)->checked.lock();
  if (!provider || !state->catalog.isCurrent(provider)) return {};
  return RequestTenants{source, std::move(provider)};
}

uint64_t Dependencies::validationCount(const std::string& id) const {
  return state->callers.at(id)->validations;
}

bool Dependencies::hasValidation(const std::string& id) const {
  auto it = state->callers.find(id);
  return it != state->callers.end() && it->second->valid.has_value();
}

std::vector<std::string> Dependencies::dependents(const std::string& id) const {
  std::vector<std::string> result;
  if (auto it = state->providers.find(id); it != state->providers.end()) {
    for (auto& [caller, link] : it->second->callers) result.push_back(caller);
  }
  return result;
}

kj::Promise<void> Dependencies::refresh(std::string id) {
  auto it = state->providers.find(id);
  if (it == state->providers.end()) co_return;
  auto provider = it->second;
  auto ticket = ++provider->issued;
  auto result = co_await state->read(id);
  // A retarget can empty this group while the read is in flight. Its
  // failure still belongs to the poll that started it.
  auto error = state->apply(id, *provider, ticket, result);
  KJ_REQUIRE(!error || *error == LookupError::NOT_FOUND, "outbound provider refresh failed", id.c_str());
}

void Dependencies::evicted(const std::string& id) {
  state->detach(id);
  state->invalidateProvider(id);
}

}  // namespace coworkerd::catalog
