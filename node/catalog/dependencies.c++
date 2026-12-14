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

struct Dependencies::State {
  explicit State(TenantAccess& catalog): catalog(catalog) {}
  TenantAccess& catalog;

  struct Caller {
    uint64_t revision;
    state::ComputationId computation;
    std::optional<TenantOutbound> policy;
    std::string provider;
    std::set<std::string> environment;
    std::optional<bool> valid;
  };
  struct Read {
    kj::ForkedPromise<Lookup> result;
  };
  struct Provider {
    std::map<std::string, std::shared_ptr<Caller>> callers;
    // The last branch cancels an abandoned read. A refresh replaces the
    // token before starting I/O, even while the first lookup is waiting.
    std::weak_ptr<Read> pending;
    std::weak_ptr<const LoadedTenant> checked;
    uint64_t revision = 0;
  };
  std::map<std::string, std::shared_ptr<Caller>> callers;
  std::map<std::string, std::shared_ptr<Provider>> providers;

  void detach(const std::string& id) {
    auto it = callers.find(id);
    if (it == callers.end()) return;
    if (auto p = providers.find(it->second->provider); p != providers.end()) {
      p->second->callers.erase(id);
      if (p->second->callers.empty()) providers.erase(p);
    }
    callers.erase(it);
  }

  std::shared_ptr<Caller> attach(const state::Manifest& source) {
    auto& id = source.tenantId;
    if (auto it = callers.find(id); it != callers.end()) {
      auto& prior = *it->second;
      if (prior.revision > source.revision) return nullptr;
      if (prior.revision == source.revision) {
        if (prior.computation != source.computation || prior.policy != source.outbound) return nullptr;
        return it->second;
      }
      detach(id);
    }
    auto link = std::make_shared<Caller>(source.revision, source.computation, source.outbound);
    callers.emplace(id, link);
    if (source.outbound) link->environment = environmentNames(*source.outbound);
    if (!link->environment.empty()) {
      link->provider = tenantOf(source.outbound->worker);
      if (link->provider != id) {
        auto& provider = providers[link->provider];
        if (!provider) provider = std::make_shared<Provider>();
        provider->callers.emplace(id, link);
      }
    }
    return link;
  }

  std::shared_ptr<Read> read(const std::string& id, Provider& provider, bool refresh) {
    if (!refresh) {
      if (auto pending = provider.pending.lock()) return pending;
    }
    // Consult the catalog even for a warm view. A withdrawn resident must
    // stop serving immediately. A catalog hit needs no storage read.
    auto result = kj::evalLater([this, id] { return catalog.byId(id); })
        .catch_([](kj::Exception&&) -> Lookup { return LookupError::STORAGE_UNAVAILABLE; });
    auto next = std::make_shared<Read>(result.fork());
    provider.pending = next;
    return next;
  }

  // Check the token and publish all affected verdicts without yielding.
  // Only immutable request pairs keep code alive after catalog eviction.
  std::optional<LookupError> apply(const std::string& id, Provider& provider,
      const std::shared_ptr<Read>& read, const Lookup& result) {
    if (provider.pending.lock() != read) return LookupError::STORAGE_UNAVAILABLE;
    if (auto error = std::get_if<LookupError>(&result)) {
      if (*error == LookupError::NOT_FOUND) provider.checked.reset();
      return *error;
    }
    auto& tenant = std::get<Tenant>(result);
    if (!tenant || tenant->manifest.tenantId != id || !tenant->manifest.revision ||
        tenant->manifest.revision < provider.revision) return LookupError::STORAGE_UNAVAILABLE;
    provider.revision = tenant->manifest.revision;
    if (tenant->manifest.status != "active") {
      provider.checked.reset();
      return tenant->manifest.status == "deleting" ? LookupError::NOT_FOUND : LookupError::STORAGE_UNAVAILABLE;
    }
    if (provider.checked.lock() != tenant) {
      PolicyView view(*tenant);
      for (auto& [caller, link] : provider.callers) {
        link->valid = view.accepts(link->policy->worker, link->environment);
      }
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
    if (!link->valid) link->valid = PolicyView(*source).accepts(link->policy->worker, link->environment);
    if (!*link->valid) co_return LookupError::NOT_FOUND;
    co_return RequestTenants{source, source};
  }

  // Loading the provider may itself need a slot. Keep the selected caller
  // resident during that wait, without creating idle A -> B -> A pins.
  try {
    state->catalog.pin(source);
  } catch (const kj::Exception&) {
    state->detach(id);
    co_return LookupError::STORAGE_UNAVAILABLE;
  }
  KJ_DEFER(state->catalog.unpin(id));
  auto provider = state->providers.at(link->provider);
  auto read = state->read(link->provider, *provider, false);
  auto result = co_await read->result.addBranch();
  auto current = state->callers.find(id);
  if (current == state->callers.end() || current->second != link) co_return LookupError::STORAGE_UNAVAILABLE;
  if (auto error = state->apply(link->provider, *provider, read, result)) co_return *error;
  auto& target = std::get<Tenant>(result);
  // A new caller may have joined an already checked provider.
  if (!link->valid) link->valid = PolicyView(*target).accepts(link->policy->worker, link->environment);
  if (!*link->valid) co_return LookupError::NOT_FOUND;
  co_return RequestTenants{source, target};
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
  auto read = state->read(id, *provider, true);
  auto result = co_await read->result.addBranch();
  if (provider->callers.empty()) co_return;
  auto error = state->apply(id, *provider, read, result);
  KJ_REQUIRE(!error || *error == LookupError::NOT_FOUND, "outbound provider refresh failed", id.c_str());
}

void Dependencies::evicted(const std::string& id) {
  state->detach(id);
  if (auto it = state->providers.find(id); it != state->providers.end()) {
    it->second->pending.reset();
    it->second->checked.reset();
  }
}

}  // namespace coworkerd::catalog
