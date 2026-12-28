#pragma once

#include "dependencies.h"
#include "namespace-owner.h"
#include "package-directory.h"
#include "deployment.h"
#include "trial-diagnostic.h"

#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace coworkerd::catalog {

// The accepting loop, direct ingress and assets share the prepared request.
// The hostname check precedes even cached selection. Only nullopt delegates
// to the catalog, which expects the original authority and path.
inline std::string runtimeHostname(std::string authority) {
  const auto colon = authority.find(':');
  if (colon != std::string::npos && colon + 1 < authority.size() &&
      authority.find_first_not_of("0123456789", colon + 1) == std::string::npos)
    authority.resize(colon);
  return requestHost(authority);
}
struct RuntimeRoute {
  Tenant source;
  std::string worker;
  // Forwarded calls retain the complete table from the sending revision.
  SharedVersionPins forwarded = {};
  bool prospective = false;
};
using RouteLookup = std::function<kj::Promise<Lookup>(std::string, std::string)>;
using RuntimeSelection = std::variant<RuntimeRoute, LookupError>;
kj::Promise<RuntimeSelection> selectRuntimeRoute(std::string authority, std::string path,
    std::string defaultHost, std::optional<Lookup> checked, RouteLookup lookup);

class RuntimeRevision;
class RuntimeConsumers;
using Revision = std::shared_ptr<const RuntimeRevision>;

// Construct only after successful policy resolution. Pass by value to
// forwarding and content callbacks. A later admission gets its own pair.
class RuntimeRequest {
public:
  RuntimeRequest(const RuntimeConsumers&, RuntimeRoute selected, RequestTenants resolved,
      Revision selectedIndex = {});
  const RequestTenants& views() const { return pair; }
  const std::string& worker() const { return name; }
  // A forwarded Worker can predate its first appearance on this node.
  const state::Worker* definition() const {
    const auto& workers = pair.source->manifest.workers;
    auto it = workers.find(name);
    return it == workers.end() ? nullptr : &it->second;
  }
  bool forwarded() const { return bool(locks); }

private:
  friend class RuntimeConsumers;
  friend class PendingPlacement;
  bool prospective;
  Revision sourceIndex, policyIndex;
  SharedVersionPins locks;
  RequestTenants pair;
  std::string name;
};

// Build one index per published revision. No cache entry is keyed by a
// package hash alone. Identical bytes do not imply identical bindings.
class RuntimeRevision {
public:
  explicit RuntimeRevision(Tenant);
  const Tenant& view() const { return tenant; }
  const VersionDefinition* version(const std::string& worker, const std::string& label) const;
  const state::CodeObject* content(const state::CodeKey&) const;
  // Decoded at the first request that needs it and kept as long as this
  // revision. On CONTROL, where requests are bound. Null for a package that
  // this revision does not hold.
  SharedDirectory directory(const state::CodeKey&) const;
  uint32_t maxMemoryMiB() const { return maximum; }

private:
  Tenant tenant;
  std::map<std::pair<state::CodeKey::Kind, std::string>, size_t> objects;
  std::map<std::pair<std::string, std::string>, VersionDefinition> versions;
  mutable std::map<std::string, SharedDirectory> directories;
  uint32_t maximum = 0;
};

using OpenSecret = std::function<std::optional<std::string>(
    const state::SecretIdentity&, const state::SealedSecret&)>;

struct RuntimeLogs {
  std::string tenant;
  uint64_t linesPerSecond, bufferBytes;
  std::vector<std::string> redactions;
};

struct BoundWorker {
  VersionPin pin;
  WorkerLimits limits;
  std::map<std::string, std::string> secrets;
};

struct RuntimeClosure {
  Revision revision;
  std::map<std::string, BoundWorker> workers;
  // A draining generation can keep just this part through its final output.
  std::shared_ptr<const RuntimeLogs> logs;
  // Keep fetched pins private to this request. They never reinstall a
  // retired label in the receiving node's manifest.
  std::map<std::pair<state::CodeKey::Kind, std::string>, state::CodeObject> fetched;
  std::map<std::string, VersionDefinition> locked;
  std::map<std::string, SharedDirectory> directories;  // of the fetched packages
  const state::CodeObject* content(const state::CodeKey&) const;
  SharedDirectory directory(const state::CodeKey&) const;
  const VersionDefinition& definition(const std::string& workerId) const;
};

// Forwarded calls can supply exact pins for the service binding closure.
// Activation trials use the proposed active pointer, just like activation.
RuntimeClosure bindRuntime(Revision, std::string worker, WorkerLimits node,
    const OpenSecret&, const VersionPins& pins = {},
    const state::ReadContent& read = {});

// #550 verifies the stored identity, attachment and declared inputs.
// bind checks runtime settings and authenticates secrets for both trees,
// even on cache hits. A failure aborts preparation before any dispatch.
// Only a source without an attachment can return an empty outbound.
struct RuntimeExecution {
  RuntimeClosure source;
  std::optional<RuntimeClosure> outbound;
};

// Only verified catalog publications reach this single-loop adapter.
// The dependency module supplies loaded callers of the changed provider.
// Ticket identity also fences delayed retries on an unchanged caller.
struct RuntimeUpdate {
  Revision revision;
  std::optional<std::string> error;
  bool retry = false;
};
using RuntimeTicket = std::shared_ptr<const RuntimeUpdate>;
class RuntimeConsumers {
public:
  std::vector<RuntimeTicket> publish(Tenant, std::span<const std::string> callers);
  std::vector<RuntimeTicket> deleted(const std::string& id, std::span<const std::string> callers);
  void evict(const std::string& id);
  RuntimeTicket current(const std::string& id) const;
  // What is known now of a tenant whose calls may still be running. Nothing while it is being read again or is not in the
  // cache: neither says anything about the tenant. A deletion is known of a tenant that was in the cache when it was found.
  struct Standing {
    bool deleted = false;
    uint64_t revision = 0;
    bool privateNetwork = false, outbound = false;
  };
  std::optional<Standing> standing(const std::string& id) const;
  // Synchronous node status on CONTROL. RuntimeRevision has verified each
  // active definition. No cold reads or retired request snapshots here.
  template <typename Visit>
  void visitActiveWorkers(Visit visit) const {
    for (const auto& [id, ticket]: loaded) {
      for (const auto& [name, worker]: ticket->revision->view()->manifest.workers) {
        if (worker.active) visit(workerFullId(id, name), worker.active->limits);
      }
    }
  }

  Revision retain(const Tenant&) const;
  RuntimeExecution bind(const RuntimeRequest&, WorkerLimits node, const OpenSecret&,
      const state::ReadContent& read = {}) const;
  bool finish(const RuntimeTicket&, std::optional<std::string> error, bool retry);
  uint32_t maxNamedMemoryMiB() const;

private:
  std::map<std::string, RuntimeTicket> loaded;
  std::set<std::string> gone;  // deleted; an id is not used again
  std::multiset<uint32_t> maxima;
  void refresh(std::vector<RuntimeTicket>& work, const std::string& id,
      std::span<const std::string> callers);
};

// Keep the refusal type in the outage adapter. It sees lookup errors
// separately from a failed required policy and resolves only a match.
template <class Refusal>
kj::Promise<std::variant<RuntimeRequest, Refusal>> prepareRuntimeRequest(
    const RuntimeConsumers& runtime, RuntimeSelection selection,
    std::function<kj::Promise<std::variant<RequestTenants, Refusal>>(Lookup)> prepare) {
  auto* winner = std::get_if<RuntimeRoute>(&selection);
  Lookup result = winner ? Lookup{winner->source} : Lookup{std::get<LookupError>(selection)};
  auto index = winner ? runtime.retain(winner->source) : nullptr;
  auto resolved = co_await prepare(std::move(result));
  if (auto failure = std::get_if<Refusal>(&resolved)) co_return std::move(*failure);
  co_return RuntimeRequest(runtime, std::get<RuntimeRoute>(std::move(selection)),
      std::get<RequestTenants>(std::move(resolved)), std::move(index));
}

// A proposal keeps the base tenant id, revision and computation until
// commit. Its pointer, limits and content are prospective. Use a private
// dependency graph for prepare and the live catalog for provider reads.
// Recheck the base and any pending refresh before using even a refusal.
// nullopt means discard this trial. Bind a success normally without pins.
struct RuntimeTrial {
  Revision base;
  RuntimeRoute proposed;
  bool current(const RuntimeConsumers&) const;
};

template <class Refusal>
kj::Promise<std::optional<std::variant<RuntimeRequest, Refusal>>> prepareRuntimeTrial(
    const RuntimeConsumers& runtime, CatalogSource& store, RuntimeTrial trial,
    std::function<kj::Promise<std::variant<RequestTenants, Refusal>>(Lookup)> prepare,
    std::function<bool(const Tenant&)> ready, TrialDiagnostic* diagnostic = nullptr) {
  if (!trial.current(runtime)) co_return std::nullopt;
  // The live revision index has the same key and different inputs.
  RuntimeConsumers isolated;
  trial.proposed.prospective = true;
  auto result = co_await prepareRuntimeRequest<Refusal>(isolated, trial.proposed, std::move(prepare));
  // A writer may have stopped before announcing a commit. A resident hit
  // cannot establish the latest revision. Check section 5 after the wait,
  // then fence any local invalidation that raced this read.
  const auto& base = trial.base->view()->manifest;
  auto fresh = co_await store.read(base.tenantId);
  if (!fresh || fresh->status != "active") {
    if (diagnostic) diagnostic->kind = fresh ? "base-unavailable" : "base-not-found";
    co_return std::nullopt;
  }
  if (fresh->tenantId != base.tenantId || fresh->revision != base.revision) {
    if (diagnostic) diagnostic->kind = TrialDiagnostic::storedRevisionFailure(*fresh, base.tenantId, base.revision);
    co_return std::nullopt;
  }
  if (fresh->computation != base.computation) {
    if (diagnostic) diagnostic->kind = "computation-mismatch";
    co_return std::nullopt;
  }
  if (!trial.current(runtime) || !ready(trial.base->view())) co_return std::nullopt;
  co_return std::move(result);
}

// Zero means uncapped. The pool records this value at spawn and reports
// that same value for the rest of the generation's life.
uint32_t generationCap(uint32_t nodeMiB, uint32_t maximumMiB, uint32_t sandboxMiB);

enum class Placement { COVERED, REQUEST_ROTATION, WAIT, REFUSE };

// One per pool slot, owned by the placement loop. Use the pool's automatic
// rotation retry interval. The pool also deduplicates queued and running
// rotations. The gate never queues a request or extends a deadline.
class GenerationGate {
public:
  explicit GenerationGate(uint32_t retryMs);
  Placement check(uint64_t nowMs, uint64_t deadlineMs, uint32_t requiredMiB,
      std::span<const uint32_t> eligibleCaps, uint32_t nextCap, bool rotating);

private:
  uint32_t interval;
  std::optional<uint64_t> last;
};

// TenantAccess outlives all pending placements and ownerships.
class Residency {
public:
  Residency(TenantAccess&, const Tenant&);
  Residency(const Residency&) = delete;
  Residency& operator=(const Residency&) = delete;
  ~Residency();

private:
  TenantAccess& catalog;
  std::string tenantId;
};

class PendingPlacement {
public:
  // Null means the ordinary pre-dispatch admission refusal. Either
  // resident may have left the catalog while resolving the pair.
  static std::unique_ptr<PendingPlacement> admit(TenantAccess&, RuntimeRequest);
  const RuntimeRequest& request() const { return prepared; }
  uint32_t requiredMiB(uint32_t nodeMiB, uint32_t sandboxMiB) const;
  // Use both when requesting a rotation and at spawn while this placement
  // is pending. Only a trial adds private demand to the published maximum.
  uint32_t nextCap(const RuntimeConsumers&, uint32_t nodeMiB, uint32_t sandboxMiB) const;

private:
  PendingPlacement(TenantAccess&, RuntimeRequest);
  RuntimeRequest prepared;
  Residency source;
  std::optional<Residency> outbound;
};

// The namespace resolver supplies the current manifest match before
// dispatch. Errors defer work. Only a separate deletion notice can drain
// an existing root. Durable quotas and fencing records stay in the log.
using ResolveOwner = std::function<kj::Promise<OwnerLookup>(std::string)>;
// Takeover and adoption omit the object id and can recover a paused
// class. Object dispatch supplies its id. Keep a paused alarm pending.
// Resolve again after each wait and apply the namespace resolver's final
// class, term and object checks in the same turn as dispatch.
// D1 always uses the namespace's single root, including on a cold call.
kj::Promise<OwnerLookup> runtimeOwner(std::string namespaceId, uint32_t shard, ResolveOwner,
    std::optional<std::string> objectId = {});

// An ownership pins the resident by id. Only requests keep old content.
using RuntimeOwnership = Residency;

// The caller keeps the grant through shard release. The synchronous
// installation must still check its local fence after the last await.
kj::Promise<std::unique_ptr<RuntimeOwnership>> acquireRuntimeTerm(state::NamespaceReader&,
    TenantAccess&, NamespaceOwner, std::function<kj::Promise<bool>()> create,
    std::function<bool(const NamespaceOwner&)> current);

// Only the restore path supplies a verified reservation. It verifies D1
// source and destination roots and operation identity before constructing it.
struct RuntimeSeed {
  std::string tenant, database, destination, operation;
  state::RestoreIntent intent;
  bool operator==(const RuntimeSeed&) const = default;
};
// One target write, never a reusable permission to copy. The restore adapter
// must serialize admission for this exact reservation with activation across
// nodes. Exclude new writes and settle or fence outstanding writes before
// publishing activation, even if a caller cancels its promise. A read alone
// cannot provide that guarantee. A late retry checks the live receipt in
// the restore path. True means the write completed, not that restore did.
using FencedSeedWrite = std::function<kj::Promise<bool>(RuntimeSeed)>;
kj::Promise<bool> tryRuntimeSeedWrite(state::NamespaceReader&, CatalogSource&, RuntimeSeed,
    std::optional<RuntimeSeed> registered, std::function<Tenant()> currentReservation,
    FencedSeedWrite writeIfReserved);

}  // namespace coworkerd::catalog
