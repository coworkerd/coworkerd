#include "tenant-catalog.h"
#include "trial-diagnostic.h"

#include "support.h"

#include <kj/debug.h>
#include <kj/vector.h>

#include <algorithm>
#include <charconv>
#include <list>
#include <map>
#include <set>
#include <utility>

namespace coworkerd::catalog {
namespace {
using namespace state;

struct Name {
  enum { ID, HOST } kind;
  std::string value;
  auto operator<=>(const Name&) const = default;
};

std::string catalogHost(std::string host) {
  // Strip only a decimal port. Other colons leave an invalid hostname.
  auto colon = host.find(':');
  if (colon != std::string::npos && colon + 1 < host.size() &&
      host.find_first_not_of("0123456789", colon + 1) == std::string::npos)
    host.resize(colon);
  return requestHost(host);
}

struct Binding {
  const ManifestNamespace& entry;
  NamespaceRegistration::Kind kind;
};

std::vector<Binding> activeNamespaces(const Manifest& manifest) {
  std::vector<Binding> result;
  for (auto& [workerName, worker] : manifest.workers) {
    for (auto& [name, entry] : worker.namespaces)
      if (entry.status == "active") result.push_back({entry, NamespaceRegistration::CLASS});
  }
  for (auto& [name, entry] : manifest.databases)
    if (entry.status == "active") result.push_back({entry, NamespaceRegistration::DATABASE});
  return result;
}

bool failed(const Lookup& result, LookupError error) {
  auto failure = std::get_if<LookupError>(&result);
  return failure && *failure == error;
}

// Estimate retained bytes once at publication. Fixed allowances include
// the tenant's catalog, progress and runtime indexes and tree nodes.
// Count versions even when inactive. Allow a second copy of definitions
// for decoded state and of sealed bytes for opened secrets. Detached
// snapshots, in-flight I/O and the directory cache have separate lifetimes.
uint64_t residentBytes(const LoadedTenant& tenant) {
  const auto& m = tenant.manifest;
  uint64_t bytes = 2048 + 8 * m.tenantId.capacity() + m.writer.capacity() + m.deletion.capacity();
  if (m.note) bytes += m.note->capacity();
  if (m.outbound)
    bytes += 256 + m.outbound->worker.capacity() + m.outbound->entrypoint.capacity() + m.outbound->params.capacity();
  for (const auto& [host, pair]: m.hostnames)
    bytes += 768 + 6 * host.capacity() + 4 * pair.number.capacity() + 3 * m.tenantId.capacity();
  bytes += tenant.verified.capacity() * sizeof(Claim);
  for (const auto& [name, worker]: m.workers) {
    bytes += 512 + 4 * name.capacity();
    if (worker.active)
      bytes += 384 + worker.active->versionId.capacity() + worker.active->definitionHash.capacity();
    for (const auto& [label, version]: worker.versions)
      bytes += 160 + label.capacity() + version.definitionHash.capacity();
    bytes += worker.routes.capacity() * sizeof(ManifestRoute);
    for (const auto& route: worker.routes)
      bytes += 96 + route.host.capacity() + route.pathPrefix.capacity();
    for (const auto& [key, secret]: worker.secrets)
      bytes += 384 + 2 * key.capacity() + name.capacity() + secret.keyFingerprint.capacity() +
          secret.value.nonce.capacity() + 2 * secret.value.ciphertext.capacity();
    for (const auto& [key, ns]: worker.namespaces)
      bytes += 256 + key.capacity() + ns.id.capacity();
  }
  // Restore identifiers and image digests have bounded size.
  for (const auto& [name, db]: m.databases)
    bytes += 192 + sizeof(DatabaseEntry) + name.capacity() + db.id.capacity() +
        (db.restore ? 512 : 0) + (db.restoreReceipt ? 512 : 0);
  bytes += tenant.content->capacity() * sizeof(CodeObject);
  for (const auto& object: *tenant.content)
    bytes += 512 + object.key.tenantId.capacity() + object.key.hash.capacity() + 2 * object.bytes.capacity();
  if (tenant.packages) bytes += 256 * tenant.packages->size();
  return bytes;
}

// One FIFO for both kinds of miss. A miss ends with the change that names
// it, with a gap in the changes or by its place in the FIFO. Its age ends
// nothing: no request waits for a second look at a name nobody owns. A use
// after negativeTtlMs starts that look beside the request (recheckMiss()),
// for a writer can stop between its commit and its announcement.
class Misses {
  struct Entry {
    Name name;
    uint64_t at;
    uint64_t slot;  // highest claim checked for an unowned host, zero if none
    std::shared_ptr<const void> lifetime;
    uint64_t tried;  // the start of the last look, whatever came of it
  };
  std::list<Entry> fifo;
  std::map<Name, std::list<Entry>::iterator> entries;
  uint64_t since = 0, used = 0;

public:
  std::optional<TenantCatalog::PathProof> proof(const std::string& host, const CatalogLimits& limits) {
    auto it = entries.find({Name::HOST, host});
    if (it == entries.end()) return {};
    auto& entry = *it->second;
    if (!entry.lifetime) entry.lifetime = std::make_shared<char>();
    return TenantCatalog::PathProof{entry.lifetime, entry.at, limits.negativeTtlMs};
  }

  std::optional<uint64_t> find(const Name& name) const {
    auto it = entries.find(name);
    if (it == entries.end()) return {};
    return it->second->slot;
  }

  // Once for each negativeTtlMs in which the miss is used.
  bool due(const Name& name, uint64_t now, const CatalogLimits& limits) {
    auto it = entries.find(name);
    if (it == entries.end() || now - it->second->tried < limits.negativeTtlMs) return false;
    it->second->tried = now;
    return true;
  }

  void erase(const Name& name, std::optional<uint64_t> beforeSlot = {}) {
    if (auto found = entries.find(name); found != entries.end()) {
      if (beforeSlot && found->second->slot >= *beforeSlot) return;
      fifo.erase(found->second);
      entries.erase(found);
    }
  }

  void clear() {
    entries.clear();
    fifo.clear();
  }

  void remember(const Name& name, uint64_t slot, uint64_t now, const CatalogLimits& limits) {
    if (!limits.maxNegativeEntries || !limits.negativeTtlMs) return;
    erase(name);
    if (entries.size() == limits.maxNegativeEntries) erase(fifo.front().name);
    entries.emplace(name, fifo.insert(fifo.end(), {name, now, slot, {}, now}));
  }

  uint64_t remainingMs(uint64_t now, const CatalogLimits& limits) const {
    const auto elapsed = now - since;
    return used < limits.missesPerWindow || elapsed >= limits.windowMs ? 0 : limits.windowMs - elapsed;
  }

  // Reserve a read before starting I/O, including reads which may fail.
  // Cache hits and followers of an existing load cost nothing.
  bool admit(uint64_t now, const CatalogLimits& limits) {
    if (now - since >= limits.windowMs) {
      since = now;
      used = 0;
    }
    if (used >= limits.missesPerWindow) return false;
    ++used;
    return true;
  }
};
}  // namespace

struct TenantCatalog::State {
  TenantCatalog& catalog;
  CatalogSource& source;
  CatalogLimits limits;
  const ContentGraph& graph;
  CatalogEvents* events;
  std::string defaultHost;
  State(TenantCatalog& catalog, CatalogSource& source, CatalogLimits limits,
      std::string defaultHost, const ContentGraph& graph, CatalogEvents* events)
      : catalog(catalog), source(source), limits(limits), graph(graph), events(events),
        defaultHost(catalogHost(std::move(defaultHost))) {}

  using Revisions = std::map<std::string, uint64_t>;
  struct Progress {
    // Delivery numbers are local to this catalog. Forgetting a writer
    // also detaches its unfinished work, even if the id appears again.
    uint64_t first = 0, lastSeen = 0;
    uint64_t applied = 0, through = 0;
    unsigned pending = 0;
    bool failed = false;
    Revisions retry;
  };
  uint64_t delivery = 0;
  unsigned retirementChecks = 0;
  std::map<std::string, Progress> progress;
  Misses misses;

  // The LRU contains only evictable entries. Count default and ownership
  // pins in both the total and the non-evictable subset.
  CatalogUsage usage;
  std::set<std::string> withdrawn;
  LookupError full() {
    ++usage.refusals;
    return LookupError::CACHE_FULL;
  }

  struct Resident {
    Tenant tenant;
    uint64_t checked, pins, bytes;
    std::list<std::string>::iterator position;
    // Preserve the last failed read's floor for targeted retries and
    // handoff on eviction. A full recheck may retire a writer's retries.
    uint64_t retryFloor = 0;
    bool unavailable = false;
    bool gap = false;  // a notice was lost, and no full read has succeeded since
  };
  std::list<std::string> lru;
  std::map<std::string, Resident> residents;
  std::map<std::string, Claim> owners;  // only verified, resident pairs

  static bool sameClaim(const Claim& a, const Claim& b) {
    return a.sequence == b.sequence && a.tenantId == b.tenantId &&
        a.number == b.number && a.hostname == b.hostname;
  }

  bool current(const Claim& claim) const {
    auto it = owners.find(claim.hostname);
    return it != owners.end() && sameClaim(it->second, claim);
  }

  Tenant view(Resident& item, bool requested = true) {
    auto invalid = [&](const Claim& proof) { return !current(proof); };
    if (std::ranges::any_of(item.tenant->verified, invalid)) {
      auto next = std::make_shared<LoadedTenant>(*item.tenant);
      std::erase_if(next->verified, invalid);
      item.tenant = std::move(next);
    }
    if (requested) touch(item);
    return item.tenant;
  }

  void touch(Resident& item) {
    if (item.position != lru.end()) lru.splice(lru.end(), lru, item.position);
  }

  void forgetClaims(const Resident& item) {
    for (auto& claim : item.tenant->verified) {
      auto it = owners.find(claim.hostname);
      if (it != owners.end() && sameClaim(it->second, claim)) owners.erase(it);
    }
  }

  // A confirmed failure invalidates a resident for new requests. Retain
  // ownership pins and existing request snapshots until their owners release
  // them. Only a successful publication makes this resident selectable again.
  void withdraw(Resident& item) {
    forgetClaims(item);
    item.unavailable = true;
    withdrawn.insert(item.tenant->manifest.tenantId);
    if (events) events->withdrawn(item.tenant->manifest.tenantId);
    catalog.notifyWithdrawal(item.tenant->manifest.tenantId);
  }

  void invalidRegistration(const Manifest& manifest, const Binding& binding) {
    auto& id = manifest.tenantId;
    auto& ns = binding.entry.id;
    KJ_LOG(ERROR, "invalid namespace registration", id.c_str(), ns.c_str());
    for (auto& [worker, detail] : manifest.workers) {
      if (binding.kind == NamespaceRegistration::CLASS &&
          !std::ranges::any_of(detail.namespaces, [&](auto& pair) { return pair.second.id == ns; })) continue;
      for (auto& [label, version] : detail.versions) {
        auto name = id + "/" + worker + "@" + label;
        KJ_LOG(ERROR, "version withheld for invalid registration", name.c_str(), ns.c_str());
      }
    }
    auto it = residents.find(id);
    if (it != residents.end() && std::ranges::any_of(activeNamespaces(it->second.tenant->manifest),
            [&](const Binding& b) { return b.entry.id == ns; })) withdraw(it->second);
  }

  void remove(const std::string& id, bool deleted = false) {
    if (events) events->retired(id, deleted);
    withdrawn.erase(id);
    auto it = residents.find(id);
    if (it == residents.end()) return;
    // A hostname lookup may have joined an ID refresh before eviction.
    // Reissue its now-retired ticket even if no further caller arrives.
    if (!deleted) {
      if (auto read = pending.find({Name::ID, id}); read != pending.end()) {
        auto& load = *read->second;
        load.retired = true;
        load.minimum = std::max(load.minimum, it->second.retryFloor);
        if (load.foreground) load.invalidate(0);
      }
    }
    forgetClaims(it->second);
    catalog.notifyWithdrawal(it->first);
    auto& item = it->second;
    usage.residentBytes -= item.bytes;
    if (item.position == lru.end()) usage.pinnedBytes -= item.bytes;
    else lru.erase(item.position);
    residents.erase(it);
  }

  bool evictOne() {
    if (lru.empty()) return false;
    remove(lru.front());
    ++usage.evictions;
    return true;
  }

  Lookup publish(const std::string& id, Tenant tenant, bool requested, uint64_t serial) {
    auto it = residents.find(id);
    bool replacing = it != residents.end();
    const uint64_t oldBytes = replacing ? it->second.bytes : 0;
    const uint64_t bytes = std::max(limits.minResidentBytes, residentBytes(*tenant));
    const uint64_t pinned = usage.pinnedBytes -
        (replacing && it->second.position == lru.end() ? oldBytes : 0);
    if (bytes > limits.maxResidentBytes - pinned) {
      // A verified replacement cannot fit even after evicting every other
      // eligible tenant. Fail closed, retain ownership and retry later.
      if (replacing) withdraw(it->second);
      return full();
    }
    // complete() verified the content addressed by the manifest. Hostname
    // proofs can change independently. Reuse a live view only when both
    // match, before accept() records it or filters out superseded proofs.
    if (replacing && !it->second.unavailable) {
      auto& resident = it->second.tenant;
      if (resident->manifest == tenant->manifest &&
          std::ranges::equal(resident->verified, tenant->verified, sameClaim)) tenant = resident;
    }
    auto checkedAt = source.monotonicMs();
    if (events) {
      tenant = events->accept(serial, std::move(tenant), checkedAt);
      if (!tenant) return LookupError::STORAGE_UNAVAILABLE;
    }
    // Reserve the replacement's own position. A background refresh must
    // neither evict itself nor promote itself ahead of recent requests.
    while (usage.residentBytes - oldBytes > limits.maxResidentBytes - bytes) {
      auto victim = lru.begin();
      if (replacing && victim == it->second.position) ++victim;
      KJ_ASSERT(victim != lru.end());
      remove(*victim);
      ++usage.evictions;
    }
    if (!replacing) {
      auto position = id == DEFAULT_TENANT ? lru.end() : lru.insert(lru.end(), id);
      it = residents.emplace(id, Resident{nullptr, 0, 0, 0, position}).first;
    } else {
      forgetClaims(it->second);
    }
    usage.residentBytes = usage.residentBytes - oldBytes + bytes;
    if (it->second.position == lru.end()) usage.pinnedBytes = usage.pinnedBytes - oldBytes + bytes;
    it->second.bytes = bytes;
    for (auto& claim : tenant->verified) {
      auto old = owners.find(claim.hostname);
      if (old != owners.end() && old->second.sequence > claim.sequence) continue;
      owners[claim.hostname] = claim;
    }
    withdrawn.erase(id);
    it->second.unavailable = it->second.gap = false;
    it->second.retryFloor = 0;
    it->second.tenant = std::move(tenant);
    it->second.checked = checkedAt;
    if (replacing) catalog.notifyReplacement(it->second.tenant->manifest);
    auto result = view(it->second, requested);
    if (events) events->installed(serial, result);
    return result;
  }

  // Register each read before asking the source. A refresh can then fence
  // an in-flight read even before its first reply identifies a revision.
  // All waiters stay on the same fork across a retry.
  struct Load {
    TrialDiagnostic failure;
    uint64_t serial = 0;
    uint64_t minimum = 0, revision = 0, minimumSlot = 0;
    unsigned waiters = 0, foreground = 0;
    bool retry = false, cold = false, retired = false;
    // Admission determines which permit to return. Publication depends on
    // current demand, regardless of which waiter started the resident read.
    bool background = false, residentRead = false;
    kj::Own<kj::PromiseFulfiller<void>> ready;
    std::list<Load*>::iterator position;
    bool routine = false;  // nothing says that this tenant has changed
    std::optional<Claim> claim;
    std::optional<Manifest> prefetched;
    std::map<std::string, uint64_t> checking;
    std::set<std::string> namespaces;
    kj::Own<kj::PromiseFulfiller<void>> changed;
    kj::ForkedPromise<Lookup> result = nullptr;

    void invalidate(uint64_t floor) {
      // A retry must preserve the highest revision this read has seen.
      // A hostname probe resets its floor when choosing its next owner.
      minimum = std::max({minimum, floor, revision});
      retry = true;
      cold = false;
      routine = false;
      claim.reset();
      prefetched.reset();
      if (changed && changed->isWaiting()) changed->fulfill();
    }
  };
  std::map<Name, std::shared_ptr<Load>> pending;
  // All refreshes have a fence in pending before we yield. Only the
  // admitted reads can have claims in flight. Scanning the entire wait
  // queue on every reply would make gap recovery quadratic.
  std::map<Name, Load*> reading;
  std::list<Load*> queued;
  size_t activeIds = 0, activeHosts = 0, refreshing = 0;

  kj::Promise<void> admit(const Name& name, Load& load) {
    if (name.kind == Name::HOST) ++activeHosts;
    else if (!load.background) ++activeIds;
    else if (refreshing < limits.maxRefreshes) ++refreshing;
    else {
      auto gate = kj::newPromiseAndFulfiller<void>();
      load.ready = kj::mv(gate.fulfiller);
      load.position = queued.insert(queued.end(), &load);
      return kj::mv(gate.promise);
    }
    // A supplied claim can already be superseded before the first turn.
    if (!load.background) reading.emplace(name, &load);
    return kj::READY_NOW;
  }

  void finish(const Name& name) {
    auto& load = *pending.at(name);
    reading.erase(name);
    if (name.kind == Name::HOST) --activeHosts;
    else if (!load.background) --activeIds;
    else if (load.ready) queued.erase(load.position);
    else if (queued.empty()) --refreshing;
    else {
      auto& next = *queued.front();
      queued.pop_front();
      auto start = kj::mv(next.ready);
      start->fulfill();  // transfer this permit, including on cancellation
    }
    pending.erase(name);
  }

  bool noCapacity(const Name& name) const {
    if (name.kind == Name::HOST) return activeHosts >= limits.maxConcurrentHosts;
    return activeIds >= limits.maxConcurrentLoads || (!residents.contains(name.value) &&
        limits.maxResidentBytes - usage.pinnedBytes < limits.minResidentBytes);
  }

  // One reservation follows the request from its host lookup to the named
  // tenant and, for an unowned host, to the path candidate. A follower
  // starting independent work after a shared miss needs its own reservation.
  struct Demand {
    bool admitted = false;
    uint64_t checkedSlot = 0;
  };

  kj::Promise<Lookup> lookup(Name name, bool refresh = false, uint64_t minimum = 0,
      std::optional<Claim> claim = {}, Demand* demand = nullptr,
      std::optional<Manifest> prefetched = {}, bool routine = false, TrialDiagnostic* diagnostic = nullptr) {
    auto now = source.monotonicMs();
    if (!refresh) {
      if (name.kind == Name::ID) {
        if (!validTenantId(name.value)) co_return LookupError::NOT_FOUND;
        if (auto it = residents.find(name.value); it != residents.end()) {
          if (it->second.unavailable) co_return LookupError::STORAGE_UNAVAILABLE;
          if (!claim || current(*claim)) co_return view(it->second);
          minimum = it->second.tenant->manifest.revision;
        }
      } else if (auto it = owners.find(name.value); it != owners.end()) {
        co_return view(residents.at(it->second.tenantId));
      }
      if (!claim) {
        if (auto slot = misses.find(name)) {
          if (demand && name.kind == Name::HOST) demand->checkedSlot = *slot;
          recheckMiss(name, now);
          co_return LookupError::NOT_FOUND;
        }
      }
    }

    std::shared_ptr<Load> load;
    if (auto it = pending.find(name); it != pending.end()) {
      load = it->second;
      if (refresh) load->invalidate(minimum);
      else if (load->residentRead && !load->foreground && !residents.contains(name.value)) {
        // A previous waiter may have cancelled after renewing the ticket.
        // Join that read without restarting it.
        if (events && !events->admitsLoad()) co_return LookupError::STORAGE_UNAVAILABLE;
        if (load->retired) load->invalidate(minimum);
      }
    } else {
      if (name.kind == Name::ID && !residents.contains(name.value) && events && !events->admitsLoad())
        co_return LookupError::STORAGE_UNAVAILABLE;
      if (!refresh) {
        if (noCapacity(name)) co_return full();
        if (!demand || !demand->admitted) {
          if (!misses.admit(now, limits)) co_return LookupError::MISS_LIMIT;
          if (demand) demand->admitted = true;
        }
      }
      load = std::make_shared<Load>();
      load->minimum = minimum;
      load->cold = !refresh && !minimum && !claim && name.kind == Name::ID && !residents.contains(name.value);
      load->residentRead = name.kind == Name::ID && residents.contains(name.value);
      load->background = refresh && load->residentRead;
      load->routine = routine;
      load->claim = std::move(claim);
      load->prefetched = std::move(prefetched);
      pending.emplace(name, load);
      if (events && name.kind == Name::ID) load->serial = events->loading(name.value);
      // Install the fork before invoking even a synchronously replying source.
      load->result = admit(name, *load).then([this, name, slot = load.get()] {
        if (slot->background) reading.emplace(name, slot);
        return run(name, *slot);
      }).fork();
    }
    ++load->waiters;
    if (!refresh) ++load->foreground;
    KJ_DEFER({
      if (!refresh) --load->foreground;
      if (--load->waiters == 0) {
        auto it = pending.find(name);
        if (it != pending.end() && it->second == load) {
          finish(name);
          if (events && name.kind == Name::ID) events->failedRead(load->serial, name.value);
        }
      }
    });
    auto result = co_await load->result.addBranch();
    // A shared load can outlive a trial. Copy only its final failure to this waiter.
    if (diagnostic && load->failure.kind) *diagnostic = load->failure;
    // A trial joining an ordinary load can require a higher revision
    // than that load. Refuse only the waiter with the stronger floor.
    if (minimum && std::holds_alternative<Tenant>(result) &&
        std::get<Tenant>(result)->manifest.revision < minimum) {
      if (diagnostic) diagnostic->kind = "base-behind";
      co_return LookupError::STORAGE_UNAVAILABLE;
    }
    if (demand && name.kind == Name::HOST) demand->checkedSlot = load->minimumSlot;
    co_return result;
  }

  // Beside the request that used an old miss. It draws on the same allowance
  // as a cold lookup. Without allowance or an answer the miss stays, and the
  // next use after another negativeTtlMs tries again. What it finds takes the
  // place of the miss as in any other load, with the same fences.
  void recheckMiss(const Name& name, uint64_t now) {
    if (pending.contains(name) || noCapacity(name)) return;
    if (!misses.due(name, now, limits) || !misses.admit(now, limits)) return;
    rechecks.add(lookup(name, true).ignoreResult());
  }

  // Claims are immutable. A later slot disproves an older proof as soon
  // as we see it, even if fetching the new owner's content later fails.
  void observeClaim(const Claim& claim, const Load& observer) {
    // An earlier fallback may have no resident owner or cached miss. Keep
    // the observation on the decision even if this reader subsequently
    // fails or cancels. Seeing the same immutable slot again is not a change.
    misses.erase({Name::HOST, claim.hostname}, claim.sequence);
    if (auto it = deciding.find(claim.hostname); it != deciding.end())
      it->second.latestSlot = std::max(it->second.latestSlot, claim.sequence);
    auto owner = owners.find(claim.hostname);
    if (events) events->observed(claim);
    if (owner != owners.end() && owner->second.sequence < claim.sequence) {
      owners.erase(owner);
      changedHost(claim.hostname);
    }
    for (auto& [name, load] : reading) {
      if (load == &observer) continue;
      if (name.kind == Name::HOST) {
        if (name.value != claim.hostname) continue;
        // While latest() is pending it may still return this very slot.
        load->minimumSlot = std::max(load->minimumSlot, claim.sequence);
      }
      // A supplied proof is already on the ID fork before evalLater
      // starts run() and populates checking. Followers can keep it alive.
      if (load->claim && load->claim->hostname == claim.hostname && load->claim->sequence < claim.sequence) {
        load->invalidate(0);
      } else if (auto checked = load->checking.find(claim.hostname);
          checked != load->checking.end() && checked->second < claim.sequence) {
        // A pending read can still return this exact claim. Save the
        // minimum slot and restart only if its reply is actually older.
        if (checked->second == 0) checked->second = claim.sequence;
        else load->invalidate(0);
      }
    }
  }

  // A probe and an ID load can be reading the same tenant independently.
  // Keep the newer observation on the outstanding reads themselves. A
  // resident may be evicted before the earlier reply arrives.
  void observeManifest(const Manifest& manifest, Load& observer) {
    if (events) events->observed(manifest);
    auto& id = manifest.tenantId;
    auto revision = manifest.revision;
    observer.revision = revision;
    if (auto it = residents.find(id); it != residents.end())
      it->second.retryFloor = std::max(it->second.retryFloor, revision);
    misses.erase({Name::ID, id});
    withdrawReleased(manifest);
    if (auto it = pending.find({Name::ID, id}); it != pending.end()) {
      auto& other = *it->second;
      if (&other != &observer && other.revision < revision && other.minimum < revision)
        other.invalidate(revision);
    }
    for (auto& [name, load] : reading) {
      if (load == &observer || load->revision >= revision) continue;
      if (name.kind == Name::HOST && load->claim && load->claim->tenantId == id) {
        // Keep a pending probe's failure semantics. Discard an older
        // snapshot on arrival, even if this observer is no longer cached.
        if (load->revision == 0) load->minimum = std::max(load->minimum, revision);
        else load->invalidate(0);
      }
    }
  }

  void invalidateReads(const std::string& id, uint64_t revision, const Load& observer) {
    if (auto it = pending.find({Name::ID, id}); it != pending.end() && it->second.get() != &observer)
      it->second->invalidate(revision);
    for (auto& [name, load] : reading) {
      if (load == &observer) continue;
      if (name.kind == Name::HOST && load->claim && load->claim->tenantId == id)
        load->invalidate(0);
    }
  }

  // A historical claim can reveal deletion before an ID refresh. Retire
  // all proofs and prevent a delayed read from installing them again.
  void observeDeletion(const std::string& id, const Load& observer) {
    remove(id, true);
    invalidateReads(id, 0, observer);
  }

  // Only a verified live head can invalidate older views. A delayed
  // error for that head must not withdraw a later successful publication.
  void oversizedHead(const std::string& id, uint64_t revision, const Load& sourceLoad) {
    if (auto it = residents.find(id); it != residents.end()) {
      if (it->second.tenant->manifest.revision > revision) return;
      withdraw(it->second);
    }
    misses.erase({Name::ID, id});
    invalidateReads(id, revision, sourceLoad);
  }

  kj::Promise<std::optional<Manifest>> readManifest(const std::string& id, Load& load) {
    try {
      if (std::exchange(load.cold, false)) co_return co_await source.cold(id);
      co_return co_await source.read(id);
    } catch (const kj::Exception& failure) {
      KJ_IF_SOME(bytes, failure.getDetail(CatalogSource::OVERSIZED_HEAD_DETAIL)) {
        auto text = bytes.asChars();
        if (text.size() == 0 || text[0] == '0') throw;
        uint64_t revision;
        auto parsed = std::from_chars(text.begin(), text.end(), revision);
        if (parsed.ec == std::errc{} && parsed.ptr == text.end() && revision > 0)
          oversizedHead(id, revision, load);
      }
      throw;
    }
  }

  kj::Promise<Lookup> run(Name name, Load& load) {
    Lookup result;
    do {
      if (name.kind == Name::ID && load.retry) {
        if (events) load.serial = events->loading(name.value);
        load.retired = false;
      }
      load.retry = false;
      load.failure = {};
      load.revision = 0;
      load.checking.clear();
      load.namespaces.clear();
      if (name.kind == Name::HOST) {
        load.claim.reset();
        load.minimum = 0;  // a retried claim may name a different tenant
      }
      if (load.claim) load.checking[load.claim->hostname] = load.claim->sequence;
      auto signal = kj::newPromiseAndFulfiller<void>();
      load.changed = kj::mv(signal.fulfiller);
      try {
        auto read = name.kind == Name::ID ? readTenant(name.value, load) : readOwner(name.value, load);
        result = co_await read.exclusiveJoin(signal.promise.then([]() -> Lookup {
          return LookupError::STORAGE_UNAVAILABLE;
        }));
      } catch (const kj::Exception& error) {
        load.failure = TrialDiagnostic::exception(error);
        result = LookupError::STORAGE_UNAVAILABLE;
      } catch (const std::exception&) {
        result = LookupError::STORAGE_UNAVAILABLE;
      }
      // An empty reply can race a first claim up to this last suspension.
      // Never cache that reply as having checked the newly observed slot.
      if (load.minimumSlot && !load.claim && failed(result, LookupError::NOT_FOUND)) load.retry = true;
    } while (load.retry);

    // No suspension between checking the fence and installing the result.
    finish(name);
    bool refreshOnly = load.residentRead && !load.foreground;
    bool evicted = refreshOnly && !residents.contains(name.value);
    // A change can restart this shared read after eviction. Close its
    // replacement ticket without making the slot resident.
    if (evicted && events) events->retired(name.value, false);
    if (failed(result, LookupError::NOT_FOUND)) {
      if (name.kind == Name::ID) observeDeletion(name.value, load);
      if (!evicted) misses.remember(name, load.minimumSlot, source.monotonicMs(), limits);
    } else if (!evicted && name.kind == Name::ID && std::holds_alternative<Tenant>(result)) {
      misses.erase(name);
      result = publish(name.value, std::get<Tenant>(result), !refreshOnly, load.serial);
    }
    if (events && name.kind == Name::ID && !failed(result, LookupError::NOT_FOUND) &&
        !std::holds_alternative<Tenant>(result)) events->failedRead(load.serial, name.value);
    co_return result;
  }

  bool ownsHostname(const Claim& claim, const Manifest& manifest) const {
    auto pair = manifest.hostnames.find(claim.hostname);
    return claim.tenantId == manifest.tenantId && pair != manifest.hostnames.end() &&
        pair->second.number == claim.number && pair->second.sequence == claim.sequence;
  }

  // Fence a pending fallback as soon as the claim and manifest agree.
  // Other names, registrations and code may still fail to load.
  void confirmedOwner(const std::string& host) {
    misses.erase({Name::HOST, host});
    changedHost(host);
  }

  // A successful manifest read can revoke existing authority even if
  // obtaining the replacement code or a registration subsequently fails.
  void withdrawReleased(const Manifest& manifest) {
    auto it = residents.find(manifest.tenantId);
    if (it == residents.end() || manifest.revision < it->second.tenant->manifest.revision) return;
    // A periodic read can learn of a removed or deleting binding even
    // before the namespace deletion entry reaches this node (§9).
    std::set<std::string_view> active;
    for (auto& binding : activeNamespaces(manifest)) active.insert(binding.entry.id);
    for (auto& old : activeNamespaces(it->second.tenant->manifest)) {
      if (!active.contains(old.entry.id)) {
        withdraw(it->second);
        return;
      }
    }
    for (auto& proof : it->second.tenant->verified) {
      if (current(proof) && !ownsHostname(proof, manifest)) {
        owners.erase(proof.hostname);
        changedHost(proof.hostname);
      }
    }
  }

  // The graph names the active versions and decodes the direct references of
  // each verified object. Walk only tenant-local keys. An earlier view keeps
  // serving what it holds, whatever has become of the bucket's copies.
  bool complete(const LoadedTenant& next) {
    auto& id = next.manifest.tenantId;
    using ObjectId = std::pair<CodeKey::Kind, std::string_view>;
    for (auto& [name, worker] : next.manifest.workers) {
      if (!worker.active) continue;
      auto it = worker.versions.find(worker.active->versionId);
      if (it == worker.versions.end() || it->second.definitionHash != worker.active->definitionHash) return false;
    }
    std::map<ObjectId, const CodeObject*> objects;
    for (auto& object : *next.content) {
      auto& key = object.key;
      if (!objects.emplace(ObjectId{key.kind, key.hash}, &object).second) return false;
    }

    // Remember failures as well as successes. Two versions may share a
    // missing module, and both must be named without blaming other versions.
    enum class Check { VALID, INVALID, MISSING };
    std::map<ObjectId, Check> checked;
    auto verify = [&](auto& self, const CodeKey& key) -> Check {
      if (key.tenantId != id) return Check::INVALID;
      auto it = objects.find({key.kind, key.hash});
      if (it == objects.end()) return Check::MISSING;
      auto [entry, first] = checked.try_emplace(it->first, Check::INVALID);
      if (!first) return entry->second;
      auto& object = *it->second;
      if (object.key.tenantId != id || sha256Hex(object.bytes) != key.hash) return Check::INVALID;
      // A bad local object invalidates this branch. Keep checking other
      // roots for known missing keys. Source I/O failures never reach here.
      std::vector<CodeKey> children;
      try {
        if (key.kind == CodeKey::DEFINITION && !source.matchesDefinition(next.manifest, object))
          return Check::INVALID;
        children = graph.references(object);
      } catch (const kj::Exception&) {
        return Check::INVALID;
      } catch (const std::exception&) {
        return Check::INVALID;
      }
      auto result = Check::VALID;
      for (auto& child : children) {
        auto childResult = self(self, child);
        if (childResult == Check::MISSING || result == Check::VALID) result = childResult;
      }
      entry->second = result;
      return result;
    };

    bool valid = true;
    std::set<std::string> missing;
    auto roots = graph.references(next.manifest);
    // The versions that the last edit replaced are here without a reference.
    for (auto& object : *next.content)
      if (object.key.kind == CodeKey::DEFINITION) roots.push_back(object.key);
    for (auto& root : roots) {
      auto result = verify(verify, root);
      if (result != Check::VALID) valid = false;
      if (result == Check::MISSING) missing.insert(root.hash);
    }
    if (!missing.empty()) {
      for (auto& [worker, detail] : next.manifest.workers) {
        for (auto& [label, version] : detail.versions) {
          if (!missing.contains(version.definitionHash)) continue;
          auto name = id + "/" + worker + "@" + label;
          KJ_LOG(ERROR, "missing version content", name.c_str(), version.definitionHash.c_str());
        }
      }
    }
    return valid && checked.size() == objects.size();
  }

  kj::Promise<Lookup> readTenant(const std::string& id, Load& load) {
    // The source lists after each candidate read until there is no
    // successor, then rechecks deletion even if the directory was empty.
    // Only a proved absence returns nullopt. An uncertain read must fail.
    auto manifest = std::move(load.prefetched);
    load.prefetched.reset();
    if (!manifest) manifest = co_await readManifest(id, load);
    auto next = std::make_shared<LoadedTenant>();
    for (;;) {
      if (!manifest) co_return LookupError::NOT_FOUND;
      if (manifest->tenantId != id || !manifest->revision || manifest->revision < load.minimum) {
        load.failure.kind = TrialDiagnostic::storedRevisionFailure(*manifest, id, load.minimum);
        co_return LookupError::STORAGE_UNAVAILABLE;
      }
      if (manifest->status == "deleting") co_return LookupError::NOT_FOUND;
      if (manifest->status != "active") co_return LookupError::STORAGE_UNAVAILABLE;
      observeManifest(*manifest, load);
      if (events && !events->checking(load.serial, *manifest)) co_return LookupError::STORAGE_UNAVAILABLE;
      next->verified.clear();
      bool confirm = false;
      for (auto& [host, pair] : manifest->hostnames) {
        if (!pair.sequence) co_return LookupError::STORAGE_UNAVAILABLE;
        if (host == defaultHost) continue;
        // The HOST fork was registered before latest(). The ID fork
        // takes over the same fence before HOST can leave pending.
        // Both invalidate the supplied proof on a fresh announcement.
        bool supplied = load.claim && load.claim->hostname == host;
        auto& sequence = load.checking[host];
        sequence = 0;
        auto claim = supplied ? load.claim : co_await source.latest(host);
        if (sequence && (!claim || claim->sequence < sequence)) {
          load.invalidate(0);
          co_return LookupError::STORAGE_UNAVAILABLE;
        }
        if (!claim) continue;
        if (claim->hostname != host || !claim->sequence || !validTenantId(claim->tenantId))
          co_return LookupError::STORAGE_UNAVAILABLE;
        sequence = claim->sequence;
        observeClaim(*claim, load);
        if (ownsHostname(*claim, *manifest)) {
          confirm |= !supplied;
          next->verified.push_back(std::move(*claim));
        }
      }
      // For an id load the first manifest is only a list of candidates.
      // Re-read it after the claims, once for all matching hosts. A delayed
      // create cannot make an already removed pair into a verified proof.
      if (!confirm) break;
      auto latest = co_await readManifest(id, load);
      if (!latest) co_return LookupError::NOT_FOUND;
      if (latest->tenantId != id || latest->revision < manifest->revision) {
        load.failure.kind = TrialDiagnostic::storedRevisionFailure(*latest, id, manifest->revision);
        co_return LookupError::STORAGE_UNAVAILABLE;
      }
      if (latest->status == "active") {
        for (auto& claim : next->verified)
          if (ownsHostname(claim, *latest)) confirmedOwner(claim.hostname);
      }
      if (latest->revision == manifest->revision && latest->computation == manifest->computation) break;
      manifest = std::move(latest);
      if (events) load.serial = events->loading(id);
      load.retired = false;
    }
    next->manifest = std::move(*manifest);
    // The namespaces of a loaded tenant were verified with this manifest, and
    // a deletion changes the manifest first. So the periodic check of a node
    // that has missed no notice does not ask about each of them again.
    auto loaded = residents.find(id);
    const bool unchanged = load.routine && loaded != residents.end() && !loaded->second.unavailable &&
        !loaded->second.gap && loaded->second.tenant->manifest == next->manifest;
    for (auto [entry, kind] : activeNamespaces(next->manifest)) {
      load.namespaces.insert(entry.id);
      if (unchanged) continue;
      auto live = co_await source.registration(entry.id);
      if (!live || live->namespaceId != entry.id || live->tenantId != id || live->kind != kind ||
          live->shards != entry.shards) {
        invalidRegistration(next->manifest, {entry, kind});
        co_return LookupError::STORAGE_UNAVAILABLE;
      }
    }
    next->files = source.files();
    // Another load can replace the resident during the read.
    auto it = residents.find(id);
    const auto old = it == residents.end() ? nullptr : it->second.tenant;
    if (old && old->manifest == next->manifest) {
      next->content = old->content;
      next->packages = old->packages;
      co_return Tenant(std::move(next));
    }
    auto objects = co_await (old ? source.contentAfter(next->manifest, *old) : source.content(next->manifest));
    next->content = std::make_shared<const std::vector<CodeObject>>(std::move(objects));
    if (!complete(*next)) co_return LookupError::STORAGE_UNAVAILABLE;
    co_await source.prepareContent(*next, old.get());
    co_return Tenant(std::move(next));
  }

  kj::Promise<Lookup> readOwner(const std::string& host, Load& load) {
    if (auto it = owners.find(host); it != owners.end()) co_return view(residents.at(it->second.tenantId));
    auto claim = co_await source.latest(host);
    if (!claim) co_return LookupError::NOT_FOUND;
    if (claim->sequence < load.minimumSlot) {
      load.invalidate(0);
      co_return LookupError::STORAGE_UNAVAILABLE;
    }
    if (claim->hostname != host || !claim->sequence || !validTenantId(claim->tenantId))
      co_return LookupError::STORAGE_UNAVAILABLE;
    load.claim = claim;
    load.minimumSlot = claim->sequence;
    observeClaim(*claim, load);
    Name id{Name::ID, claim->tenantId};
    Demand paid{true};
    // Check the pair before waiting for an in-flight ID load. That
    // load may still be fetching a former claimant's unrelated code.
    auto manifest = co_await readManifest(id.value, load);
    if (manifest && (manifest->tenantId != id.value || !manifest->revision))
      co_return LookupError::STORAGE_UNAVAILABLE;
    if (!manifest || manifest->status == "deleting") {
      observeDeletion(id.value, load);
      co_return LookupError::NOT_FOUND;
    }
    if (manifest->revision < load.minimum) {
      load.invalidate(0);
      co_return LookupError::STORAGE_UNAVAILABLE;
    }
    if (manifest->status != "active") co_return LookupError::STORAGE_UNAVAILABLE;
    observeManifest(*manifest, load);
    // A former claimant's code and namespace registrations are unrelated
    // to the path tenant and must not obstruct a proven unowned fallback.
    auto pair = manifest->hostnames.find(host);
    if (pair != manifest->hostnames.end() && !pair->second.sequence)
      co_return LookupError::STORAGE_UNAVAILABLE;
    if (!ownsHostname(*claim, *manifest)) co_return LookupError::NOT_FOUND;
    confirmedOwner(host);
    bool joined = pending.contains(id);
    auto result = co_await lookup(id, false, 0, claim, &paid, std::move(manifest));
    // A joined ID load may predate the claim. Check the actual snapshot,
    // not just the owner index. Eviction alone cannot turn an already
    // verified request into a host miss. New facts fence this pending probe.
    auto unverified = [&] {
      auto tenant = std::get_if<Tenant>(&result);
      if (!tenant) return false;
      if ((residents.contains(id.value) || owners.contains(host)) && !current(*claim)) return true;
      return !std::ranges::any_of((*tenant)->verified,
          [&](const Claim& proof) { return sameClaim(proof, *claim); });
    };
    if (joined && unverified()) result = co_await lookup(id, false, 0, claim, &paid);
    if (unverified()) co_return LookupError::NOT_FOUND;
    co_return result;
  }

  Lookup select(const std::string& host, const std::string& path, std::span<const Tenant> candidates) {
    auto chosen = source.selectRoute(host, path, candidates);
    if (!chosen) return LookupError::NOT_FOUND;
    KJ_REQUIRE(std::ranges::find(candidates, chosen) != candidates.end(), "route selected a non-candidate");
    return chosen;
  }

  // A claim may arrive after a host miss but before the path tenant is
  // ready. Keep this fence only for the duration of the decision, even
  // when negative caching is disabled or the miss is evicted.
  struct Decision {
    // Announcements fence even an unchanged pair. Direct observations
    // supersede only a miss that checked an earlier slot.
    uint64_t generation = 0;
    uint64_t latestSlot = 0;
    size_t waiters = 0;
  };
  std::map<std::string, Decision> deciding;

  void changedHost(const std::string& host) {
    if (auto it = deciding.find(host); it != deciding.end()) ++it->second.generation;
  }

  kj::Promise<Lookup> route(std::string host, std::string path) {
    Demand demand;
    if (host == defaultHost || !hostnameValid(host)) co_return co_await fallback(host, path, demand);
    if (auto it = owners.find(host); it != owners.end()) {
      auto owner = view(residents.at(it->second.tenantId));
      co_return select(host, path, {&owner, 1});
    }
    auto watch = deciding.find(host);
    if (watch == deciding.end()) {
      if (deciding.size() >= limits.maxConcurrentHosts) co_return full();
      watch = deciding.try_emplace(host).first;
    }
    ++watch->second.waiters;
    KJ_DEFER(if (--watch->second.waiters == 0) deciding.erase(watch));
    for (;;) {
      auto before = watch->second.generation;
      auto owner = co_await lookup({Name::HOST, host}, false, 0, {}, &demand);
      if (auto tenant = std::get_if<Tenant>(&owner)) co_return select(host, path, {tenant, 1});
      if (!failed(owner, LookupError::NOT_FOUND)) co_return owner;
      auto stale = [&] {
        return before != watch->second.generation || demand.checkedSlot < watch->second.latestSlot;
      };
      if (stale()) continue;
      auto result = co_await fallback(host, path, demand);
      if (!stale() && !owners.contains(host)) co_return result;
    }
  }

  kj::Promise<Lookup> fallback(const std::string& host, const std::string& path, Demand& demand) {
    // Give the route rule both candidates together. It decides precedence.
    std::vector<Tenant> candidates;
    if (path.starts_with('/')) {
      auto id = path.substr(1, path.find('/', 1) - 1);
      if (id != DEFAULT_TENANT && validTenantId(id)) {
        auto result = co_await lookup({Name::ID, id}, false, 0, {}, &demand);
        if (auto tenant = std::get_if<Tenant>(&result)) candidates.push_back(*tenant);
        else if (!failed(result, LookupError::NOT_FOUND)) co_return result;
      }
    }
    auto system = co_await lookup({Name::ID, DEFAULT_TENANT}, false, 0, {}, &demand);
    if (!std::holds_alternative<Tenant>(system)) co_return system;
    candidates.push_back(std::get<Tenant>(system));
    co_return select(host, path, candidates);
  }

  // Register all affected reads before yielding. Each read is already fenced
  // when a different writer's batch arrives, including during a gap recheck.
  kj::Promise<void> reload(const Revisions& targets, bool routine = false) {
    std::vector<kj::Promise<Lookup>> reads;
    for (auto [id, revision] : targets) {
      if (auto it = residents.find(id); it != residents.end()) {
        it->second.retryFloor = std::max(it->second.retryFloor, revision);
        revision = std::max(revision, it->second.tenant->manifest.revision);
      }
      reads.push_back(lookup({Name::ID, id}, true, revision, {}, nullptr, {}, routine));
    }
    bool ok = true;
    for (auto& read : reads) {
      auto result = co_await read;
      if (!std::holds_alternative<Tenant>(result) && !failed(result, LookupError::NOT_FOUND)) ok = false;
    }
    KJ_REQUIRE(ok, "tenant recheck failed");
  }

  kj::Promise<void> refresh(Changes changes) {
    if (changes.retirement) {
      KJ_REQUIRE(changes.observedHeads.has_value() && changes.through.empty() && changes.entries.empty());
      std::erase_if(progress, [&](const auto& item) { return !changes.observedHeads->contains(item.first); });
      co_return;
    }
    if (changes.recovered) {
      KJ_REQUIRE(changes.through.empty() && changes.entryKeys.empty() && !changes.observedHeads);
      co_return co_await apply(std::move(changes), ++delivery);
    }
    const auto& keys = changes.entryKeys;
    bool single = changes.through.size() == 1 && keys.empty();
    KJ_REQUIRE(single || keys.size() == changes.entries.size(), "missing change writer");
    const auto batch = ++delivery;
    if (changes.observedHeads) {
      // A later sighting protects a returning writer from an older
      // recheck. It grants no progress. Repeated absences do not cancel
      // that recheck or restart all its resident reads on a busy node.
      for (auto& [id, item]: progress) {
        if (changes.observedHeads->contains(id)) item.lastSeen = batch;
        else if (!retirementChecks) changes.recheckLoaded = true;
      }
    }
    // A gap requires one successful recheck of the entire loaded set.
    if (changes.recheckLoaded || single) {
      bool retiring = changes.observedHeads && changes.recheckLoaded;
      if (retiring) ++retirementChecks;
      KJ_DEFER(if (retiring) --retirementChecks);
      co_await apply(std::move(changes), batch);
      co_return;
    }

    // Validate the whole delivery before starting any work. A cursor
    // bounds a writer's entries but cannot identify which ones it owns.
    std::map<std::string, std::vector<Change>> entries;
    for (size_t i = 0; i < keys.size(); ++i) {
      auto& key = keys[i];
      auto end = changes.through.find(key.writer);
      KJ_REQUIRE(end != changes.through.end() && key.sequence && key.sequence <= end->second,
          "change outside writer bounds");
      entries[key.writer].push_back(std::move(changes.entries[i]));
    }

    // Each writer commits its own progress or retains its own retries.
    // Start all of them and drain even the ones following a failure.
    kj::Vector<kj::Promise<void>> work;
    for (auto& [writer, position] : changes.through) {
      auto old = progress.find(writer);
      if (old != progress.end() && position <= old->second.applied && !entries.contains(writer)) continue;
      work.add(apply({{{writer, position}}, std::move(entries[writer]), false}, batch));
    }
    co_await kj::joinPromises(work.releaseAsArray());
  }

  kj::Promise<void> apply(Changes changes, uint64_t batch) {
    std::map<std::string, uint64_t> targets;
    std::set<std::string> claims, deleted;
    // A lost entry can concern a load that is still running, so a gap starts
    // it again. The periodic check has no such evidence. A load that takes
    // longer than its interval must be able to end: the next one checks it.
    const bool gap = changes.recheckLoaded && !changes.routine;
    if (changes.recheckLoaded) {
      // Lost or unknown entries can also have named a claimed host.
      // Invalidate both answers before the first recheck can suspend.
      // The periodic one reads the latest claim of every hostname of a
      // resident, which takes a name from an owner that has lost it.
      if (gap) {
        misses.clear();
        owners.clear();
        for (auto& [host, decision] : deciding) ++decision.generation;
        for (auto& [id, item] : residents) item.gap = true;
      }
      for (auto& [id, item] : residents)
        if (gap || !pending.contains({Name::ID, id})) targets[id] = 0;
    }
    for (auto& entry : changes.entries) {
      deleted.insert(entry.deletedNamespaces.begin(), entry.deletedNamespaces.end());
      for (auto& [id, revision] : entry.revisions) {
        misses.erase({Name::ID, id});
        if (pending.contains({Name::ID, id}) || residents.contains(id))
          targets[id] = std::max(targets[id], revision);
      }
      for (auto& host : entry.claimedHostnames) {
        misses.erase({Name::HOST, host});
        owners.erase(host);
        claims.insert(host);
        // This catalog has dropped both answers, even if another cache
        // is still holding up the writer's acknowledgement.
        if (events) events->forgotten(host);
        changedHost(host);
      }
    }
    for (auto& [name, load] : pending) {
      if (name.kind == Name::HOST) {
        if (gap || claims.contains(name.value) ||
            (load->claim && std::ranges::any_of(changes.entries, [&](auto& entry) {
              return entry.revisions.contains(load->claim->tenantId);
            }))) load->invalidate(0);
      } else if (gap || (load->claim && claims.contains(load->claim->hostname)) ||
          std::ranges::any_of(claims, [&](auto& host) { return load->checking.contains(host); }) ||
          std::ranges::any_of(deleted, [&](auto& id) { return load->namespaces.contains(id); })) {
        targets.try_emplace(name.value, 0);
      }
    }
    if (!claims.empty() || !deleted.empty()) {
      for (auto& [id, item] : residents) {
        if (!deleted.empty() && std::ranges::any_of(activeNamespaces(item.tenant->manifest),
                [&](const Binding& binding) { return deleted.contains(binding.entry.id); })) {
          withdraw(item);
          targets.try_emplace(id, 0);
        }
        for (auto& host : claims) {
          if (item.tenant->manifest.hostnames.contains(host)) targets.try_emplace(id, 0);
        }
      }
    }
    // Changes gives only an upper cursor. A later batch need not repeat
    // the failed entries. Carry their revision floors forward for this
    // writer only. An unchanged position may accompany another writer.
    std::erase_if(changes.through, [&](auto& entry) {
      auto it = progress.find(entry.first);
      return it != progress.end() && entry.second <= it->second.applied;
    });
    for (auto& [writer, position] : changes.through) {
      if (auto it = progress.find(writer); it != progress.end()) {
        for (auto& [id, revision] : it->second.retry) {
          if (residents.contains(id)) targets[id] = std::max(targets[id], revision);
        }
      }
    }
    // A later batch may finish first (e.g. it touched a different tenant).
    // Report a writer only when all of its overlapping batches succeeded.
    for (auto& [writer, position] : changes.through) {
      auto [it, added] = progress.try_emplace(writer);
      auto& item = it->second;
      if (added) item.first = batch;
      item.lastSeen = batch;
      item.through = std::max(position, item.through);
      ++item.pending;
    }
    bool applied = false;
    KJ_DEFER({
      for (auto& [writer, position] : changes.through) {
        auto it = progress.find(writer);
        if (it == progress.end() || it->second.first > batch) continue;
        auto& item = it->second;
        if (!applied) {
          item.failed = true;
          // Retain at most one floor per resident, never a history of
          // batches. Evicted tenants read current state on the next demand.
          auto& owed = item.retry;
          std::erase_if(owed, [&](auto& entry) { return !residents.contains(entry.first); });
          for (auto& [id, revision] : targets) {
            if (residents.contains(id)) owed[id] = std::max(owed[id], revision);
          }
        }
        if (--item.pending == 0) {
          if (!item.failed) {
            item.applied = std::max(item.applied, item.through);
            item.retry.clear();
          }
          item.through = 0;
          item.failed = false;
        }
      }
    });
    co_await reload(targets, changes.routine && changes.entries.empty());
    // §7.1. The listing supplies membership only. A new position in
    // this delivery or a later one wins over absence. A copied cursor
    // was filtered out above and supplies no such evidence.
    if (changes.observedHeads && changes.recheckLoaded) {
      std::erase_if(progress, [&](const auto& entry) { return entry.second.lastSeen < batch; });
    }
    applied = true;
  }

  struct Failures final: kj::TaskSet::ErrorHandler {
    void taskFailed(kj::Exception&& error) override { KJ_LOG(WARNING, "catalog miss recheck failed", error); }
  } failures;
  // Last: they use everything above.
  kj::TaskSet rechecks{failures};
};

TenantCatalog::TenantCatalog(CatalogSource& source, CatalogLimits limits, std::string defaultHost,
    const state::ContentGraph& graph, CatalogEvents* events)
    : state(std::make_unique<State>(*this, source, limits, std::move(defaultHost), graph, events)) {
  KJ_REQUIRE(limits.minResidentBytes && limits.maxResidentBytes >= limits.minResidentBytes && limits.windowMs &&
      limits.maxConcurrentLoads && limits.maxConcurrentHosts && limits.maxRefreshes, "invalid tenant catalog limits");
}

TenantCatalog::~TenantCatalog() = default;

kj::Promise<void> TenantCatalog::start(state::Cursor heads) {
  for (const auto& [writer, position] : heads) state->progress[writer].applied = position;
  auto result = co_await state->lookup({Name::ID, DEFAULT_TENANT}, true);
  KJ_REQUIRE(std::holds_alternative<Tenant>(result), "cannot load the system tenant");
}

kj::Promise<Lookup> TenantCatalog::byId(std::string id) {
  auto admission = takeAdmission(id);
  auto read = state->lookup({Name::ID, std::move(id)});
  if (!admission) return read;
  return read.then([admission = std::move(admission)](Lookup result) {
    auto error = std::get_if<LookupError>(&result);
    if (error && (*error == LookupError::MISS_LIMIT || *error == LookupError::CACHE_FULL))
      admission->refusal = *error;
    return result;
  });
}

kj::Promise<Lookup> TenantCatalog::trialBase(std::string id, uint64_t minimum, TrialDiagnostic* diagnostic) {
  auto it = state->residents.find(id);
  // Only a resident can use refresh admission. Cold trials still share
  // ordinary miss and capacity limits.
  bool behind = it != state->residents.end() && it->second.tenant->manifest.revision < minimum;
  return state->lookup({Name::ID, std::move(id)}, behind, minimum, {}, nullptr, {}, false, diagnostic);
}

std::optional<TenantCatalog::PathProof> TenantCatalog::pathProof(const std::string& host) const {
  if (host == state->defaultHost || !hostnameValid(host)) return PathProof{};
  if (state->owners.contains(host)) return {};
  return state->misses.proof(host, state->limits);
}

kj::Promise<Lookup> TenantCatalog::route(std::string hostname, std::string path) {
  // Candidate extraction and prefix ranking must see the same path.
  if (auto query = path.find('?'); query != std::string::npos) path.resize(query);
  return state->route(catalogHost(std::move(hostname)), std::move(path));
}

kj::Promise<void> TenantCatalog::refresh(state::Changes changes) {
  return state->refresh(std::move(changes));
}

bool TenantCatalog::unavailable() const {
  return !state->withdrawn.empty();
}

kj::Promise<void> TenantCatalog::recheckDue() {
  auto now = state->source.monotonicMs();
  std::map<std::string, uint64_t> targets;
  for (auto& [id, item] : state->residents) {
    if ((item.unavailable || now - item.checked >= state->limits.recheckMs) &&
        !state->pending.contains({Name::ID, id}))
      targets.emplace(id, item.tenant->manifest.revision);
  }
  co_await state->reload(targets);
}

kj::Promise<void> TenantCatalog::retryFailed(const std::set<std::string>& ids) {
  std::map<std::string, uint64_t> targets;
  auto include = [&](const std::string& id) {
    auto it = state->residents.find(id);
    if (it != state->residents.end() && !state->pending.contains({Name::ID, id}))
      targets.emplace(id, it->second.retryFloor);
  };
  for (const auto& id: ids) include(id);
  for (const auto& id: state->withdrawn) include(id);
  co_await state->reload(targets);
}

state::Cursor TenantCatalog::applied() const {
  state::Cursor result;
  for (const auto& [writer, item] : state->progress)
    if (item.applied) result.emplace(writer, item.applied);
  return result;
}

uint64_t TenantCatalog::missRetryAfterMs() const {
  return state->misses.remainingMs(state->source.monotonicMs(), state->limits);
}

Tenant TenantCatalog::resident(const std::string& id) const {
  auto it = state->residents.find(id);
  if (it == state->residents.end() || it->second.unavailable) return {};
  return it->second.tenant;
}

void TenantCatalog::noteRequest(const std::string& id) {
  auto it = state->residents.find(id);
  if (it != state->residents.end()) state->touch(it->second);
}

bool TenantCatalog::isCurrent(const Tenant& tenant) const {
  return tenant && resident(tenant->manifest.tenantId) == tenant;
}

std::optional<TenantAccess::Identity> TenantCatalog::identity(const std::string& id) const {
  auto it = state->residents.find(id);
  if (it == state->residents.end()) return std::nullopt;
  if (it->second.unavailable) return Identity{};
  const auto& manifest = it->second.tenant->manifest;
  return Identity{manifest.revision, manifest.computation};
}

CatalogUsage TenantCatalog::usage() const {
  auto result = state->usage;
  result.residentCount = state->residents.size();
  result.pinnedCount = result.residentCount - state->lru.size();
  return result;
}

void TenantCatalog::pin(const Tenant& tenant) {
  auto it = state->residents.find(tenant->manifest.tenantId);
  KJ_REQUIRE(it != state->residents.end() && !it->second.unavailable, "tenant unavailable for pinning");
  auto& item = it->second;
  if (++item.pins == 1 && item.position != state->lru.end()) {
    state->usage.pinnedBytes += item.bytes;
    state->lru.erase(item.position);
    item.position = state->lru.end();
  }
}

void TenantCatalog::unpin(std::string id) {
  auto it = state->residents.find(id);
  if (it == state->residents.end()) return;  // deleted during ownership
  auto& item = it->second;
  KJ_REQUIRE(item.pins > 0, "unbalanced tenant unpin");
  if (--item.pins == 0 && id != DEFAULT_TENANT) {
    state->usage.pinnedBytes -= item.bytes;
    item.position = state->lru.insert(state->lru.end(), id);
  }
}

void TenantCatalog::evict() { state->evictOne(); }

std::vector<std::string> TenantCatalog::loadedIds() const {
  std::vector<std::string> ids;
  for (auto& [id, item] : state->residents) ids.push_back(id);
  return ids;
}

}  // namespace coworkerd::catalog
