#include "tenant-maintenance.h"

#include "object-store.h"

#include <kj/debug.h>

#include <algorithm>
#include <chrono>
#include <map>
#include <memory>
#include <set>
#include <utility>

namespace coworkerd::control {
namespace {
using namespace state;

kj::Promise<std::optional<StoredManifest>> fact(TenantStorage& storage, const std::string& id, uint64_t revision) {
  auto value = co_await storage.read(ManifestKey{id, revision});
  if (value) {
    KJ_REQUIRE(value->manifest.tenantId == id && value->manifest.revision == revision, "manifest identity mismatch");
  }
  co_return value;
}

// Names strictly after one revision, through every page. Each listing
// has its own guard. Current and names of other directories are skipped.
template <typename Visit>
kj::Promise<void> revisions(TenantStorage& storage, const std::string& id, uint64_t after, Visit visit) {
  ListingProgress progress;
  std::string cursor;
  do {
    auto page = co_await storage.listRevisions(id, after, cursor);
    progress.advance(page.nextToken);
    for (auto& object: page.objects) {
      auto parsed = parseKey(object.key);
      if (!parsed) continue;
      auto key = std::get_if<ManifestKey>(&*parsed);
      if (key && key->tenantId == id && key->revision && *key->revision > after && !visit(*key->revision)) {
        co_return;
      }
    }
    cursor = std::move(page.nextToken);
  } while (!cursor.empty());
}

bool oversized(const kj::Exception& error) {
  return error.getDetail(TenantStorage::OVERSIZED_CANDIDATE_DETAIL) != kj::none;
}

kj::Promise<std::optional<uint64_t>> readHint(TenantStorage& storage, const std::string& id) {
  try {
    co_return co_await storage.current(id);
  } catch (const kj::Exception& error) {
    if (!oversized(error)) throw;
    co_return std::nullopt;
  }
}

struct Head {
  bool deleted;
  std::optional<StoredManifest> revision;
};

// §5 rule 1 as the request path reads it: the hinted revision, then the
// names after it until a listing finds none, then the permanent mark.
kj::Promise<Head> latest(TenantStorage& storage, const std::string& id, std::optional<uint64_t> hint) {
  uint64_t after = hint.value_or(0);
  for (;;) {
    std::optional<StoredManifest> head;
    std::optional<kj::Exception> sizeError;
    if (after) {
      try {
        head = co_await fact(storage, id, after);
      } catch (const kj::Exception& error) {
        if (!oversized(error)) throw;
        sizeError.emplace(error.clone());
      }
      if (!head && !sizeError) {
        if (after != hint) {
          if (co_await storage.deleted(id)) co_return Head{true};
          KJ_FAIL_REQUIRE("listed manifest disappeared");
        }
        after = 0;
        hint.reset();
      }
    }
    uint64_t largest = after;
    co_await revisions(storage, id, after, [&](uint64_t n) {
      largest = std::max(largest, n);
      return true;
    });
    if (largest == after) {
      if (co_await storage.deleted(id)) co_return Head{true};
      if (sizeError) kj::throwFatalException(kj::mv(*sizeError));
      co_return Head{false, std::move(head)};
    }
    after = largest;
  }
}

// The admission of one maintenance page (§7.2). It is never reused for
// a later page, and the writes of an admitted page make their own checks.
struct Tenant {
  enum Status { ABSENT, LIVE, DELETING, DELETED };
  Status status = ABSENT;
  std::optional<Manifest> latest;  // a live registration may have none yet
  std::optional<uint64_t> hint;    // usable hint as read, before the listing
};

kj::Promise<Tenant> check(TenantStorage& storage, const std::string& id) {
  Tenant tenant;
  if (co_await storage.deleted(id)) {
    tenant.status = Tenant::DELETED;
    co_return tenant;
  }
  if (!(co_await storage.registered(id))) co_return tenant;
  tenant.hint = co_await readHint(storage, id);
  auto head = co_await latest(storage, id, tenant.hint);
  if (head.deleted) {
    tenant.status = Tenant::DELETED;
    co_return tenant;
  }
  tenant.status = Tenant::LIVE;
  if (head.revision) {
    tenant.latest = std::move(head.revision->manifest);
    const auto& status = tenant.latest->status;
    KJ_REQUIRE(status == "active" || status == "deleting", "unknown tenant status");
    if (status == "deleting") tenant.status = Tenant::DELETING;
  }
  co_return tenant;
}

uint64_t wallClockMs() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

// Ids the latest revision maps, including restore sources. Only a filter:
// the orphan checks still ask for references from every retained revision.
bool refers(const Manifest& m, const std::string& id) {
  for (auto& [name, db]: m.databases) {
    if (db.id == id) return true;
    if (db.restore && db.restore->sourceNamespaceId == id) return true;
  }
  for (auto& [name, worker]: m.workers) {
    for (auto& [cls, entry]: worker.namespaces) {
      if (entry.id == id) return true;
    }
  }
  return false;
}

// One sweep pass of one tenant across calls (§5, docs/bucket-format.md).
struct Scan {
  std::string token;  // the continuation this pass returned last
  ListingProgress guard{ListingProgress::Scope::INCREMENTAL};
  uint64_t used = 0;
  // The latest content graph, walked once per pass before its first page.
  // It filters candidates only while that revision is still the latest.
  // Otherwise latestReferences decides.
  bool walked = false;
  uint64_t walkedRevision = 0;
  std::set<std::string> reachable;
};

struct Candidate {
  std::string tenant;
  uint64_t used = 0;
  unsigned visits = 0;
  std::shared_ptr<OrphanSweep> sweep;
  enum Recheck { NONE, MARK, REGISTRATION } recheck = NONE;
};

class Checks final: public OrphanChecks {
public:
  Checks(TenantStorage& storage, TenantMaintenanceStorage& maintenance): storage(storage), maintenance(maintenance) {}
  // A permanent mark stands in for a later revision, even without manifests.
  kj::Promise<NamespaceBase> current(std::string tenantId) override {
    auto tenant = co_await check(storage, tenantId);
    co_return NamespaceBase{tenant.latest ? tenant.latest->revision : 0, tenant.status == Tenant::DELETED};
  }
  uint64_t monotonicMs() const override { return storage.monotonicMs(); }
  uint64_t nowUnixMs() const override { return wallClockMs(); }
  // A registration that is gone has no age that permits marking.
  kj::Promise<uint64_t> ageMs(std::string namespaceId) override {
    auto age = co_await storage.ageMs(NamespaceKey{namespaceId, false});
    co_return age.value_or(0);
  }
  kj::Promise<bool> dataEmpty(std::string namespaceId) override {
    return maintenance.dataEmpty(std::move(namespaceId));
  }
  kj::Promise<bool> retainedReferences(std::string namespaceId) override {
    return maintenance.retainedReferences(std::move(namespaceId));
  }

private:
  TenantStorage& storage;
  TenantMaintenanceStorage& maintenance;
};
}  // namespace

struct TenantMaintenance::State {
  TenantStorage& storage;
  TenantMaintenanceStorage& maintenance;
  state::NamespaceStore& namespaces;
  const state::ContentGraph& graph;
  Checks checks{storage, maintenance};
  std::map<std::string, Scan> scans;
  std::map<std::string, Candidate> orphans;
  std::map<std::string, size_t> held;  // candidates per tenant
  std::set<std::string> busy;          // a candidate never runs twice at once
  uint64_t clock = 0;

  // A retained pass continues only with the token it returned. Any other
  // token starts a pass seeded once with that token (§5, S1 guard).
  Scan take(const std::string& id, const std::string& continuation) {
    if (auto it = scans.find(id); it != scans.end()) {
      auto scan = std::move(it->second);
      scans.erase(it);
      if (!continuation.empty() && scan.token == continuation) return scan;
    }
    Scan fresh;
    if (!continuation.empty()) fresh.guard.advance(continuation);
    return fresh;
  }

  void keep(const std::string& id, Scan scan) {
    if (scan.token.empty()) return;
    scan.used = ++clock;
    scans.insert_or_assign(id, std::move(scan));
    if (scans.size() <= MAINTENANCE_OPEN_SCANS) return;
    auto oldest = std::min_element(scans.begin(), scans.end(),
        [](auto& a, auto& b) { return a.second.used < b.second.used; });
    scans.erase(oldest);
  }

  // Report every version naming a missing or corrupt object and every
  // mapping whose registration is missing, mismatched or marked (§6.1).
  kj::Promise<void> walk(const Manifest& m, Scan& scan) {
    scan.walked = true;
    scan.walkedRevision = m.revision;
    struct Node {
      bool present;
      std::vector<CodeKey> children;
    };
    std::map<std::string, Node> nodes;
    for (auto& [worker, value]: m.workers) {
      for (auto& [label, version]: value.versions) {
        std::vector<CodeKey> pending{CodeKey{m.tenantId, CodeKey::DEFINITION, version.definitionHash}};
        std::set<std::string> seen;
        while (!pending.empty()) {
          auto ref = std::move(pending.back());
          pending.pop_back();
          KJ_REQUIRE(ref.tenantId == m.tenantId, "foreign content reference");
          auto name = key(ref);
          if (!seen.insert(name).second) continue;
          scan.reachable.insert(name);
          auto it = nodes.find(name);
          if (it == nodes.end()) {
            // Modules and assets too: corrupt bytes are reported like
            // missing ones (§5 rule 5).
            Node node{false, {}};
            auto object = co_await storage.fetch(ref);
            if (object && key(object->content.key) == name && verifyContent(object->content)) {
              node.present = true;
              node.children = graph.references(object->content);
            }
            it = nodes.emplace(name, std::move(node)).first;
          }
          if (!it->second.present) {
            maintenance.reportMissing(m.tenantId, worker, label, ref);
            continue;
          }
          for (auto& child: it->second.children) pending.push_back(child);
        }
      }
    }
    // Deleting mappings too. The report does not hold up the §9 flow.
    for (auto& [name, db]: m.databases) {
      co_await mapping(m.tenantId, db.id, NamespaceRegistration::DATABASE, db.shards);
    }
    for (auto& [worker, value]: m.workers) {
      for (auto& [cls, entry]: value.namespaces) {
        co_await mapping(m.tenantId, entry.id, NamespaceRegistration::CLASS, entry.shards);
      }
    }
  }

  kj::Promise<void> mapping(const std::string& tenantId, const std::string& id, NamespaceRegistration::Kind kind,
      uint32_t shards) {
    auto found = co_await namespaces.registration(id);
    bool usable = found && found->namespaceId == id && found->tenantId == tenantId && found->kind == kind &&
        found->shards == shards;
    if (usable && (co_await namespaces.deleted(id))) usable = false;
    // A mark retired after the registration read takes the registration
    // with it (§9), so read the registration once more.
    if (usable && (co_await namespaces.registration(id)) != found) usable = false;
    if (!usable) maintenance.reportDeleted(tenantId, id);
  }

  // Old content outside the latest graph is reported and never deleted.
  // Recheck the age first and the references last, then compare the
  // object's modification time with the store's time at the start of the
  // reference check. Store time is measured by the tenant registration,
  // which is created once and never rewritten (§6.3): the growth of its age
  // bounds the store time from before the reference check until after the
  // second age read. The copy present at that read was written at least the
  // minimum before the reference check began only if its age covers the
  // minimum, that growth and the resolution of store ages. So no write
  // happened during the check, and the object was old and unreferenced at
  // the moment of the reference check. No local clock is involved.
  kj::Promise<void> content(const CodeKey& ref) {
    auto minimum = storage.sweepAgeMs();
    auto age = co_await storage.ageMs(ref);
    if (!age || *age <= minimum) co_return;
    state::TenantIdKey registration{ref.tenantId, false};
    auto before = co_await storage.ageMs(registration);
    if (!before) co_return;
    if (co_await maintenance.latestReferences(ref)) co_return;
    auto again = co_await storage.ageMs(ref);
    auto after = co_await storage.ageMs(registration);
    if (!again || !after || *after < *before) co_return;
    if (*again < minimum + MAINTENANCE_AGE_RESOLUTION_MS + (*after - *before)) co_return;
    maintenance.reportUnreferenced(ref, *again);
  }

  void drop(std::map<std::string, Candidate>::iterator it) {
    auto count = held.find(it->second.tenant);
    if (--count->second == 0) held.erase(count);
    orphans.erase(it);
  }
  void forget(const std::string& id) {
    if (auto it = orphans.find(id); it != orphans.end()) drop(it);
  }

  // Room for one more candidate of this tenant. A full table gives up a
  // candidate of the tenant holding the most, if that tenant holds at
  // least two more than this one. Otherwise this tenant may only replace
  // one of its own candidates that was already revisited. So a tenant's
  // last candidate is never taken by another tenant, and no tenant's
  // orphans can keep another tenant from being checked (§6.1).
  bool admit(const std::string& tenant) {
    if (orphans.size() < MAINTENANCE_ORPHAN_CANDIDATES) return true;
    auto own = held.contains(tenant) ? held.at(tenant) : 0;
    auto most = std::max_element(held.begin(), held.end(), [](auto& a, auto& b) { return a.second < b.second; });
    auto from = most != held.end() && most->second > own + 1 ? most->first : tenant;
    auto victim = orphans.end();
    for (auto c = orphans.begin(); c != orphans.end(); ++c) {
      if (c->second.tenant != from || (from == tenant && c->second.visits < 2)) continue;
      if (victim == orphans.end() || c->second.used < victim->second.used) victim = c;
    }
    if (victim == orphans.end()) return false;
    drop(victim);
    return true;
  }

  // §6.1: observe the registration, then the tenant revision, and leave
  // marking to the T5 sweep once a later revision or the permanent tenant
  // mark is visible. A registration with a mark belongs to the §9 flow.
  kj::Promise<void> orphan(const std::string& tenantId, const std::string& id, const Tenant& tenant,
      OrphanRunner& run) {
    if (tenant.latest && refers(*tenant.latest, id)) {
      forget(id);
      co_return;
    }
    if (busy.contains(id)) co_return;
    busy.insert(id);
    KJ_DEFER(busy.erase(id));
    auto record = co_await namespaces.registration(id);
    if (!record || record->namespaceId != id || record->tenantId != tenantId ||
        (co_await namespaces.deleted(id))) {
      forget(id);
      co_return;
    }
    std::shared_ptr<OrphanSweep> sweep;
    if (tenant.status == Tenant::DELETED) {
      // The permanent tenant mark stands in for the later revision (§6.3),
      // so there is no evidence to keep and no slot to take.
      forget(id);
      sweep = std::make_shared<OrphanSweep>(id);
    } else {
      auto it = orphans.find(id);
      if (it == orphans.end()) {
        if (!admit(tenantId)) co_return;  // a later sweep observes it
        it = orphans.emplace(id, Candidate{tenantId}).first;
        it->second.sweep = std::make_shared<OrphanSweep>(id);
        ++held[tenantId];
      }
      it->second.used = ++clock;
      ++it->second.visits;
      sweep = it->second.sweep;
    }
    auto age = storage.sweepAgeMs();
    auto window = maintenance.sweepWindowMs();
    if (co_await (run ? run(id, *sweep, checks, age, window) : sweep->run(namespaces, checks, age, window))) {
      if (auto done = orphans.find(id); done != orphans.end() && done->second.sweep == sweep) drop(done);
    }
  }
};

TenantMaintenance::TenantMaintenance(TenantStorage& storage, TenantMaintenanceStorage& maintenance,
    state::NamespaceStore& namespaces, const state::ContentGraph& graph)
    : state(std::make_unique<State>(storage, maintenance, namespaces, graph)) {}
TenantMaintenance::~TenantMaintenance() = default;

void TenantMaintenance::endSweep(const std::string& id) {
  state->scans.erase(id);
}

size_t TenantMaintenance::openSweeps() const { return state->scans.size(); }

kj::Promise<void> TenantMaintenance::sweepRegistration(std::string id, std::string ns, OrphanRunner run) {
  auto& s = *state;
  auto record = co_await s.namespaces.registration(ns);
  if (!record || record->tenantId != id) co_return;
  auto tenant = co_await check(s.storage, id);
  if (tenant.status != Tenant::LIVE && tenant.status != Tenant::DELETED) co_return;
  co_await s.storage.checkWriter();
  co_await s.orphan(id, ns, tenant, run);
}

bool TenantMaintenance::noteInterruption(const std::string& id) {
  auto it = state->orphans.find(id);
  if (it == state->orphans.end() || it->second.recheck != Candidate::NONE) return false;
  it->second.recheck = Candidate::MARK;
  return true;
}

std::vector<std::string> TenantMaintenance::interruptedOrphans() const {
  std::vector<std::string> result;
  for (auto& [id, candidate]: state->orphans)
    if (candidate.recheck != Candidate::NONE) result.push_back(id);
  return result;
}

kj::Promise<bool> TenantMaintenance::reconcileOrphan(std::string id) {
  auto it = state->orphans.find(id);
  if (it == state->orphans.end()) co_return true;
  auto& names = state->namespaces;
  auto& stage = it->second.recheck;
  // §9 deletes the registration first. A missing mark must be
  // followed by a fresh registration read, even after settlement.
  if (stage == Candidate::MARK) {
    if (!(co_await names.deleted(id))) {
      stage = Candidate::REGISTRATION;
      co_return false;
    }
  } else if (co_await names.registration(id)) {
    stage = Candidate::NONE;  // Interrupted before the PUT. Keep the observation.
    co_return true;
  }
  state->forget(id);
  co_return true;
}

kj::Promise<void> TenantMaintenance::prune(std::string id, uint64_t keep) {
  RevisionPrune cursor(std::move(id), keep);
  while (!(co_await prunePage(cursor, 1000))) {}
}

kj::Promise<bool> TenantMaintenance::prunePage(RevisionPrune& cursor, uint32_t limit) {
  auto& id = cursor.tenant;
  KJ_REQUIRE(state::validTenantId(id) && limit && limit <= 1000, "invalid prune page");
  KJ_REQUIRE(cursor.keep >= 2, "pruning keeps the latest two revisions");
  auto& s = *state;
  auto tenant = co_await check(s.storage, id);
  if (tenant.status != Tenant::LIVE || !tenant.latest || tenant.latest->revision <= cursor.keep) co_return true;
  // Never chase new commits on this pass. A fresh admission after a
  // suspension can only narrow the range eligible for removal.
  auto keepFrom = tenant.latest->revision - cursor.keep + 1;
  if (!cursor.keepFrom || keepFrom < cursor.keepFrom) cursor.keepFrom = keepFrom;
  co_await s.storage.checkWriter();
  if (!cursor.page) {
    auto page = co_await s.storage.listRevisions(id, 0, cursor.token);
    cursor.progress.advance(page.nextToken);
    cursor.page.emplace(std::move(page));
    cursor.index = 0;
  }
  auto& page = *cursor.page;
  for (; cursor.index < page.objects.size(); ++cursor.index) {
    auto parsed = parseKey(page.objects[cursor.index].key);
    if (!parsed) continue;
    auto key = std::get_if<ManifestKey>(&*parsed);
    if (!key || key->tenantId != id || !key->revision) continue;
    auto n = *key->revision;
    if (n >= cursor.keepFrom) co_return true;
    requireStorage(n > cursor.removed, "revision listing out of order");
    if (!limit) co_return false;
    --limit;
    // This key can have disappeared while a reply was lost or while
    // confirmation was suspended. Never issue a second DELETE on a miss.
    if (!cursor.attempted || (co_await s.storage.ageMs(ManifestKey{id, n}))) {
      cursor.attempted = true;
      co_await s.maintenance.removeRevision(id, n);
      requireStorage(!(co_await s.storage.ageMs(ManifestKey{id, n})).has_value(), "pruned revision still listed");
    }
    cursor.attempted = false;
    cursor.removed = n;
  }
  cursor.token = std::move(page.nextToken);
  cursor.page.reset();
  co_return cursor.token.empty();
}

kj::Promise<std::string> TenantMaintenance::repair(std::string id, std::string continuation, uint32_t limit) {
  KJ_REQUIRE(state::validTenantId(id) && limit > 0, "invalid repair page");
  // The §5 read already pages the manifest directory, so a repair has one page.
  KJ_REQUIRE(continuation.empty(), "repair has no further page");
  auto& s = *state;
  auto tenant = co_await check(s.storage, id);
  if (tenant.status != Tenant::LIVE || !tenant.latest || tenant.hint == tenant.latest->revision) {
    co_return std::string();
  }
  co_await s.storage.checkWriter();
  auto target = tenant.latest->revision;
  for (unsigned round = 0; round < MAINTENANCE_HINT_ROUNDS; ++round) {
    // Only the hint is written, from a verified fact. Never a manifest.
    co_await s.storage.publishCurrent(ManifestKey{id, target});
    // A concurrent publication may have written a later hint first.
    auto after = co_await check(s.storage, id);
    if (after.status != Tenant::LIVE || !after.latest || after.latest->revision <= target) break;
    target = after.latest->revision;
  }
  co_return std::string();
}

kj::Promise<std::string> TenantMaintenance::sweep(std::string id, std::string continuation, uint32_t limit,
    OrphanRunner run) {
  KJ_REQUIRE(state::validTenantId(id) && limit > 0, "invalid sweep page");
  auto& s = *state;
  auto scan = s.take(id, continuation);
  auto tenant = co_await check(s.storage, id);
  if (tenant.status == Tenant::ABSENT || tenant.status == Tenant::DELETING) co_return std::string();
  bool live = tenant.status == Tenant::LIVE;
  co_await s.storage.checkWriter();
  if (live && !scan.walked) {
    if (tenant.latest) co_await s.walk(*tenant.latest, scan);
    scan.walked = true;
  }
  auto page = co_await s.maintenance.scan(id, continuation, limit);
  requireStorage(page.entries.size() <= limit, "oversized maintenance page");
  scan.guard.advance(page.continuation);
  // The walked graph filters this page's old candidates only if a §5 read
  // after the listing still finds the walked revision. A skipped object was
  // then referenced at a moment after it was listed.
  std::optional<bool> filter;
  for (auto& entry: page.entries) {
    if (auto code = std::get_if<CodeKey>(&entry.key)) {
      requireStorage(code->tenantId == id, "foreign maintenance entry");
      // The deletion of a tenant removes its directory. Only live content is reported.
      if (!live || entry.ageMs <= s.storage.sweepAgeMs()) continue;
      if (scan.reachable.contains(key(*code))) {
        if (!filter) {
          auto now = co_await check(s.storage, id);
          filter = now.status == Tenant::LIVE && now.latest && now.latest->revision == scan.walkedRevision;
        }
        if (*filter) continue;
      }
      co_await s.content(*code);
    } else if (auto ns = std::get_if<NamespaceKey>(&entry.key); ns && !ns->deleted) {
      co_await s.orphan(id, ns->namespaceId, tenant, run);
    }
  }
  scan.token = page.continuation;
  s.keep(id, std::move(scan));
  co_return std::move(page.continuation);
}

}  // namespace coworkerd::control
