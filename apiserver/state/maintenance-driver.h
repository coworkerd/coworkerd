#pragma once

#include "bucket-maintenance.h"
#include "bucket-writer.h"

#include <kj/timer.h>

namespace coworkerd::control {

// One serial driver per admitted writer, on its event loop. Keep the writer,
// BucketRemoval and the synchronous report sink alive until destruction.
// Reports are delivered at least once: interruption can replay a page.
// A restart begins a new pass with fresh observations, never a stored cursor.
template <typename Objects, typename Removal, typename Reports>
class MaintenanceDriver final {
public:
  MaintenanceDriver(BucketWriter<Objects>& writer, Removal& removal, Reports& reports,
      kj::Timer& timer, kj::Duration budget, uint64_t windowMs, uint32_t limit = 1000)
      : writer(writer), removal(removal), timer(timer), budget(budget), limit(limit),
        binding(writer.reader.names, reports, windowMs, [this](const std::string& next) {
          visit->checkPage(next);
        }) {
    KJ_REQUIRE(budget > 0 * kj::SECONDS, "invalid maintenance budget");
    KJ_REQUIRE(limit && limit <= 1000, "invalid maintenance page size");
  }
  KJ_DISALLOW_COPY_AND_MOVE(MaintenanceDriver);

  // Only this visit is suitable for periodic work. Stop before the
  // transition from the tenant directory to the shared namespace prefix.
  void startTenant(std::string id) {
    KJ_REQUIRE(state::validTenantId(id), "invalid maintenance tenant");
    begin(Pass::TENANT);
    deletions = false;
    visit.emplace(std::move(id));
  }
  // The last visit of a tenant found a deletion that is under way.
  bool unfinishedDeletion() const { return deletions; }

  // Explicit administrative passes only. Inventory uses the existing
  // orphan walk, including for permanent marks with no manifest. The
  // independent mark pass also sees ids without surviving registrations.
  void startInventory() {
    begin(Pass::INVENTORY);
    directory->checks = binding.jobs.interruptedOrphans();
  }

  // Supply conservative bounds for all nodes that could still have
  // missed the mark. Omission defers retirement, including after a
  // settings change whose previous bounds are unknown.
  struct Retirement {
    uint64_t recheckMs, partnerWaitMs, leaseMs;
  };
  void startNamespaceMarks(std::optional<Retirement> retirement = {}) {
    begin(Pass::MARKS);
    directory->retirement = retirement;
  }

  bool finished() const { return pass == Pass::IDLE; }
  size_t openSweeps() const { return binding.jobs.openSweeps(); }

  // True means the pass ended. A step admits one listing page, one
  // maintenance page or one recovery operation. The §5 read, graph walk
  // and §9 operation have their own inner bounds. A caller can yield
  // between steps, cancel an outstanding promise and retry with step().
  // Explicit passes defer failed candidates and throw the first
  // failure with finished() true. Directory errors leave the step
  // open. Only inventory can admit or resume an orphan publication.
  kj::Promise<bool> step() & {
    KJ_REQUIRE(!finished() && !busy, "no idle maintenance step");
    return canceler.wrap(advance());
  }

  void cancel() { canceler.cancel("maintenance interrupted"); }

  // Discard only the pass. BucketRemoval still owns any interrupted id.
  // Use after a rejected listing token to restart with a new guard.
  void reset() {
    KJ_REQUIRE(!busy, "maintenance step active");
    endVisit();
    directory.reset();
    pass = Pass::IDLE;
  }

private:
  enum class Pass { IDLE, TENANT, INVENTORY, MARKS };
  enum class Phase { CHECK, NAMESPACE, PRUNE, SWEEP, DELETED };

  // A directory needs one token per non-final page. At limit 1 a
  // registration and mark for each of 65,537 ids require 131,074
  // pages. Even with full pages of 1,000, 131,073,001 keys reach the
  // same guard. A rejected directory never establishes absence.
  struct Directory {
    ListingProgress progress{ListingProgress::Scope::INCREMENTAL};
    std::string token;
    std::optional<ObjectListingPage> page;
    std::optional<Retirement> retirement;
    std::optional<kj::Exception> failure;
    std::vector<std::string> checks;
    bool recoveryBlocked = false;
    size_t index = 0;

    void defer(kj::Exception& error, const std::string& id) {
      if (failure) return;
      error.wrapContext(__FILE__, __LINE__, kj::str("maintenance of ", id.c_str()));
      failure.emplace(kj::mv(error));
    }
  };

  struct Visit {
    explicit Visit(std::string id): id(std::move(id)), prune(this->id, 2) {}
    std::string id;
    Phase phase = Phase::CHECK;
    std::vector<std::string> deleting;
    RevisionPrune prune;
    ListingProgress progress{ListingProgress::Scope::INCREMENTAL};
    std::string token;
    std::optional<std::string> offered;
    std::optional<ObjectListingPage> registrations;
    size_t index = 0;

    void checkPage(const std::string& next) {
      // Only a successful job acknowledges the continuation. A failed
      // candidate can cause this same page to be offered again.
      if (!next.empty() && offered != next) progress.advance(next);
      offered = next;
    }
  };

  BucketWriter<Objects>& writer;
  Removal& removal;
  kj::Timer& timer;
  const kj::Duration budget;
  const uint32_t limit;
  BucketMaintenance<Objects, Reports> binding;
  Pass pass = Pass::IDLE;
  std::optional<Directory> directory;
  std::optional<Visit> visit;
  bool busy = false, deletions = false;
  kj::Canceler canceler;

  void begin(Pass kind) {
    KJ_REQUIRE(finished() && !busy, "maintenance pass active");
    writer.requireReady();
    if (kind != Pass::TENANT) directory.emplace();
    pass = kind;
  }

  void endVisit() {
    if (visit) binding.jobs.endSweep(visit->id);
    visit.reset();
  }

  kj::Promise<bool> advance() {
    busy = true;
    KJ_DEFER(busy = false);
    writer.requireReady();
    auto deadline = timer.now() + budget;
    co_await timer.timeoutAt(deadline, writer.storage.checkWriter());
    if (pass == Pass::INVENTORY && !directory->recoveryBlocked) {
      auto& checks = directory->checks;
      if (auto pending = removal.pendingNamespace()) {
        if (binding.jobs.noteInterruption(*pending)) checks.push_back(*pending);
        try {
          co_await timer.timeoutAt(deadline, removal.resumePending());
        } catch (kj::Exception& error) {
          if (writer.isStopped() || error.getType() != kj::Exception::Type::OVERLOADED) throw;
          // Never overlap orphan publishers. A blocked publisher does
          // not own the independent tenant and namespace request streams.
          directory->defer(error, *pending);
          directory->recoveryBlocked = true;
          co_return false;
        }
        requireStorage(!removal.pendingNamespace(), "namespace purge still pending");
        co_return false;
      }
      // The publisher has settled. A failed read keeps its observation
      // for a later inventory, without blocking unrelated work.
      if (!checks.empty()) {
        auto& id = checks.back();
        try {
          if (!(co_await timer.timeoutAt(deadline, binding.jobs.reconcileOrphan(id)))) co_return false;
        } catch (kj::Exception& error) {
          if (writer.isStopped()) throw;
          directory->defer(error, id);
        }
        checks.pop_back();
        co_return false;
      }
    }
    if (visit) {
      try {
        if (!(co_await timer.timeoutAt(deadline, maintain(*visit)))) co_return false;
      } catch (kj::Exception& error) {
        if (pass != Pass::INVENTORY || writer.isStopped()) throw;
        if (removal.pendingNamespace() && error.getType() != kj::Exception::Type::OVERLOADED) throw;
        directory->defer(error, visit->id);
      }
      endVisit();
      if (pass == Pass::TENANT) pass = Pass::IDLE;
      else ++directory->index;
    } else if (co_await discover(*directory, deadline)) {
      auto failure = std::move(directory->failure);
      directory.reset();
      pass = Pass::IDLE;
      if (failure) kj::throwFatalException(kj::mv(*failure));
    }
    co_return finished();
  }

  kj::Promise<ObjectListingPage> list(std::string prefix, std::string token) {
    auto page = co_await writer.transport.objects.listPage(prefix, limit, token);
    requireStorage(page.commonPrefixes.empty() && page.objects.size() <= limit, "invalid maintenance listing");
    for (const auto& entry: page.objects)
      requireStorage(entry.key.starts_with(prefix), "foreign maintenance key");
    co_return page;
  }

  kj::Promise<bool> discover(Directory& scan, kj::TimePoint deadline) {
    bool marks = pass == Pass::MARKS;
    if (!scan.page) {
      auto prefix = marks ? state::namespacesPrefix() : state::tenantIdsPrefix();
      auto page = co_await timer.timeoutAt(deadline, list(prefix, scan.token));
      scan.progress.advance(page.nextToken);
      scan.page.emplace(std::move(page));
      scan.index = 0;
    }
    auto& page = *scan.page;
    for (; scan.index < page.objects.size(); ++scan.index) {
      auto parsed = state::parseKey(page.objects[scan.index].key);
      if (!parsed) continue;
      if (marks) {
        auto name = std::get_if<state::NamespaceKey>(&*parsed);
        if (!name) continue;
        try {
          co_await timer.timeoutAt(deadline, recover(*name, scan.retirement));
        } catch (kj::Exception& error) {
          if (writer.isStopped()) throw;
          scan.defer(error, name->namespaceId);
        }
        ++scan.index;
        co_return false;
      }
      auto tenant = std::get_if<state::TenantIdKey>(&*parsed);
      if (!tenant) continue;
      visit.emplace(tenant->tenantId);
      if (tenant->deleted) visit->phase = Phase::DELETED;
      co_return false;
    }
    scan.token = std::move(page.nextToken);
    scan.page.reset();
    co_return scan.token.empty();
  }

  kj::Promise<void> recover(state::NamespaceKey name, std::optional<Retirement> bounds) {
    auto& id = name.namespaceId;
    if (!name.deleted) {
      // §6.3 late data may arrive without a mark or tenant manifest.
      auto& names = writer.reader.names;
      auto record = co_await names.registration(id);
      if (record && record->tenantId != DEFAULT_TENANT &&
          (co_await writer.storage.deleted(record->tenantId)) && !(co_await names.deleted(id))) {
        co_await removal.resumeNamespace(id);
      }
      co_return;
    }
    if (bounds) {
      const auto [recheck, wait, lease] = *bounds;
      auto keep = state::namespaceKeepMs(recheck, wait, lease);
      auto reply = co_await writer.transport.objects.get(state::key(state::NamespaceKey{id, true}));
      if (reply.status == 404 && objectErrorCode(reply.bytes) == "NoSuchKey") co_return;
      requireStorage(reply.status == 200, "namespace mark read failed");
      auto mark = state::decodeNamespaceDeletion(reply.bytes);
      requireStorage(mark && mark->namespaceId == id, "invalid namespace mark");
      // oldMark verifies the same record and allows equality, including
      // its store-clock margin. Require strictly more than the sum here.
      if (keep != UINT64_MAX && (co_await writer.reader.names.oldMark(*mark, writer.nowUnixMs(), keep + 1))) {
        // The operation rechecks the mark and requires exact absence of
        // the registration even after an interrupted first DELETE.
        co_await removal.retireNamespace(*mark, recheck, wait, lease);
        co_return;
      }
    }
    co_await removal.resumeNamespace(std::move(id));
  }

  // Same explicit namespace walk. Hold one validated page and admit
  // one registration per step. Foreign GETs cannot collectively exhaust
  // every attempt at this page. Only the listing advances the guard.
  kj::Promise<bool> registrations(Visit& v) {
    if (!v.registrations) {
      auto page = co_await list(state::namespacesPrefix(), v.token.substr(1));
      v.checkPage(page.nextToken.empty() ? "" : "N" + page.nextToken);
      v.registrations.emplace(std::move(page));
      v.index = 0;
    }
    auto& page = *v.registrations;
    for (; v.index < page.objects.size(); ++v.index) {
      auto parsed = state::parseKey(page.objects[v.index].key);
      auto ns = parsed ? std::get_if<state::NamespaceKey>(&*parsed) : nullptr;
      if (!ns || ns->deleted) continue;
      co_await binding.jobs.sweepRegistration(v.id, ns->namespaceId,
          [this](std::string id, state::OrphanSweep& sweep, state::OrphanChecks& checks,
              uint64_t age, uint64_t window) {
            return removal.runOrphan(std::move(id), sweep, checks, age, window);
          });
      ++v.index;
      co_return false;
    }
    if (page.nextToken.empty()) co_return true;
    v.token = "N" + page.nextToken;
    v.offered.reset();
    v.registrations.reset();
    co_return false;
  }

  kj::Promise<bool> maintain(Visit& v) {
    auto& jobs = binding.jobs;
    switch (v.phase) {
      case Phase::CHECK: {
        auto head = co_await writer.read(v.id);
        if (!head) {
          if (pass == Pass::TENANT && v.id != DEFAULT_TENANT && (co_await writer.storage.deleted(v.id)))
            co_await removal.resumeTenant(v.id);
          co_return true;
        }
        if (head->status == "deleting") {
          deletions = true;
          requireStorage(v.id != DEFAULT_TENANT, "system tenant deleting");
          co_await removal.resumeTenant(v.id);
          co_return true;
        }
        requireStorage(head->status == "active", "unknown maintenance tenant state");
        auto collect = [&](const auto& entries) {
          for (auto& [name, mapping]: entries) {
            if (mapping.status == "deleting") v.deleting.push_back(mapping.id);
          }
        };
        collect(head->databases);
        for (auto& [name, worker]: head->workers) collect(worker.namespaces);
        deletions = !v.deleting.empty();
        v.phase = v.deleting.empty() ? Phase::PRUNE : Phase::NAMESPACE;
        break;
      }
      case Phase::NAMESPACE:
        // The mapping could have changed since discovery. Recovery owns
        // proof of deletion before acting on this exact id.
        co_await removal.resumeNamespace(v.deleting.back());
        v.deleting.pop_back();
        if (v.deleting.empty()) v.phase = Phase::PRUNE;
        break;
      case Phase::PRUNE:
        if (co_await jobs.prunePage(v.prune, limit)) v.phase = Phase::SWEEP;
        break;
      case Phase::DELETED:
        requireStorage(v.id != DEFAULT_TENANT && (co_await writer.storage.deleted(v.id)),
            "unconfirmed permanent mark");
        co_await removal.resumeTenant(v.id);
        v.phase = Phase::SWEEP;
        v.token = "N";  // No tenant content remains to report.
        v.progress.advance(v.token);
        break;
      case Phase::SWEEP: {
        if (v.token.starts_with('N')) {
          if (directory->recoveryBlocked) co_return true;
          co_return co_await registrations(v);
        }
        auto next = co_await jobs.sweep(v.id, v.token, limit);
        if (pass == Pass::INVENTORY && next.starts_with('N')) jobs.endSweep(v.id);
        if (next.empty() || (pass == Pass::TENANT && next.starts_with('N'))) co_return true;
        v.token = std::move(next);
        v.offered.reset();
        break;
      }
    }
    co_return false;
  }
};

}  // namespace coworkerd::control
