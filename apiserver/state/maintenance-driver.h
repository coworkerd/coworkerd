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
    visit.emplace(std::move(id));
  }

  // Explicit administrative passes only. Inventory uses the existing
  // orphan walk, including for permanent marks with no manifest. The
  // independent mark pass also sees ids without surviving registrations.
  void startInventory() { begin(Pass::INVENTORY); }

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

  // True means the pass ended. A step admits one listing page, one
  // maintenance page or one recovery operation. The §5 read, graph walk
  // and §9 operation have their own inner bounds. A caller can yield
  // between steps, cancel an outstanding promise and retry with step().
  // Inventory defers a failed tenant to the next pass and throws its
  // first such failure with finished() true. Other errors leave the
  // current step open, including an interrupted orphan publication.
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
  enum class Phase { CHECK, NAMESPACE, REPAIR, PRUNE, SWEEP, DELETED };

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
    size_t index = 0;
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
  std::optional<std::string> interrupted;
  bool busy = false;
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
    if (auto pending = removal.pendingNamespace()) {
      interrupted = std::move(*pending);
      co_await timer.timeoutAt(deadline, removal.resumePending());
      requireStorage(!removal.pendingNamespace(), "namespace purge still pending");
    }
    // A reset or a cancellation between settlement and this exact
    // read must not strand the observation of an already retired id.
    if (interrupted) {
      co_await timer.timeoutAt(deadline, binding.jobs.reconcileOrphan(*interrupted));
      interrupted.reset();
      co_return false;
    }
    if (visit) {
      try {
        if (!(co_await timer.timeoutAt(deadline, maintain(*visit)))) co_return false;
      } catch (kj::Exception& error) {
        if (pass != Pass::INVENTORY || removal.pendingNamespace() || writer.isStopped()) throw;
        if (!directory->failure) {
          error.wrapContext(__FILE__, __LINE__, kj::str("maintenance of ", visit->id.c_str()));
          directory->failure.emplace(kj::mv(error));
        }
      }
      endVisit();
      if (pass == Pass::TENANT) pass = Pass::IDLE;
      else ++directory->index;
    } else if (co_await timer.timeoutAt(deadline, discover(*directory))) {
      auto failure = std::move(directory->failure);
      directory.reset();
      pass = Pass::IDLE;
      if (failure) kj::throwFatalException(kj::mv(*failure));
    }
    co_return finished();
  }

  kj::Promise<bool> discover(Directory& scan) {
    bool marks = pass == Pass::MARKS;
    if (!scan.page) {
      auto prefix = marks ? state::namespacesPrefix() : state::tenantIdsPrefix();
      auto page = co_await writer.transport.objects.listPage(prefix, limit, scan.token);
      requireStorage(page.commonPrefixes.empty() && page.objects.size() <= limit, "invalid maintenance listing");
      for (const auto& entry: page.objects)
        requireStorage(entry.key.starts_with(prefix), "foreign maintenance key");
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
        if (name->deleted) {
          co_await marked(name->namespaceId, scan.retirement);
        } else {
          // §6.3 late data or an unfinished upload can arrive without
          // either a namespace mark or a surviving tenant manifest.
          // Let the mark entry handle marked ids, including retirement.
          auto& names = writer.reader.names;
          auto record = co_await names.registration(name->namespaceId);
          if (record && record->tenantId != DEFAULT_TENANT &&
              (co_await writer.storage.deleted(record->tenantId)) &&
              !(co_await names.deleted(name->namespaceId))) {
            co_await removal.resumeNamespace(name->namespaceId);
          }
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

  kj::Promise<void> marked(std::string id, std::optional<Retirement> bounds) {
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

  kj::Promise<bool> maintain(Visit& v) {
    auto& jobs = binding.jobs;
    switch (v.phase) {
      case Phase::CHECK: {
        auto head = co_await writer.read(v.id);
        if (!head) {
          if (v.id != DEFAULT_TENANT && (co_await writer.storage.deleted(v.id)))
            co_await removal.resumeTenant(v.id);
          co_return true;
        }
        if (head->status == "deleting") {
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
        v.phase = v.deleting.empty() ? Phase::REPAIR : Phase::NAMESPACE;
        break;
      }
      case Phase::NAMESPACE:
        // The mapping could have changed since discovery. Recovery owns
        // proof of deletion before acting on this exact id.
        co_await removal.resumeNamespace(v.deleting.back());
        v.deleting.pop_back();
        if (v.deleting.empty()) v.phase = Phase::REPAIR;
        break;
      case Phase::REPAIR: {
        auto next = co_await jobs.repair(v.id, {}, limit);
        requireStorage(next.empty(), "unfinished hint repair");
        v.phase = Phase::PRUNE;
        break;
      }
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
        auto next = co_await jobs.sweep(v.id, v.token, limit,
            [this](std::string id, state::OrphanSweep& sweep, state::OrphanChecks& checks,
                uint64_t age, uint64_t window) {
              return removal.runOrphan(std::move(id), sweep, checks, age, window);
            });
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
