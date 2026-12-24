#pragma once

#include "commit-guard.h"
#include "object-size.h"
#include "owner-files.h"
#include "state/namespaces.h"

namespace coworkerd::data {

// Rebuild from the independently verified published boundary and the
// contiguous OwnerInventory::Retained suffix. Record lengths belong to
// the upload account. An intermediate image can be larger than both ends.
inline DatabaseSize retainedSize(DatabaseSize base, const OwnerInventory::Retained& stream) {
  const auto& evidence = stream.evidence;
  KJ_REQUIRE(evidence.database == base.database && evidence.term == base.term &&
      evidence.registered && !evidence.settled && evidence.published == base.through &&
      stream.images.size() == stream.bytes.size() &&
      stream.images.size() <= UINT64_MAX - base.through &&
      evidence.exposed <= base.through + stream.images.size(), "incomplete local size history");
  SizeHistory history(std::move(base));
  for (auto& image: stream.images) {
    KJ_REQUIRE(image.pageCount, "missing final page count");
    SizeHistory::Change change(history, image.pageSize, image.pageCount);
    change.commit();
  }
  return history.current();
}

// Install the node's verified inventory before enabling admission. Include
// published databases without a retained suffix. This pass charges the
// tenant but does not certify a complete sibling set or issue a cut.
struct StartupSize {
  std::string tenant;
  DatabaseSize size;
};

// Collect even fully published databases on the same file-worker walk
// as the upload inventory. One journal per term can survive a transfer.
// The highest local term locates a candidate, never authority to serve it.
struct StartupSizes {
  struct Journal {
    OwnerEvidence saved;
    std::optional<size_t> suffix = {};
  };
  std::map<std::string, Journal> journals;
  OwnerInventory owners;

  static StartupSizes load(const std::filesystem::path& stack, OwnerInventory::LoadRanges ranges = {}) {
    StartupSizes result;
    bool complete = true;
    result.owners = OwnerInventory::load(stack, [&](const kj::Directory& dir, const OwnerEvidence& saved) {
      // A range index is optional. OwnerInventory tolerates an exception
      // there, so distinguish an incomplete inventory from a range miss.
      bool recorded = false;
      KJ_DEFER(if (!recorded) complete = false);
      auto [it, inserted] = result.journals.try_emplace(databasePrefix(saved.database), Journal{saved});
      if (!inserted && it->second.saved.term < saved.term) it->second.saved = saved;
      recorded = true;
      return ranges ? ranges(dir, saved) : std::vector<FileKey>{};
    });
    KJ_REQUIRE(complete, "incomplete local journal inventory");
    for (size_t i = 0; i < result.owners.streams.size(); ++i) {
      auto& saved = result.owners.streams[i].evidence;
      if (saved.settled) continue;
      auto& journal = result.journals.at(databasePrefix(saved.database));
      if (journal.saved.term == saved.term) journal.suffix = i;
    }
    return result;
  }

  // The owner supplies the checked namespace and verified published end.
  // Omit only a database proven no longer local or permanently deleted.
  // Keep needsLocalSize in force until retained streams settle. The
  // returned rows carry the maximum to the live sibling binding.
  struct Baseline {
    state::NamespaceRegistration space;
    DatabaseSize size;
  };
  using Measure = std::function<kj::Promise<std::optional<Baseline>>(OwnerEvidence)>;
  using Facets = std::function<kj::Promise<std::vector<Database>>(Object)>;
  using Cold = std::function<kj::Promise<Baseline>(Database)>;

  // Run independently behind each tenant's startup admission gate. The
  // caller supplies its complete verified namespace set and keeps the
  // gate closed until restoreDatabaseSizes succeeds. A failed first open
  // (including a pending deletion) requires a new walk for this tenant.
  kj::Promise<std::vector<StartupSize>> measure(std::string tenant, std::set<std::string> namespaces,
      Measure verify, Facets unmarked, Cold cold) const {
    KJ_REQUIRE(!tenant.empty());
    std::vector<StartupSize> result;
    for (auto& ns: namespaces) {
      auto prefix = objectsPrefix(ns);
      auto it = journals.lower_bound(prefix);
      while (it != journals.end() && it->first.starts_with(prefix)) {
        auto object = it->second.saved.database.object;
        std::set<uint32_t> charged;
        do {
          auto& journal = (it++)->second;
          auto& saved = journal.saved;
          if (saved.settled || !saved.registered) continue;
          auto base = co_await verify(saved);
          if (!base) continue;
          auto& size = base->size;
          KJ_REQUIRE(base->space.namespaceId == ns && base->space.tenantId == tenant &&
              size.database == saved.database && size.term == saved.term &&
              size.through == saved.published && size.charge().has_value(), "unverified startup boundary");
          if (journal.suffix) {
            size = retainedSize(std::move(size), owners.streams.at(*journal.suffix));
          } else {
            KJ_REQUIRE(saved.exposed <= size.through, "missing local image history");
          }
          charged.insert(size.database.number);
          result.push_back({tenant, std::move(size)});
        } while (it != journals.end() && it->second.saved.database.object == object);
        if (charged.empty()) continue;

        // A sibling measured for quota may never have started a writer
        // or prepared a journal. First open must verify even a zero size.
        auto siblings = co_await unmarked(object);
        siblings.push_back({object, 0});
        for (auto& db: siblings) {
          KJ_REQUIRE(db.object == object, "foreign startup sibling");
          if (charged.contains(db.number)) continue;
          auto base = co_await cold(db);
          KJ_REQUIRE(base.space.namespaceId == ns && base.space.tenantId == tenant &&
              base.size.database == db && base.size.charge().has_value(), "unverified cold sibling");
          result.push_back({tenant, std::move(base.size)});
        }
      }
    }
    co_return result;
  }
};

inline void restoreDatabaseSizes(GrowthAccount& account, std::span<const StartupSize> inventory) {
  std::set<std::string> seen;
  for (auto& [tenant, size]: inventory) {
    KJ_REQUIRE(!tenant.empty() && validTerm(size.term) &&
        seen.insert(databasePrefix(size.database)).second && size.charge().has_value(),
        "missing or duplicate startup size");
  }
  for (auto& [tenant, size]: inventory) {
    account.bindNamespace(size.database.object.namespaceId, tenant);
    account.setDatabaseBytes(size.database, size.charge()->currentBytes);
    account.evictDatabase(size.database);
  }
}

// Keep this receipt on LOG across writer and ownership changes. Capture
// the verified inventory just before folding an idle object. Retain it
// for a successful fold only. An accounting slot can contain several
// objects, so a later measurement cannot identify the old debit.
class ColdDebit {
public:
  using Bytes = std::vector<std::pair<uint32_t, uint64_t>>;
  ColdDebit(const GrowthAccount& account, Object object, Bytes bytes)
      : object(std::move(object)), bytes(std::move(bytes)) {
    uint64_t total = 0;
    for (auto [number, n]: this->bytes) {
      KJ_REQUIRE(n <= UINT64_MAX - total);
      total += n;
    }
    KJ_REQUIRE(total && account.objectBytes(this->object) == total, "wrong original debit");
  }
  KJ_DISALLOW_COPY_AND_MOVE(ColdDebit);

  void restore(GrowthAccount& account, const Object& id, uint64_t version) {
    KJ_REQUIRE(id == object && account.restoreAbsorbedObject(object, bytes, version),
        "unverified cold balance");
    bytes.clear();
  }
  bool pending() const { return !bytes.empty(); }

private:
  Object object;
  Bytes bytes;
};

// The receipt lookup returns only an outstanding debit for this object.
// The install and deletion paths consume the same receipt synchronously.
inline ObjectSizeHooks bindGrowth(GrowthAccount& account, ObjectSizeHooks hooks,
    std::function<ColdDebit*(const Object&)> absorbed = {}) {
  KJ_REQUIRE(bool(hooks.current) && hooks.local, "missing live size sources");
  hooks.coldVersion = [&account](const std::string& ns) { return account.coldVersion(ns); };
  hooks.pinDeletion = [&account, absorbed](const Object& object) -> std::shared_ptr<void> {
    if (auto debit = absorbed ? absorbed(object) : nullptr; debit && debit->pending()) {
      debit->restore(account, object, account.coldVersion(object.namespaceId));
    }
    auto pin = account.pinVerifiedObject(object);
    KJ_REQUIRE(pin != nullptr, "verify object before deletion");
    return pin;
  };
  hooks.install = [&account, local = hooks.local, absorbed = std::move(absorbed)](
      const Object& object, std::string_view tenant, uint64_t version,
      std::map<uint32_t, DatabaseCharge> charges) {
    KJ_REQUIRE(account.coldVersion(object.namespaceId) == version);
    account.bindNamespace(object.namespaceId, std::string(tenant));
    std::vector<std::pair<uint32_t, uint64_t>> all;
    uint64_t total = 0;
    for (auto& [number, charge]: charges) {
      all.emplace_back(number, charge.currentBytes);
      total += charge.currentBytes;
    }
    std::set<uint32_t> resident;
    for (auto& size: local(object)) {
      auto number = size.database.number;
      KJ_REQUIRE(size.database.object == object && charges.contains(number) &&
          size.charge() == charges.at(number), "local size changed before installation");
      resident.insert(number);
    }
    if (auto debit = absorbed ? absorbed(object) : nullptr; debit && debit->pending()) {
      debit->restore(account, object, version);
    } else {
      account.loadVerifiedObject(object, all);
    }
    // loadVerifiedObject preserves an earlier verified set. Reconcile
    // changed cold images and new bindings too. Never replace a local
    // reservation with the sum observed by the scan.
    for (auto [number, bytes]: all) {
      Database db{object, number};
      account.reopenEvictedDatabase(db, bytes);
      if (!resident.contains(number)) account.evictDatabase(db);
    }
    KJ_REQUIRE(account.objectBytes(object) == total, "unsettled database missing from inventory");
  };
  hooks.update = [&account](const Database& db, DatabaseCharge charge) {
    // The hold already applied the new size in this same turn.
    return account.databaseBytes(db) == charge.currentBytes;
  };
  hooks.remove = [&account](const Database& db) { account.removeDatabase(db); };
  return hooks;
}

// A dispatch notification can fence a writer, but only a permanent
// decision and settlement of every old stream release the namespace.
// Registration absence is proof only for a previously verified binding.
inline kj::Promise<void> releaseNamespaceSizes(GrowthAccount& account, state::NamespaceReader& reader,
    state::NamespaceRegistration known, std::function<kj::Promise<void>(DeletionBasis)> settle) {
  auto& id = known.namespaceId;
  KJ_REQUIRE(!id.empty() && !known.tenantId.empty() && settle);
  auto basis = DeletionBasis::NAMESPACE;
  if (!co_await reader.deleted(id)) {
    basis = DeletionBasis::REGISTRATION_GONE;
    auto registration = co_await reader.registration(id);
    KJ_REQUIRE(!registration, "namespace deletion is not confirmed");
  }
  co_await settle(basis);
  account.removeNamespace(id);
}

}  // namespace coworkerd::data
