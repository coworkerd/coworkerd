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
  std::map<std::string, OwnerEvidence> journals;
  OwnerInventory owners;

  static StartupSizes load(const std::filesystem::path& stack, OwnerInventory::LoadRanges ranges = {}) {
    StartupSizes result;
    bool complete = true;
    result.owners = OwnerInventory::load(stack, [&](const kj::Directory& dir, const OwnerEvidence& saved) {
      // A range index is optional. OwnerInventory tolerates an exception
      // there, so distinguish an incomplete inventory from a range miss.
      bool recorded = false;
      KJ_DEFER(if (!recorded) complete = false);
      auto [it, inserted] = result.journals.emplace(databasePrefix(saved.database), saved);
      if (!inserted && it->second.term < saved.term) it->second = saved;
      recorded = true;
      return ranges ? ranges(dir, saved) : std::vector<FileKey>{};
    });
    KJ_REQUIRE(complete, "incomplete local journal inventory");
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
  kj::Promise<std::vector<StartupSize>> measure(Measure verify) const {
    std::map<std::string, const OwnerInventory::Retained*> suffixes;
    for (auto& stream: owners.streams) {
      if (stream.evidence.settled) continue;
      auto id = databasePrefix(stream.evidence.database);
      if (journals.at(id).term == stream.evidence.term) suffixes.emplace(id, &stream);
    }
    std::vector<StartupSize> result;
    for (auto& [id, saved]: journals) {
      if (saved.settled || !saved.registered) continue;
      auto base = co_await verify(saved);
      if (!base) continue;
      auto& size = base->size;
      KJ_REQUIRE(base->space.namespaceId == saved.database.object.namespaceId &&
          !base->space.tenantId.empty() && size.database == saved.database && size.term == saved.term &&
          size.through == saved.published && size.charge().has_value(), "unverified startup boundary");
      if (auto it = suffixes.find(id); it != suffixes.end()) {
        size = retainedSize(std::move(size), *it->second);
      } else {
        KJ_REQUIRE(saved.exposed <= size.through, "missing local image history");
      }
      result.push_back({base->space.tenantId, std::move(size)});
    }
    co_return result;
  }
};

inline void restoreDatabaseSizes(GrowthAccount& account, std::span<const StartupSize> inventory) {
  std::set<std::string> seen;
  for (auto& [tenant, size]: inventory) {
    KJ_REQUIRE(!tenant.empty() && size.term.generation && size.term.number &&
        seen.insert(databasePrefix(size.database)).second && size.charge().has_value(),
        "missing or duplicate startup size");
  }
  for (auto& [tenant, size]: inventory) {
    account.bindNamespace(size.database.object.namespaceId, tenant);
    account.setDatabaseBytes(size.database, size.charge()->currentBytes);
    account.evictDatabase(size.database);
  }
}

// Supply current and local on the owner loop. The first-open adapter
// supplies facets and cold. For an absorbed object restore the same
// inventory before changing its bindings or starting any of its writers.
inline ObjectSizeHooks bindGrowth(GrowthAccount& account, ObjectSizeHooks hooks,
    std::function<bool(const Object&)> absorbed = {}) {
  KJ_REQUIRE(bool(hooks.current) && hooks.local, "missing live size sources");
  hooks.coldVersion = [&account](const std::string& ns) { return account.coldVersion(ns); };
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
    if (absorbed && absorbed(object)) {
      KJ_REQUIRE(account.restoreAbsorbedObject(object, all, version), "unverified cold balance");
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
    state::NamespaceRegistration known, std::function<kj::Promise<void>()> settle) {
  auto& id = known.namespaceId;
  KJ_REQUIRE(!id.empty() && !known.tenantId.empty() && settle);
  if (!co_await reader.deleted(id)) {
    auto registration = co_await reader.registration(id);
    KJ_REQUIRE(!registration, "namespace deletion is not confirmed");
  }
  co_await settle();
  account.removeNamespace(id);
}

}  // namespace coworkerd::data
