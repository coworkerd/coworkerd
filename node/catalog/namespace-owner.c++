#include "namespace-owner.h"

#include "../alarm-schedule.h"
#include "../durable-shards.h"
#include "tenancy.h"

#include <kj/debug.h>

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace coworkerd::catalog {
namespace {
using Registration = state::NamespaceRegistration;

bool validRegistration(const Registration& record, const std::string& id) {
  return record.namespaceId == id && state::validTenantId(record.tenantId) && record.shards == 1024 &&
      (record.kind == Registration::CLASS || record.kind == Registration::DATABASE);
}

OwnerLookup binding(const Registration& record, const Tenant& tenant) {
  if (!tenant || tenant->manifest.tenantId != record.tenantId || !tenant->manifest.revision)
    return LookupError::STORAGE_UNAVAILABLE;
  const auto& manifest = tenant->manifest;
  if (manifest.status != "active") return LookupError::NOT_FOUND;

  // Resolve only within this tenant. The registration is immutable, the
  // name and active version belong to the selected manifest revision.
  std::optional<NamespaceOwner> result;
  for (const auto& [name, db] : manifest.databases) {
    if (db.id != record.namespaceId) continue;
    if (result || record.kind != Registration::DATABASE || db.shards != record.shards)
      return LookupError::STORAGE_UNAVAILABLE;
    if (db.status != "active" || db.restore) return LookupError::NOT_FOUND;
    result.emplace(tenant, record, workerFullId(record.tenantId, DATABASE_WORKER_NAME), name);
  }
  for (const auto& [worker, value] : manifest.workers) {
    for (const auto& [name, ns] : value.namespaces) {
      if (ns.id != record.namespaceId) continue;
      if (result || record.kind != Registration::CLASS || ns.shards != record.shards)
        return LookupError::STORAGE_UNAVAILABLE;
      if (ns.status != "active") return LookupError::NOT_FOUND;
      auto& owner = result.emplace(tenant, record, workerFullId(record.tenantId, worker), name);
      if (!value.active) continue;
      const auto& pointer = *value.active;
      auto version = value.versions.find(pointer.versionId);
      if (version == value.versions.end() || version->second.definitionHash != pointer.definitionHash ||
          !tenant->content) return LookupError::STORAGE_UNAVAILABLE;
      state::CodeKey key{record.tenantId, state::CodeKey::DEFINITION, pointer.definitionHash};
      auto at = std::find_if(tenant->content->begin(), tenant->content->end(),
          [&](const auto& object) { return object.key == key; });
      if (at == tenant->content->end()) return LookupError::STORAGE_UNAVAILABLE;
      auto definition = state::readDefinition(*at);
      if (definition.workerId != owner.worker || definition.versionId != pointer.versionId)
        return LookupError::STORAGE_UNAVAILABLE;
      if (definition.hasCode() && definition.declares(name)) owner.version = versionPin(definition);
    }
  }
  if (!result) return LookupError::NOT_FOUND;
  return std::move(*result);
}

kj::Promise<OwnerLookup> lookup(state::NamespaceReader& reader, TenantAccess& tenants, const std::string& id,
    bool& initialMiss) {
  auto first = co_await reader.registration(id);
  if (!first) {
    if (co_await reader.deleted(id)) co_return NamespaceDeleted{};
    // This miss can predate registration. A missing *known* registration
    // would already have revoked the namespace in the checked reader.
    initialMiss = true;
    co_return LookupError::NOT_FOUND;
  }
  if (!validRegistration(*first, id)) co_return LookupError::STORAGE_UNAVAILABLE;

  // Keep the reader's pending check alive across the cold load. A
  // deletion notice cancels it even during the final registration GET.
  OwnerLookup selected = LookupError::STORAGE_UNAVAILABLE;
  bool deleted = false;
  auto load = [&]() -> kj::Promise<bool> {
    auto loaded = co_await tenants.byId(first->tenantId);
    auto record = co_await reader.registration(id);
    if (!record) deleted = true;  // the known registration was retired
    if (record != first) co_return false;
    if (auto error = std::get_if<LookupError>(&loaded)) {
      selected = *error;
      co_return true;
    }
    auto& snapshot = std::get<Tenant>(loaded);
    if (!snapshot || snapshot->manifest.tenantId != first->tenantId) co_return false;
    // Re-select after the cold load. Keep both catalog waits inside
    // confirm(), including the case where the entry was evicted.
    auto latest = co_await tenants.byId(first->tenantId);
    if (auto error = std::get_if<LookupError>(&latest)) {
      selected = *error;
    } else {
      auto& current = std::get<Tenant>(latest);
      if (!current || current->manifest.revision < snapshot->manifest.revision ||
          (current->manifest.revision == snapshot->manifest.revision &&
              current->manifest.computation != snapshot->manifest.computation)) co_return false;
      selected = binding(*first, current);
    }
    co_return true;
  };
  if (co_await reader.confirm(id, first->tenantId, load, first, [&] { deleted = true; })) co_return selected;
  // Retain a positive mark even if the next read would fail. Cancellation
  // and mismatch alone cannot discard an alarm. Retirement can.
  if (deleted || !(co_await reader.registration(id))) co_return NamespaceDeleted{};
  co_return LookupError::STORAGE_UNAVAILABLE;
}

kj::Promise<OwnerLookup> readOwner(state::NamespaceReader& reader, TenantAccess& tenants, const std::string& id,
    bool& initialMiss) {
  try {
    state::key(state::NamespaceKey{id, false});
  } catch (const std::invalid_argument&) {
    co_return LookupError::NOT_FOUND;
  }
  try {
    auto result = co_await lookup(reader, tenants, id, initialMiss);
    if (std::holds_alternative<NamespaceDeleted>(result)) reader.noticeDeletion(id);
    co_return result;
  } catch (const kj::Exception&) {
    co_return LookupError::STORAGE_UNAVAILABLE;
  } catch (const std::invalid_argument&) {
    co_return LookupError::STORAGE_UNAVAILABLE;
  }
}

}  // namespace

kj::Promise<OwnerLookup> namespaceOwner(state::NamespaceReader& reader, TenantAccess& tenants, std::string id) {
  // A standalone check on the node must retain registration evidence
  // until its last GET, even before the first shard has been acquired.
  if (auto checked = dynamic_cast<NamespaceDispatch::CheckedReader*>(&reader)) {
    auto& dispatch = checked->dispatch;
    if (&tenants != &dispatch.tenants) co_return LookupError::STORAGE_UNAVAILABLE;
    co_return co_await dispatch.select(std::move(id), true);
  }
  bool initialMiss = false;
  co_return co_await readOwner(reader, tenants, id, initialMiss);
}

AlarmNamespace alarmNamespace(const OwnerLookup& result) {
  using Status = AlarmNamespace::Status;
  if (auto owner = std::get_if<NamespaceOwner>(&result))
    return {owner->active() ? Status::ACTIVE : Status::PAUSED, owner->registration.tenantId};
  if (std::holds_alternative<NamespaceDeleted>(result)) return {Status::DELETED, {}};
  return {Status::UNKNOWN, {}};
}

DeploymentState::NamespaceOwner NamespaceOwner::deployment() const {
  if (database()) {
    return {registration.tenantId, worker, DATABASE_CLASS_NAME, classOrDatabase, "active", registration.shards,
        PlatformClassRef{"coworkerd:platform", "SqlDatabase"}};
  }
  return {registration.tenantId, worker, classOrDatabase, {}, active() ? "active" : "paused", registration.shards};
}

bool NamespaceOwner::owns(const data::Shard& shard) const {
  if (shard.namespaceId != registration.namespaceId || shard.number >= registration.shards) return false;
  if (!database()) return true;
  auto id = durableObjectIdFromName(registration.namespaceId, DATABASE_OBJECT_NAME);
  return data::shardOf(id, registration.shards) == shard.number;
}

bool NamespaceOwner::owns(const data::Shard& shard, const data::Object& object) const {
  if (!owns(shard) || !data::objectOnShard(object, shard, registration.shards)) return false;
  return !database() || object.objectId == durableObjectIdFromName(registration.namespaceId, DATABASE_OBJECT_NAME);
}

kj::Promise<std::optional<Registration>> NamespaceDispatch::CheckedReader::registration(std::string id) {
  // An exact miss proves retirement only if this read started after
  // registration was known (durable-data-format §10). A delayed first
  // miss could predate creation.
  auto watch = dispatch.revocations.watch(id);
  auto before = dispatch.entries.find(id);
  bool known = before != dispatch.entries.end() && before->second.registered;
  std::optional<Registration> record;
  try {
    record = co_await source.registration(id);
  } catch (const kj::Exception&) {
    if (!dispatch.revocations.isNamespaceDeleted(id)) throw;
  }
  if (dispatch.revocations.isNamespaceDeleted(id) || (known && !record)) {
    dispatch.noticeDeletion(id);
    co_return std::nullopt;
  }
  if (record && validRegistration(*record, id)) {
    auto it = dispatch.entries.find(id);
    if (it != dispatch.entries.end()) it->second.registered = true;
  }
  co_return record;
}

kj::Promise<bool> NamespaceDispatch::CheckedReader::deleted(std::string id) {
  auto watch = dispatch.revocations.watch(id);
  // A mark already seen by another adapter is just as conclusive.
  if (!dispatch.revocations.isNamespaceDeleted(id)) {
    try {
      bool marked = co_await source.deleted(id);
      if (!marked && !dispatch.revocations.isNamespaceDeleted(id)) co_return false;
    } catch (const kj::Exception&) {
      if (!dispatch.revocations.isNamespaceDeleted(id)) throw;
    }
  }
  dispatch.noticeDeletion(id);
  co_return true;
}

NamespaceDispatch::NamespaceDispatch(state::NamespaceReader& reader, TenantAccess& tenants,
    data::NamespaceRevocations& revocations)
    : reader(*this, reader), tenants(tenants), revocations(revocations) {
  KJ_REQUIRE(!revocations.deleted, "alarm registry already bound to a namespace holder");
  revocations.deleted = [this](const std::string& id) {
    this->reader.withdraw(id);
    if (onDeletion) onDeletion(id);
  };
}

NamespaceDispatch::~NamespaceDispatch() {
  revocations.deleted = {};
  for (auto& [id, entry] : entries) {
    if (!entry.terms.empty()) tenants.unpin(entry.registration.tenantId);
  }
}

void NamespaceDispatch::CheckedReader::withdraw(const std::string& id) {
  state::NamespaceReader::noticeDeletion(id);  // cancel pending checks on this reader
  auto it = dispatch.entries.find(id);
  if (it == dispatch.entries.end()) return;
  auto& entry = it->second;
  if (!entry.terms.empty()) {
    entry.terms.clear();
    dispatch.tenants.unpin(entry.registration.tenantId);
  }
  dispatch.forget(entry);
  dispatch.settle(id, entry);
}

void NamespaceDispatch::keep(const std::string& id, Entry& entry) {
  if (entry.kept) return kept.splice(kept.end(), kept, *entry.kept);
  if (kept.size() >= MAX_KEPT) {
    auto oldest = kept.front();
    auto& other = entries.at(oldest);
    forget(other);
    settle(oldest, other);
  }
  entry.kept = kept.insert(kept.end(), id);
}

void NamespaceDispatch::forget(Entry& entry) {
  if (!entry.kept) return;
  kept.erase(*entry.kept);
  entry.kept.reset();
}

void NamespaceDispatch::settle(const std::string& id, Entry& entry) {
  // The name can be the key of the entry itself.
  if (!entry.pending && entry.terms.empty() && !entry.kept) entries.erase(entries.find(id));
}

void NamespaceDispatch::forgetKept() {
  ++gaps;
  for (auto it = entries.begin(); it != entries.end();) {
    auto next = std::next(it);
    forget(it->second);
    settle(it->first, it->second);
    it = next;
  }
}

kj::Promise<OwnerLookup> NamespaceDispatch::resolve(std::string id) {
  return select(std::move(id), false);
}

kj::Promise<OwnerLookup> NamespaceDispatch::select(std::string id, bool verifyRegistration) {
  auto watch = revocations.watch(id);
  auto request = ++issued;
  const auto before = gaps;
  auto& entry = entries[id];
  ++entry.pending;
  KJ_DEFER(--entry.pending; settle(id, entry));
  bool initialMiss = false;
  bool reused = false;
  OwnerLookup result = NamespaceDeleted{};
  if (!revocations.isNamespaceDeleted(id)) {
    if (verifyRegistration || (entry.terms.empty() && !entry.kept)) {
      result = co_await readOwner(reader, tenants, id, initialMiss);
    } else {
      // §7.2: continue serving loaded tenants during an outage.
      // Copy the immutable registration, not a slot reference across I/O.
      auto record = entry.registration;
      try {
        auto loaded = co_await tenants.byId(record.tenantId);
        if (auto error = std::get_if<LookupError>(&loaded)) {
          result = *error;
        } else {
          auto& tenant = std::get<Tenant>(loaded);
          auto& bound = entry.bound;
          if (tenant && bound && bound->view.lock() == tenant &&
              tenant->manifest.revision == entry.revision && tenant->manifest.computation == entry.computation) {
            result = NamespaceOwner{tenant, std::move(record), bound->worker, bound->classOrDatabase, bound->version};
            reused = true;
          } else {
            result = binding(record, tenant);
          }
        }
      } catch (const kj::Exception&) {
        result = LookupError::STORAGE_UNAVAILABLE;
      } catch (const std::invalid_argument&) {
        result = LookupError::STORAGE_UNAVAILABLE;
      }
    }
  }
  if (std::holds_alternative<NamespaceDeleted>(result) || revocations.isNamespaceDeleted(id)) {
    noticeDeletion(id);
    co_return NamespaceDeleted{};
  }
  if (initialMiss) co_return result;
  if (request <= entry.invalidatedThrough) co_return LookupError::STORAGE_UNAVAILABLE;
  if (auto owner = std::get_if<NamespaceOwner>(&result)) {
    auto& m = owner->tenant->manifest;
    if ((entry.revision && entry.registration != owner->registration) || m.revision < entry.revision ||
        (m.revision == entry.revision && m.computation != entry.computation)) {
      forget(entry);  // the next lookup starts from the store
      co_return LookupError::STORAGE_UNAVAILABLE;
    }
    if (reused) {
      ++bindingReuses;
    } else {
      entry.registration = owner->registration;
      entry.revision = m.revision;
      entry.computation = m.computation;
      entry.bound.emplace(owner->tenant, owner->worker, owner->classOrDatabase, owner->version);
      ++bindingBuilds;
    }
    if (before == gaps) keep(id, entry);
  } else if (std::get<LookupError>(result) == LookupError::NOT_FOUND) {
    // A deleting revision or confirmed miss has no owner to compare.
    // Inconclusive reads deny only the current request (§§5, 7.2).
    entry.invalidatedThrough = issued;
    entry.bound.reset();
    forget(entry);
  }
  co_return result;
}

std::optional<std::string> NamespaceDispatch::loadedTenant(const std::string& id) const {
  // For alarm accounting only. This gives no authority to dispatch.
  auto it = entries.find(id);
  if (it == entries.end() || it->second.terms.empty() || !it->second.bound ||
      revocations.isNamespaceDeleted(id)) return std::nullopt;
  return it->second.registration.tenantId;
}

kj::Promise<std::optional<data::ResolvedNamespace>> NamespaceDispatch::resolveRegistration(std::string id) {
  auto result = co_await select(std::move(id), true);
  if (auto owner = std::get_if<NamespaceOwner>(&result)) {
    co_return data::ResolvedNamespace{owner->registration.tenantId, owner->registration.shards};
  }
  if (auto error = std::get_if<LookupError>(&result); error && *error != LookupError::NOT_FOUND)
    failStorage("alarm namespace lookup unavailable");
  co_return std::nullopt;
}

kj::Promise<bool> NamespaceDispatch::createTerm(data::Shard shard, std::string tenantId,
    std::function<kj::Promise<bool>()> create, bool known) {
  auto watch = revocations.watch(shard.namespaceId);
  // The post-create check may be the first reader to see retirement.
  auto& entry = entries[shard.namespaceId];
  ++entry.pending;
  KJ_DEFER(--entry.pending; settle(shard.namespaceId, entry));
  auto result = co_await select(shard.namespaceId, !known);
  auto owner = std::get_if<NamespaceOwner>(&result);
  if (!owner || !owner->owns(shard) || owner->registration.tenantId != tenantId) co_return false;
  auto attempt = [&]() -> kj::Promise<bool> {
    if (revocations.isNamespaceDeleted(shard.namespaceId)) {
      noticeDeletion(shard.namespaceId);
      co_return false;
    }
    if (!co_await current(*owner) || revocations.isNamespaceDeleted(shard.namespaceId)) co_return false;
    co_return co_await create();
  };
  if (!(known ? co_await attempt() :
      co_await state::createNamespaceTerm(reader, shard.namespaceId, tenantId, attempt))) co_return false;
  if (known && !co_await state::namespaceActive(reader, shard.namespaceId, tenantId)) co_return false;
  auto after = co_await select(shard.namespaceId, !known);
  auto confirmed = std::get_if<NamespaceOwner>(&after);
  co_return confirmed && confirmed->registration == owner->registration && confirmed->owns(shard) &&
      co_await current(*confirmed) && !revocations.isNamespaceDeleted(shard.namespaceId);
}

kj::Promise<OwnerLookup> NamespaceDispatch::adopt(data::Shard shard, data::Term term,
    Proof proof, std::function<bool()> eligible, bool known) {
  if (!proof) co_return LookupError::NOT_FOUND;
  auto& entry = entries[shard.namespaceId];
  ++entry.pending;
  KJ_DEFER(--entry.pending; settle(shard.namespaceId, entry));
  auto result = co_await select(shard.namespaceId, !known);
  auto owner = std::get_if<NamespaceOwner>(&result);
  if (!owner) co_return result;
  // A periodic refresh can replace or withdraw the selected view during
  // the final registration GET, even without another dispatch lookup.
  if (!co_await current(*owner)) co_return LookupError::STORAGE_UNAVAILABLE;
  if (!entry.bound || entry.revision != owner->tenant->manifest.revision ||
      entry.computation != owner->tenant->manifest.computation) co_return LookupError::STORAGE_UNAVAILABLE;
  if (!data::validTerm(term) || !owner->owns(shard) || !eligible || !eligible() ||
      !revocations.valid(proof, shard, term)) co_return LookupError::NOT_FOUND;
  // No turn has passed since current(). Pin exactly the resident view.
  if (!tenants.isCurrent(owner->tenant)) co_return LookupError::STORAGE_UNAVAILABLE;
  if (entry.terms.empty()) {
    try {
      tenants.pin(owner->tenant);
    } catch (const kj::Exception&) {
      co_return LookupError::STORAGE_UNAVAILABLE;
    }
  }
  auto& slots = entry.terms;
  auto slot = slots.find(shard.number);
  if (slot != slots.end() && slot->second.term > term) co_return LookupError::NOT_FOUND;
  slots.insert_or_assign(shard.number, Entry::Held{term, revocations.hold(shard, term)});
  co_return result;
}

kj::Promise<bool> NamespaceDispatch::current(NamespaceOwner& owner) {
  if (tenants.isCurrent(owner.tenant)) co_return true;
  if (!owner.tenant) co_return false;
  Lookup loaded = LookupError::STORAGE_UNAVAILABLE;
  try {
    loaded = co_await tenants.byId(owner.registration.tenantId);
  } catch (const kj::Exception&) {
    co_return false;
  }
  auto tenant = std::get_if<Tenant>(&loaded);
  if (!tenant || !tenants.isCurrent(*tenant)) co_return false;
  auto fresh = binding(owner.registration, *tenant);
  auto resident = std::get_if<NamespaceOwner>(&fresh);
  const auto &before = owner.tenant->manifest, &after = (*tenant)->manifest;
  if (!resident || resident->worker != owner.worker || resident->classOrDatabase != owner.classOrDatabase ||
      resident->version != owner.version || after.revision != before.revision ||
      after.computation != before.computation) co_return false;
  owner.tenant = std::move(resident->tenant);
  co_return true;
}

void NamespaceDispatch::release(const data::Shard& shard, data::Term term) {
  revocations.revokeTerm(shard, term);
  auto it = entries.find(shard.namespaceId);
  if (it == entries.end()) return;
  auto& slots = it->second.terms;
  auto slot = slots.find(shard.number);
  if (slot == slots.end() || slot->second.term != term) return;
  slots.erase(slot);
  if (slots.empty()) {
    tenants.unpin(it->second.registration.tenantId);
    settle(it->first, it->second);
  }
}

bool NamespaceDispatch::alarm(const NamespaceOwner& owner, const data::Shard& shard, data::Term term,
    const data::Object& object, const std::string& tenantId) const {
  if (!owner.active() || owner.registration.tenantId != tenantId || !owner.owns(shard, object)) return false;
  auto it = entries.find(shard.namespaceId);
  if (it == entries.end()) return false;
  auto& entry = it->second;
  if (!entry.bound || entry.registration != owner.registration || !owner.tenant ||
      entry.revision != owner.tenant->manifest.revision || entry.computation != owner.tenant->manifest.computation)
    return false;
  auto slot = entry.terms.find(shard.number);
  return slot != entry.terms.end() && slot->second.term == term && !revocations.isRevoked(shard, term) &&
      tenants.isCurrent(owner.tenant);
}

bool NamespaceDispatch::forwarded(const NamespaceOwner& owner, const data::Shard& shard, data::Term term,
    const data::Object& object, const DeploymentState::NamespaceOwner& target, const VersionPin* pinned) const {
  if (!alarm(owner, shard, term, object, target.tenant)) return false;
  auto expected = owner.deployment();
  return target.workerId == expected.workerId && target.className == expected.className &&
      target.database == expected.database && target.active() && target.shards == expected.shards &&
      (!target.platformClass || target.platformClass == expected.platformClass) &&
      (!pinned || owner.version == *pinned);
}

bool NamespaceDispatch::socket(const NamespaceOwner& owner, const data::Shard& shard, data::Term term,
    const data::Object& object, const std::string& tenantId, const VersionPin& pinned) const {
  return !owner.database() && owner.version == pinned && alarm(owner, shard, term, object, tenantId);
}

}  // namespace coworkerd::catalog
