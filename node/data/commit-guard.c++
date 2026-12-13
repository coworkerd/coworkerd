#include "commit-guard.h"

#include <limits>
#include <map>
#include <mutex>
#include <tuple>
#include <utility>

namespace coworkerd::data {
namespace {

uint64_t saturatingAdd(uint64_t a, uint64_t b) {
  return b > std::numeric_limits<uint64_t>::max() - a
      ? std::numeric_limits<uint64_t>::max()
      : a + b;
}

uint64_t saturatingSub(uint64_t limit, uint64_t used) {
  return used >= limit ? 0 : limit - used;
}

uint64_t proposedDatabaseBytes(uint32_t pageSize, uint32_t finalPageCount) {
  return uint64_t{pageSize} * uint64_t{finalPageCount};
}

uint64_t positiveGrowth(const ProposedCommit& proposed) {
  const uint64_t finalBytes = proposedDatabaseBytes(proposed.pageSize, proposed.finalPageCount);
  return finalBytes > proposed.previousBytes ? finalBytes - proposed.previousBytes : 0;
}

struct ObjectLess {
  bool operator()(const Object& a, const Object& b) const {
    return std::tie(a.namespaceId, a.objectId) < std::tie(b.namespaceId, b.objectId);
  }
};

struct DatabaseLess {
  bool operator()(const Database& a, const Database& b) const {
    return std::tie(a.object.namespaceId, a.object.objectId, a.number) <
           std::tie(b.object.namespaceId, b.object.objectId, b.number);
  }
};

struct NoopGrowthHold final: GrowthHold {
  void commit() override {}
};

template <typename Map, typename Key>
uint64_t lookupOrZero(const Map& map, const Key& key) {
  const auto it = map.find(key);
  return it == map.end() ? 0 : it->second;
}

template <typename Map, typename Key>
void addNonZero(Map& map, const Key& key, uint64_t delta) {
  if (delta == 0) return;
  map[key] = saturatingAdd(lookupOrZero(map, key), delta);
}

template <typename Map, typename Key>
void subOrErase(Map& map, const Key& key, uint64_t delta) {
  if (delta == 0) return;
  const auto it = map.find(key);
  if (it == map.end()) return;
  if (delta >= it->second) map.erase(it);
  else it->second -= delta;
}

}  // namespace

struct GrowthAccount::State {
  explicit State(GrowthLimits limits): limits(limits) {}

  mutable std::mutex mutex;
  GrowthLimits limits;
  std::map<Database, uint64_t, DatabaseLess> databases;
  std::map<Object, uint64_t, ObjectLess> objectCommitted;
  std::map<Object, uint64_t, ObjectLess> objectReserved;
  std::map<std::string, std::string> namespaceTenant;
  std::map<std::string, uint64_t> tenantQuota;
  std::map<std::string, uint64_t> tenantRemote;
  std::map<std::string, uint64_t> tenantCommitted;
  std::map<std::string, uint64_t> tenantReserved;

  std::string tenantOfLocked(const std::string& namespaceId) const {
    const auto it = namespaceTenant.find(namespaceId);
    return it == namespaceTenant.end() ? std::string{} : it->second;
  }

  CommitBudget availableLocked(const Database& database) const {
    const uint64_t objectUsed = saturatingAdd(
        lookupOrZero(objectCommitted, database.object),
        lookupOrZero(objectReserved, database.object));
    const uint64_t objectFree = limits.objectBytes == 0
        ? std::numeric_limits<uint64_t>::max()
        : saturatingSub(limits.objectBytes, objectUsed);

    uint64_t tenantFree = std::numeric_limits<uint64_t>::max();
    const std::string tenant = tenantOfLocked(database.object.namespaceId);
    if (!tenant.empty()) {
      const uint64_t quota = lookupOrZero(tenantQuota, tenant);
      if (quota != 0) {
        const uint64_t localUsed = saturatingAdd(
            lookupOrZero(tenantCommitted, tenant),
            lookupOrZero(tenantReserved, tenant));
        const uint64_t totalEstimated = saturatingAdd(localUsed, lookupOrZero(tenantRemote, tenant));
        tenantFree = saturatingSub(quota, totalEstimated);
      }
    }
    return CommitBudget{tenantFree, objectFree, limits.recordLimit};
  }

  void setDatabaseBytesLocked(const Database& database, uint64_t bytes) {
    const uint64_t previous = lookupOrZero(databases, database);
    if (previous == bytes) {
      if (bytes == 0) databases.erase(database);
      return;
    }
    const std::string tenant = tenantOfLocked(database.object.namespaceId);
    if (bytes > previous) {
      const uint64_t delta = bytes - previous;
      databases[database] = bytes;
      addNonZero(objectCommitted, database.object, delta);
      if (!tenant.empty()) addNonZero(tenantCommitted, tenant, delta);
    } else {
      const uint64_t delta = previous - bytes;
      if (bytes == 0) databases.erase(database);
      else databases[database] = bytes;
      subOrErase(objectCommitted, database.object, delta);
      if (!tenant.empty()) subOrErase(tenantCommitted, tenant, delta);
    }
  }

  class Hold final: public GrowthHold {
  public:
    Hold(std::weak_ptr<State> state, Database database, std::string tenant, uint64_t held)
        : state(std::move(state)), database(std::move(database)),
          tenant(std::move(tenant)), held(held) {}

    ~Hold() override {
      if (held == 0) return;
      auto locked = state.lock();
      if (!locked) return;
      std::lock_guard guard(locked->mutex);
      subOrErase(locked->objectReserved, database.object, held);
      if (!tenant.empty()) subOrErase(locked->tenantReserved, tenant, held);
      held = 0;
    }

    void commit() override {
      if (held == 0) return;
      const uint64_t delta = std::exchange(held, 0);
      auto locked = state.lock();
      if (!locked) return;
      std::lock_guard guard(locked->mutex);
      subOrErase(locked->objectReserved, database.object, delta);
      if (!tenant.empty()) subOrErase(locked->tenantReserved, tenant, delta);
      const uint64_t nextBytes = saturatingAdd(lookupOrZero(locked->databases, database), delta);
      locked->setDatabaseBytesLocked(database, nextBytes);
    }

  private:
    std::weak_ptr<State> state;
    Database database;
    std::string tenant;
    uint64_t held;
  };
};

PendingLimits defaultPendingLimits(uint64_t confirmTimeoutMs) {
  // Large batches fill bytes before partners flush them; bursts of tiny writes
  // hit count behind a slow flush; a missing partner reply hits age once the
  // confirmation timeout elapses.
  return {128ull << 20, 1024, confirmTimeoutMs};
}

std::optional<Refusal> beforeCommit(const CommitBudget& budget, const ProposedCommit& proposed) {
  if (proposed.recordBytes > budget.recordLimit) return Refusal::RECORD_SIZE;
  const uint64_t growth = positiveGrowth(proposed);
  if (growth > budget.objectBytesFree) return Refusal::OBJECT_SIZE;
  if (growth > budget.tenantBytesFree) return Refusal::QUOTA;
  return std::nullopt;
}

std::variant<ReservedCommit, Refusal> reserveCommit(const Database& database,
    const ProposedCommit& proposed, GrowthBudget& growthBudget, PendingAdmission& pendingAdmission) {
  const auto budget = growthBudget.available(database);
  if (const auto refusal = beforeCommit(budget, proposed)) return *refusal;

  const uint64_t growth = positiveGrowth(proposed);
  std::unique_ptr<GrowthHold> growthHold;
  if (growth > 0) {
    auto held = growthBudget.hold(database, growth);
    if (auto* refusal = std::get_if<Refusal>(&held)) return *refusal;
    growthHold = std::move(std::get<std::unique_ptr<GrowthHold>>(held));
    if (!growthHold) growthHold = std::make_unique<NoopGrowthHold>();
  } else {
    growthHold = std::make_unique<NoopGrowthHold>();
  }

  auto admitted = pendingAdmission.reserve(proposed.recordBytes);
  if (auto* refusal = std::get_if<Refusal>(&admitted)) return *refusal;
  auto ticket = std::move(std::get<Ticket>(admitted));
  if (!ticket || !ticket->covers(pendingAdmission, proposed.recordBytes)) {
    return Refusal::TERM_INACTIVE;
  }
  return ReservedCommit{std::move(growthHold), std::move(ticket)};
}

GrowthAccount::GrowthAccount(GrowthLimits limits)
    : state(std::make_shared<State>(limits)) {}

GrowthAccount::~GrowthAccount() = default;

void GrowthAccount::bindNamespace(std::string namespaceId, std::string tenant) {
  std::lock_guard guard(state->mutex);
  const std::string previousTenant = state->tenantOfLocked(namespaceId);
  if (previousTenant == tenant) {
    if (tenant.empty()) state->namespaceTenant.erase(namespaceId);
    return;
  }
  uint64_t namespaceCommitted = 0;
  for (const auto& [db, bytes] : state->databases) {
    if (db.object.namespaceId == namespaceId) {
      namespaceCommitted = saturatingAdd(namespaceCommitted, bytes);
    }
  }
  if (!previousTenant.empty()) subOrErase(state->tenantCommitted, previousTenant, namespaceCommitted);
  if (tenant.empty()) {
    state->namespaceTenant.erase(namespaceId);
  } else {
    addNonZero(state->tenantCommitted, tenant, namespaceCommitted);
    state->namespaceTenant[std::move(namespaceId)] = std::move(tenant);
  }
}

void GrowthAccount::setTenantQuota(std::string tenant, uint64_t quotaBytes) {
  std::lock_guard guard(state->mutex);
  if (quotaBytes == 0) state->tenantQuota.erase(tenant);
  else state->tenantQuota[std::move(tenant)] = quotaBytes;
}

void GrowthAccount::setRemoteTenantBytes(std::string tenant, uint64_t estimatedRemoteBytes) {
  std::lock_guard guard(state->mutex);
  if (estimatedRemoteBytes == 0) state->tenantRemote.erase(tenant);
  else state->tenantRemote[std::move(tenant)] = estimatedRemoteBytes;
}

void GrowthAccount::setDatabaseBytes(const Database& database, uint64_t bytes) {
  std::lock_guard guard(state->mutex);
  state->setDatabaseBytesLocked(database, bytes);
}

void GrowthAccount::removeDatabase(const Database& database) {
  setDatabaseBytes(database, 0);
}

uint64_t GrowthAccount::databaseBytes(const Database& database) const {
  std::lock_guard guard(state->mutex);
  return lookupOrZero(state->databases, database);
}

uint64_t GrowthAccount::objectBytes(const Object& object) const {
  std::lock_guard guard(state->mutex);
  return lookupOrZero(state->objectCommitted, object);
}

uint64_t GrowthAccount::reservedObjectBytes(const Object& object) const {
  std::lock_guard guard(state->mutex);
  return lookupOrZero(state->objectReserved, object);
}

uint64_t GrowthAccount::localTenantBytes(const std::string& tenant) const {
  std::lock_guard guard(state->mutex);
  return lookupOrZero(state->tenantCommitted, tenant);
}

uint64_t GrowthAccount::reservedTenantBytes(const std::string& tenant) const {
  std::lock_guard guard(state->mutex);
  return lookupOrZero(state->tenantReserved, tenant);
}

CommitBudget GrowthAccount::available(const Database& database) const {
  std::lock_guard guard(state->mutex);
  return state->availableLocked(database);
}

std::variant<std::unique_ptr<GrowthHold>, Refusal> GrowthAccount::hold(
    const Database& database, uint64_t growth) {
  if (growth == 0) return std::unique_ptr<GrowthHold>(std::make_unique<NoopGrowthHold>());
  std::lock_guard guard(state->mutex);
  const auto budget = state->availableLocked(database);
  if (growth > budget.objectBytesFree) return Refusal::OBJECT_SIZE;
  if (growth > budget.tenantBytesFree) return Refusal::QUOTA;
  const std::string tenant = state->tenantOfLocked(database.object.namespaceId);
  addNonZero(state->objectReserved, database.object, growth);
  if (!tenant.empty()) addNonZero(state->tenantReserved, tenant, growth);
  return std::unique_ptr<GrowthHold>(
      std::make_unique<State::Hold>(state, database, tenant, growth));
}

}  // namespace coworkerd::data
