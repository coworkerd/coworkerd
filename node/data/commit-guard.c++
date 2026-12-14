#include "commit-guard.h"

#include <algorithm>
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

uint64_t saturatingMul(uint64_t a, uint64_t b) {
  if (a == 0 || b == 0) return 0;
  return a > std::numeric_limits<uint64_t>::max() / b
      ? std::numeric_limits<uint64_t>::max()
      : a * b;
}

uint64_t saturatingSub(uint64_t limit, uint64_t used) {
  return used >= limit ? 0 : limit - used;
}

uint64_t varintBytes(uint64_t value) {
  uint64_t n = 1;
  while (value >= 0x80) {
    value >>= 7;
    ++n;
  }
  return n;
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
  auto [it, inserted] = map.try_emplace(key, delta);
  if (!inserted) it->second = saturatingAdd(it->second, delta);
}

template <typename Map, typename Key>
void subOrErase(Map& map, const Key& key, uint64_t delta) noexcept {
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
  mutable uint64_t databaseTableTouches = 0;
  std::map<Object, uint64_t, ObjectLess> objectCommitted;
  std::map<Object, uint64_t, ObjectLess> objectReserved;
  std::map<std::string, uint64_t> namespaceCommitted;
  std::map<std::string, uint64_t> namespaceEvicted;
  std::map<std::string, uint64_t> namespaceReserved;
  std::map<std::string, std::string> namespaceTenant;
  std::map<std::string, uint64_t> tenantQuota;
  std::map<std::string, uint64_t> tenantRemote;
  std::map<std::string, uint64_t> tenantCommitted;
  std::map<std::string, uint64_t> tenantEvicted;
  std::map<std::string, uint64_t> tenantReserved;

  std::optional<std::string> tenantOfLocked(const std::string& namespaceId) const {
    const auto it = namespaceTenant.find(namespaceId);
    if (it == namespaceTenant.end()) return std::nullopt;
    return it->second;
  }

  CommitBudget availableLocked(const Database& database) const {
    const uint64_t objectUsed = saturatingAdd(
        lookupOrZero(objectCommitted, database.object),
        lookupOrZero(objectReserved, database.object));
    const uint64_t objectFree = limits.objectBytes == 0
        ? std::numeric_limits<uint64_t>::max()
        : saturatingSub(limits.objectBytes, objectUsed);

    // Prevent positive-growth admission until the namespace's tenant binding
    // is installed locally (docs/durable-data-format.md §4.1, bucket-format §9).
    uint64_t tenantFree = 0;
    if (const auto tenant = tenantOfLocked(database.object.namespaceId); tenant && !tenant->empty()) {
      const uint64_t quota = lookupOrZero(tenantQuota, *tenant);
      if (quota == 0) {
        tenantFree = std::numeric_limits<uint64_t>::max();
      } else {
        const uint64_t localDurable = saturatingAdd(
            lookupOrZero(tenantCommitted, *tenant),
            lookupOrZero(tenantEvicted, *tenant));
        const uint64_t localUsed = saturatingAdd(
            localDurable, lookupOrZero(tenantReserved, *tenant));
        const uint64_t totalEstimated = saturatingAdd(
            localUsed, lookupOrZero(tenantRemote, *tenant));
        tenantFree = saturatingSub(quota, totalEstimated);
      }
    }
    return CommitBudget{tenantFree, objectFree, limits.recordLimit, limits.encodedSmallLogLimit};
  }

  void setDatabaseBytesLocked(const Database& database, uint64_t bytes) {
    ++databaseTableTouches;
    const uint64_t previous = lookupOrZero(databases, database);
    if (previous == bytes) {
      if (bytes == 0) databases.erase(database);
      return;
    }
    const auto tenant = tenantOfLocked(database.object.namespaceId);
    if (bytes > previous) {
      const uint64_t delta = bytes - previous;
      bool updatedDb = false;
      bool addedObj = false;
      bool addedNs = false;
      bool addedTenant = false;
      try {
        databases[database] = bytes;
        updatedDb = true;
        addNonZero(objectCommitted, database.object, delta);
        addedObj = true;
        addNonZero(namespaceCommitted, database.object.namespaceId, delta);
        addedNs = true;
        if (tenant && !tenant->empty()) {
          addNonZero(tenantCommitted, *tenant, delta);
          addedTenant = true;
        }
      } catch (...) {
        if (addedTenant && tenant && !tenant->empty()) subOrErase(tenantCommitted, *tenant, delta);
        if (addedNs) subOrErase(namespaceCommitted, database.object.namespaceId, delta);
        if (addedObj) subOrErase(objectCommitted, database.object, delta);
        if (updatedDb) {
          if (previous == 0) databases.erase(database);
          else databases[database] = previous;
        }
        throw;
      }
    } else {
      const uint64_t delta = previous - bytes;
      if (bytes == 0) databases.erase(database);
      else databases[database] = bytes;
      subOrErase(objectCommitted, database.object, delta);
      subOrErase(namespaceCommitted, database.object.namespaceId, delta);
      if (tenant && !tenant->empty()) subOrErase(tenantCommitted, *tenant, delta);
    }
  }

  void releaseReservationLocked(const Database& database, uint64_t delta) noexcept {
    subOrErase(objectReserved, database.object, delta);
    subOrErase(namespaceReserved, database.object.namespaceId, delta);
    if (const auto tenant = tenantOfLocked(database.object.namespaceId); tenant && !tenant->empty()) {
      subOrErase(tenantReserved, *tenant, delta);
    }
  }

  class Hold final: public GrowthHold {
  public:
    Hold(std::weak_ptr<State> state, Database database)
        : state(std::move(state)), database(std::move(database)) {}

    void activate(uint64_t amount) noexcept { held = amount; }

    ~Hold() override {
      if (held == 0) return;
      auto locked = state.lock();
      if (!locked) return;
      std::lock_guard guard(locked->mutex);
      locked->releaseReservationLocked(database, held);
      held = 0;
    }

    void commit() override {
      if (held == 0) return;
      auto locked = state.lock();
      if (!locked) {
        held = 0;
        return;
      }
      std::lock_guard guard(locked->mutex);
      const uint64_t delta = held;
      const uint64_t nextBytes = saturatingAdd(lookupOrZero(locked->databases, database), delta);
      locked->setDatabaseBytesLocked(database, nextBytes);
      locked->releaseReservationLocked(database, delta);
      held = 0;
    }

  private:
    std::weak_ptr<State> state;
    Database database;
    uint64_t held = 0;
  };

  class ShrinkHold final: public GrowthHold {
  public:
    ShrinkHold(std::weak_ptr<State> state, Database database, uint64_t finalBytes)
        : state(std::move(state)), database(std::move(database)), finalBytes(finalBytes) {}

    ~ShrinkHold() override = default;

    void commit() override {
      if (committed) return;
      committed = true;
      auto locked = state.lock();
      if (!locked) return;
      std::lock_guard guard(locked->mutex);
      const uint64_t current = lookupOrZero(locked->databases, database);
      if (finalBytes < current) {
        locked->setDatabaseBytesLocked(database, finalBytes);
      }
    }

  private:
    std::weak_ptr<State> state;
    Database database;
    uint64_t finalBytes;
    bool committed = false;
  };
};

PendingLimits defaultPendingLimits(uint64_t confirmTimeoutMs) {
  // Large batches fill bytes before partners flush them; bursts of tiny writes
  // hit count behind a slow flush; a missing partner reply hits age once the
  // confirmation timeout elapses.
  return {128ull << 20, 1024, confirmTimeoutMs};
}

uint64_t maxEncodedSmallLogBytes(uint32_t pageSize, uint32_t distinctPages, uint32_t maxPageNumber) {
  constexpr uint64_t HEADER_BYTES = 100;
  constexpr uint64_t PAGE_HEADER_BYTES = 10;
  constexpr uint64_t END_OF_PAGES_BYTES = 6;
  constexpr uint64_t END_OF_INDEX_BYTES = 9;
  constexpr uint64_t TRAILER_BYTES = 16;

  const uint64_t maxCompressedPage = uint64_t{pageSize} + uint64_t{pageSize} / 255 + 16;
  const uint64_t maxPageRecord = PAGE_HEADER_BYTES + maxCompressedPage;
  const uint64_t pagesBytes = saturatingMul(uint64_t{distinctPages}, maxPageRecord);

  const uint64_t pageNumBound = maxPageNumber > 0
      ? std::max<uint64_t>(maxPageNumber, distinctPages)
      : uint64_t{std::numeric_limits<uint32_t>::max()};
  const uint64_t pageNumVarint = varintBytes(pageNumBound);
  const uint64_t lenVarint = varintBytes(maxPageRecord);

  uint64_t indexBytes = 0;
  uint64_t offset = HEADER_BYTES;
  for (uint32_t i = 0; i < distinctPages; ++i) {
    indexBytes = saturatingAdd(indexBytes, pageNumVarint + varintBytes(offset) + lenVarint);
    offset = saturatingAdd(offset, maxPageRecord);
  }

  uint64_t total = HEADER_BYTES;
  total = saturatingAdd(total, pagesBytes);
  total = saturatingAdd(total, END_OF_PAGES_BYTES);
  total = saturatingAdd(total, indexBytes);
  total = saturatingAdd(total, END_OF_INDEX_BYTES);
  total = saturatingAdd(total, TRAILER_BYTES);
  return total;
}

std::optional<Refusal> beforeCommit(const CommitBudget& budget, const ProposedCommit& proposed) {
  if (proposed.recordBytes > budget.recordLimit) return Refusal::RECORD_SIZE;
  const uint64_t requiredEncodedBytes = proposed.encodedSmallLogBytes > 0
      ? proposed.encodedSmallLogBytes
      : (proposed.distinctPages > 0
          ? maxEncodedSmallLogBytes(proposed.pageSize, proposed.distinctPages, proposed.finalPageCount)
          : proposed.recordBytes);
  if (requiredEncodedBytes > budget.encodedSmallLogLimit) return Refusal::RECORD_SIZE;

  const uint64_t growth = positiveGrowth(proposed);
  if (growth > budget.objectBytesFree) return Refusal::OBJECT_SIZE;
  if (growth > budget.tenantBytesFree) return Refusal::QUOTA;
  return std::nullopt;
}

std::unique_ptr<GrowthHold> GrowthBudget::holdFinalBytes(const Database&, uint64_t) {
  return std::make_unique<NoopGrowthHold>();
}

std::variant<ReservedCommit, Refusal> reserveCommit(const Database& database,
    const ProposedCommit& proposed, GrowthBudget& growthBudget, PendingAdmission& pendingAdmission) {
  const auto budget = growthBudget.available(database);
  if (const auto refusal = beforeCommit(budget, proposed)) return *refusal;

  const uint64_t finalBytes = proposedDatabaseBytes(proposed.pageSize, proposed.finalPageCount);
  const uint64_t growth = positiveGrowth(proposed);
  std::unique_ptr<GrowthHold> growthHold;
  if (growth > 0) {
    auto held = growthBudget.hold(database, growth);
    if (auto* refusal = std::get_if<Refusal>(&held)) return *refusal;
    growthHold = std::move(std::get<std::unique_ptr<GrowthHold>>(held));
    if (!growthHold) return Refusal::QUOTA;
  } else if (finalBytes < proposed.previousBytes) {
    growthHold = growthBudget.holdFinalBytes(database, finalBytes);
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
  const auto previous = state->tenantOfLocked(namespaceId);
  if (previous && *previous == tenant) return;

  // O(1) transfer of resident committed, evicted cold, and reserved bytes for
  // this namespace — never scans unrelated databases in state->databases.
  const uint64_t nsCommitted = lookupOrZero(state->namespaceCommitted, namespaceId);
  const uint64_t nsEvicted = lookupOrZero(state->namespaceEvicted, namespaceId);
  const uint64_t nsReserved = lookupOrZero(state->namespaceReserved, namespaceId);

  bool addedNewCommitted = false;
  bool addedNewEvicted = false;
  bool addedNewReserved = false;
  try {
    if (!tenant.empty()) {
      addNonZero(state->tenantCommitted, tenant, nsCommitted);
      addedNewCommitted = true;
      addNonZero(state->tenantEvicted, tenant, nsEvicted);
      addedNewEvicted = true;
      addNonZero(state->tenantReserved, tenant, nsReserved);
      addedNewReserved = true;
      state->namespaceTenant[namespaceId] = tenant;
    } else {
      state->namespaceTenant.erase(namespaceId);
    }
  } catch (...) {
    if (addedNewReserved) subOrErase(state->tenantReserved, tenant, nsReserved);
    if (addedNewEvicted) subOrErase(state->tenantEvicted, tenant, nsEvicted);
    if (addedNewCommitted) subOrErase(state->tenantCommitted, tenant, nsCommitted);
    throw;
  }

  if (previous && !previous->empty()) {
    subOrErase(state->tenantCommitted, *previous, nsCommitted);
    subOrErase(state->tenantEvicted, *previous, nsEvicted);
    subOrErase(state->tenantReserved, *previous, nsReserved);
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

void GrowthAccount::evictDatabase(const Database& database) {
  std::lock_guard guard(state->mutex);
  ++state->databaseTableTouches;
  const uint64_t bytes = lookupOrZero(state->databases, database);
  if (bytes == 0) {
    state->databases.erase(database);
    return;
  }
  const auto tenant = state->tenantOfLocked(database.object.namespaceId);
  bool addedNsEvicted = false;
  bool addedTenantEvicted = false;
  try {
    addNonZero(state->namespaceEvicted, database.object.namespaceId, bytes);
    addedNsEvicted = true;
    if (tenant && !tenant->empty()) {
      addNonZero(state->tenantEvicted, *tenant, bytes);
      addedTenantEvicted = true;
    }
  } catch (...) {
    if (addedTenantEvicted && tenant && !tenant->empty()) subOrErase(state->tenantEvicted, *tenant, bytes);
    if (addedNsEvicted) subOrErase(state->namespaceEvicted, database.object.namespaceId, bytes);
    throw;
  }
  state->databases.erase(database);
  subOrErase(state->objectCommitted, database.object, bytes);
  subOrErase(state->namespaceCommitted, database.object.namespaceId, bytes);
  if (tenant && !tenant->empty()) subOrErase(state->tenantCommitted, *tenant, bytes);
}

void GrowthAccount::reopenEvictedDatabase(const Database& database, uint64_t bytes) {
  std::lock_guard guard(state->mutex);
  const uint64_t alreadyResident = lookupOrZero(state->databases, database);
  const uint64_t nsEvicted = lookupOrZero(state->namespaceEvicted, database.object.namespaceId);
  const uint64_t transfer = alreadyResident == 0 ? std::min(bytes, nsEvicted) : 0;
  state->setDatabaseBytesLocked(database, bytes);
  if (transfer > 0) {
    subOrErase(state->namespaceEvicted, database.object.namespaceId, transfer);
    if (const auto tenant = state->tenantOfLocked(database.object.namespaceId); tenant && !tenant->empty()) {
      subOrErase(state->tenantEvicted, *tenant, transfer);
    }
  }
}

uint64_t GrowthAccount::databaseBytes(const Database& database) const {
  std::lock_guard guard(state->mutex);
  ++state->databaseTableTouches;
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
  return saturatingAdd(
      lookupOrZero(state->tenantCommitted, tenant),
      lookupOrZero(state->tenantEvicted, tenant));
}

uint64_t GrowthAccount::reservedTenantBytes(const std::string& tenant) const {
  std::lock_guard guard(state->mutex);
  return lookupOrZero(state->tenantReserved, tenant);
}

GrowthAccount::Stats GrowthAccount::stats() const {
  std::lock_guard guard(state->mutex);
  return Stats{
    .residentDatabases = state->databases.size(),
    .residentObjects = state->objectCommitted.size(),
    .databaseTableTouches = state->databaseTableTouches,
  };
}

CommitBudget GrowthAccount::available(const Database& database) const {
  std::lock_guard guard(state->mutex);
  return state->availableLocked(database);
}

std::variant<std::unique_ptr<GrowthHold>, Refusal> GrowthAccount::hold(
    const Database& database, uint64_t growth) {
  if (growth == 0) return std::unique_ptr<GrowthHold>(std::make_unique<NoopGrowthHold>());

  // Allocate Hold BEFORE mutating any reservation counters so allocation
  // failure cannot leak quota or object headroom.
  auto holdObj = std::make_unique<State::Hold>(state, database);

  std::lock_guard guard(state->mutex);
  const auto budget = state->availableLocked(database);
  if (growth > budget.objectBytesFree) return Refusal::OBJECT_SIZE;
  if (growth > budget.tenantBytesFree) return Refusal::QUOTA;

  const auto tenant = state->tenantOfLocked(database.object.namespaceId);
  bool addedObject = false;
  bool addedNamespace = false;
  bool addedTenant = false;
  try {
    addNonZero(state->objectReserved, database.object, growth);
    addedObject = true;
    addNonZero(state->namespaceReserved, database.object.namespaceId, growth);
    addedNamespace = true;
    if (tenant && !tenant->empty()) {
      addNonZero(state->tenantReserved, *tenant, growth);
      addedTenant = true;
    }
  } catch (...) {
    if (addedTenant && tenant && !tenant->empty()) subOrErase(state->tenantReserved, *tenant, growth);
    if (addedNamespace) subOrErase(state->namespaceReserved, database.object.namespaceId, growth);
    if (addedObject) subOrErase(state->objectReserved, database.object, growth);
    throw;
  }

  holdObj->activate(growth);
  return std::unique_ptr<GrowthHold>(std::move(holdObj));
}

std::unique_ptr<GrowthHold> GrowthAccount::holdFinalBytes(const Database& database,
    uint64_t finalBytes) {
  return std::make_unique<State::ShrinkHold>(state, database, finalBytes);
}

}  // namespace coworkerd::data
