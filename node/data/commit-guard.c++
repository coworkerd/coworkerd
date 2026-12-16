#include "commit-guard.h"

#include <algorithm>
#include <array>
#include <functional>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace coworkerd::data {
namespace {

uint64_t saturatingAdd(uint64_t a, uint64_t b) noexcept {
  return b > std::numeric_limits<uint64_t>::max() - a
      ? std::numeric_limits<uint64_t>::max()
      : a + b;
}

uint64_t saturatingMul(uint64_t a, uint64_t b) noexcept {
  if (a == 0 || b == 0) return 0;
  return a > std::numeric_limits<uint64_t>::max() / b
      ? std::numeric_limits<uint64_t>::max()
      : a * b;
}

uint64_t saturatingSub(uint64_t limit, uint64_t used) noexcept {
  return used >= limit ? 0 : limit - used;
}

uint64_t varintBytes(uint64_t value) noexcept {
  uint64_t n = 1;
  while (value >= 0x80) {
    value >>= 7;
    ++n;
  }
  return n;
}

uint64_t proposedDatabaseBytes(uint32_t pageSize, uint32_t finalPageCount) noexcept {
  return uint64_t{pageSize} * uint64_t{finalPageCount};
}

uint64_t positiveGrowth(const ProposedCommit& proposed) noexcept {
  const uint64_t finalBytes = proposedDatabaseBytes(proposed.pageSize, proposed.finalPageCount);
  return finalBytes > proposed.previousBytes ? finalBytes - proposed.previousBytes : 0;
}

uint64_t mix64(uint64_t x) noexcept {
  x += 0x9e3779b97f4a7c15ull;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ull;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebull;
  return x ^ (x >> 31);
}

uint64_t hashString64(std::string_view s, uint64_t seed) noexcept {
  uint64_t h = seed ^ (static_cast<uint64_t>(s.size()) * 0x9e3779b97f4a7c15ull);
  for (unsigned char c : s) {
    h ^= uint64_t{c};
    h *= 0x100000001b3ull;
  }
  return mix64(h);
}

constexpr size_t ABSORBED_BUCKET_COUNT = 64;

size_t absorbedBucketIndex(const Object& object) noexcept {
  const uint64_t h = hashString64(object.objectId, 0xcbf29ce484222325ull);
  return static_cast<size_t>(h & (ABSORBED_BUCKET_COUNT - 1));
}

uint64_t absorbedObjectFingerprint(const Object& object) noexcept {
  const uint64_t fp = hashString64(object.objectId, 0x84222325cbf29ce4ull);
  return fp == 0 ? 1 : fp;
}

struct AbsorbedBucket {
  uint32_t objectCount = 0;
  uint64_t bytes = 0;
  uint64_t idXor = 0;
};

using AbsorbedSummary = std::array<AbsorbedBucket, ABSORBED_BUCKET_COUNT>;

struct NamespaceBinding {
  std::string tenant;
  uint64_t coldVersion = 1;
  uint64_t absorbedCold = 0;
  uint64_t absorbedObjectCount = 0;
  std::unique_ptr<AbsorbedSummary> absorbedSummary;
};

struct TransparentStringHash {
  using is_transparent = void;
  size_t operator()(std::string_view s) const noexcept {
    return std::hash<std::string_view>{}(s);
  }
  size_t operator()(const std::string& s) const noexcept {
    return std::hash<std::string_view>{}(s);
  }
};

struct ObjectHash {
  size_t operator()(const Object& o) const noexcept {
    const size_t h1 = std::hash<std::string_view>{}(o.namespaceId);
    const size_t h2 = std::hash<std::string_view>{}(o.objectId);
    return h1 ^ (h2 + 0x9e3779b97f4a7c15ull + (h1 << 6) + (h1 >> 2));
  }
};

struct DatabaseHash {
  size_t operator()(const Database& d) const noexcept {
    const size_t h1 = ObjectHash{}(d.object);
    const size_t h2 = std::hash<uint32_t>{}(d.number);
    return h1 ^ (h2 + 0x9e3779b97f4a7c15ull + (h1 << 6) + (h1 >> 2));
  }
};

// Instrumented hash map whose every lookup, insert, erase, and iterator step
// (including range-based `for` loops and increments on iterators returned by
// `find()`) increments `touches`, so no hidden scan can bypass counting.
template <typename Key, typename Value, typename Hash>
class InstrumentedMap {
public:
  using Map = std::unordered_map<Key, Value, Hash>;

  class Iterator {
  public:
    Iterator() noexcept = default;
    typename Map::value_type& operator*() const noexcept { return *it; }
    typename Map::value_type* operator->() const noexcept { return &*it; }
    Iterator& operator++() noexcept {
      if (touches) ++(*touches);
      ++it;
      return *this;
    }
    Iterator operator++(int) noexcept {
      Iterator copy = *this;
      ++(*this);
      return copy;
    }
    bool operator==(const Iterator& other) const noexcept { return it == other.it; }
    bool operator!=(const Iterator& other) const noexcept { return it != other.it; }

  private:
    friend class InstrumentedMap;
    friend class ConstIterator;
    Iterator(typename Map::iterator it, uint64_t* touches) noexcept : it(it), touches(touches) {}
    typename Map::iterator it{};
    uint64_t* touches = nullptr;
  };

  class ConstIterator {
  public:
    ConstIterator() noexcept = default;
    ConstIterator(const Iterator& other) noexcept : it(other.it), touches(other.touches) {}
    const typename Map::value_type& operator*() const noexcept { return *it; }
    const typename Map::value_type* operator->() const noexcept { return &*it; }
    ConstIterator& operator++() noexcept {
      if (touches) ++(*touches);
      ++it;
      return *this;
    }
    ConstIterator operator++(int) noexcept {
      ConstIterator copy = *this;
      ++(*this);
      return copy;
    }
    bool operator==(const ConstIterator& other) const noexcept { return it == other.it; }
    bool operator!=(const ConstIterator& other) const noexcept { return it != other.it; }

  private:
    friend class InstrumentedMap;
    ConstIterator(typename Map::const_iterator it, uint64_t* touches) noexcept
        : it(it), touches(touches) {}
    typename Map::const_iterator it{};
    uint64_t* touches = nullptr;
  };

  Iterator find(const Key& key) noexcept {
    ++touches;
    return Iterator(table.find(key), &touches);
  }

  ConstIterator find(const Key& key) const noexcept {
    ++touches;
    return ConstIterator(table.find(key), &touches);
  }

  Iterator begin() noexcept {
    if (!table.empty()) ++touches;
    return Iterator(table.begin(), &touches);
  }

  Iterator end() noexcept { return Iterator(table.end(), &touches); }

  ConstIterator begin() const noexcept {
    if (!table.empty()) ++touches;
    return ConstIterator(table.begin(), &touches);
  }

  ConstIterator end() const noexcept { return ConstIterator(table.end(), &touches); }

  ConstIterator cbegin() const noexcept { return begin(); }
  ConstIterator cend() const noexcept { return end(); }

  void reserve(size_t count) { table.reserve(count); }

  template <typename... Args>
  std::pair<Iterator, bool> tryEmplace(const Key& key, Args&&... args) {
    ++touches;
    auto [it, inserted] = table.try_emplace(key, std::forward<Args>(args)...);
    return {Iterator(it, &touches), inserted};
  }

  Iterator erase(Iterator pos) noexcept {
    ++touches;
    return Iterator(table.erase(pos.it), &touches);
  }

  size_t size() const noexcept { return table.size(); }
  bool empty() const noexcept { return table.empty(); }
  uint64_t touchCount() const noexcept { return touches; }

private:
  Map table;
  mutable uint64_t touches = 0;
};

// Instrumented hash set backed by a shared touch counter so scans over
// per-namespace indexes (`residentDbs`, `evictedDbs`, `trackedObjects`) are
// counted on every lookup, insert, erase, and iterator step.
template <typename Key, typename Hash>
class InstrumentedSet {
public:
  using Set = std::unordered_set<Key, Hash>;

  class Iterator {
  public:
    Iterator() noexcept = default;
    const Key& operator*() const noexcept { return *it; }
    const Key* operator->() const noexcept { return &*it; }
    Iterator& operator++() noexcept {
      if (touches) ++(*touches);
      ++it;
      return *this;
    }
    Iterator operator++(int) noexcept {
      Iterator copy = *this;
      ++(*this);
      return copy;
    }
    bool operator==(const Iterator& other) const noexcept { return it == other.it; }
    bool operator!=(const Iterator& other) const noexcept { return it != other.it; }

  private:
    friend class InstrumentedSet;
    Iterator(typename Set::iterator it, uint64_t* touches) noexcept : it(it), touches(touches) {}
    typename Set::iterator it{};
    uint64_t* touches = nullptr;
  };

  class ConstIterator {
  public:
    ConstIterator() noexcept = default;
    ConstIterator(const Iterator& other) noexcept : it(other.it), touches(other.touches) {}
    const Key& operator*() const noexcept { return *it; }
    const Key* operator->() const noexcept { return &*it; }
    ConstIterator& operator++() noexcept {
      if (touches) ++(*touches);
      ++it;
      return *this;
    }
    ConstIterator operator++(int) noexcept {
      ConstIterator copy = *this;
      ++(*this);
      return copy;
    }
    bool operator==(const ConstIterator& other) const noexcept { return it == other.it; }
    bool operator!=(const ConstIterator& other) const noexcept { return it != other.it; }

  private:
    friend class InstrumentedSet;
    ConstIterator(typename Set::const_iterator it, uint64_t* touches) noexcept
        : it(it), touches(touches) {}
    typename Set::const_iterator it{};
    uint64_t* touches = nullptr;
  };

  explicit InstrumentedSet(uint64_t* touches) noexcept : touches(touches) {}

  Iterator find(const Key& key) noexcept {
    if (touches) ++(*touches);
    return Iterator(table.find(key), touches);
  }

  ConstIterator find(const Key& key) const noexcept {
    if (touches) ++(*touches);
    return ConstIterator(table.find(key), touches);
  }

  Iterator begin() noexcept {
    if (touches && !table.empty()) ++(*touches);
    return Iterator(table.begin(), touches);
  }

  Iterator end() noexcept { return Iterator(table.end(), touches); }

  ConstIterator begin() const noexcept {
    if (touches && !table.empty()) ++(*touches);
    return ConstIterator(table.begin(), touches);
  }

  ConstIterator end() const noexcept { return ConstIterator(table.end(), touches); }

  ConstIterator cbegin() const noexcept { return begin(); }
  ConstIterator cend() const noexcept { return end(); }

  void reserve(size_t count) { table.reserve(count); }

  std::pair<Iterator, bool> insert(const Key& key) {
    if (touches) ++(*touches);
    auto [it, inserted] = table.insert(key);
    return {Iterator(it, touches), inserted};
  }

  Iterator erase(Iterator pos) noexcept {
    if (touches) ++(*touches);
    return Iterator(table.erase(pos.it), touches);
  }

  size_t erase(const Key& key) noexcept {
    if (touches) ++(*touches);
    return table.erase(key);
  }

  size_t size() const noexcept { return table.size(); }
  bool empty() const noexcept { return table.empty(); }

private:
  Set table;
  uint64_t* touches = nullptr;
};

struct DatabaseSlot {
  uint64_t bytes = 0;
  uint64_t activeHolds = 0;
  bool empty() const noexcept { return bytes == 0 && activeHolds == 0; }
};

using DatabaseIndexSet = InstrumentedSet<Database, DatabaseHash>;
using ObjectIndexSet = InstrumentedSet<Object, ObjectHash>;
static_assert(std::is_same_v<decltype(std::declval<DatabaseIndexSet&>().begin()),
    decltype(std::declval<DatabaseIndexSet&>().end())>,
    "range-based for must compile over DatabaseIndexSet");
static_assert(std::is_same_v<decltype(std::declval<const DatabaseIndexSet&>().begin()),
    decltype(std::declval<const DatabaseIndexSet&>().end())>,
    "const range-based for must compile over DatabaseIndexSet");
static_assert(std::is_same_v<decltype(std::declval<ObjectIndexSet&>().begin()),
    decltype(std::declval<ObjectIndexSet&>().end())>,
    "range-based for must compile over ObjectIndexSet");
static_assert(std::is_same_v<decltype(std::declval<const ObjectIndexSet&>().begin()),
    decltype(std::declval<const ObjectIndexSet&>().end())>,
    "const range-based for must compile over ObjectIndexSet");

struct CounterSlot {
  explicit CounterSlot(uint64_t* indexTouches) noexcept
      : residentDbs(indexTouches), evictedDbs(indexTouches), trackedObjects(indexTouches) {}

  uint64_t committed = 0;
  uint64_t evicted = 0;
  uint64_t reserved = 0;
  uint64_t activeHolds = 0;
  DatabaseIndexSet residentDbs;
  DatabaseIndexSet evictedDbs;
  ObjectIndexSet trackedObjects;
  bool empty() const noexcept {
    return committed == 0 && evicted == 0 && reserved == 0 && activeHolds == 0 &&
        residentDbs.empty() && evictedDbs.empty() && trackedObjects.empty();
  }
};

struct ObjectSlot {
  uint64_t committed = 0;
  uint64_t evicted = 0;
  uint64_t reserved = 0;
  uint64_t activeHolds = 0;
  bool coldVerified = false;
  bool hasActivity() const noexcept {
    return committed != 0 || evicted != 0 || reserved != 0 || activeHolds != 0;
  }
  bool empty(bool keepVerifiedEmpty) const noexcept {
    return !hasActivity() && !(keepVerifiedEmpty && coldVerified);
  }
};

struct TenantSlot {
  uint64_t quota = 0;
  uint64_t remote = 0;
  uint64_t committed = 0;
  uint64_t evicted = 0;
  uint64_t absorbedCold = 0;
  uint64_t reserved = 0;
  uint64_t activeHolds = 0;
  uint64_t localBytes() const noexcept {
    return saturatingAdd(saturatingAdd(committed, evicted), absorbedCold);
  }
  bool empty() const noexcept {
    return quota == 0 && remote == 0 && committed == 0 && evicted == 0 &&
           absorbedCold == 0 && reserved == 0 && activeHolds == 0;
  }
};

class InstrumentedDatabaseTable {
public:
  using MapType = InstrumentedMap<Database, DatabaseSlot, DatabaseHash>;
  using Iterator = MapType::Iterator;
  using ConstIterator = MapType::ConstIterator;

  static_assert(std::is_same_v<decltype(std::declval<MapType&>().begin()),
      decltype(std::declval<MapType&>().end())>,
      "range-based for must compile over InstrumentedMap");
  static_assert(std::is_same_v<decltype(std::declval<const MapType&>().begin()),
      decltype(std::declval<const MapType&>().end())>,
      "const range-based for must compile over InstrumentedMap");

  Iterator find(const Database& db) noexcept { return table.find(db); }
  ConstIterator find(const Database& db) const noexcept { return table.find(db); }
  Iterator begin() noexcept { return table.begin(); }
  Iterator end() noexcept { return table.end(); }
  ConstIterator begin() const noexcept { return table.begin(); }
  ConstIterator end() const noexcept { return table.end(); }
  ConstIterator cbegin() const noexcept { return table.cbegin(); }
  ConstIterator cend() const noexcept { return table.cend(); }

  std::pair<Iterator, bool> tryEmplace(const Database& db) { return table.tryEmplace(db); }

  void setBytes(Iterator it, uint64_t newBytes) noexcept {
    const uint64_t oldBytes = it->second.bytes;
    if (oldBytes == 0 && newBytes > 0) ++nonZeroCount;
    else if (oldBytes > 0 && newBytes == 0) --nonZeroCount;
    it->second.bytes = newBytes;
  }

  Iterator erase(Iterator it) noexcept {
    if (it->second.bytes > 0) --nonZeroCount;
    return table.erase(it);
  }

  bool eraseIfEmpty(Iterator it) noexcept {
    if (it != table.end() && it->second.empty()) {
      (void)erase(it);
      return true;
    }
    return false;
  }

  size_t residentCount() const noexcept { return nonZeroCount; }
  uint64_t touchCount() const noexcept { return table.touchCount(); }

private:
  MapType table;
  size_t nonZeroCount = 0;
};

using EvictedDatabaseTable = InstrumentedMap<Database, uint64_t, DatabaseHash>;
using ObjectTable = InstrumentedMap<Object, ObjectSlot, ObjectHash>;
static_assert(std::is_same_v<decltype(std::declval<EvictedDatabaseTable&>().begin()),
    decltype(std::declval<EvictedDatabaseTable&>().end())>,
    "range-based for must compile over EvictedDatabaseTable");
static_assert(std::is_same_v<decltype(std::declval<const EvictedDatabaseTable&>().begin()),
    decltype(std::declval<const EvictedDatabaseTable&>().end())>,
    "const range-based for must compile over EvictedDatabaseTable");
static_assert(std::is_same_v<decltype(std::declval<ObjectTable&>().begin()),
    decltype(std::declval<ObjectTable&>().end())>,
    "range-based for must compile over ObjectTable");
static_assert(std::is_same_v<decltype(std::declval<const ObjectTable&>().begin()),
    decltype(std::declval<const ObjectTable&>().end())>,
    "const range-based for must compile over ObjectTable");

struct NoopGrowthHold final: GrowthHold {
  void commit() override {}
};

using StringSet = std::unordered_set<std::string, TransparentStringHash, std::equal_to<>>;
using StringCounterMap =
    std::unordered_map<std::string, CounterSlot, TransparentStringHash, std::equal_to<>>;
using StringBindingMap =
    std::unordered_map<std::string, NamespaceBinding, TransparentStringHash, std::equal_to<>>;
using StringSetMap =
    std::unordered_map<std::string, StringSet, TransparentStringHash, std::equal_to<>>;
using StringTenantMap =
    std::unordered_map<std::string, TenantSlot, TransparentStringHash, std::equal_to<>>;

uint64_t validateLiveDatabases(const std::vector<std::pair<uint32_t, uint64_t>>& liveDatabases) {
  std::unordered_set<uint32_t> seenNumbers;
  seenNumbers.reserve(liveDatabases.size());
  uint64_t totalBytes = 0;
  for (const auto& [dbNum, bytes] : liveDatabases) {
    if (!seenNumbers.insert(dbNum).second) {
      throw std::invalid_argument("duplicate database number in verified object load");
    }
    if (bytes > std::numeric_limits<uint64_t>::max() - totalBytes) {
      throw std::overflow_error("verified object total overflows uint64_t");
    }
    totalBytes += bytes;
  }
  return totalBytes;
}

}  // namespace

struct GrowthAccount::State {
  explicit State(GrowthLimits limits): limits(limits) {}

  mutable std::mutex mutex;
  GrowthLimits limits;
  InstrumentedDatabaseTable databases;
  EvictedDatabaseTable evictedDatabases;
  ObjectTable objects;
  uint64_t namespaceIndexTouches = 0;
  size_t residentObjectCount = 0;
  size_t evictedObjectCount = 0;
  StringCounterMap namespaces;
  StringBindingMap namespaceTenant;
  StringSetMap tenantNamespaces;
  StringTenantMap tenants;

  // Non-allocating lookup returning a view into `namespaceTenant`.
  std::string_view tenantOfLocked(std::string_view namespaceId) const noexcept {
    const auto it = namespaceTenant.find(namespaceId);
    if (it == namespaceTenant.end()) return {};
    return it->second.tenant;
  }

  bool namespaceHasAbsorbedColdLocked(std::string_view namespaceId) const noexcept {
    const auto it = namespaceTenant.find(namespaceId);
    return it != namespaceTenant.end() && it->second.absorbedCold > 0;
  }

  void requireObjectVerifiedIfAbsorbedLocked(const Object& object) const {
    if (!namespaceHasAbsorbedColdLocked(object.namespaceId)) return;
    const auto objIt = objects.find(object);
    if (objIt == objects.end() || !objIt->second.coldVerified) {
      throw std::logic_error(
          "object must be restored or verified before modifying after cold absorption");
    }
  }

  void setObjectCommitted(ObjectSlot& slot, uint64_t next) noexcept {
    if (slot.committed == 0 && next > 0) ++residentObjectCount;
    else if (slot.committed > 0 && next == 0) --residentObjectCount;
    slot.committed = next;
  }

  void setObjectEvicted(ObjectSlot& slot, uint64_t next) noexcept {
    if (slot.evicted == 0 && next > 0) ++evictedObjectCount;
    else if (slot.evicted > 0 && next == 0) --evictedObjectCount;
    slot.evicted = next;
  }

  void eraseDatabaseIfEmptyLocked(InstrumentedDatabaseTable::Iterator dbIt) noexcept {
    if (dbIt == databases.end() || !dbIt->second.empty()) return;
    const Database& key = dbIt->first;
    if (const auto nsIt = namespaces.find(key.object.namespaceId); nsIt != namespaces.end()) {
      (void)nsIt->second.residentDbs.erase(key);
    }
    (void)databases.erase(dbIt);
  }

  void eraseObjectIfEmpty(ObjectTable::Iterator it) noexcept {
    if (it == objects.end()) return;
    const bool keepVerified = namespaceHasAbsorbedColdLocked(it->first.namespaceId);
    if (it->second.empty(keepVerified)) {
      if (const auto nsIt = namespaces.find(it->first.namespaceId); nsIt != namespaces.end()) {
        (void)nsIt->second.trackedObjects.erase(it->first);
      }
      (void)objects.erase(it);
    }
  }

  void sweepEmptyVerifiedObjectsForNamespaceLocked(std::string_view namespaceId) noexcept {
    const auto nsIt = namespaces.find(namespaceId);
    if (nsIt == namespaces.end()) return;
    auto& tracked = nsIt->second.trackedObjects;
    bool sweptAny = false;
    for (auto oIt = tracked.begin(); oIt != tracked.end(); ) {
      const auto objIt = objects.find(*oIt);
      if (objIt == objects.end() || !objIt->second.hasActivity()) {
        if (objIt != objects.end()) (void)objects.erase(objIt);
        oIt = tracked.erase(oIt);
        sweptAny = true;
      } else {
        ++oIt;
      }
    }
    if (sweptAny) {
      if (const auto bindIt = namespaceTenant.find(namespaceId); bindIt != namespaceTenant.end()) {
        ++bindIt->second.coldVersion;
      }
    }
    eraseNamespaceIfEmpty(nsIt);
  }

  void eraseNamespaceIfEmpty(StringCounterMap::iterator it) noexcept {
    if (it != namespaces.end() && it->second.empty()) namespaces.erase(it);
  }

  void eraseTenantIfEmpty(StringTenantMap::iterator it) noexcept {
    if (it != tenants.end() && it->second.empty()) tenants.erase(it);
  }

  CommitBudget availableLocked(const Database& database) const noexcept {
    const std::string_view tenant = tenantOfLocked(database.object.namespaceId);
    const auto tIt = tenant.empty() ? tenants.end() : tenants.find(tenant);
    const bool hasAbsorbedCold = namespaceHasAbsorbedColdLocked(database.object.namespaceId);

    uint64_t objectFree = 0;
    const auto objIt = objects.find(database.object);
    if (hasAbsorbedCold && (objIt == objects.end() || !objIt->second.coldVerified)) {
      // Ruling 32: after cold objects of this namespace have been absorbed out of
      // per-object memory, positive growth on any unverified object is blocked
      // until its complete live database set is verified/restored.
      objectFree = 0;
    } else {
      uint64_t objectUsed = 0;
      if (objIt != objects.end()) {
        objectUsed = saturatingAdd(
            saturatingAdd(objIt->second.committed, objIt->second.evicted),
            objIt->second.reserved);
      }
      objectFree = limits.objectBytes == 0
          ? std::numeric_limits<uint64_t>::max()
          : saturatingSub(limits.objectBytes, objectUsed);
    }

    // Prevent positive-growth admission until the namespace's immutable tenant
    // binding is installed locally (docs/durable-data-format.md §4.1, bucket-format §9).
    uint64_t tenantFree = 0;
    if (!tenant.empty()) {
      const uint64_t quota = tIt == tenants.end() ? 0 : tIt->second.quota;
      if (quota == 0) {
        tenantFree = std::numeric_limits<uint64_t>::max();
      } else {
        const uint64_t localDurable = saturatingAdd(
            saturatingAdd(tIt->second.committed, tIt->second.evicted),
            tIt->second.absorbedCold);
        const uint64_t localUsed = saturatingAdd(localDurable, tIt->second.reserved);
        const uint64_t totalEstimated = saturatingAdd(localUsed, tIt->second.remote);
        tenantFree = saturatingSub(quota, totalEstimated);
      }
    }
    return CommitBudget{tenantFree, objectFree, limits.recordLimit, limits.encodedSmallLogLimit};
  }

  // Non-allocating settlement of an evicted database entry back out of evicted
  // counters (either when deleting, reopening, or committing growth/shrink).
  uint64_t settleEvictedLocked(const Database& database) noexcept {
    const auto evIt = evictedDatabases.find(database);
    if (evIt == evictedDatabases.end()) return 0;
    const uint64_t prior = evIt->second;
    (void)evictedDatabases.erase(evIt);

    if (const auto objIt = objects.find(database.object); objIt != objects.end()) {
      setObjectEvicted(objIt->second, saturatingSub(objIt->second.evicted, prior));
      eraseObjectIfEmpty(objIt);
    }
    if (const auto nsIt = namespaces.find(database.object.namespaceId); nsIt != namespaces.end()) {
      (void)nsIt->second.evictedDbs.erase(database);
      nsIt->second.evicted = saturatingSub(nsIt->second.evicted, prior);
      eraseNamespaceIfEmpty(nsIt);
    }
    const std::string_view tenant = tenantOfLocked(database.object.namespaceId);
    if (!tenant.empty()) {
      if (const auto tIt = tenants.find(tenant); tIt != tenants.end()) {
        tIt->second.evicted = saturatingSub(tIt->second.evicted, prior);
        eraseTenantIfEmpty(tIt);
      }
    }
    return prior;
  }

  // Prepares map entries before any durable commit so Hold::commit(), Hold::~Hold(),
  // ShrinkHold::commit(), and ShrinkHold::~ShrinkHold() never allocate.
  // Never sets `coldVerified = true`: preparing one database must never mark an
  // entire multi-facet object verified (only complete inventory loads may).
  struct PreparedSlots {
    InstrumentedDatabaseTable::Iterator dbIt;
    ObjectTable::Iterator objIt;
    StringCounterMap::iterator nsIt;
    StringTenantMap::iterator tenantIt;
    bool hasTenant = false;
  };

  PreparedSlots prepareSlotsLocked(const Database& database, bool requireTenant) {
    const std::string_view tenant = tenantOfLocked(database.object.namespaceId);
    const bool bindTenant = !tenant.empty();
    if (requireTenant && !bindTenant) {
      throw std::logic_error("cannot prepare growth hold for unbound namespace");
    }

    InstrumentedDatabaseTable::Iterator dbIt = databases.end();
    ObjectTable::Iterator objIt = objects.end();
    auto nsIt = namespaces.end();
    auto tenantIt = tenants.end();
    bool dbInserted = false;
    bool objInserted = false;
    bool nsInserted = false;
    DatabaseIndexSet::Iterator resDbIt;
    bool resDbIndexed = false;
    ObjectIndexSet::Iterator objIdxIt;
    bool objIndexed = false;
    bool tenantInserted = false;

    try {
      auto [dIt, dIns] = databases.tryEmplace(database);
      dbIt = dIt;
      dbInserted = dIns;

      auto [oIt, oIns] = objects.tryEmplace(database.object);
      objIt = oIt;
      objInserted = oIns;

      auto [nIt, nIns] = namespaces.try_emplace(database.object.namespaceId, &namespaceIndexTouches);
      nsIt = nIt;
      nsInserted = nIns;

      if (dbInserted) {
        auto [rIt, rIns] = nsIt->second.residentDbs.insert(database);
        resDbIt = rIt;
        resDbIndexed = rIns;
      }
      if (objInserted) {
        auto [oiIt, oiIns] = nsIt->second.trackedObjects.insert(database.object);
        objIdxIt = oiIt;
        objIndexed = oiIns;
      }

      if (bindTenant) {
        auto existing = tenants.find(tenant);
        if (existing != tenants.end()) {
          tenantIt = existing;
        } else {
          auto [tIt, tIns] = tenants.try_emplace(std::string(tenant));
          tenantIt = tIt;
          tenantInserted = tIns;
        }
      }
    } catch (...) {
      if (tenantInserted) eraseTenantIfEmpty(tenantIt);
      if (objIndexed) (void)nsIt->second.trackedObjects.erase(objIdxIt);
      if (resDbIndexed) (void)nsIt->second.residentDbs.erase(resDbIt);
      if (nsInserted) eraseNamespaceIfEmpty(nsIt);
      if (objInserted) eraseObjectIfEmpty(objIt);
      if (dbInserted) (void)databases.eraseIfEmpty(dbIt);
      throw;
    }

    return PreparedSlots{dbIt, objIt, nsIt, tenantIt, bindTenant};
  }

  void setDatabaseBytesLocked(const Database& database, uint64_t bytes) {
    requireObjectVerifiedIfAbsorbedLocked(database.object);
    // Setting a database to 0 (e.g. removeDatabase) needs zero allocations and
    // must settle both resident and evicted charges exactly once.
    if (bytes == 0) {
      (void)settleEvictedLocked(database);
      const auto dbIt = databases.find(database);
      if (dbIt == databases.end()) return;
      const uint64_t prev = dbIt->second.bytes;
      databases.setBytes(dbIt, 0);
      eraseDatabaseIfEmptyLocked(dbIt);
      if (prev == 0) return;

      if (const auto objIt = objects.find(database.object); objIt != objects.end()) {
        setObjectCommitted(objIt->second, saturatingSub(objIt->second.committed, prev));
        eraseObjectIfEmpty(objIt);
      }
      if (const auto nsIt = namespaces.find(database.object.namespaceId); nsIt != namespaces.end()) {
        nsIt->second.committed = saturatingSub(nsIt->second.committed, prev);
        eraseNamespaceIfEmpty(nsIt);
      }
      const std::string_view tenant = tenantOfLocked(database.object.namespaceId);
      if (!tenant.empty()) {
        if (const auto tIt = tenants.find(tenant); tIt != tenants.end()) {
          tIt->second.committed = saturatingSub(tIt->second.committed, prev);
          eraseTenantIfEmpty(tIt);
        }
      }
      return;
    }

    // Prepare all map entries first so failure leaves both resident and evicted
    // tables completely unchanged.
    auto slots = prepareSlotsLocked(database, /*requireTenant=*/false);
    // Non-allocating settlement of any prior evicted charge for this exact database
    // directly through the already-prepared slots (never invalidating `slots`).
    if (const auto evIt = evictedDatabases.find(database); evIt != evictedDatabases.end()) {
      const uint64_t priorEvicted = evIt->second;
      (void)evictedDatabases.erase(evIt);
      (void)slots.nsIt->second.evictedDbs.erase(database);
      setObjectEvicted(slots.objIt->second, saturatingSub(slots.objIt->second.evicted, priorEvicted));
      slots.nsIt->second.evicted = saturatingSub(slots.nsIt->second.evicted, priorEvicted);
      if (slots.hasTenant) {
        slots.tenantIt->second.evicted = saturatingSub(slots.tenantIt->second.evicted, priorEvicted);
      }
    }

    const uint64_t previous = slots.dbIt->second.bytes;
    databases.setBytes(slots.dbIt, bytes);
    if (bytes > previous) {
      const uint64_t delta = bytes - previous;
      setObjectCommitted(slots.objIt->second, saturatingAdd(slots.objIt->second.committed, delta));
      slots.nsIt->second.committed = saturatingAdd(slots.nsIt->second.committed, delta);
      if (slots.hasTenant) {
        slots.tenantIt->second.committed = saturatingAdd(slots.tenantIt->second.committed, delta);
      }
    } else if (bytes < previous) {
      const uint64_t delta = previous - bytes;
      setObjectCommitted(slots.objIt->second, saturatingSub(slots.objIt->second.committed, delta));
      slots.nsIt->second.committed = saturatingSub(slots.nsIt->second.committed, delta);
      if (slots.hasTenant) {
        slots.tenantIt->second.committed = saturatingSub(slots.tenantIt->second.committed, delta);
      }
    }
  }

  bool restoreAbsorbedObjectLocked(const Object& object,
      const std::vector<std::pair<uint32_t, uint64_t>>& absorbedDatabases,
      uint64_t expectedColdVersion) {
    const auto bindIt = namespaceTenant.find(object.namespaceId);
    if (bindIt == namespaceTenant.end()) {
      throw std::logic_error("namespace must be bound to a tenant before restoring absorbed object");
    }

    const uint64_t totalBytes = validateLiveDatabases(absorbedDatabases);
    auto& binding = bindIt->second;

    // Validate against the per-namespace monotonic version surviving cleanup.
    if (expectedColdVersion == 0 || expectedColdVersion != binding.coldVersion) {
      return false;
    }

    // Already active or verified in memory -> cannot be an absorbed idle object.
    if (objects.find(object) != objects.end()) {
      return false;
    }

    // Every absorbed object had > 0 bytes; zero-byte objects are verified via loadVerifiedObject.
    if (totalBytes == 0 || binding.absorbedObjectCount == 0 || !binding.absorbedSummary) {
      return false;
    }

    if (totalBytes > binding.absorbedCold) {
      throw std::logic_error("restored absorbed object bytes exceed namespace absorbed cold baseline");
    }

    const auto tIt = tenants.find(binding.tenant);
    if (tIt == tenants.end() || totalBytes > tIt->second.absorbedCold) {
      throw std::logic_error("restored absorbed object bytes exceed tenant absorbed cold baseline");
    }

    const size_t bIdx = absorbedBucketIndex(object);
    const uint64_t fp = absorbedObjectFingerprint(object);
    auto& bucket = (*binding.absorbedSummary)[bIdx];

    // Validate against the bounded per-namespace absorbed identity summary.
    if (bucket.objectCount == 0) {
      return false;
    }
    if (bucket.objectCount == 1) {
      if (bucket.idXor != fp) {
        return false;
      }
      if (totalBytes != bucket.bytes) {
        return false;
      }
    } else {
      const uint64_t minRemainingForOthers = uint64_t{bucket.objectCount - 1};
      if (totalBytes > bucket.bytes || bucket.bytes - totalBytes < minRemainingForOthers) {
        return false;
      }
    }
    const uint64_t minRemainingInNs = binding.absorbedObjectCount - 1;
    if (binding.absorbedCold - totalBytes < minRemainingInNs) {
      return false;
    }

    std::vector<std::pair<Database, uint64_t>> toInsert;
    toInsert.reserve(absorbedDatabases.size());
    for (const auto& [dbNum, bytes] : absorbedDatabases) {
      if (bytes == 0) continue;
      const Database db{object, dbNum};
      if (databases.find(db) != databases.end() || evictedDatabases.find(db) != evictedDatabases.end()) {
        throw std::logic_error("database already tracked during absorbed cold restore");
      }
      toInsert.emplace_back(db, bytes);
    }

    // Strong exception safety with ZERO saved map iterators across insertions:
    // pre-reserve and roll back by Database key so rehashing never invalidates state.
    ObjectTable::Iterator objIt = objects.end();
    auto nsIt = namespaces.end();
    bool objInserted = false;
    bool nsInserted = false;
    ObjectIndexSet::Iterator objIdxIt;
    bool objIndexed = false;
    std::vector<Database> insertedEvictedKeys;
    insertedEvictedKeys.reserve(toInsert.size());
    std::vector<Database> indexedEvictedKeys;
    indexedEvictedKeys.reserve(toInsert.size());

    try {
      auto [oIt, oIns] = objects.tryEmplace(object);
      objIt = oIt;
      objInserted = oIns;

      auto [nIt, nIns] = namespaces.try_emplace(object.namespaceId, &namespaceIndexTouches);
      nsIt = nIt;
      nsInserted = nIns;
      auto [oiIt, oiIns] = nsIt->second.trackedObjects.insert(object);
      objIdxIt = oiIt;
      objIndexed = oiIns;

      evictedDatabases.reserve(evictedDatabases.size() + toInsert.size());
      nsIt->second.evictedDbs.reserve(nsIt->second.evictedDbs.size() + toInsert.size());
      for (const auto& [db, bytes] : toInsert) {
        auto [_, evIns] = evictedDatabases.tryEmplace(db, bytes);
        if (!evIns) {
          throw std::logic_error("database already present in evicted table during cold restore");
        }
        insertedEvictedKeys.push_back(db);
        if (nsIt->second.evictedDbs.insert(db).second) {
          indexedEvictedKeys.push_back(db);
        }
      }
    } catch (...) {
      for (const auto& db : indexedEvictedKeys) {
        (void)nsIt->second.evictedDbs.erase(db);
      }
      for (const auto& db : insertedEvictedKeys) {
        if (auto it = evictedDatabases.find(db); it != evictedDatabases.end()) {
          (void)evictedDatabases.erase(it);
        }
      }
      if (objIndexed) (void)nsIt->second.trackedObjects.erase(objIdxIt);
      if (nsInserted) eraseNamespaceIfEmpty(nsIt);
      if (objInserted) {
        objIt->second.coldVerified = false;
        eraseObjectIfEmpty(objIt);
      }
      throw;
    }

    // Strictly noexcept commit of verified object and once-only absorbedCold settlement.
    objIt->second.coldVerified = true;
    setObjectEvicted(objIt->second, saturatingAdd(objIt->second.evicted, totalBytes));
    nsIt->second.evicted = saturatingAdd(nsIt->second.evicted, totalBytes);
    tIt->second.evicted = saturatingAdd(tIt->second.evicted, totalBytes);

    --bucket.objectCount;
    bucket.bytes -= totalBytes;
    bucket.idXor ^= fp;
    --binding.absorbedObjectCount;
    binding.absorbedCold -= totalBytes;
    tIt->second.absorbedCold -= totalBytes;
    ++binding.coldVersion;

    if (binding.absorbedCold == 0) {
      binding.absorbedSummary.reset();
      sweepEmptyVerifiedObjectsForNamespaceLocked(object.namespaceId);
    }
    return true;
  }

  void loadVerifiedObjectLocked(const Object& object,
      const std::vector<std::pair<uint32_t, uint64_t>>& liveDatabases) {
    const auto bindIt = namespaceTenant.find(object.namespaceId);
    if (bindIt == namespaceTenant.end()) {
      throw std::logic_error("namespace must be bound to a tenant before loading verified object");
    }

    (void)validateLiveDatabases(liveDatabases);

    // Already completely verified in memory -> idempotent no-op (never overwrites
    // active resident/evicted/reserved state). Note: prepareSlotsLocked never sets
    // coldVerified, so registering a single root on takeover still enters here.
    if (const auto existing = objects.find(object);
        existing != objects.end() && existing->second.coldVerified) {
      return;
    }

    // Guard against misusing loadVerifiedObject on a singly-identified absorbed object.
    auto& binding = bindIt->second;
    if (binding.absorbedSummary) {
      const auto& bucket = (*binding.absorbedSummary)[absorbedBucketIndex(object)];
      if (bucket.objectCount == 1 && bucket.idXor == absorbedObjectFingerprint(object)) {
        throw std::logic_error("object is absorbed in cold balance; use restoreAbsorbedObject");
      }
    }

    // Reconcile verified live databases with any already-resident or already-evicted
    // databases of this object (never replacing newer local resident charges or double-counting).
    std::vector<std::pair<Database, uint64_t>> toInsert;
    toInsert.reserve(liveDatabases.size());
    uint64_t addedEvictedBytes = 0;
    for (const auto& [dbNum, bytes] : liveDatabases) {
      if (bytes == 0) continue;
      const Database db{object, dbNum};
      if (const auto resIt = databases.find(db); resIt != databases.end() && resIt->second.bytes > 0) {
        continue;  // Already accounted for as resident.
      }
      if (evictedDatabases.find(db) != evictedDatabases.end()) {
        continue;  // Already accounted for as evicted.
      }
      addedEvictedBytes = saturatingAdd(addedEvictedBytes, bytes);
      toInsert.emplace_back(db, bytes);
    }

    // Strong exception safety with ZERO saved map iterators across insertions.
    ObjectTable::Iterator objIt = objects.end();
    auto nsIt = namespaces.end();
    auto tIt = tenants.find(binding.tenant);
    bool objInserted = false;
    bool nsInserted = false;
    ObjectIndexSet::Iterator objIdxIt;
    bool objIndexed = false;
    bool tenantInserted = false;
    std::vector<Database> insertedEvictedKeys;
    insertedEvictedKeys.reserve(toInsert.size());
    std::vector<Database> indexedEvictedKeys;
    indexedEvictedKeys.reserve(toInsert.size());

    try {
      auto [oIt, oIns] = objects.tryEmplace(object);
      objIt = oIt;
      objInserted = oIns;

      auto [nIt, nIns] = namespaces.try_emplace(object.namespaceId, &namespaceIndexTouches);
      nsIt = nIt;
      nsInserted = nIns;
      auto [oiIt, oiIns] = nsIt->second.trackedObjects.insert(object);
      objIdxIt = oiIt;
      objIndexed = oiIns;

      if (addedEvictedBytes > 0) {
        if (tIt == tenants.end()) {
          auto [newTIt, tIns] = tenants.try_emplace(binding.tenant);
          tIt = newTIt;
          tenantInserted = tIns;
        }
        evictedDatabases.reserve(evictedDatabases.size() + toInsert.size());
        nsIt->second.evictedDbs.reserve(nsIt->second.evictedDbs.size() + toInsert.size());
        for (const auto& [db, bytes] : toInsert) {
          auto [_, evIns] = evictedDatabases.tryEmplace(db, bytes);
          if (!evIns) {
            throw std::logic_error("database already present in evicted table during verified load");
          }
          insertedEvictedKeys.push_back(db);
          if (nsIt->second.evictedDbs.insert(db).second) {
            indexedEvictedKeys.push_back(db);
          }
        }
      }
    } catch (...) {
      for (const auto& db : indexedEvictedKeys) {
        (void)nsIt->second.evictedDbs.erase(db);
      }
      for (const auto& db : insertedEvictedKeys) {
        if (auto it = evictedDatabases.find(db); it != evictedDatabases.end()) {
          (void)evictedDatabases.erase(it);
        }
      }
      if (tenantInserted) eraseTenantIfEmpty(tIt);
      if (objIndexed) (void)nsIt->second.trackedObjects.erase(objIdxIt);
      if (nsInserted) eraseNamespaceIfEmpty(nsIt);
      if (objInserted) {
        objIt->second.coldVerified = false;
        eraseObjectIfEmpty(objIt);
      }
      throw;
    }

    // No-throw commit. Keep `coldVerified = true` on the object slot even for
    // an empty brand-new object when `absorbedCold == 0`, so immediately
    // following `setDatabaseBytes()` / `evictDatabase()` preserves verification
    // (cleanup sweeps idle verified empty objects in `absorbIdleColdObjects()`).
    objIt->second.coldVerified = true;
    if (addedEvictedBytes > 0) {
      setObjectEvicted(objIt->second, saturatingAdd(objIt->second.evicted, addedEvictedBytes));
      nsIt->second.evicted = saturatingAdd(nsIt->second.evicted, addedEvictedBytes);
      tIt->second.evicted = saturatingAdd(tIt->second.evicted, addedEvictedBytes);
    }
  }

  // Strictly noexcept, zero-allocation release used during Hold unwinding.
  void releaseGrowthHoldLocked(const Database& database, uint64_t delta) noexcept {
    if (const auto dbIt = databases.find(database); dbIt != databases.end()) {
      if (dbIt->second.activeHolds > 0) --dbIt->second.activeHolds;
      eraseDatabaseIfEmptyLocked(dbIt);
    }
    if (const auto objIt = objects.find(database.object); objIt != objects.end()) {
      objIt->second.reserved = saturatingSub(objIt->second.reserved, delta);
      if (objIt->second.activeHolds > 0) --objIt->second.activeHolds;
      eraseObjectIfEmpty(objIt);
    }
    if (const auto nsIt = namespaces.find(database.object.namespaceId); nsIt != namespaces.end()) {
      nsIt->second.reserved = saturatingSub(nsIt->second.reserved, delta);
      if (nsIt->second.activeHolds > 0) --nsIt->second.activeHolds;
      eraseNamespaceIfEmpty(nsIt);
    }
    const std::string_view tenant = tenantOfLocked(database.object.namespaceId);
    if (!tenant.empty()) {
      if (const auto tIt = tenants.find(tenant); tIt != tenants.end()) {
        tIt->second.reserved = saturatingSub(tIt->second.reserved, delta);
        if (tIt->second.activeHolds > 0) --tIt->second.activeHolds;
        eraseTenantIfEmpty(tIt);
      }
    }
  }

  // Strictly noexcept, zero-allocation commit using the map entries prepared
  // during GrowthAccount::hold() before SQLite committed.
  void commitGrowthHoldLocked(const Database& database, uint64_t delta) noexcept {
    // If this database was evicted while cold, promote its prior evicted charge
    // into resident committed bytes before adding `delta`.
    const uint64_t promoted = settleEvictedLocked(database);

    const auto dbIt = databases.find(database);
    const auto objIt = objects.find(database.object);
    const auto nsIt = namespaces.find(database.object.namespaceId);
    const std::string_view tenant = tenantOfLocked(database.object.namespaceId);
    const auto tIt = tenant.empty() ? tenants.end() : tenants.find(tenant);

    const uint64_t addCommitted = saturatingAdd(promoted, delta);
    if (dbIt != databases.end()) {
      databases.setBytes(dbIt, saturatingAdd(dbIt->second.bytes, addCommitted));
      if (dbIt->second.activeHolds > 0) --dbIt->second.activeHolds;
      eraseDatabaseIfEmptyLocked(dbIt);
    }
    if (objIt != objects.end()) {
      setObjectCommitted(objIt->second, saturatingAdd(objIt->second.committed, addCommitted));
      objIt->second.reserved = saturatingSub(objIt->second.reserved, delta);
      if (objIt->second.activeHolds > 0) --objIt->second.activeHolds;
      eraseObjectIfEmpty(objIt);
    }
    if (nsIt != namespaces.end()) {
      nsIt->second.committed = saturatingAdd(nsIt->second.committed, addCommitted);
      nsIt->second.reserved = saturatingSub(nsIt->second.reserved, delta);
      if (nsIt->second.activeHolds > 0) --nsIt->second.activeHolds;
      eraseNamespaceIfEmpty(nsIt);
    }
    if (tIt != tenants.end()) {
      tIt->second.committed = saturatingAdd(tIt->second.committed, addCommitted);
      tIt->second.reserved = saturatingSub(tIt->second.reserved, delta);
      if (tIt->second.activeHolds > 0) --tIt->second.activeHolds;
      eraseTenantIfEmpty(tIt);
    }
  }

  void releaseShrinkPinsLocked(const Database& database) noexcept {
    if (const auto dbIt = databases.find(database); dbIt != databases.end()) {
      if (dbIt->second.activeHolds > 0) --dbIt->second.activeHolds;
      eraseDatabaseIfEmptyLocked(dbIt);
    }
    if (const auto objIt = objects.find(database.object); objIt != objects.end()) {
      if (objIt->second.activeHolds > 0) --objIt->second.activeHolds;
      eraseObjectIfEmpty(objIt);
    }
    if (const auto nsIt = namespaces.find(database.object.namespaceId); nsIt != namespaces.end()) {
      if (nsIt->second.activeHolds > 0) --nsIt->second.activeHolds;
      eraseNamespaceIfEmpty(nsIt);
    }
    const std::string_view tenant = tenantOfLocked(database.object.namespaceId);
    if (!tenant.empty()) {
      if (const auto tIt = tenants.find(tenant); tIt != tenants.end()) {
        if (tIt->second.activeHolds > 0) --tIt->second.activeHolds;
        eraseTenantIfEmpty(tIt);
      }
    }
  }

  void releaseObjectPinLocked(const Object& object) noexcept {
    if (const auto objIt = objects.find(object); objIt != objects.end()) {
      if (objIt->second.activeHolds > 0) --objIt->second.activeHolds;
      eraseObjectIfEmpty(objIt);
    }
    if (const auto nsIt = namespaces.find(object.namespaceId); nsIt != namespaces.end()) {
      if (nsIt->second.activeHolds > 0) --nsIt->second.activeHolds;
      eraseNamespaceIfEmpty(nsIt);
    }
    const std::string_view tenant = tenantOfLocked(object.namespaceId);
    if (!tenant.empty()) {
      if (const auto tIt = tenants.find(tenant); tIt != tenants.end()) {
        if (tIt->second.activeHolds > 0) --tIt->second.activeHolds;
        eraseTenantIfEmpty(tIt);
      }
    }
  }

  // Strictly noexcept, zero-allocation shrink/reset commit.
  void commitShrinkHoldLocked(const Database& database, uint64_t finalBytes, bool pinned) noexcept {
    const uint64_t promoted = settleEvictedLocked(database);

    const auto dbIt = databases.find(database);
    const auto objIt = objects.find(database.object);
    const auto nsIt = namespaces.find(database.object.namespaceId);
    const std::string_view tenant = tenantOfLocked(database.object.namespaceId);
    const auto tIt = tenant.empty() ? tenants.end() : tenants.find(tenant);

    const uint64_t residentBefore = dbIt != databases.end() ? dbIt->second.bytes : 0;
    const uint64_t totalBefore = saturatingAdd(residentBefore, promoted);

    if (finalBytes < totalBefore) {
      if (finalBytes == 0) {
        if (dbIt != databases.end()) databases.setBytes(dbIt, 0);
        if (residentBefore > 0) {
          if (objIt != objects.end()) {
            setObjectCommitted(objIt->second, saturatingSub(objIt->second.committed, residentBefore));
          }
          if (nsIt != namespaces.end()) {
            nsIt->second.committed = saturatingSub(nsIt->second.committed, residentBefore);
          }
          if (tIt != tenants.end()) {
            tIt->second.committed = saturatingSub(tIt->second.committed, residentBefore);
          }
        }
      } else {
        // `pinned` guarantees dbIt/objIt/nsIt/(tIt) already exist whenever finalBytes > 0.
        if (dbIt != databases.end()) databases.setBytes(dbIt, finalBytes);
        if (finalBytes > residentBefore) {
          const uint64_t netAdd = finalBytes - residentBefore;
          if (objIt != objects.end()) {
            setObjectCommitted(objIt->second, saturatingAdd(objIt->second.committed, netAdd));
          }
          if (nsIt != namespaces.end()) {
            nsIt->second.committed = saturatingAdd(nsIt->second.committed, netAdd);
          }
          if (tIt != tenants.end()) {
            tIt->second.committed = saturatingAdd(tIt->second.committed, netAdd);
          }
        } else if (finalBytes < residentBefore) {
          const uint64_t netSub = residentBefore - finalBytes;
          if (objIt != objects.end()) {
            setObjectCommitted(objIt->second, saturatingSub(objIt->second.committed, netSub));
          }
          if (nsIt != namespaces.end()) {
            nsIt->second.committed = saturatingSub(nsIt->second.committed, netSub);
          }
          if (tIt != tenants.end()) {
            tIt->second.committed = saturatingSub(tIt->second.committed, netSub);
          }
        }
      }
    } else if (promoted > 0) {
      // No shrink needed, restore promoted evicted bytes into resident committed.
      if (dbIt != databases.end()) databases.setBytes(dbIt, totalBefore);
      if (objIt != objects.end()) {
        setObjectCommitted(objIt->second, saturatingAdd(objIt->second.committed, promoted));
      }
      if (nsIt != namespaces.end()) {
        nsIt->second.committed = saturatingAdd(nsIt->second.committed, promoted);
      }
      if (tIt != tenants.end()) {
        tIt->second.committed = saturatingAdd(tIt->second.committed, promoted);
      }
    }

    if (pinned) {
      releaseShrinkPinsLocked(database);
    } else {
      if (dbIt != databases.end()) eraseDatabaseIfEmptyLocked(dbIt);
      if (objIt != objects.end()) eraseObjectIfEmpty(objIt);
      if (nsIt != namespaces.end()) eraseNamespaceIfEmpty(nsIt);
      if (tIt != tenants.end()) eraseTenantIfEmpty(tIt);
    }
  }

  class Hold final: public GrowthHold {
  public:
    Hold(std::weak_ptr<State> state, Database database)
        : state(std::move(state)), database(std::move(database)) {}

    void activate(uint64_t amount) noexcept { held = amount; }

    ~Hold() noexcept override {
      if (held == 0) return;
      auto locked = state.lock();
      if (!locked) return;
      std::lock_guard guard(locked->mutex);
      locked->releaseGrowthHoldLocked(database, held);
      held = 0;
    }

    void commit() noexcept override {
      if (held == 0) return;
      auto locked = state.lock();
      if (!locked) {
        held = 0;
        return;
      }
      std::lock_guard guard(locked->mutex);
      const uint64_t delta = held;
      locked->commitGrowthHoldLocked(database, delta);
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

    void activate(bool isPinned) noexcept {
      active = true;
      pinned = isPinned;
    }

    ~ShrinkHold() noexcept override {
      if (!active || !pinned) return;
      auto locked = state.lock();
      if (!locked) return;
      std::lock_guard guard(locked->mutex);
      locked->releaseShrinkPinsLocked(database);
      active = false;
      pinned = false;
    }

    void commit() noexcept override {
      if (!active) return;
      auto locked = state.lock();
      active = false;
      const bool wasPinned = pinned;
      pinned = false;
      if (!locked) return;
      std::lock_guard guard(locked->mutex);
      locked->commitShrinkHoldLocked(database, finalBytes, wasPinned);
    }

  private:
    std::weak_ptr<State> state;
    Database database;
    uint64_t finalBytes;
    bool active = false;
    bool pinned = false;
  };

  class ObjectPin final: public VerificationPin {
  public:
    ObjectPin(std::weak_ptr<State> state, Object object)
        : state(std::move(state)), object(std::move(object)) {}

    void activate() noexcept { active = true; }

    ~ObjectPin() noexcept override {
      if (!active) return;
      auto locked = state.lock();
      if (!locked) return;
      std::lock_guard guard(locked->mutex);
      locked->releaseObjectPinLocked(object);
      active = false;
    }

  private:
    std::weak_ptr<State> state;
    Object object;
    bool active = false;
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

  uint64_t requiredEncodedBytes = 0;
  if (proposed.encodedSmallLogBytes > 0) {
    requiredEncodedBytes = proposed.encodedSmallLogBytes;
  } else if (proposed.distinctPages > 0) {
    if (proposed.pageSize == 0) return Refusal::RECORD_SIZE;
    requiredEncodedBytes =
        maxEncodedSmallLogBytes(proposed.pageSize, proposed.distinctPages, proposed.finalPageCount);
  } else {
    // Neither encodedSmallLogBytes nor distinctPages was supplied. Require
    // pageSize so a conservative worst-case LTX small-log bound can be derived
    // (including header, LZ4 expansion, page index, and trailer per §§4.1–4.2, 8).
    if (proposed.recordBytes > 0 && proposed.pageSize == 0) return Refusal::RECORD_SIZE;
    uint32_t derivedPages = 0;
    if (proposed.recordBytes > 0) {
      if (proposed.finalPageCount > 0 || proposed.recordBytes >= proposed.pageSize) {
        const uint64_t count = std::max<uint64_t>(1, proposed.recordBytes / proposed.pageSize);
        if (count > std::numeric_limits<uint32_t>::max()) return Refusal::RECORD_SIZE;
        derivedPages = static_cast<uint32_t>(count);
      }
    }
    requiredEncodedBytes =
        maxEncodedSmallLogBytes(proposed.pageSize, derivedPages, proposed.finalPageCount);
  }
  if (requiredEncodedBytes > budget.encodedSmallLogLimit) return Refusal::RECORD_SIZE;

  const uint64_t growth = positiveGrowth(proposed);
  if (growth > budget.objectBytesFree) return Refusal::OBJECT_SIZE;
  if (growth > budget.tenantBytesFree) return Refusal::QUOTA;
  return std::nullopt;
}

std::variant<std::unique_ptr<GrowthHold>, Refusal> GrowthBudget::holdFinalBytes(
    const Database&, uint64_t) {
  return std::unique_ptr<GrowthHold>(std::make_unique<NoopGrowthHold>());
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
    auto held = growthBudget.holdFinalBytes(database, finalBytes);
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
  if (namespaceId.empty() || tenant.empty()) {
    throw std::invalid_argument("namespaceId and tenant must not be empty");
  }
  std::lock_guard guard(state->mutex);
  const std::string_view previous = state->tenantOfLocked(namespaceId);
  if (!previous.empty()) {
    if (previous == tenant) return;  // Idempotent same-tenant binding.
    throw std::logic_error("namespace tenant binding is immutable");
  }

  // O(1) expected-time transfer of resident committed, evicted cold, reserved,
  // and pinned hold counters for this namespace — zero touches on state->databases,
  // state->evictedDatabases, state->objects, or namespace indexes.
  uint64_t nsCommitted = 0, nsEvicted = 0, nsReserved = 0, nsActiveHolds = 0;
  if (const auto nsIt = state->namespaces.find(namespaceId); nsIt != state->namespaces.end()) {
    nsCommitted = nsIt->second.committed;
    nsEvicted = nsIt->second.evicted;
    nsReserved = nsIt->second.reserved;
    nsActiveHolds = nsIt->second.activeHolds;
  }

  auto tIt = state->tenants.end();
  auto tnsIt = state->tenantNamespaces.end();
  StringSet::iterator tnsEntryIt;
  bool tInserted = false;
  bool tnsInserted = false;
  bool tnsEntryInserted = false;
  try {
    auto [newTIt, tIns] = state->tenants.try_emplace(tenant);
    tIt = newTIt;
    tInserted = tIns;

    auto [newTnsIt, tnsIns] = state->tenantNamespaces.try_emplace(tenant);
    tnsIt = newTnsIt;
    tnsInserted = tnsIns;

    auto [entryIt, entryIns] = tnsIt->second.insert(namespaceId);
    tnsEntryIt = entryIt;
    tnsEntryInserted = entryIns;

    NamespaceBinding binding;
    binding.tenant = tenant;
    state->namespaceTenant.try_emplace(namespaceId, std::move(binding));
  } catch (...) {
    // Erase by saved iterator so a potentially moved-from string can never leak
    // an unbound namespace inside `tenantNamespaces`.
    if (tnsEntryInserted) tnsIt->second.erase(tnsEntryIt);
    if (tnsInserted && tnsIt->second.empty()) state->tenantNamespaces.erase(tnsIt);
    if (tInserted) state->eraseTenantIfEmpty(tIt);
    throw;
  }

  tIt->second.committed = saturatingAdd(tIt->second.committed, nsCommitted);
  tIt->second.evicted = saturatingAdd(tIt->second.evicted, nsEvicted);
  tIt->second.reserved = saturatingAdd(tIt->second.reserved, nsReserved);
  tIt->second.activeHolds += nsActiveHolds;
  state->eraseTenantIfEmpty(tIt);
}

void GrowthAccount::removeNamespace(const std::string& namespaceId) {
  if (namespaceId.empty()) return;
  std::lock_guard guard(state->mutex);
  const auto nsIt = state->namespaces.find(namespaceId);
  const auto bindIt = state->namespaceTenant.find(namespaceId);
  if (nsIt == state->namespaces.end() && bindIt == state->namespaceTenant.end()) return;

  if (nsIt != state->namespaces.end() && nsIt->second.activeHolds > 0) {
    throw std::logic_error("cannot remove namespace with active commit holds");
  }

  const uint64_t nsCommitted = nsIt != state->namespaces.end() ? nsIt->second.committed : 0;
  const uint64_t nsEvicted = nsIt != state->namespaces.end() ? nsIt->second.evicted : 0;
  const uint64_t nsAbsorbed = bindIt != state->namespaceTenant.end() ? bindIt->second.absorbedCold : 0;

  // Strictly noexcept, isolated to this namespace's own indexes.
  if (nsIt != state->namespaces.end()) {
    for (const auto& db : nsIt->second.residentDbs) {
      if (auto dIt = state->databases.find(db); dIt != state->databases.end()) {
        (void)state->databases.erase(dIt);
      }
    }
    for (const auto& db : nsIt->second.evictedDbs) {
      if (auto eIt = state->evictedDatabases.find(db); eIt != state->evictedDatabases.end()) {
        (void)state->evictedDatabases.erase(eIt);
      }
    }
    for (const auto& obj : nsIt->second.trackedObjects) {
      if (auto oIt = state->objects.find(obj); oIt != state->objects.end()) {
        state->setObjectCommitted(oIt->second, 0);
        state->setObjectEvicted(oIt->second, 0);
        (void)state->objects.erase(oIt);
      }
    }
    state->namespaces.erase(nsIt);
  }

  if (bindIt != state->namespaceTenant.end()) {
    const std::string_view tenant = bindIt->second.tenant;
    if (const auto tIt = state->tenants.find(tenant); tIt != state->tenants.end()) {
      tIt->second.committed = saturatingSub(tIt->second.committed, nsCommitted);
      tIt->second.evicted = saturatingSub(tIt->second.evicted, nsEvicted);
      tIt->second.absorbedCold = saturatingSub(tIt->second.absorbedCold, nsAbsorbed);
      state->eraseTenantIfEmpty(tIt);
    }
    if (const auto tnsIt = state->tenantNamespaces.find(tenant);
        tnsIt != state->tenantNamespaces.end()) {
      tnsIt->second.erase(namespaceId);
      if (tnsIt->second.empty()) state->tenantNamespaces.erase(tnsIt);
    }
    state->namespaceTenant.erase(bindIt);
  }
}

void GrowthAccount::setTenantQuota(std::string tenant, uint64_t quotaBytes) {
  std::lock_guard guard(state->mutex);
  if (quotaBytes == 0) {
    if (const auto it = state->tenants.find(tenant); it != state->tenants.end()) {
      it->second.quota = 0;
      state->eraseTenantIfEmpty(it);
    }
    return;
  }
  auto [it, _] = state->tenants.try_emplace(std::move(tenant));
  it->second.quota = quotaBytes;
}

void GrowthAccount::setRemoteTenantBytes(std::string tenant, uint64_t estimatedRemoteBytes) {
  std::lock_guard guard(state->mutex);
  if (estimatedRemoteBytes == 0) {
    if (const auto it = state->tenants.find(tenant); it != state->tenants.end()) {
      it->second.remote = 0;
      state->eraseTenantIfEmpty(it);
    }
    return;
  }
  auto [it, _] = state->tenants.try_emplace(std::move(tenant));
  it->second.remote = estimatedRemoteBytes;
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
  const auto dbIt = state->databases.find(database);
  if (dbIt == state->databases.end()) return;
  const uint64_t bytes = dbIt->second.bytes;
  if (bytes == 0) {
    state->eraseDatabaseIfEmptyLocked(dbIt);
    return;
  }

  // Insert/update exact per-database evicted charge and per-namespace index
  // BEFORE mutating resident counters so allocation failure leaves state intact.
  const auto nsIt = state->namespaces.find(database.object.namespaceId);
  auto [evIt, evInserted] = state->evictedDatabases.tryEmplace(database, 0);
  if (nsIt != state->namespaces.end()) {
    try {
      (void)nsIt->second.evictedDbs.insert(database);
    } catch (...) {
      if (evInserted) (void)state->evictedDatabases.erase(evIt);
      throw;
    }
  }

  // All remaining updates are strictly noexcept!
  evIt->second = saturatingAdd(evIt->second, bytes);
  state->databases.setBytes(dbIt, 0);
  state->eraseDatabaseIfEmptyLocked(dbIt);

  if (const auto objIt = state->objects.find(database.object); objIt != state->objects.end()) {
    state->setObjectCommitted(objIt->second, saturatingSub(objIt->second.committed, bytes));
    state->setObjectEvicted(objIt->second, saturatingAdd(objIt->second.evicted, bytes));
  }
  if (nsIt != state->namespaces.end()) {
    nsIt->second.committed = saturatingSub(nsIt->second.committed, bytes);
    nsIt->second.evicted = saturatingAdd(nsIt->second.evicted, bytes);
  }
  const std::string_view tenant = state->tenantOfLocked(database.object.namespaceId);
  if (!tenant.empty()) {
    if (const auto tIt = state->tenants.find(tenant); tIt != state->tenants.end()) {
      tIt->second.committed = saturatingSub(tIt->second.committed, bytes);
      tIt->second.evicted = saturatingAdd(tIt->second.evicted, bytes);
    }
  }
}

void GrowthAccount::reopenEvictedDatabase(const Database& database, uint64_t bytes) {
  std::lock_guard guard(state->mutex);
  // setDatabaseBytesLocked settles this exact database's prior evicted charge
  // once (leaving sibling evicted databases untouched) and installs `bytes`.
  state->setDatabaseBytesLocked(database, bytes);
}

void GrowthAccount::absorbIdleColdObjects(const std::string& tenant) {
  std::lock_guard guard(state->mutex);
  const auto tIt = state->tenants.find(tenant);
  const auto tnsIt = state->tenantNamespaces.find(tenant);
  if (tIt == state->tenants.end() || tnsIt == state->tenantNamespaces.end()) return;

  // Visit ONLY this tenant's bound namespaces' instrumented indexes — zero scan
  // of unrelated tenants under the shared admission mutex.
  for (const auto& ns : tnsIt->second) {
    const auto nsIt = state->namespaces.find(ns);
    const auto bindIt = state->namespaceTenant.find(ns);
    if (nsIt == state->namespaces.end() || bindIt == state->namespaceTenant.end()) continue;

    // Allocate the bounded per-namespace identity summary BEFORE mutating any
    // counter so OOM leaves accounting state completely untouched.
    if (!nsIt->second.evictedDbs.empty() && !bindIt->second.absorbedSummary) {
      bindIt->second.absorbedSummary = std::make_unique<AbsorbedSummary>();
    }

    // Phase 1: Drop idle evicted database entries from evictedDatabases and
    // ns.evictedDbs while preserving each idle object's exact `obj.evicted` sum.
    auto& evSet = nsIt->second.evictedDbs;
    for (auto setIt = evSet.begin(); setIt != evSet.end(); ) {
      const Database& db = *setIt;
      const auto objIt = state->objects.find(db.object);
      // Never fold an object that still has resident siblings, active holds/pins,
      // or an incomplete (unverified) inventory: absorbing a partial takeover root
      // before its full inventory is loaded would wedge subsequent verification.
      if (objIt != state->objects.end() &&
          (objIt->second.committed > 0 || objIt->second.reserved > 0 ||
           objIt->second.activeHolds > 0 || !objIt->second.coldVerified)) {
        ++setIt;
        continue;
      }
      if (const auto evIt = state->evictedDatabases.find(db);
          evIt != state->evictedDatabases.end()) {
        (void)state->evictedDatabases.erase(evIt);
      }
      setIt = evSet.erase(setIt);
    }

    // Phase 2: Fold each idle verified evicted object ONCE into the namespace's
    // bounded absorbed identity summary + absorbedCold balance, and sweep empty
    // verified objects. Strictly noexcept with zero allocations.
    auto& tracked = nsIt->second.trackedObjects;
    bool nsChanged = false;
    for (auto oIt = tracked.begin(); oIt != tracked.end(); ) {
      const Object& obj = *oIt;
      const auto objIt = state->objects.find(obj);
      if (objIt == state->objects.end()) {
        oIt = tracked.erase(oIt);
        nsChanged = true;
        continue;
      }
      const bool activeOrIncomplete = objIt->second.committed > 0 || objIt->second.reserved > 0 ||
          objIt->second.activeHolds > 0 || !objIt->second.coldVerified;
      if (activeOrIncomplete) {
        ++oIt;
        continue;
      }
      const uint64_t objEvicted = objIt->second.evicted;
      if (objEvicted > 0) {
        auto& bucket = (*bindIt->second.absorbedSummary)[absorbedBucketIndex(obj)];
        ++bucket.objectCount;
        bucket.bytes = saturatingAdd(bucket.bytes, objEvicted);
        bucket.idXor ^= absorbedObjectFingerprint(obj);
        ++bindIt->second.absorbedObjectCount;
        bindIt->second.absorbedCold = saturatingAdd(bindIt->second.absorbedCold, objEvicted);
        nsIt->second.evicted = saturatingSub(nsIt->second.evicted, objEvicted);
        tIt->second.evicted = saturatingSub(tIt->second.evicted, objEvicted);
        // Fold into dedicated `absorbedCold` (NEVER into `remote`), so periodic
        // setRemoteTenantBytes() refreshes can never wipe out absorbed local usage.
        tIt->second.absorbedCold = saturatingAdd(tIt->second.absorbedCold, objEvicted);
        state->setObjectEvicted(objIt->second, 0);
      }
      (void)state->objects.erase(objIt);
      oIt = tracked.erase(oIt);
      nsChanged = true;
    }

    if (nsChanged) {
      ++bindIt->second.coldVersion;
    }
    if (bindIt->second.absorbedCold == 0) {
      bindIt->second.absorbedSummary.reset();
    }
    state->eraseNamespaceIfEmpty(nsIt);
  }

  state->eraseTenantIfEmpty(tIt);
}

uint64_t GrowthAccount::coldVersion(const std::string& namespaceId) const {
  std::lock_guard guard(state->mutex);
  const auto it = state->namespaceTenant.find(namespaceId);
  return it == state->namespaceTenant.end() ? 0 : it->second.coldVersion;
}

bool GrowthAccount::restoreAbsorbedObject(const Object& object,
    const std::vector<std::pair<uint32_t, uint64_t>>& absorbedDatabases,
    uint64_t expectedColdVersion) {
  std::lock_guard guard(state->mutex);
  return state->restoreAbsorbedObjectLocked(object, absorbedDatabases, expectedColdVersion);
}

void GrowthAccount::loadVerifiedObject(const Object& object,
    const std::vector<std::pair<uint32_t, uint64_t>>& liveDatabases) {
  std::lock_guard guard(state->mutex);
  state->loadVerifiedObjectLocked(object, liveDatabases);
}

std::unique_ptr<VerificationPin> GrowthAccount::pinVerifiedObject(const Object& object) {
  auto pinObj = std::make_unique<State::ObjectPin>(state, object);
  std::lock_guard guard(state->mutex);

  if (state->namespaceHasAbsorbedColdLocked(object.namespaceId)) {
    const auto objIt = state->objects.find(object);
    if (objIt == state->objects.end() || !objIt->second.coldVerified) {
      return nullptr;
    }
  }

  const std::string_view tenant = state->tenantOfLocked(object.namespaceId);
  const bool bindTenant = !tenant.empty();

  ObjectTable::Iterator objIt = state->objects.end();
  auto nsIt = state->namespaces.end();
  auto tIt = state->tenants.end();
  bool objInserted = false;
  bool nsInserted = false;
  ObjectIndexSet::Iterator objIdxIt;
  bool objIndexed = false;
  bool tenantInserted = false;

  try {
    auto [oIt, oIns] = state->objects.tryEmplace(object);
    objIt = oIt;
    objInserted = oIns;

    auto [nIt, nIns] = state->namespaces.try_emplace(object.namespaceId, &state->namespaceIndexTouches);
    nsIt = nIt;
    nsInserted = nIns;
    if (objInserted) {
      auto [oiIt, oiIns] = nsIt->second.trackedObjects.insert(object);
      objIdxIt = oiIt;
      objIndexed = oiIns;
    }

    if (bindTenant) {
      auto existing = state->tenants.find(tenant);
      if (existing != state->tenants.end()) {
        tIt = existing;
      } else {
        auto [newTIt, tIns] = state->tenants.try_emplace(std::string(tenant));
        tIt = newTIt;
        tenantInserted = tIns;
      }
    }
  } catch (...) {
    if (tenantInserted) state->eraseTenantIfEmpty(tIt);
    if (objIndexed) (void)nsIt->second.trackedObjects.erase(objIdxIt);
    if (nsInserted) state->eraseNamespaceIfEmpty(nsIt);
    if (objInserted) state->eraseObjectIfEmpty(objIt);
    throw;
  }

  ++objIt->second.activeHolds;
  ++nsIt->second.activeHolds;
  if (bindTenant) ++tIt->second.activeHolds;
  pinObj->activate();
  return pinObj;
}

uint64_t GrowthAccount::databaseBytes(const Database& database) const {
  std::lock_guard guard(state->mutex);
  const auto it = state->databases.find(database);
  return it == state->databases.end() ? 0 : it->second.bytes;
}

uint64_t GrowthAccount::objectBytes(const Object& object) const {
  std::lock_guard guard(state->mutex);
  const auto it = state->objects.find(object);
  if (it == state->objects.end()) return 0;
  return saturatingAdd(it->second.committed, it->second.evicted);
}

uint64_t GrowthAccount::reservedObjectBytes(const Object& object) const {
  std::lock_guard guard(state->mutex);
  const auto it = state->objects.find(object);
  return it == state->objects.end() ? 0 : it->second.reserved;
}

std::map<std::string, GrowthAccount::TenantUsage> GrowthAccount::tenantUsage() const {
  std::map<std::string, TenantUsage> result;
  std::lock_guard guard(state->mutex);
  for (const auto& [tenant, slot]: state->tenants)
    result.emplace(tenant, TenantUsage{slot.localBytes(), slot.quota});
  return result;
}

uint64_t GrowthAccount::localTenantBytes(const std::string& tenant) const {
  std::lock_guard guard(state->mutex);
  const auto it = state->tenants.find(tenant);
  if (it == state->tenants.end()) return 0;
  return it->second.localBytes();
}

uint64_t GrowthAccount::absorbedColdTenantBytes(const std::string& tenant) const {
  std::lock_guard guard(state->mutex);
  const auto it = state->tenants.find(tenant);
  return it == state->tenants.end() ? 0 : it->second.absorbedCold;
}

uint64_t GrowthAccount::absorbedColdNamespaceBytes(const std::string& namespaceId) const {
  std::lock_guard guard(state->mutex);
  const auto it = state->namespaceTenant.find(namespaceId);
  return it == state->namespaceTenant.end() ? 0 : it->second.absorbedCold;
}

uint64_t GrowthAccount::reservedTenantBytes(const std::string& tenant) const {
  std::lock_guard guard(state->mutex);
  const auto it = state->tenants.find(tenant);
  return it == state->tenants.end() ? 0 : it->second.reserved;
}

GrowthAccount::Stats GrowthAccount::stats() const {
  std::lock_guard guard(state->mutex);
  return Stats{
    .residentDatabases = state->databases.residentCount(),
    .residentObjects = state->residentObjectCount,
    .evictedDatabases = state->evictedDatabases.size(),
    .evictedObjects = state->evictedObjectCount,
    .trackedObjects = state->objects.size(),
    .databaseTableTouches = state->databases.touchCount(),
    .evictedDatabaseTableTouches = state->evictedDatabases.touchCount(),
    .objectTableTouches = state->objects.touchCount(),
    .namespaceIndexTouches = state->namespaceIndexTouches,
  };
}

CommitBudget GrowthAccount::available(const Database& database) const {
  std::lock_guard guard(state->mutex);
  return state->availableLocked(database);
}

std::variant<std::unique_ptr<GrowthHold>, Refusal> GrowthAccount::hold(
    const Database& database, uint64_t growth) {
  if (growth == 0) return std::unique_ptr<GrowthHold>(std::make_unique<NoopGrowthHold>());

  // Allocate Hold BEFORE acquiring reservations so bad_alloc cannot leak quota.
  auto holdObj = std::make_unique<State::Hold>(state, database);

  std::lock_guard guard(state->mutex);
  const auto budget = state->availableLocked(database);
  if (growth > budget.objectBytesFree) return Refusal::OBJECT_SIZE;
  if (growth > budget.tenantBytesFree) return Refusal::QUOTA;

  // Prepare every accounting map slot BEFORE SQLite commits so Hold::commit()
  // and Hold::~Hold() are strictly noexcept and never allocate.
  auto slots = state->prepareSlotsLocked(database, /*requireTenant=*/true);

  // No allocations below this line.
  ++slots.dbIt->second.activeHolds;
  slots.objIt->second.reserved = saturatingAdd(slots.objIt->second.reserved, growth);
  ++slots.objIt->second.activeHolds;
  slots.nsIt->second.reserved = saturatingAdd(slots.nsIt->second.reserved, growth);
  ++slots.nsIt->second.activeHolds;
  slots.tenantIt->second.reserved = saturatingAdd(slots.tenantIt->second.reserved, growth);
  ++slots.tenantIt->second.activeHolds;

  holdObj->activate(growth);
  return std::unique_ptr<GrowthHold>(std::move(holdObj));
}

std::variant<std::unique_ptr<GrowthHold>, Refusal> GrowthAccount::holdFinalBytes(
    const Database& database, uint64_t finalBytes) {
  auto holdObj = std::make_unique<State::ShrinkHold>(state, database, finalBytes);
  std::lock_guard guard(state->mutex);
  if (state->namespaceHasAbsorbedColdLocked(database.object.namespaceId)) {
    const auto objIt = state->objects.find(database.object);
    if (objIt == state->objects.end() || !objIt->second.coldVerified) {
      // Object was absorbed into cold balance (e.g. between available() and
      // holdFinalBytes()): refuse cleanly so caller can restore and retry
      // rather than throwing out of reserveCommit().
      return Refusal::OBJECT_SIZE;
    }
  }
  // Always pin accounting slots (including finalBytes == 0) before SQLite commits
  // so absorbIdleColdObjects() cannot absorb an object with an active shrink/reset
  // hold and ShrinkHold::commit() / ~ShrinkHold() never allocate.
  auto slots = state->prepareSlotsLocked(database, /*requireTenant=*/false);
  ++slots.dbIt->second.activeHolds;
  ++slots.objIt->second.activeHolds;
  ++slots.nsIt->second.activeHolds;
  if (slots.hasTenant) ++slots.tenantIt->second.activeHolds;
  holdObj->activate(/*isPinned=*/true);
  return std::unique_ptr<GrowthHold>(std::move(holdObj));
}

}  // namespace coworkerd::data
