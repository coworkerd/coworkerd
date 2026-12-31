#pragma once

#include "deployment.h"

#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
#include <iosfwd>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

namespace coworkerd {

class DeploymentState;
namespace state { struct Manifest; }
namespace catalog { struct RuntimeClosure; class RuntimeRevision; }

constexpr const char* DURABLE_ROOT_UNIQUE_KEY_PREFIX = "coworkerd-do-root-v1-";

// Local storage is selected by trusted object identity, never by a reported filename.
struct RootStorageRef {
  std::string namespaceId, objectId;
  uint64_t dataEpoch = 0;
  std::string uniqueKey;
  std::string storageId;

  void writeHomeFields(std::ostream& out, uint64_t term) const;
  std::filesystem::path directory(const std::filesystem::path& stack) const;
  std::filesystem::path databasePath(const std::filesystem::path& stack, uint32_t facetId,
      const char* suffix = "", const std::string& staging = "") const;
  std::filesystem::path facetIndexPath(const std::filesystem::path& stack) const;
  std::filesystem::path positionPath(const std::filesystem::path& stack) const;
};

RootStorageRef makeRootStorageRef(const std::string& namespaceId, const std::string& objectId,
    uint64_t dataEpoch);
bool isObjectStorageDirectory(const std::string& name);
std::string rootNamespaceUniqueKey(const std::string& namespaceId);
// Empty local data is initialized once; existing unmarked data is never changed.
void checkRootStorageFormat(const std::filesystem::path& stack, bool initialize);

// The admitted definition fixes the bindings and the set of live namespaces.
// The selected object, storage epoch and alarm belong to one event only.
struct DurablePlan {
  std::string plan, fingerprint, nativeNamespaces;
  std::vector<std::string> namespaces;
};

struct RootDispatch {
  std::string plan, selection;
  std::string fingerprint;
  std::shared_ptr<const DurablePlan> durablePlan = {};
  const std::string& encodedPlan() const { return durablePlan ? durablePlan->plan : plan; }
  std::string descriptor(std::string encoded) const;
};

std::optional<RootDispatch> selectRoot(std::shared_ptr<const DurablePlan> plan,
    const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
    uint64_t alarmAtUnixMs, uint32_t alarmFacetId);

// CONTROL only. A plan is reusable through load checks and dispatch. File
// publications are fenced by their generation, revision and apply epoch.
// Tenant publications are scoped
// to the exact immutable revision, without keeping a retired tenant alive.
class PlainPlanCache {
public:
  struct Plan: RootDispatch {
    std::string nativeNamespaces, route;
  };
  using Prepared = std::shared_ptr<const Plan>;
  Prepared prepare(const DeploymentState& catalog, const VersionDefinition& version,
      const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib);
  Prepared prepare(const catalog::RuntimeClosure& closure, const VersionDefinition& version,
      uint32_t cpuLimitMs, uint32_t memoryLimitMib);
  std::shared_ptr<const DurablePlan> prepareRoot(const DeploymentState& catalog, const VersionDefinition& version,
      uint32_t cpuLimitMs, uint32_t memoryLimitMib);
  std::shared_ptr<const DurablePlan> prepareRoot(const catalog::RuntimeClosure& closure,
      const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib);
  std::string loadRevision(const DeploymentState& catalog, const VersionDefinition& version);

  PlainPlanCache() = default;
  PlainPlanCache(const PlainPlanCache&) = delete;
  PlainPlanCache& operator=(const PlainPlanCache&) = delete;
private:
  static constexpr size_t MAX_BYTES = 4u << 20;
  static constexpr size_t MAX_ENTRIES = 16384;
  enum class Kind { PLAIN, DURABLE };
  using Key = std::tuple<std::string, std::string, std::string, uint32_t, uint32_t, Kind>;
  struct Entry {
    Prepared dispatch;
    std::shared_ptr<const DurablePlan> durable;
    std::optional<std::weak_ptr<const catalog::RuntimeRevision>> tenant;
    VersionPins services;
    size_t bytes;
    bool matches(const std::shared_ptr<const catalog::RuntimeRevision>& revision) const {
      return tenant.has_value() == bool(revision) && (!revision || tenant->lock() == revision);
    }
  };
  using Plans = std::map<Key, Entry, std::less<>>;
  Plans plans;
  std::deque<Plans::iterator> insertionOrder;
  size_t bytes = 0;
  std::optional<std::tuple<uint64_t, uint64_t, uint64_t>> publication;
  std::map<std::string, std::string> fileRevisions;
  void sync(const DeploymentState& catalog);
  void remember(Plans::iterator found, Key key, Entry entry);
  template <typename Catalog>
  std::shared_ptr<const DurablePlan> acquireRoot(const Catalog& view, const VersionDefinition& version,
      uint32_t cpuLimitMs, uint32_t memoryLimitMib, const std::shared_ptr<const catalog::RuntimeRevision>& tenant);
  template <typename Catalog, typename Lookup>
  Prepared acquire(const Catalog& view, const VersionDefinition& version, uint32_t cpuLimitMs,
      uint32_t memoryLimitMib, const std::shared_ptr<const catalog::RuntimeRevision>& tenant, Lookup&& lookup);
};

std::string_view plainPlanFingerprint(std::string_view plan);
std::string plainEnvironmentRevision(const DeploymentState& catalog, const VersionDefinition& version);

RootDispatch preparePlainDispatch(const DeploymentState& catalog, const VersionDefinition& version,
    const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib);

std::optional<RootDispatch> prepareRootDispatch(const DeploymentState& catalog,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib,
    const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
    uint64_t alarmAtUnixMs, uint32_t alarmFacetId);

// Use the admitted manifest and the original stored pins. Only the
// descriptor sent to the v2 source loader uses the inner directory hash.
RootDispatch preparePlainDispatch(const state::Manifest& tenant, const VersionDefinition& version,
    const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib);
std::optional<RootDispatch> prepareRootDispatch(const state::Manifest& tenant,
    const VersionDefinition& version, uint32_t cpuLimitMs, uint32_t memoryLimitMib,
    const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
    uint64_t alarmAtUnixMs, uint32_t alarmFacetId);

}  // namespace coworkerd
