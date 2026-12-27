#pragma once

#include "deployment.h"

#include <cstdint>
#include <filesystem>
#include <iosfwd>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>

namespace coworkerd {

class DeploymentState;
namespace state { struct Manifest; }
namespace catalog { class WorkerSource; }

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

struct RootDispatch {
  std::string plan, selection;
  std::string fingerprint;
  std::string descriptor(std::string encoded) const;
};

// Owned by one node's event loop. A new catalogue revision or generation
// invalidates every entry, including environment and namespace changes.
struct PlainPlanCache {
  using Key = std::tuple<std::string, std::string, std::string, uint32_t, uint32_t>;
  std::optional<uint64_t> generation;
  std::optional<uint64_t> revision;
  std::map<Key, std::string> plans;
};

// One verified definition in one admitted tenant revision. Only the last
// limits of each kind are kept. No request's selection belongs here.
struct DispatchPlans {
  struct Plan {
    uint32_t cpuMs = 0, memoryMiB = 0;
    std::string encoded, fingerprint;
    bool matches(uint32_t cpu, uint32_t memory) const {
      return !encoded.empty() && cpuMs == cpu && memoryMiB == memory;
    }
  };
  Plan plain, durable;

private:
  friend class catalog::WorkerSource;
  RootDispatch preparePlain(const state::Manifest& tenant, const VersionDefinition& version,
      const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib);
  std::optional<RootDispatch> prepareRoot(const state::Manifest& tenant, const VersionDefinition& version,
      uint32_t cpuLimitMs, uint32_t memoryLimitMib, const std::string& namespaceId, const std::string& objectId,
      uint64_t dataEpoch, uint64_t alarmAtUnixMs, uint32_t alarmFacetId);
};

std::string_view plainPlanFingerprint(std::string_view plan);
std::string plainEnvironmentRevision(const DeploymentState& catalog, const VersionDefinition& version);

RootDispatch preparePlainDispatch(const DeploymentState& catalog, const VersionDefinition& version,
    const VersionPins& pins, uint32_t cpuLimitMs, uint32_t memoryLimitMib,
    PlainPlanCache* cache = nullptr);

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
