#pragma once

#include "tenant-identity.h"
#include "tenant-store.h"

namespace coworkerd::control {

// A competing definition under the submitted label is the only conflict
// for which the CLI may automatically select a new label.
bool isVersionConflict(const kj::Exception&);

// A single version from readDeploymentManifest and readDeploymentCode. The
// unpacker's file names never enter a store request. Keep the result while
// re-planning after a competing write, even after removing the input files.
class DeploymentVersion {
public:
  static DeploymentVersion prepare(const std::string& tenant, const std::string& worker,
      const std::string& label, const VersionDefinition& source, const DeploymentCode& files);

  const VersionDefinition& definition() const { return stored; }
  VersionPin pin() const { return versionPin(stored); }

  // The API supplies the original archive length. The tool has no archive.
  // Run on every winning base. The caller adds namespace changes and any
  // activation, including routes and limits, before staging or publishing.
  std::variant<Revision, TenantRefusal> propose(const state::Manifest& base,
      std::optional<uint64_t> archiveBytes) const;

  // Accumulate one batch without copying the entire manifest per version.
  // Discard the proposal on any refusal. The caller deduplicates shared files.
  std::optional<TenantRefusal> appendTo(Revision&, std::optional<uint64_t> archiveBytes) const;

private:
  DeploymentVersion() = default;
  VersionDefinition stored;
  std::vector<state::CodeObject> content;
  uint64_t assetFiles = 0, assetBytes = 0;
};

}  // namespace coworkerd::control
