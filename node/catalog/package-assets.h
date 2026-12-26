#pragma once

#include "../asset-reader.h"
#include "runtime-consumers.h"
#include "tenancy.h"

namespace coworkerd::catalog {

// One version's directory and its authority to read the files listed there,
// on any loop. The bytes stay outside the tenant's view. The closure may
// include a peer's private, uninstalled directory.
class PackageAssets final: public AssetReader {
public:
  PackageAssets(const RuntimeClosure& closure, const VersionDefinition& version)
      : PackageAssets(closure.directory({tenantOf(version.workerId), state::CodeKey::PACKAGE, version.contentHash}),
            closure.revision->view()->files, version) {}
  PackageAssets(SharedDirectory selected, AssetFiles* files, const VersionDefinition& version)
      : tenant(tenantOf(version.workerId)), package(version.contentHash), files(files), directory(std::move(selected)) {}

  bool answers(const VersionDefinition& version, const std::string& path, bool navigate) const {
    return directory && routeAsset(version, directory->assets, path, navigate).target != AssetRoute::Target::WORKER;
  }

  kj::Promise<AssetIndexRead> readAssetIndex(std::string hash, double) override {
    if (hash != package) co_return AssetIndexRead{nullptr, "unselected package"};
    if (!directory) co_return AssetIndexRead{nullptr, "missing selected package"};
    co_return AssetIndexRead{SharedAssetIndex(directory, &directory->assets), {}};
  }

  kj::Promise<AssetRead> readAssetBytes(std::string hash, double deadline) override {
    const auto* listed = directory ? &directory->sizes : nullptr;
    if (!listed || !listed->contains(hash)) co_return AssetRead{{}, "unlisted asset"};
    if (!files) co_return AssetRead{{}, "unavailable asset"};
    const auto size = listed->at(hash);
    auto result = co_await files->read(tenant, std::move(hash), deadline);
    if (result.reason.empty() && result.bytes.size() != size) co_return AssetRead{{}, "wrong asset length"};
    co_return result;
  }

private:
  const std::string tenant, package;
  AssetFiles* const files;
  const SharedDirectory directory;
};

}  // namespace coworkerd::catalog
