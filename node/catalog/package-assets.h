#pragma once

#include "../asset-reader.h"
#include "runtime-consumers.h"
#include "state/manifest.h"
#include "tenancy.h"

namespace coworkerd::catalog {

// One version's directory and its authority to read the files listed there,
// on any loop. The bytes stay outside the tenant's view. The closure may
// include a peer's private, uninstalled directory.
class PackageAssets final: public AssetReader {
public:
  PackageAssets(const RuntimeClosure& closure, const VersionDefinition& version)
      : PackageAssets(closure.content({tenantOf(version.workerId), state::CodeKey::PACKAGE, version.contentHash}),
            closure.revision->view()->files, version) {}
  PackageAssets(const state::CodeObject* object, AssetFiles* files, const VersionDefinition& version)
      : tenant(tenantOf(version.workerId)), package(version.contentHash), files(files) {
    if (!object || object->key != state::CodeKey{tenant, state::CodeKey::PACKAGE, package}) return;
    auto directory = state::readDirectory(*object);
    auto result = std::make_shared<AssetIndex>();
    result->bytes = directory.assetBytes;
    for (auto& asset: directory.assets) {
      sizes.emplace(asset.sha256, asset.bytes);
      result->byPath.emplace(asset.path, std::move(asset));
    }
    index = std::move(result);
  }

  bool answers(const VersionDefinition& version, const std::string& path, bool navigate) const {
    return index && routeAsset(version, *index, path, navigate).target != AssetRoute::Target::WORKER;
  }

  kj::Promise<AssetIndexRead> readAssetIndex(std::string hash, double) override {
    if (hash != package) co_return AssetIndexRead{nullptr, "unselected package"};
    if (!index) co_return AssetIndexRead{nullptr, "missing selected package"};
    co_return AssetIndexRead{index, {}};
  }

  kj::Promise<AssetRead> readAssetBytes(std::string hash, double deadline) override {
    auto listed = sizes.find(hash);
    if (listed == sizes.end()) co_return AssetRead{{}, "unlisted asset"};
    if (!files) co_return AssetRead{{}, "unavailable asset"};
    const auto size = listed->second;
    auto result = co_await files->read(tenant, std::move(hash), deadline);
    if (result.reason.empty() && result.bytes.size() != size) co_return AssetRead{{}, "wrong asset length"};
    co_return result;
  }

private:
  const std::string tenant, package;
  AssetFiles* const files;
  SharedAssetIndex index;
  std::map<std::string, uint64_t> sizes;
};

}  // namespace coworkerd::catalog
