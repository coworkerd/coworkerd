#pragma once

#include "../asset-reader.h"
#include "runtime-consumers.h"
#include "state/manifest.h"
#include "tenancy.h"

namespace coworkerd::catalog {

// The accepting loop needs only the selected directory and access to
// its listed files. No event-loop state or storage client crosses over.
// The immutable owner may include a peer's private, uninstalled objects.
class PackageAssets final: public AssetReader {
public:
  template <typename Content>
  PackageAssets(std::shared_ptr<const Content> content, const VersionDefinition& version)
      : tenant(tenantOf(version.workerId)), package(version.contentHash),
        lookup([content = std::move(content)](const auto& key) { return content ? content->content(key) : nullptr; }) {
    state::CodeKey key{tenant, state::CodeKey::PACKAGE, package};
    auto object = lookup(key);
    if (!object || object->key != key) return;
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

  kj::Promise<AssetRead> readAssetBytes(std::string hash, double) override {
    auto size = sizes.find(hash);
    if (size == sizes.end()) co_return AssetRead{{}, "unlisted asset"};
    state::CodeKey key{tenant, state::CodeKey::MODULE, std::move(hash)};
    auto object = lookup(key);
    if (!object || object->key != key || object->bytes.size() != size->second || !state::verifyContent(*object))
      co_return AssetRead{{}, "unavailable asset"};
    co_return AssetRead{object->bytes, {}};
  }

private:
  std::string tenant, package;
  std::function<const state::CodeObject*(const state::CodeKey&)> lookup;
  SharedAssetIndex index;
  std::map<std::string, uint64_t> sizes;
};

}  // namespace coworkerd::catalog
