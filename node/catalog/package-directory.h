#pragma once

#include "../asset-reader.h"
#include "state/manifest.h"

#include <kj/async.h>
#include <map>
#include <memory>
#include <string_view>

namespace coworkerd::catalog {

// Immutable after decoding. A request may retain a directory independently
// of the cache, the published revision and the loop that read it.
struct PackageDirectory {
  // The v2 loader's name of the package: the hash of the manifest inside it.
  std::string loaderHash;
  CodePackage modules;
  AssetIndex assets;
  std::map<std::string_view, uint64_t> sizes;  // by the hashes in assets

  std::string manifest() const {
    CodeAssets entries;
    entries.reserve(assets.byPath.size());
    for (const auto& [path, asset]: assets.byPath) entries.push_back(asset);
    return packageJson(modules, std::move(entries));
  }
};
using SharedDirectory = std::shared_ptr<const PackageDirectory>;

inline SharedDirectory decodeDirectory(const state::CodeObject& object) {
  auto contents = state::readDirectory(object);
  auto result = std::make_shared<PackageDirectory>();
  result->loaderHash = deploymentSha256(packageJson(contents));
  result->modules = std::move(contents.modules);
  result->assets.bytes = contents.assetBytes;
  for (auto& asset: contents.assets) {
    auto path = asset.path;
    const auto& kept = result->assets.byPath.emplace(std::move(path), std::move(asset)).first->second;
    result->sizes.emplace(kept.sha256, kept.bytes);
  }
  return result;
}

// The catalog reads raw immutable bytes for admission. Runtime users only
// fetch a decoded directory when they actually need a package's contents.
class PackageStore {
public:
  virtual kj::Promise<std::optional<std::string>> metadata(state::CodeKey) = 0;
  // A reader holding a live directory can update recency without a fetch.
  virtual void touch(const state::CodeKey& key) = 0;
  virtual kj::Promise<SharedDirectory> directory(state::CodeKey, double deadline,
      StoredFiles::Use use = StoredFiles::Use::STATIC) = 0;
};

}  // namespace coworkerd::catalog
