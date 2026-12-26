#pragma once

#include "deployment.h"
#include "state/manifest.h"

#include <map>
#include <memory>
#include <string_view>

namespace coworkerd::catalog {

// A package's directory, decoded once for a published revision. A site can
// list 20,000 files, too many to decode for each request. Nobody changes it
// afterwards, so any loop may read it.
struct PackageDirectory {
  // The v2 loader's name of the package: the hash of the manifest inside it.
  std::string loaderHash;
  CodePackage modules;
  AssetIndex assets;
  std::map<std::string_view, uint64_t> sizes;  // by the hashes in assets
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

}  // namespace coworkerd::catalog
