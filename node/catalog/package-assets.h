#pragma once

#include "../asset-reader.h"
#include "runtime-consumers.h"
#include "tenancy.h"

namespace coworkerd::catalog {

// One version's authority to read only the files in its directory. A
// resident shortcut keeps no strong reference to the hot file list. The
// caller's index lease keeps it alive while that request reads the body.
class PackageAssets final: public AssetReader {
public:
  PackageAssets(const RuntimeClosure& closure, const VersionDefinition& version)
      : key{tenantOf(version.workerId), state::CodeKey::PACKAGE, version.contentHash},
        files(closure.revision->view()->files), inlineDirectory(closure.directory(key)),
        store(!inlineDirectory && files && closure.revision->loaderHash(key) ? files->packages() : nullptr) {}

  PackageAssets(SharedDirectory selected, StoredFiles* files, const VersionDefinition& version)
      : key{tenantOf(version.workerId), state::CodeKey::PACKAGE, version.contentHash},
        files(files), inlineDirectory(std::move(selected)), store(nullptr) {}

  bool answers(const VersionDefinition& version, const std::string& path, bool navigate) const {
    auto directory = current();
    return directory && routeAsset(version, directory->assets, path, navigate).target != AssetRoute::Target::WORKER;
  }

  kj::Promise<AssetIndexRead> readAssetIndex(std::string hash, double deadline) override {
    if (hash != key.hash) co_return AssetIndexRead{nullptr, "unselected package"};
    auto directory = current();
    if (store && directory) store->touch(key);
    if (store && !directory) {
      auto fetched = co_await store->directory(key, deadline);
      std::lock_guard lock(mutex);
      // Another request can finish its read first. Share its live lease
      // even when the directory is too large for the cache.
      directory = selected.lock();
      if (!directory) {
        directory = std::move(fetched);
        selected = directory;
      }
    }
    if (!directory) co_return AssetIndexRead{nullptr, "missing selected package"};
    co_return AssetIndexRead{SharedAssetIndex(directory, &directory->assets), {}};
  }

  kj::Promise<AssetRead> readAssetBytes(std::string hash, double deadline) override {
    auto directory = current();
    if (!directory && store) directory = co_await store->directory(key, deadline);
    if (!directory || !directory->sizes.contains(hash)) co_return AssetRead{{}, "unlisted asset"};
    if (!files) co_return AssetRead{{}, "unavailable asset"};
    const auto size = directory->sizes.at(hash);
    co_return co_await files->read({key.tenantId, std::move(hash), size}, StoredFiles::Use::STATIC, deadline);
  }

private:
  SharedDirectory current() const {
    if (inlineDirectory) return inlineDirectory;
    std::lock_guard lock(mutex);
    return selected.lock();
  }
  const state::CodeKey key;
  StoredFiles* const files;
  const SharedDirectory inlineDirectory;  // trial or private forwarded version
  PackageStore* const store;
  mutable std::mutex mutex;
  std::weak_ptr<const PackageDirectory> selected;
};

}  // namespace coworkerd::catalog
