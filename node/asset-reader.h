#pragma once

#include "deployment.h"
#include <kj/async.h>

namespace coworkerd {
namespace catalog { class PackageStore; }

struct AssetIndexRead {
  SharedAssetIndex index;
  std::string reason;
};

// Called from any node loop. The package owner serializes cache state and
// sends back values whose lifetime is independent of either event loop.
class AssetReader {
public:
  virtual ~AssetReader() noexcept(false) = default;
  virtual kj::Promise<AssetIndexRead> readAssetIndex(std::string packageHash, double deadline) = 0;
  virtual kj::Promise<AssetRead> readAssetBytes(std::string hash, double deadline) = 0;
};

struct StoredFile { std::string tenantId, hash; uint64_t bytes; };

// The bytes of code modules and static files, for any tenant and from any
// node loop. They come from the local disk, or from the bucket when they are
// not there. The node keeps none of them in memory.
class StoredFiles {
public:
  virtual ~StoredFiles() noexcept(false) = default;
  // A bucket-backed cache can also supply verified package metadata.
  virtual catalog::PackageStore* packages() { return nullptr; }
  // Code is checked against its hash at every read, a static file when it
  // comes from the bucket.
  enum class Use { STATIC, CODE };
  virtual kj::Promise<AssetRead> read(StoredFile, Use, double deadline) = 0;
  // Have the file on the disk. The reason if that fails.
  virtual kj::Promise<std::string> ensure(StoredFile, double deadline) = 0;
  // Ends only with a failure that must stop the node.
  virtual kj::Promise<void> watch() = 0;
  virtual std::string json() const = 0;
};

} // namespace coworkerd
