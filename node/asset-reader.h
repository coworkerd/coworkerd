#pragma once

#include "deployment.h"
#include <kj/async.h>

namespace coworkerd {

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

// The bytes of static files, for any tenant and from any node loop. They come
// from the local disk, or from the bucket at the first request.
class AssetFiles {
public:
  virtual ~AssetFiles() noexcept(false) = default;
  virtual kj::Promise<AssetRead> read(std::string tenantId, std::string hash, double deadline) = 0;
  // Ends only with a failure that must stop the node.
  virtual kj::Promise<void> watch() = 0;
  virtual std::string json() const = 0;
};

} // namespace coworkerd
