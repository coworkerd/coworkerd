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

} // namespace coworkerd
