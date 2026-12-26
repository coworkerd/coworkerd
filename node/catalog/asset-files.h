#pragma once

#include "../bundle-cache.h"
#include "../package-io.h"
#include "package-assets.h"

namespace coworkerd::catalog {

// The node's static files (cluster-state.md §6). One thread owns the disk,
// the client and the downloads, so that no event loop waits for a disk. Any
// loop may read. Construct before the loops and destroy after them.
class AssetFileCache final: public AssetFiles {
public:
  explicit AssetFileCache(const DesiredStateConfig& config)
      : maxBytes(config.cache.maxBytes), io([this, config](kj::AsyncIoProvider& provider) {
          return Backend(config, provider, stats);
        }, MAX_PENDING) {}

  kj::Promise<AssetRead> read(std::string tenantId, std::string hash, double deadline) override {
    return io.request<AssetRead>(PackageRequest::ASSET,
        [tenantId = std::move(tenantId), hash = std::move(hash), deadline](Backend& backend) {
      return backend.cache.read(tenantId, hash, deadline - monotonicTimeMs()).then([](BundleCache::Read read) {
        return read.reason.empty() ? AssetRead{std::move(read.bytes), {}} : unavailable(read.reason);
      });
    }, [] { return unavailable(PackageIo<Backend>::CAPACITY_REASON); });
  }
  kj::Promise<void> watch() override { return io.watch(); }
  std::string json() const override { return stats.json(maxBytes); }

private:
  struct Backend {
    Backend(const DesiredStateConfig& config, kj::AsyncIoProvider& io, BundleCacheStats& stats)
        : storage(config.objectStore, io.getNetwork(), io.getTimer()),
          cache(storage, {config.cache.directory / "assets", config.cache.maxBytes, config.cache.prefetchConcurrency},
              io.getTimer(), stats) {}
    ObjectStore storage;
    BundleCache cache;
  };
  static AssetRead unavailable(const std::string& reason) {
    return {{}, reasons::detail(reasons::ASSETS_UNAVAILABLE, reason)};
  }
  // A page's first visit asks for all its files at once. They wait for
  // the store until their deadline. This only stops a runaway queue.
  static constexpr size_t MAX_PENDING = 8192;

  const uint64_t maxBytes;
  BundleCacheStats stats;
  PackageIo<Backend> io;
};

}  // namespace coworkerd::catalog
