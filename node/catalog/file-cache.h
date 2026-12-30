#pragma once

#include "../bundle-cache.h"
#include "../package-io.h"
#include "directory-cache.h"
#include "package-assets.h"
#include "reasons.h"

namespace coworkerd::catalog {

// The node's code modules and static files (cluster-state.md §6). One thread
// owns the disk, the client and the downloads, so that no event loop waits
// for a disk. Any loop may read. Construct before the loops and destroy
// after them.
class FileCache final: public StoredFiles, public PackageStore {
public:
  explicit FileCache(const DesiredStateConfig& config)
      : maxBytes(config.cache.maxBytes), timeout(config.objectStore.timeoutMs), hot(config.packageCacheMaxBytes),
        io([this, config](kj::AsyncIoProvider& provider) {
          return Backend(config, provider, stats);
        }, MAX_PENDING) {}

  PackageStore* packages() override { return this; }

  kj::Promise<std::optional<std::string>> metadata(state::CodeKey key) override {
    return io.request<std::optional<std::string>>(PackageRequest::CODE,
        [this, key = std::move(key)](Backend& backend) {
      return backend.cache.metadata(key, timeout);
    }, []() -> std::optional<std::string> { failStorage(PackageIo<Backend>::CAPACITY_REASON); });
  }

  void touch(const state::CodeKey& key) override { hot.find(key); }

  kj::Promise<SharedDirectory> directory(state::CodeKey key, double deadline, Use use = Use::STATIC) override {
    if (auto hit = hot.find(key)) return hit;
    const auto kind = use == Use::CODE ? PackageRequest::CODE : PackageRequest::ASSET;
    return io.request<SharedDirectory>(kind,
        [this, key = std::move(key), deadline](Backend& backend) -> kj::Promise<SharedDirectory> {
      if (auto hit = hot.find(key)) co_return hit;
      auto data = co_await backend.cache.metadata(key, deadline - monotonicTimeMs());
      KJ_REQUIRE(data.has_value(), "missing package");
      co_return hot.decode({key, std::move(*data)});
    }, []() -> SharedDirectory { KJ_FAIL_REQUIRE(PackageIo<Backend>::CAPACITY_REASON); });
  }

  kj::Promise<AssetRead> read(StoredFile file, Use use, double deadline) override {
    const auto kind = use == Use::CODE ? PackageRequest::CODE : PackageRequest::ASSET;
    return io.request<AssetRead>(kind, [file = std::move(file), use, deadline](Backend& backend) {
      return backend.cache.read({file.tenantId, file.hash, file.bytes}, use == Use::CODE, deadline - monotonicTimeMs())
          .then([](BundleCache::Read read) {
        return read.reason.empty() ? AssetRead{std::move(read.bytes), {}} : unavailable(read.reason);
      });
    }, [] { return unavailable(PackageIo<Backend>::CAPACITY_REASON); });
  }
  kj::Promise<std::string> ensure(StoredFile file, double deadline) override {
    return io.request<std::string>(PackageRequest::CODE, [file = std::move(file), deadline](Backend& backend) {
      return backend.cache.ensure({file.tenantId, file.hash, file.bytes}, deadline - monotonicTimeMs());
    }, [] { return std::string(PackageIo<Backend>::CAPACITY_REASON); });
  }
  kj::Promise<void> watch() override { return io.watch(); }
  std::string json() const override {
    auto out = stats.json(maxBytes);
    out.pop_back();
    return out + ",\"directories\":" + hot.json() + "}";
  }

private:
  struct Backend {
    Backend(const DesiredStateConfig& config, kj::AsyncIoProvider& io, BundleCacheStats& stats)
        : storage(config.objectStore, io.getNetwork(), io.getTimer()),
          cache(storage, {config.cache.directory / "files", config.cache.maxBytes, config.cache.prefetchConcurrency},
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
  const uint32_t timeout;
  DirectoryCache hot;
  BundleCacheStats stats;
  PackageIo<Backend> io;
};

}  // namespace coworkerd::catalog
