#pragma once

#include "package-directory.h"

#include <kj/debug.h>
#include <list>
#include <mutex>

namespace coworkerd::catalog {

// Only the directories requested for serving, never all the sites of a
// resident tenant. Readers on any loop can take an immutable reference.
class DirectoryCache {
public:
  explicit DirectoryCache(uint64_t maxBytes): maxBytes(maxBytes) {}

  SharedDirectory find(const state::CodeKey& key) {
    KJ_REQUIRE(key.kind == state::CodeKey::PACKAGE, "expected package");
    std::lock_guard lock(mutex);
    auto it = entries.find({key.tenantId, key.hash});
    if (it == entries.end()) return nullptr;
    recent.splice(recent.begin(), recent, it->second.position);
    return it->second.directory;
  }

  // Only the I/O loop inserts. Coalesced downloads can finish after a
  // preceding reader has already installed this exact package.
  SharedDirectory decode(state::CodeObject object) {
    if (auto hit = find(object.key)) return hit;
    auto directory = decodeDirectory(object);
    const auto bytes = weight(*directory);
    if (bytes > maxBytes) return directory;
    std::vector<SharedDirectory> dropped;
    std::lock_guard lock(mutex);
    while (used > maxBytes - bytes) {
      auto last = entries.find(recent.back());
      used -= last->second.bytes;
      dropped.push_back(std::move(last->second.directory));  // destroy after unlocking
      entries.erase(last);
      recent.pop_back();
      ++evictions;
    }
    recent.emplace_front(std::move(object.key.tenantId), std::move(object.key.hash));
    entries.emplace(recent.front(), Entry{directory, bytes, recent.begin()});
    used += bytes;
    return directory;
  }

  std::string json() const {
    std::lock_guard lock(mutex);
    return "{\"bytes\":" + std::to_string(used) + ",\"maxBytes\":" + std::to_string(maxBytes) +
        ",\"entries\":" + std::to_string(entries.size()) + ",\"evictions\":" + std::to_string(evictions) + "}";
  }

  // Include both copies of each path, module strings, tree nodes, the
  // secondary hash index and the cache entry. Conservative on short strings.
  static uint64_t weight(const PackageDirectory& directory) {
    uint64_t total = 512 + sizeof(PackageDirectory) + directory.loaderHash.capacity() +
        directory.modules.capacity() * sizeof(CodeModule);
    for (const auto& module: directory.modules)
      total += module.name.capacity() + module.type.capacity() + module.sha256.capacity() + 48;
    for (const auto& [path, asset]: directory.assets.byPath)
      total += sizeof(std::string) + sizeof(CodeAsset) + 128 + path.capacity() + asset.path.capacity() +
          asset.contentType.capacity() + asset.sha256.capacity();
    return total + 80 * directory.sizes.size();
  }

private:
  using Key = std::pair<std::string, std::string>;
  struct Entry {
    SharedDirectory directory;
    uint64_t bytes;
    std::list<Key>::iterator position;
  };
  const uint64_t maxBytes;
  mutable std::mutex mutex;
  std::map<Key, Entry> entries;
  std::list<Key> recent;
  uint64_t used = 0, evictions = 0;
};

}  // namespace coworkerd::catalog
