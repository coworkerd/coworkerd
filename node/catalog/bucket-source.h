#pragma once

#include "bucket-reader.h"
#include "routed-source.h"
#include "state/bucket-claim-directory.h"

#include <map>
#include <set>

namespace coworkerd::catalog {

// Supply the clock and namespace reader in the concrete
// source. Pass this source and its contentGraph() to TenantCatalog.
template <typename Objects, typename Base = RoutedSource>
class BucketSource: public Base {
public:
  BucketSource(std::string defaultHost, Objects& objects, uint64_t readBudget)
      : Base(std::move(defaultHost)), objects(objects), reader(objects, readBudget), claims(objects) {}

  const state::ContentGraph& contentGraph() const { return graph; }

  kj::Promise<std::optional<state::Claim>> latest(std::string hostname) final {
    return state::largestClaim(claims, std::move(hostname));
  }

  kj::Promise<std::optional<state::Manifest>> read(std::string id) final {
    return reader.read(std::move(id));
  }

  bool matchesDefinition(const state::Manifest& manifest, const state::CodeObject& object) const final {
    return state::matchesDefinition(manifest, object);
  }

  kj::Promise<std::vector<state::CodeObject>> content(const state::Manifest& manifest) final {
    // Group uses within this one snapshot only. Two tenants can use the
    // same bytes, and two versions can share a directory or a missing leaf.
    struct Use {
      bool assets;
      std::set<std::string> mains;
    };
    std::map<std::string, Use> directories;
    std::map<std::string, uint64_t> sizes;
    std::vector<state::CodeObject> result;
    const auto& id = manifest.tenantId;

    // Keep the exact bytes of a corrupt object for the catalog to reject
    // and withdraw affected views. Never follow references from it. Only
    // confirmed absence may omit an object from the returned inventory.
    for (auto& root: graph.references(manifest)) {
      if (!(co_await append(result, root))) continue;
      if (!matchesDefinition(manifest, result.back())) continue;
      auto version = state::readDefinition(result.back());
      auto& use = directories.try_emplace(version.contentHash, Use{version.assets, {}}).first->second;
      requireStorage(use.assets == version.assets, "inconsistent asset declarations");
      if (!version.mainModule.empty()) use.mains.insert(version.mainModule);
    }

    auto leaf = [&](const auto& entry) {
      auto [it, inserted] = sizes.emplace(entry.sha256, entry.bytes);
      requireStorage(inserted || it->second == entry.bytes, "inconsistent tenant file lengths");
    };
    for (auto& [hash, use]: directories) {
      state::CodeKey name{id, state::CodeKey::PACKAGE, hash};
      if (!(co_await append(result, name))) continue;
      if (!state::verifyContent(result.back())) continue;
      auto directory = state::readDirectory(result.back());
      requireStorage(use.assets == !directory.assets.empty(), "tenant asset directory mismatch");
      for (const auto& entry: directory.modules) {
        leaf(entry);
        if (entry.type == "esm" || entry.type == "cjs") use.mains.erase(entry.name);
      }
      requireStorage(use.mains.empty(), "missing tenant entry module");
      for (const auto& entry: directory.assets) leaf(entry);
    }

    for (const auto& [hash, size]: sizes) {
      state::CodeKey name{id, state::CodeKey::MODULE, hash};
      if (!(co_await append(result, name))) continue;
      // A digest mismatch must reach the catalog even when the length
      // also changed. A valid digest cannot excuse a false declaration.
      if (result.back().bytes.size() != size && state::verifyContent(result.back()))
        failStorage("wrong tenant file length");
    }
    co_return result;
  }

private:
  Objects& objects;
  BucketReader<Objects, Base> reader;
  state::BucketClaimDirectory<Objects> claims;
  state::ManifestContentGraph graph;

  kj::Promise<bool> append(std::vector<state::CodeObject>& result, state::CodeKey name) {
    auto response = co_await objects.get(state::key(name));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return false;
    requireStorage(response.status == 200, "tenant content read failed");
    result.push_back({std::move(name), std::move(response.bytes)});
    co_return true;
  }
};

}  // namespace coworkerd::catalog
