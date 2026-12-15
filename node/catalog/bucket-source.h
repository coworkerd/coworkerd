#pragma once

#include "bucket-reader.h"
#include "namespace-owner.h"
#include "routed-source.h"
#include "state/bucket-claim-directory.h"
#include "state/node-registration.h"

#include <kj/time.h>
#include <map>
#include <set>

namespace coworkerd::catalog {

// Construct the source, then the catalog, then the namespace binding.
// Drain calls before destroying them in reverse order on this event loop.
template <typename Objects>
class BucketSource: public RoutedSource {
public:
  BucketSource(std::string defaultHost, Objects& objects, uint64_t readBudget,
      const kj::MonotonicClock& clock = kj::systemPreciseMonotonicClock())
      : RoutedSource(std::move(defaultHost)), objects(objects), clock(clock), reader(objects, readBudget),
        claims(objects), records(objects) {}
  KJ_DISALLOW_COPY_AND_MOVE(BucketSource);

  const state::ContentGraph& contentGraph() const { return graph; }
  class NamespaceBinding {
  public:
    NamespaceBinding(BucketSource& source, TenantAccess& tenants, data::NamespaceRevocations& revoked)
        : dispatch(source.records, tenants, revoked), source(source) {
      KJ_REQUIRE(!source.checked, "namespace dispatch already bound");
      source.checked = &dispatch.checkedReader();
    }
    ~NamespaceBinding() { source.checked = nullptr; }
    KJ_DISALLOW_COPY_AND_MOVE(NamespaceBinding);
    NamespaceDispatch dispatch;

  private:
    BucketSource& source;
  };

  uint64_t monotonicMs() const override {
    return (clock.now() - kj::origin<kj::TimePoint>()) / kj::MILLISECONDS;
  }

  kj::Promise<std::optional<state::MemberFeatures>> nodeFeatures(state::NodeRegistration id) {
    KJ_REQUIRE(nodeIdName(id.nodeId) && id.epoch && !id.instance.empty(), "invalid registration key");
    auto response = co_await objects.get(memberRegistrationKey(id.nodeId, id.epoch));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    requireStorage(response.status == 200, "cannot read node registration");
    auto member = state::decodeNodeRegistration(response.bytes, id);
    requireStorage(member.has_value(), "invalid node registration");
    co_return member;
  }

  kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) final {
    KJ_REQUIRE(checked, "namespace dispatch not bound");
    auto first = co_await checked->registration(id);
    // Even a missing registration can have a surviving mark. Notify
    // grants and the shared alarm registry in the first observing turn.
    if (co_await checked->deleted(id) || !first) co_return std::nullopt;
    // Retirement removes the registration before removing the mark.
    // A delayed first GET may otherwise outlive both records.
    auto last = co_await checked->registration(id);
    requireStorage(!last || last == first, "namespace registration changed");
    co_return last;
  }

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
  class Records final: public state::NamespaceReader {
  public:
    explicit Records(Objects& objects): objects(objects) {}

    kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
      auto bytes = co_await get(id, false);
      if (!bytes) co_return std::nullopt;
      auto record = state::decodeNamespaceRegistration(*bytes);
      requireStorage(record && record->namespaceId == id, "invalid namespace registration");
      co_return record;
    }

    kj::Promise<bool> deleted(std::string id) override {
      auto bytes = co_await get(id, true);
      if (!bytes) co_return false;
      auto mark = state::decodeNamespaceDeletion(*bytes);
      requireStorage(mark && mark->namespaceId == id, "invalid namespace deletion mark");
      co_return true;
    }

  private:
    Objects& objects;
    kj::Promise<std::optional<std::string>> get(const std::string& id, bool deleted) {
      auto response = co_await objects.get(state::key(state::NamespaceKey{id, deleted}));
      if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
      requireStorage(response.status == 200, "namespace record read failed");
      co_return std::move(response.bytes);
    }
  };

  Objects& objects;
  const kj::MonotonicClock& clock;
  BucketReader<Objects> reader;
  state::BucketClaimDirectory<Objects> claims;
  Records records;
  state::NamespaceReader* checked = nullptr;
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
