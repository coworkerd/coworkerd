#pragma once

#include "../asset-reader.h"
#include "bucket-reader.h"
#include "manifest-recovery.h"
#include "namespace-owner.h"
#include "routed-source.h"
#include "runtime-consumers.h"
#include "state/bucket-claim-directory.h"
#include "state/node-registration.h"

#include <kj/time.h>
#include <map>
#include <set>

namespace coworkerd::catalog {

// Only the eager default load borrows this state, on its own event loop.
struct CatalogStartup {
  kj::TimePoint lastProgress;
  uint64_t objectsRead = 0;
  uint64_t metadataReads = 0;
};

// What a view verifies before publication: the active definitions and
// their directories. The control plane's graph names every stored version and file,
// for they must stay in the bucket.
class LoadedContentGraph final: public state::ContentGraph {
public:
  std::vector<state::CodeKey> references(const state::Manifest& manifest) const override {
    std::set<std::string> active;
    for (const auto& [name, worker]: manifest.workers) if (worker.active) active.insert(worker.active->definitionHash);
    std::vector<state::CodeKey> result;
    for (const auto& hash: active) result.push_back({manifest.tenantId, state::CodeKey::DEFINITION, hash});
    return result;
  }
  std::vector<state::CodeKey> references(const state::CodeObject& object) const override {
    return object.key.kind == state::CodeKey::DEFINITION ? stored.references(object) : std::vector<state::CodeKey>();
  }

private:
  state::ManifestContentGraph stored;
};

// Construct the source, then the catalog, then the namespace binding.
// Drain calls before destroying them in reverse order on this event loop.
template <typename Objects>
class BucketSource: public RoutedSource {
public:
  BucketSource(std::string defaultHost, Objects& objects, uint64_t readBudget,
      const kj::MonotonicClock& clock = kj::systemPreciseMonotonicClock(), StoredFiles* storedFiles = nullptr)
      : RoutedSource(std::move(defaultHost)), objects(objects), clock(clock), readBudget(readBudget),
        storedFiles(storedFiles), metadata{objects, clock}, reader(metadata, readBudget), claims(metadata), records(metadata) {}
  KJ_DISALLOW_COPY_AND_MOVE(BucketSource);

  uint64_t manifestReadBudget() const { return readBudget; }
  const state::ContentGraph& contentGraph() const { return graph; }
  StoredFiles* files() const final { return storedFiles; }
  void trackStartup(CatalogStartup* progress) { metadata.startup = progress; }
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

  void useRecovery(ManifestRecovery& disk) { recovery = &disk; }

  kj::Promise<std::optional<state::Manifest>> cold(std::string id) final {
    if (recovery) {
      auto hit = co_await recovery->read(id, readBudget);
      if (hit) co_return std::move(hit);
    }
    co_return co_await read(std::move(id));
  }

  kj::Promise<std::optional<state::Manifest>> read(std::string id) final {
    auto before = recovery ? recovery->ticket() : 0;
    std::string bytes;
    if (!before) co_return co_await reader.read(std::move(id));
    std::optional<state::Manifest> manifest;
    std::optional<kj::Exception> oversized;
    try {
      manifest = co_await reader.read(id, &bytes);
    } catch (const kj::Exception& error) {
      if (error.getDetail(CatalogSource::OVERSIZED_HEAD_DETAIL) == kj::none) throw;
      oversized.emplace(error.clone());
    }
    if (manifest && manifest->status == "active") {
      co_await recovery->store(before, *manifest, std::move(bytes));
    } else {
      co_await recovery->forget(id);
      if (oversized) kj::throwFatalException(kj::mv(*oversized));
    }
    co_return std::move(manifest);
  }

  // Fetch only the missing part of this call's binding tree. The table
  // can include callers and siblings that this receiver will never run.
  // A manifest hit needs no I/O but its bindings can still be missing.
  kj::Promise<state::ReadContent> prefetch(Revision index, std::string worker, SharedVersionPins pins,
      std::function<bool()> available) {
    const auto& manifest = index->view()->manifest;
    const auto& tenant = manifest.tenantId;
    RuntimeClosure staged{index, {}, {}, {}, {}};
    auto get = [&](state::CodeKey name) -> kj::Promise<const state::CodeObject*> {
      if (auto known = staged.content(name)) co_return known;
      auto bytes = co_await readObject(name);
      KJ_REQUIRE(available() && bytes.has_value(), "pinned content unavailable");
      const auto id = std::pair{name.kind, name.hash};
      co_return &staged.fetched.emplace(id, state::CodeObject{std::move(name), std::move(*bytes)}).first->second;
    };

    KJ_REQUIRE(pins != nullptr && pins->size() <= MAX_DEPLOYMENT_CLOSURE, "invalid lock table");
    std::vector<std::string> pending{std::move(worker)};
    std::set<std::string> visited, packages;
    while (!pending.empty()) {
      auto id = std::move(pending.back());
      pending.pop_back();
      if (!visited.insert(id).second) continue;
      auto found = pins->find(id);
      KJ_REQUIRE(tenantOf(id) == tenant && found != pins->end() && found->second.workerId == id,
          "incomplete forwarded closure");
      const auto& pin = found->second;
      auto name = workerNameOf(id);
      auto version = index->version(name, pin.versionId);
      std::optional<VersionDefinition> fetched;
      if (!version) {
        if (auto w = manifest.workers.find(name); w != manifest.workers.end()) {
          auto label = w->second.versions.find(pin.versionId);
          KJ_REQUIRE(label == w->second.versions.end() || label->second.definitionHash == pin.definitionHash,
              "inconsistent version label");
        }
        auto object = co_await get({tenant, state::CodeKey::DEFINITION, pin.definitionHash});
        fetched = state::readDefinition(*object);
        version = &*fetched;
      }
      KJ_REQUIRE(versionPin(*version) == pin, "inconsistent pinned definition");
      if (fetched && packages.insert(pin.contentHash).second) {
        co_await get({tenant, state::CodeKey::PACKAGE, pin.contentHash});
      }
      for (const auto& binding: version->bindings)
        if (!binding.assets) pending.push_back(binding.workerId);
    }

    // bindRuntime revalidates every requested object and takes ownership
    // once. Neither the tenant index nor another request sees these bytes.
    co_return state::ReadContent([tenant, objects = std::move(staged.fetched)](
        const state::CodeKey& name) mutable -> std::optional<state::CodeObject> {
      if (name.tenantId != tenant) return {};
      auto item = objects.extract(std::pair{name.kind, name.hash});
      if (item.empty()) return {};
      return std::move(item.mapped());
    });
  }

  bool matchesDefinition(const state::Manifest& manifest, const state::CodeObject& object) const final {
    return state::matchesDefinition(manifest, object);
  }

  kj::Promise<std::vector<state::CodeObject>> content(const state::Manifest& manifest) final {
    return inventory(manifest, {}, {});
  }

  kj::Promise<std::vector<state::CodeObject>> contentAfter(const state::Manifest& next, const LoadedTenant& old) final {
    std::map<std::pair<state::CodeKey::Kind, std::string_view>, const state::CodeObject*> index;
    for (const auto& object: *old.content)
      index.emplace(std::pair{object.key.kind, std::string_view(object.key.hash)}, &object);
    std::vector<state::CodeKey> replaced;
    for (const auto& [name, worker]: old.manifest.workers) {
      auto now = next.workers.find(name);
      if (!worker.active || now == next.workers.end()) continue;
      auto label = now->second.versions.find(worker.active->versionId);
      const auto& hash = worker.active->definitionHash;
      if (label != now->second.versions.end() && label->second.definitionHash == hash)
        replaced.push_back({next.tenantId, state::CodeKey::DEFINITION, hash});
    }
    co_return co_await inventory(next, {}, {}, nullptr, [&](const state::CodeKey& key) {
      auto it = index.find({key.kind, key.hash});
      return it == index.end() || it->second->key != key ? nullptr : it->second;
    }, std::move(replaced));
  }

  // Keep only what synchronous binding needs. Multiple Workers can
  // share the same directory. An unrelated edit can reuse its loader hash.
  kj::Promise<void> prepareContent(LoadedTenant& next, const LoadedTenant* old) final {
    if (!storedFiles || next.content->empty()) co_return;
    const bool compact = storedFiles->packages() != nullptr;
    std::set<std::string> before;
    if (old) {
      for (const auto& object: *old->content)
        if (object.key.kind == state::CodeKey::PACKAGE) before.insert(object.key.hash);
    }
    std::map<std::string, uint64_t> modules;
    LoadedTenant::Packages packages;
    std::vector<state::CodeObject> definitions;
    for (const auto& object: *next.content) {
      const auto& hash = object.key.hash;
      if (object.key.kind != state::CodeKey::PACKAGE) {
        if (compact) definitions.push_back(object);
        continue;
      }
      if (old && old->packages && old->packages->contains(hash)) {
        packages.emplace(hash, old->packages->at(hash));
        continue;
      }
      const bool fetch = old && !before.contains(hash);
      if (!fetch && !compact) continue;
      auto directory = state::readDirectory(object);
      if (compact) packages.emplace(hash, deploymentSha256(packageJson(directory)));
      if (fetch) for (const auto& module: directory.modules) modules.emplace(module.sha256, module.bytes);
    }
    if (compact) {
      next.content = std::make_shared<const std::vector<state::CodeObject>>(std::move(definitions));
      next.packages = std::make_shared<const LoadedTenant::Packages>(std::move(packages));
    }
    kj::Vector<kj::Promise<std::string>> files;
    const auto deadline = monotonicTimeMs() + 30000;
    for (const auto& [hash, bytes]: modules) files.add(storedFiles->ensure({next.manifest.tenantId, hash, bytes}, deadline));
    for (auto& file: files) {
      auto reason = co_await file;
      requireStorage(reason.empty(), "cannot fetch the code of a new version: " + reason);
    }
  }

  // A writer's edit still bears the base revision and computation. New
  // versions and namespaces already name the revision that would commit.
  // Check that prospective shape before following any uploaded references.
  kj::Promise<Tenant> trialView(Revision base, state::Manifest edit, const VersionPin& target,
      std::function<bool()> current) {
    const auto& old = base->view()->manifest;
    KJ_REQUIRE(edit.status == "active" && edit.tenantId == old.tenantId &&
        edit.revision == old.revision && edit.computation == old.computation &&
        edit.outbound == old.outbound && edit.revision < state::MAX_COUNTER, "invalid trial base");
    ++edit.revision;
    KJ_REQUIRE(std::holds_alternative<std::string>(state::tryEncodeManifest(edit, {readBudget})),
        "invalid trial edit");
    auto objects = co_await inventory(edit, std::move(base), std::move(current), &target);
    // A trial always has an active definition. An empty inventory means
    // that verified definition contradicts the request's package hash.
    if (objects.empty()) co_return nullptr;
    --edit.revision;
    co_return std::make_shared<const LoadedTenant>(LoadedTenant{std::move(edit), {},
        std::make_shared<const std::vector<state::CodeObject>>(std::move(objects)), storedFiles});
  }

private:
  kj::Promise<std::vector<state::CodeObject>> inventory(const state::Manifest& manifest,
      Revision base, std::function<bool()> current, const VersionPin* target = nullptr,
      std::function<const state::CodeObject*(const state::CodeKey&)> known = {}, std::vector<state::CodeKey> more = {}) {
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

    // A trial can reuse verified bytes from this exact tenant. It has
    // no publication step, so reject omissions and corruption here.
    auto read = [&](const state::CodeKey& key) -> kj::Promise<bool> {
      if (!base) {
        auto object = known ? known(key) : nullptr;
        if (!object) return append(result, key);
        result.push_back(*object);
        return true;
      }
      KJ_REQUIRE(current(), "trial superseded");
      if (auto object = base->content(key)) {
        result.push_back(*object);
        return true;
      }
      return append(result, key).then([&](bool found) {
        KJ_REQUIRE(current() && found && state::verifyContent(result.back()), "invalid trial content");
        return true;
      });
    };

    // Keep the exact bytes of a corrupt object for the catalog to reject
    // and withdraw affected views. Never follow references from it. Only
    // confirmed absence may omit an object from the returned inventory.
    auto roots = graph.references(manifest);
    for (auto& root: more) if (std::ranges::find(roots, root) == roots.end()) roots.push_back(std::move(root));
    for (auto& root: roots) {
      if (!(co_await read(root))) continue;
      if (!matchesDefinition(manifest, result.back())) {
        KJ_REQUIRE(!base, "wrong trial definition");
        continue;
      }
      auto version = state::readDefinition(result.back());
      if (target && root.hash == target->definitionHash && versionPin(version) != *target)
        co_return std::vector<state::CodeObject>();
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
      if (!(co_await read(name))) continue;
      // Return a digest mismatch for complete() to diagnose. readDirectory
      // performs full validation, including the directory shape, once.
      if (deploymentSha256(result.back().bytes) != hash) continue;
      auto directory = state::readDirectory(result.back());
      requireStorage(use.assets == !directory.assets.empty(), "tenant asset directory mismatch");
      for (const auto& entry: directory.modules) {
        leaf(entry);
        if (entry.type == "esm" || entry.type == "cjs") use.mains.erase(entry.name);
      }
      requireStorage(use.mains.empty(), "missing tenant entry module");
      for (const auto& entry: directory.assets) leaf(entry);
    }

    co_return result;
  }

public:
  // LOG also reads these exact keys when retiring a local size account.
  template <typename Reader>
  class NamespaceRecords final: public state::NamespaceReader {
  public:
    explicit NamespaceRecords(Reader& objects): objects(objects) {}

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
    Reader& objects;
    kj::Promise<std::optional<std::string>> get(const std::string& id, bool deleted) {
      auto response = co_await objects.get(state::key(state::NamespaceKey{id, deleted}));
      if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
      if (response.status != 200) failStorage("namespace record read failed", response.status);
      co_return std::move(response.bytes);
    }
  };
  using Records = NamespaceRecords<Objects>;

private:
  // The manifest, hostname and namespace readers can each do many reads
  // before returning. Observe individual replies, including negative
  // deletion checks. Leave their validation and pagination unchanged.
  struct MetadataReads {
    Objects& objects;
    const kj::MonotonicClock& clock;
    CatalogStartup* startup = nullptr;

    template <typename T>
    kj::Promise<T> observe(kj::Promise<T> read) {
      if (!startup) return read;
      return read.then([this](T value) {
        if (!startup) return value;
        startup->lastProgress = clock.now();
        ++startup->metadataReads;
        return value;
      });
    }

    auto get(std::string name) { return observe(objects.get(std::move(name))); }
    auto headObject(std::string name) { return observe(objects.headObject(std::move(name))); }
    auto getRange(std::string name, uint64_t offset, uint64_t size, std::string etag) {
      return observe(objects.getRange(std::move(name), offset, size, std::move(etag)));
    }
    auto listPage(std::string prefix, uint32_t limit, std::string token, std::string delimiter, std::string after) {
      return observe(objects.listPage(std::move(prefix), limit, std::move(token),
          std::move(delimiter), std::move(after)));
    }
  };

  Objects& objects;
  ManifestRecovery* recovery = nullptr;
  const kj::MonotonicClock& clock;
  const uint64_t readBudget;
  StoredFiles* const storedFiles;
  MetadataReads metadata;
  BucketReader<MetadataReads> reader;
  state::BucketClaimDirectory<MetadataReads> claims;
  NamespaceRecords<MetadataReads> records;
  state::NamespaceReader* checked = nullptr;
  LoadedContentGraph graph;

  kj::Promise<std::optional<std::string>> readObject(state::CodeKey name) {
    if (storedFiles && storedFiles->packages()) co_return co_await storedFiles->packages()->metadata(std::move(name));
    auto response = co_await objects.get(state::key(name));
    if (response.status == 404 && objectErrorCode(response.bytes) == "NoSuchKey") co_return std::nullopt;
    if (response.status != 200) failStorage("tenant content read failed", response.status);
    co_return std::move(response.bytes);
  }

  kj::Promise<bool> append(std::vector<state::CodeObject>& result, state::CodeKey name) {
    auto bytes = co_await readObject(name);
    if (!bytes) co_return false;
    result.push_back({std::move(name), std::move(*bytes)});
    if (auto* startup = metadata.startup) {
      startup->lastProgress = clock.now();
      ++startup->objectsRead;
    }
    co_return true;
  }
};

}  // namespace coworkerd::catalog
