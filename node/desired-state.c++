#include "reasons.h"
#include "desired-state.h"
#include "code-package.h"
#include "package-io.h"

#include <capnp/compat/json.h>
#include <capnp/message.h>

#include <iostream>
#include <sstream>

namespace coworkerd {
kj::Own<DesiredState> newObjectStoreDesiredState(const DesiredStateConfig&, kj::Network&, kj::Timer&);
namespace {

std::string quote(const std::string& value) {
  capnp::MallocMessageBuilder message;
  auto json = message.initRoot<capnp::JsonValue>();
  json.setString(value.c_str());
  return capnp::JsonCodec().encodeRaw(json).cStr();
}

// A file reload registers immutable package contents before publishing its
// routing view. Old pinned versions keep their content across reloads.
struct FilePackages {
  std::map<std::string, std::string> objects;
  std::map<std::string, SharedAssetIndex> indexes;

  AssetIndexRead index(const std::string& hash) {
    if (auto cached = indexes.find(hash); cached != indexes.end()) return {cached->second, {}};
    auto manifest = objects.find("packages/" + hash);
    if (manifest != objects.end()) {
      try {
        auto contents = readPackage(manifest->second);
        auto index = std::make_shared<AssetIndex>();
        for (auto& asset : contents.assets) index->byPath.emplace(asset.path, std::move(asset));
        index->bytes = contents.assetBytes;
        indexes.emplace(hash, index);
        return {std::move(index), {}};
      } catch (const kj::Exception&) {
        return {nullptr, reasons::detail(reasons::ASSETS_UNAVAILABLE, "package manifest validation failed")};
      }
    }
    return {nullptr, reasons::detail(reasons::ASSETS_UNAVAILABLE, "package manifest missing")};
  }

  AssetRead read(const std::string& hash) const {
    auto found = objects.find("modules/" + hash);
    if (found == objects.end() || deploymentSha256(found->second) != hash)
      return {{}, reasons::detail(reasons::ASSETS_UNAVAILABLE, "missing or hash mismatch")};
    return {found->second, {}};
  }
};

class FileDesiredState final: public DesiredState {
public:
  FileDesiredState(DesiredStateConfig config, std::filesystem::path manifest,
      bool disposableDurableNamespaces)
      : settings(std::move(config)), manifest(std::move(manifest)),
        disposableDurableNamespaces(disposableDurableNamespaces),
        packageIo([](kj::AsyncIoProvider&) { return FilePackages{}; }) {
    if (settings.codeDirectory.empty()) settings.codeDirectory = this->manifest.parent_path();
  }
  kj::Promise<void> start() override { reload(); return kj::READY_NOW; }
  kj::Promise<void> run() override { return kj::NEVER_DONE; }
  kj::Promise<void> watchPackageOwner() override { return packageIo.watch(); }
  void reload() override {
    auto input = readDeploymentManifest(manifest);
    // A single-machine reload stays all-or-nothing, including label immutability
    // across reloads of this process.
    for (const auto& [label, version] : input.versions) {
      auto seen = fingerprints.find(label);
      if (seen == fingerprints.end() || seen->second == version->definitionHash) continue;
      auto old = index.exact(label, seen->second);
      KJ_REQUIRE(old->contentHash == version->contentHash,
          "Worker Version is immutable; deploy changed content under a new versionId", label.c_str());
      KJ_FAIL_REQUIRE("Worker Version definition is immutable; deploy changed configuration under a new versionId",
          label.c_str());
    }
    auto next = std::make_unique<DeploymentState>(DeploymentState::fromInput(input,
        current ? current->revision() + 1 : 1, current ? current->generation() + 1 : 1));
    if (disposableDurableNamespaces) {
      // The positional fixture has no control plane. Derive stable namespace IDs for
      // its active classes so normal namespace selection can run against the scratch stack.
      std::vector<DeploymentState::Change> changes;
      for (const auto& [worker, pin] : input.active) {
        const auto& version = *input.versions.at(worker + "@" + pin.versionId);
        std::map<std::string, DurableObjectNamespace> spaces;
        for (const auto& name : version.declaredClasses) {
          spaces.emplace(name, DurableObjectNamespace{
            deploymentSha256("coworkerd-durable-test-namespace:" + worker + ":" + name),
            "active", 1,
          });
        }
        if (!spaces.empty()) {
          changes.push_back({deploymentNamespacesKey(worker), namespacesStateJson(spaces)});
        }
      }
      if (!changes.empty()) next->apply(changes, false, next->revision());
    }
    auto problem = next->firstProblem();
    KJ_REQUIRE(problem.empty(), problem.c_str());
    KJ_REQUIRE(!next->routes().empty(), "at least one route is required");
    auto code = readDeploymentCode(input, settings.codeDirectory);
    for (const auto& [label, version] : input.versions) {
      index.remember(version);
      fingerprints.emplace(label, version->definitionHash);
    }
    for (auto& [hash, source] : code.sources) sources.emplace(hash, std::move(source));
    std::erase_if(code.objects, [](const auto& item) {
      return !item.first.starts_with("packages/") && !item.first.starts_with("modules/");
    });
    if (!code.objects.empty()) {
      packageIo.update([objects = std::move(code.objects)](FilePackages& packages) mutable {
        packages.objects.merge(objects);
      });
    }
    current = std::move(next);
    publishIngressRouting(*current);
    std::cout << "[deployment] file generation=" << current->generation()
              << " definitions=" << current->definitions().size() << std::endl;
    if (appliedCallback) appliedCallback();
  }
  void onApplied(std::function<void()> callback) override { appliedCallback = std::move(callback); }
  const DeploymentState& state() const override { return *current; }
  std::shared_ptr<const VersionDefinition> find(const VersionPin& value, std::string& reason) const override {
    return index.find(value, reason);
  }
  std::shared_ptr<const VersionDefinition> exact(const std::string& label, const std::string& hash) const override {
    return index.exact(label, hash);
  }
  std::shared_ptr<const VersionDefinition> byHash(const std::string& hash) const override { return index.byHash(hash); }
  kj::Promise<std::shared_ptr<const VersionDefinition>> resolve(
      VersionPin pin, double, std::string& reason) override {
    return index.find(pin, reason);
  }
  kj::Promise<std::string> ensureCode(const VersionDefinition& version, double) override {
    return sources.contains(version.definitionHash) ? std::string() : std::string(coworkerd::reasons::detail(coworkerd::reasons::CODE_UNAVAILABLE, "missing"));
  }
  kj::Promise<std::string> source(const VersionDefinition& version) override {
    return sources.at(version.definitionHash);
  }
  std::string bundlesJson() const override { return "{\"backend\":\"file\"}"; }
  kj::Promise<AssetIndexRead> readAssetIndex(std::string hash, double) override {
    return packageIo.request<AssetIndexRead>(PackageRequest::ASSET, [hash = std::move(hash)](FilePackages& packages) { return packages.index(hash); },
        [] { return AssetIndexRead{nullptr, reasons::detail(reasons::ASSETS_UNAVAILABLE, decltype(packageIo)::CAPACITY_REASON)}; });
  }
  kj::Promise<AssetRead> readAssetBytes(std::string hash, double) override {
    return packageIo.request<AssetRead>(PackageRequest::ASSET, [hash = std::move(hash)](FilePackages& packages) { return packages.read(hash); },
        [] { return AssetRead{{}, reasons::detail(reasons::ASSETS_UNAVAILABLE, decltype(packageIo)::CAPACITY_REASON)}; });
  }
  std::string json(bool full) const override;
  const DesiredStateConfig& config() const override { return settings; }

private:
  DesiredStateConfig settings;
  std::filesystem::path manifest;
  const bool disposableDurableNamespaces;
  std::function<void()> appliedCallback;
  DefinitionIndex index;
  std::map<std::string, std::string> fingerprints;
  std::unique_ptr<DeploymentState> current;
  std::map<std::string, std::string> sources;
  PackageIo<FilePackages> packageIo;
};

std::string activeVersionsJson(const DeploymentState& state, bool details) {
  std::string out = "{";
  size_t index = 0;
  for (const auto& [id, worker] : state.workers()) {
    if (!worker.valid) continue;
    if (index++) out += ',';
    out += quote(id) + ':' + (details ? versionStatusJson(*worker.version, state.secretsStatusField(*worker.version))
        : "{\"versionId\":" + quote(worker.version->versionId) + ",\"definitionHash\":" + quote(worker.version->definitionHash) + '}');
  }
  return out + '}';
}

std::string FileDesiredState::json(bool full) const {
  std::ostringstream out;
  out << "{\"backend\":\"file\",\"revision\":\"" << current->revision()
      << "\",\"generation\":" << current->generation();
  if (full) {
    out << ",\"activeVersions\":" << activeVersionsJson(*current, false)
        << ",\"activeVersionDetails\":" << activeVersionsJson(*current, true);
  }
  out << ',' << current->statusFields(20)
      << ",\"rejectedRevisions\":0,\"lastRejectedRevision\":\"0\",\"lastRejectedReason\":\"\""
      << ",\"fullRereads\":0,\"compactions\":0,\"watchConnected\":false"
      << ",\"versionResolutionForTest\":" << quote(settings.versionResolutionForTest)
      << ",\"deploymentApplyDelayMsForTest\":" << settings.deploymentApplyDelayMsForTest << '}';
  return out.str();
}
}  // namespace

kj::Own<DesiredState> newDesiredState(const DesiredStateConfig& config, const std::filesystem::path& manifest,
    kj::Network& network, kj::Timer& timer, const kj::HttpHeaderTable& headers,
    bool disposableDurableNamespaces) {
  KJ_REQUIRE(config.backend == "file" || config.backend == "objectStore", "unknown desired state backend", config.backend.c_str());
  KJ_REQUIRE(config.versionResolutionForTest.empty() || config.versionResolutionForTest == "per-call",
      "versionResolutionForTest must be empty or per-call");
  if (config.backend == "objectStore") return newObjectStoreDesiredState(config, network, timer);
  return kj::heap<FileDesiredState>(config, manifest, disposableDurableNamespaces);
}
}  // namespace coworkerd
