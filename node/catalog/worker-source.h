#pragma once

#include "../root-objects.h"
#include "runtime-consumers.h"
#include "code-package.h"
#include "state/manifest.h"

#include <kj/debug.h>

namespace coworkerd::catalog {

// A node pin hashes the whole stored package, including its format.
// The v2 loader hashes the manifest inside the package. Translate only
// at this boundary. Forwarding and bindings still use the original pin.
// Retain the exact closure through the cold load, even after eviction or
// when some of its objects came from a forwarded request.
class WorkerSource final {
public:
  WorkerSource(std::shared_ptr<const RuntimeClosure> closure, const VersionPin& selected)
      : closure(std::move(closure)), loader(selected) {
    KJ_REQUIRE(this->closure != nullptr, "missing Worker closure");
    auto bound = this->closure->workers.find(selected.workerId);
    KJ_REQUIRE(bound != this->closure->workers.end() && bound->second.pin == selected,
        "unbound Worker source");
    const auto& version = this->closure->definition(selected.workerId);
    KJ_REQUIRE(versionPin(version) == selected && !version.mainModule.empty(), "invalid Worker entry");
    auto contents = state::readDirectory(object(state::CodeKey::PACKAGE, selected.contentHash));
    manifest = packageJson(contents);
    loader.contentHash = deploymentSha256(manifest);
    modules = std::move(contents.modules);
  }

  const VersionPin& loaderPin() const { return loader; }

  const VersionDefinition& version() const { return closure->definition(loader.workerId); }

  RootDispatch plainDispatch(uint32_t cpuMs, uint32_t memoryMiB) const {
    VersionPins pins;
    for (const auto& binding: version().bindings) {
      if (binding.assets) continue;
      const auto it = closure->workers.find(binding.workerId);
      KJ_REQUIRE(it != closure->workers.end() && it->second.pin.workerId == binding.workerId,
          "missing service pin");
      pins.emplace(binding.workerId, it->second.pin);
    }
    return preparePlainDispatch(closure->revision->view()->manifest, version(), pins, cpuMs, memoryMiB);
  }

  std::optional<RootDispatch> rootDispatch(uint32_t cpuMs, uint32_t memoryMiB,
      const std::string& namespaceId, const std::string& objectId, uint64_t dataEpoch,
      uint64_t alarmAtUnixMs, uint32_t alarmFacetId) const {
    return prepareRootDispatch(closure->revision->view()->manifest, version(), cpuMs, memoryMiB,
        namespaceId, objectId, dataEpoch, alarmAtUnixMs, alarmFacetId);
  }

  // Invoke only after matching the requesting process and generation to
  // the execution. Keep module encoding off the warm dispatch path.
  std::string sourceJson(const VersionPin& requested) const {
    KJ_REQUIRE(requested == loader, "Worker loader pin mismatch");
    std::map<std::string, std::string> bytes;
    for (const auto& module: modules) {
      const auto& leaf = object(state::CodeKey::MODULE, module.sha256);
      KJ_REQUIRE(leaf.bytes.size() == module.bytes && state::verifyContent(leaf), "invalid Worker module");
      bytes.try_emplace(module.sha256, leaf.bytes);
    }
    using json::quote;
    return "{\"workerId\":" + quote(loader.workerId) + ",\"versionId\":" + quote(loader.versionId) +
        ",\"contentHash\":" + quote(loader.contentHash) + ",\"source\":" +
        quote(packageSource(manifest, bytes)) + '}';
  }

private:
  std::shared_ptr<const RuntimeClosure> closure;
  VersionPin loader;
  std::string manifest;
  CodePackage modules;

  const state::CodeObject& object(state::CodeKey::Kind kind, const std::string& hash) const {
    state::CodeKey key{closure->revision->view()->manifest.tenantId, kind, hash};
    const auto* found = closure->content(key);
    KJ_REQUIRE(found && found->key == key, "missing tenant code object");
    return *found;
  }
};

}  // namespace coworkerd::catalog
