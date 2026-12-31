#pragma once

#include "../outbound-policy.h"
#include "../root-objects.h"
#include "package-assets.h"
#include "code-package.h"
#include "state/manifest.h"
#include "tenancy.h"

#include <kj/debug.h>
#include <algorithm>

namespace coworkerd::catalog {

class WorkerSource;

struct PolicyTarget {
  std::shared_ptr<const WorkerSource> source;
  SharedVersionPins pins;
};

struct BoundTarget {
  std::shared_ptr<const VersionDefinition> version;
  std::shared_ptr<const WorkerSource> source;
  std::shared_ptr<AssetReader> assets;
};

// A node pin hashes the whole stored package, including its format.
// The v2 loader hashes the manifest inside the package. Translate only
// at this boundary. Forwarding and bindings still use the original pin.
// Retain the exact closure through the cold load, even after eviction or
// when some of its objects came from a forwarded request.
class WorkerSource final {
public:
  WorkerSource(std::shared_ptr<const RuntimeClosure> closure, const VersionPin& selected,
      std::shared_ptr<const RuntimeClosure> policy = {})
      : closure(std::move(closure)), policy(std::move(policy)), loader(selected) {
    KJ_REQUIRE(this->closure != nullptr, "missing Worker closure");
    auto bound = this->closure->workers.find(selected.workerId);
    KJ_REQUIRE(bound != this->closure->workers.end() && bound->second.pin == selected,
        "unbound Worker source");
    const auto& version = this->closure->definition(selected.workerId);
    KJ_REQUIRE(versionPin(version) == selected && !version.mainModule.empty(), "invalid Worker entry");
    state::CodeKey key{tenant()->manifest.tenantId, state::CodeKey::PACKAGE, selected.contentHash};
    inlineDirectory = this->closure->directory(key);
    if (inlineDirectory) loader.contentHash = inlineDirectory->loaderHash;
    else {
      auto hash = this->closure->revision->loaderHash(key);
      KJ_REQUIRE(hash != nullptr, "missing tenant code object");
      loader.contentHash = *hash;
    }
    const auto& caller = tenant()->manifest;
    if (caller.outbound && this->policy) {
      const auto& config = *caller.outbound;
      const auto& provider = this->policy->revision->view();
      KJ_REQUIRE(provider->manifest.tenantId == tenantOf(config.worker) &&
          (provider->manifest.tenantId != caller.tenantId || provider == tenant()) &&
          this->policy->workers.contains(config.worker), "wrong policy closure");
      attachment = std::make_shared<const OutboundPolicyAttachment>(
          OutboundPolicyAttachment{config, outboundEnvironmentNames(config), caller.revision});
    }
  }

  static std::shared_ptr<const WorkerSource> take(RuntimeExecution&& execution, const VersionPin& selected) {
    std::shared_ptr<const RuntimeClosure> policy;
    if (execution.outbound) policy = std::make_shared<const RuntimeClosure>(std::move(*execution.outbound));
    return std::make_shared<const WorkerSource>(
        std::make_shared<const RuntimeClosure>(std::move(execution.source)), selected, std::move(policy));
  }

  const VersionPin& loaderPin() const { return loader; }

  // ASSETS echoes the calling invocation's loader descriptor. Its lease
  // must pin the stored package belonging to that same admitted source.
  std::optional<VersionPin> assetPin(const VersionPin& caller, const VersionPins& pins) const {
    auto stored = pins.find(loader.workerId);
    if (caller != loader || stored == pins.end() || stored->second != bound().pin) return {};
    return stored->second;
  }

  // A self export uses this Worker's loader identity. A stored service pin
  // still needs a declared edge, even if it names this Worker.
  bool matchesLoopbackPin(const VersionPin& requested) const {
    return requested == loader && requested != bound().pin;
  }

  const VersionDefinition& version() const { return closure->definition(loader.workerId); }

  // Keep the policy closure separate. It cannot supply a service pin
  // or a module for the calling Worker.
  const std::shared_ptr<const RuntimeClosure>& outbound() const { return policy; }

  const Tenant& tenant() const { return closure->revision->view(); }
  const std::shared_ptr<const OutboundPolicyAttachment>& attached() const { return attachment; }

  // The policy invocation itself has a node-owned role. An ordinary
  // Service Binding from it has no such exemption and can need a new
  // provider, even though the service version was pinned at admission.
  bool needsPolicy() const { return tenant()->manifest.outbound && !attachment; }

  std::shared_ptr<const WorkerSource> withPolicy(RuntimeClosure provider) const {
    KJ_REQUIRE(needsPolicy(), "cannot replace an admitted policy");
    return std::make_shared<const WorkerSource>(closure, bound().pin,
        std::make_shared<const RuntimeClosure>(std::move(provider)));
  }

  std::optional<PolicyTarget> policyTarget(const OutboundPolicyAttachment& selected) const {
    if (&selected != attachment.get()) return {};
    const auto& pin = policy->workers.at(selected.config.worker).pin;
    auto pins = std::make_shared<VersionPins>();
    for (const auto& [id, worker]: policy->workers) pins->emplace(id, worker.pin);
    // For a same-tenant attachment, ordinary children can reuse this
    // exact pair. Otherwise do not lend the caller's attachment to them.
    auto nested = policy->revision == closure->revision ? policy : nullptr;
    return PolicyTarget{std::make_shared<const WorkerSource>(policy, pin, std::move(nested)), std::move(pins)};
  }

  // Resolve only a direct edge, even though the lock table can contain
  // the entire call tree. ASSETS always means this Worker's own package.
  std::optional<BoundTarget> binding(const VersionPin& pin, bool assetsOnly) const {
    if (assetsOnly) {
      if (pin != bound().pin || !version().assetsBinding()) return {};
    } else {
      const auto& edges = version().bindings;
      if (std::none_of(edges.begin(), edges.end(), [&](const auto& edge) {
        return !edge.assets && edge.workerId == pin.workerId;
      })) return {};
    }
    auto it = closure->workers.find(pin.workerId);
    if (it == closure->workers.end() || it->second.pin != pin) return {};
    const auto& target = closure->definition(pin.workerId);
    if (versionPin(target) != pin || (!target.assets && (assetsOnly || !target.hasCode()))) return {};
    BoundTarget result;
    result.version = std::shared_ptr<const VersionDefinition>(closure, &target);
    if (target.assets) result.assets = std::make_shared<PackageAssets>(*closure, target);
    if (!assetsOnly && target.hasCode()) result.source = std::make_shared<const WorkerSource>(closure, pin, policy);
    return result;
  }

  const BoundWorker& bound() const { return closure->workers.at(loader.workerId); }

  std::set<std::string> secretValues() const {
    std::set<std::string> result;
    for (const auto& [name, value]: bound().secrets)
      if (!value.empty()) result.insert(value);
    return result;
  }

  std::string namespaceId(const std::string& name) const {
    const auto& workers = closure->revision->view()->manifest.workers;
    auto worker = workers.find(workerNameOf(loader.workerId));
    if (worker == workers.end()) return {};
    auto space = worker->second.namespaces.find(name);
    if (space == worker->second.namespaces.end() || space->second.status != "active") return {};
    return space->second.id;
  }

  // Both repeated load checks and an ordinary execution must use the
  // same environment and limits. A definition alone omits secret changes.
  std::string loadRevision() const {
    const auto& limits = bound().limits;
    auto dispatch = plainDispatch(std::min(limits.cpuMs, 300000u), limits.memoryMiB);
    auto revision = plainPlanFingerprint(dispatch.plan);
    KJ_REQUIRE(!revision.empty(), "missing Worker plan fingerprint");
    return std::string(revision);
  }

  // CONTROL uses the same admitted revision and exact service pins for
  // the cold-route hint, the load check and the ordinary descriptor.
  PlainPlanCache::Prepared preparedDispatch(PlainPlanCache& cache, uint32_t cpuMs, uint32_t memoryMiB) const {
    return cache.prepare(*closure, version(), cpuMs, memoryMiB);
  }
  std::shared_ptr<const DurablePlan> preparedRoot(PlainPlanCache& cache, uint32_t cpuMs, uint32_t memoryMiB) const {
    return cache.prepareRoot(*closure, version(), cpuMs, memoryMiB);
  }
  std::string loadRevision(PlainPlanCache& cache) const {
    const auto& limits = bound().limits;
    return preparedDispatch(cache, std::min(limits.cpuMs, 300000u), limits.memoryMiB)->fingerprint;
  }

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

  // What an isolate compiles, read from the disk for it alone. Invoke only
  // after matching the requesting process and generation to the execution.
  // The caller keeps this source until the answer.
  kj::Promise<std::string> sourceJson(VersionPin requested, double deadline) const {
    KJ_REQUIRE(requested == loader, "Worker loader pin mismatch");
    auto* files = closure->revision->view()->files;
    KJ_REQUIRE(files != nullptr, "missing file cache");
    const state::CodeKey key{tenant()->manifest.tenantId, state::CodeKey::PACKAGE, bound().pin.contentHash};
    auto directory = inlineDirectory;
    if (directory) {
      // The sender can supply a private package. Check the exact object
      // against its stored pin again at the loader boundary.
      auto object = closure->content(key);
      KJ_REQUIRE(object && object->key == key && deploymentSha256(object->bytes) == key.hash,
          "missing or damaged tenant code object");
    } else {
      KJ_REQUIRE(files->packages() != nullptr, "missing package store");
      directory = co_await files->packages()->directory(key, deadline, StoredFiles::Use::CODE);
      KJ_REQUIRE(directory != nullptr && directory->loaderHash == loader.contentHash, "wrong package");
    }
    std::map<std::string, uint64_t> wanted;
    for (const auto& module: directory->modules) wanted.emplace(module.sha256, module.bytes);
    std::map<std::string, kj::Promise<AssetRead>> reads;
    for (const auto& [hash, size]: wanted)
      reads.emplace(hash, files->read({tenant()->manifest.tenantId, hash, size}, StoredFiles::Use::CODE, deadline));
    std::map<std::string, std::string> bytes;
    for (auto& [hash, read]: reads) {
      auto module = co_await read;
      KJ_REQUIRE(module.reason.empty(), "unavailable Worker module", module.reason.c_str());
      bytes.emplace(hash, std::move(module.bytes));
    }
    const auto manifest = directory->manifest();
    using json::quote;
    co_return "{\"workerId\":" + quote(loader.workerId) + ",\"versionId\":" + quote(loader.versionId) +
        ",\"contentHash\":" + quote(loader.contentHash) + ",\"source\":" +
        quote(packageSource(manifest, bytes)) + '}';
  }

private:
  std::shared_ptr<const RuntimeClosure> closure, policy;
  std::shared_ptr<const OutboundPolicyAttachment> attachment;
  VersionPin loader;
  SharedDirectory inlineDirectory;
};

// CONTROL holds residency until placement completes. The execution
// lease can keep the selected bytes independently for a late cold load.
struct ReceivedWorker {
  std::shared_ptr<const WorkerSource> source;
  std::unique_ptr<PendingPlacement> placement;
};

}  // namespace coworkerd::catalog
