#pragma once

#include "../desired-state.h"
#include "http-ingress.h"

#include <iostream>

namespace coworkerd::catalog {

// The object-store node has no global deployment snapshot. ServerCore and
// the forwarding loops still borrow the file backend's interfaces. Keep
// those views empty and incapable of opening a package, even on a miss.
template <typename Objects>
class NodeDeployment final: public DesiredState {
  using Live = LiveCatalog<Objects>;

public:
  NodeDeployment(NodeBinding<Objects>& node, DesiredStateConfig config, kj::Timer& timer,
      CatalogLimits limits, std::string defaultHost, data::NamespaceRevocations& revoked,
      DeploymentInvalidation& cache, LoadAdmission ledger,
      typename Live::Updates updates, ConsoleQuotas quotas, StoredFiles* files = nullptr)
      : node(node), settings(checkedConfig(node, std::move(config))), timer(timer),
        limits(limits), defaultHost(std::move(defaultHost)), revoked(revoked), cache(cache), ledger(ledger),
        updates(std::move(updates)), quotas(std::move(quotas)), files(files),
        key(SecretsKey::load(settings.secretsKeyFile)) {}
  KJ_DISALLOW_COPY_AND_MOVE(NodeDeployment);

  kj::Promise<void> start() override {
    KJ_REQUIRE(!starting, "catalog startup already attempted");
    starting = true;
    // Default is the only eager tenant. Use the same clock for every
    // deadline, miss window and recheck, including the first load.
    CatalogStartup progress{timer.now()};
    auto opened = co_await Live::open(node, state::ManifestLimits{}.encodedBytes, limits, defaultHost,
        revoked, cache, ledger, std::move(updates), std::move(quotas), timer, &progress, files,
        {settings.cache.directory, settings.manifestCacheMaxBytes, &timer,
            std::min<uint32_t>(2000, settings.startupTimeoutMs / 2)})
        .exclusiveJoin(watchStartup(progress));
    node.checked();
    live = kj::mv(opened);
  }

  Live& catalog() {
    KJ_REQUIRE(live.get(), "catalog not started");
    return *live;
  }

  HttpIngress<Objects> ingress(WorkerLimits limits, AssetStats& stats, const kj::HttpHeaderTable& table) {
    return HttpIngress<Objects>(catalog(), limits,
        [this](const auto& id, const auto& sealed) { return state::open({&key, 1}, id, sealed); },
        stats, timer, table);
  }

  // Object-store membership supplies the initial view synchronously.
  // Observe every subsequent publication before the log can coalesce it.
  // Destroy the subscription before the log, membership or this object.
  [[nodiscard]] auto follow(Membership& membership, std::function<void(const MembershipView&)> publish) {
    const auto& view = membership.view();
    KJ_REQUIRE(!following && view.backend == "objectStore" && !view.stopping && !view.identityTaken &&
        bool(publish), "invalid catalog membership");
    auto& current = catalog();
    auto self = node.member().memberId;
    auto disconnect = kj::defer([this, &membership, &current] {
      membership.onMembers({});
      current.forgetMembers();
      following = false;
    });
    membership.onMembers([this, &current, &membership, self = std::move(self), publish = std::move(publish)] {
      following = true;
      const auto& next = membership.view();
      current.observeMembers(self, next);
      publish(next);
    });
    KJ_REQUIRE(following, "membership did not supply the initial view");
    return disconnect;
  }

  kj::Promise<void> run() override { return run(kj::NEVER_DONE); }
  kj::Promise<void> run(kj::Promise<void> released) {
    // Process up to one ordinary page of changes across all writers. A larger
    // backlog continues from the processed cursor on later polls.
    return catalog().run(timer, settings.pollIntervalMs, 1000, kj::mv(released));
  }
  bool watchConnected() const override { return live.get() && live->watchConnected(); }
  kj::Promise<void> watchPackageOwner() override { return files ? files->watch() : kj::NEVER_DONE; }
  const DesiredStateConfig& config() const override { return settings; }
  const DeploymentState& state() const override { return empty; }
  std::string bundlesJson() const override { return files ? "{\"files\":" + files->json() + "}" : "{}"; }
  std::string json(bool full = true) const override {
    KJ_REQUIRE(live.get(), "catalog not started");
    return "{\"backend\":\"objectStore\",\"coverage\":\"loaded\"," + live->statusFields(full) + "}";
  }

  void onApplied(std::function<void()> callback) override {
    KJ_REQUIRE(!callback, "catalog changes use the runtime update queue");
  }
  void reload() override { KJ_FAIL_REQUIRE("reload requires a file deployment"); }
  kj::Promise<void> refresh() override { KJ_FAIL_REQUIRE("catalog trial requires a tenant revision"); }
  std::shared_ptr<const VersionDefinition> find(const VersionPin&, std::string& reason) const override {
    reason = UNAVAILABLE;
    return {};
  }
  std::shared_ptr<const VersionDefinition> exact(const std::string&, const std::string&) const override {
    KJ_FAIL_REQUIRE(UNAVAILABLE);
  }
  std::shared_ptr<const VersionDefinition> byHash(const std::string&) const override { return {}; }
  kj::Promise<std::shared_ptr<const VersionDefinition>> resolve(
      VersionPin pin, double, std::string& reason) override {
    return find(pin, reason);
  }
  kj::Promise<std::string> ensureCode(const VersionDefinition&, double) override {
    return std::string(UNAVAILABLE);
  }
  kj::Promise<std::string> source(const VersionDefinition&) override { KJ_FAIL_REQUIRE(UNAVAILABLE); }
  kj::Promise<AssetIndexRead> readAssetIndex(std::string, double) override {
    return AssetIndexRead{{}, UNAVAILABLE};
  }
  kj::Promise<AssetRead> readAssetBytes(std::string, double) override {
    return AssetRead{{}, UNAVAILABLE};
  }

private:
  kj::Promise<kj::Own<Live>> watchStartup(const CatalogStartup& progress) {
    auto timeout = settings.startupTimeoutMs * kj::MILLISECONDS;
    auto report = timer.now() + 5 * kj::SECONDS;
    for (;;) {
      // A completed read can move the deadline while the timer sleeps.
      // Never count an attempted read or the progress report itself.
      co_await timer.atTime(kj::min(report, progress.lastProgress + timeout));
      auto now = timer.now();
      if (now >= progress.lastProgress + timeout) {
        kj::throwFatalException(KJ_EXCEPTION(OVERLOADED,
            "timed out waiting for the default tenant catalog from object storage",
            settings.startupTimeoutMs, progress.objectsRead, progress.metadataReads));
      }
      if (now >= report) {
        std::cerr << "[server] loading default tenant: " << progress.objectsRead << " code objects read, "
                  << progress.metadataReads << " metadata reads\n";
        report = now + 5 * kj::SECONDS;
      }
    }
  }

  static DesiredStateConfig checkedConfig(NodeBinding<Objects>& node, DesiredStateConfig config) {
    node.checked();
    KJ_REQUIRE(config.backend == "objectStore" && config.pollIntervalMs &&
        config.startupTimeoutMs && config.retryMs, "invalid catalog configuration");
    return config;
  }

  static constexpr auto UNAVAILABLE = "a tenant-scoped Worker source is required";
  NodeBinding<Objects>& node;
  const DesiredStateConfig settings;
  kj::Timer& timer;
  const CatalogLimits limits;
  const std::string defaultHost;
  data::NamespaceRevocations& revoked;
  DeploymentInvalidation& cache;
  LoadAdmission ledger;
  typename Live::Updates updates;
  ConsoleQuotas quotas;
  StoredFiles* const files;
  const SecretsKey key;
  const DeploymentState empty{};
  bool starting = false, following = false;
  kj::Own<Live> live;
};

}  // namespace coworkerd::catalog
