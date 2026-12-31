#pragma once

#include <kj/async-io.h>
#include <kj/compat/http.h>

#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>

#include "asset-reader.h"
#include "config.h"
#include "deployment.h"
#include "ingress-routing.h"
#include "object-store.h"

// The launcher constructs a file deployment here or a tenant-scoped
// catalog::NodeDeployment after checking its bucket and node identity.
namespace coworkerd {

class DesiredState: public AssetReader {
public:
  virtual ~DesiredState() noexcept(false) = default;
  virtual kj::Promise<void> start() = 0;
  virtual kj::Promise<void> run() = 0;
  virtual kj::Promise<void> watchPackageOwner() = 0;
  virtual void reload() = 0;
  virtual std::optional<ObjectResponse> startupRootFormat() const { return std::nullopt; }
  // The current revision's view. Callers use it synchronously; apply replaces
  // Worker entries in place between event-loop turns.
  virtual const DeploymentState& state() const = 0;
  // Every forwarding loop keeps its own reader. Routing is available after
  // start(), and a reader needs only the published immutable view.
  IngressRoutingPublication::Reader ingressRoutingReader() const { return IngressRoutingPublication::Reader(routing); }
  const IngressRoutingPublication& ingressRoutingPublication() const { return routing; }
  virtual std::shared_ptr<const VersionDefinition> find(
      const VersionPin& pin, std::string& reason) const = 0;
  virtual std::shared_ptr<const VersionDefinition> exact(
      const std::string& label, const std::string& hash = {}) const = 0;
  virtual std::shared_ptr<const VersionDefinition> byHash(const std::string& hash) const = 0;
  virtual kj::Promise<std::shared_ptr<const VersionDefinition>> resolve(
      VersionPin pin, double remainingMs, std::string& reason) = 0;
  // True only when ensureCode() would succeed without fetching any bytes.
  virtual bool hasResidentCode(const VersionDefinition&) const { return false; }
  virtual kj::Promise<std::string> ensureCode(const VersionDefinition& version, double remainingMs) = 0;
  virtual kj::Promise<std::string> source(const VersionDefinition& version) = 0;
  virtual std::string bundlesJson() const = 0;
  // Full status (`full`) or the deployment summary without per-Worker maps.
  virtual std::string json(bool full = true) const = 0;
  virtual bool watchConnected() const { return true; }
  // File deployments notify after a successful reload. The catalog publishes per-tenant changes.
  virtual void onApplied(std::function<void()>) = 0;
  virtual const DesiredStateConfig& config() const = 0;
  // File deployments already hold their input. The catalog trial reads
  // the selected tenant at its specific revision.
  virtual kj::Promise<void> refresh() { return kj::READY_NOW; }

protected:
  void publishIngressRouting(const DeploymentState& deployment) {
    routing.publish(IngressRoutingView(deployment, nullptr));
  }

private:
  IngressRoutingPublication routing;
};

kj::Own<DesiredState> newFileDesiredState(const DesiredStateConfig& config,
    const std::filesystem::path& manifest, bool disposableDurableNamespaces = false);

}  // namespace coworkerd
