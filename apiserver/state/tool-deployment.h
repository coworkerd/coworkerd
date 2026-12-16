#pragma once

#include "../deployment-limits.h"
#include "deployment-input.h"
#include "worker-namespaces.h"

#include <algorithm>
#include <set>

namespace coworkerd::control {

// One unpacked manifest is immutable across attempts. Both the trial and
// the activation must use the stored directory and definition digests.
class ToolDeployment {
public:
  enum Mode { APPLY, UPSERT };

  ToolDeployment(std::string id, Mode mode, DeploymentInput desired, const DeploymentCode& files)
      : tenant(std::move(id)), mode(mode), input(std::move(desired)) {
    KJ_REQUIRE(!input.versions.empty(), "expected at least one Worker version");
    for (auto& [key, source]: input.versions) {
      KJ_REQUIRE(source != nullptr && source->key() == key, "invalid deployment version");
      auto& version = versions.emplace_back(DeploymentVersion::prepare(tenant,
          workerNameOf(source->workerId), source->versionId, *source, files));
      auto active = input.active.find(source->workerId);
      if (active != input.active.end() && active->second.versionId == source->versionId) {
        KJ_REQUIRE(active->second == versionPin(*source), "wrong deployment pointer");
        active->second = version.pin();
        submitted.insert(workerNameOf(source->workerId));
      }
      source = std::make_shared<const VersionDefinition>(version.definition());
    }
    KJ_REQUIRE(submitted.size() == input.active.size(), "missing active version");
    for (const auto& [id, limits]: input.limits) {
      KJ_REQUIRE(input.active.contains(id), "limits require an active version");
    }
    KJ_REQUIRE(mode != APPLY || !input.routes.empty(), "at least one route is required");
    for (const auto& route: input.routes) {
      KJ_REQUIRE(input.active.contains(route.workerId), "route requires an activated Worker");
      routes[route.workerId].push_back({route.host, route.pathPrefix});
    }
    for (auto& [id, list]: routes) std::ranges::sort(list);
  }

  const DeploymentInput& desired() const { return input; }
  const std::set<std::string>& targets() const { return submitted; }

  Revision propose(const state::Manifest& base) const {
    KJ_REQUIRE(base.tenantId == tenant, "deployment for another tenant");
    Revision edit{base};
    for (const auto& version: versions) {
      if (auto problem = version.appendTo(edit, {})) failConflict(problem->reason);
    }
    // Modules and whole packages can be shared by several versions.
    std::set<std::pair<state::CodeKey::Kind, std::string>> seen;
    std::erase_if(edit.content, [&](const auto& object) {
      return !seen.emplace(object.key.kind, object.key.hash).second;
    });
    auto& next = edit.manifest;
    for (const auto& version: versions) {
      const auto& source = version.definition();
      auto& entry = next.workers.at(workerNameOf(source.workerId)).versions.at(source.versionId);
      if (entry.uploadedRevision == base.revision + 1) {
        if (auto problem = workerNamespaces(edit, source, false)) failConflict(problem->reason);
      }
    }
    if (mode == APPLY) {
      for (auto& [name, worker]: next.workers) {
        if (submitted.contains(name)) continue;
        worker.active.reset();
        worker.routes.clear();
      }
    }
    for (const auto& [id, pin]: input.active) {
      auto limits = input.limits.find(id);
      auto reason = activateWorker(next, pin, limits == input.limits.end() ?
          std::nullopt : std::optional(limits->second));
      if (!reason.empty()) failConflict(reason);
      const auto& source = *input.versions.at(id + "@" + pin.versionId);
      if (auto problem = workerNamespaces(edit, source, true)) failConflict(problem->reason);
      auto& worker = next.workers.at(workerNameOf(id));
      if (auto list = routes.find(id); list != routes.end()) worker.routes = list->second;
      else worker.routes.clear();
    }
    return edit;
  }

private:
  std::string tenant;
  Mode mode;
  DeploymentInput input;
  std::vector<DeploymentVersion> versions;
  std::set<std::string> submitted;
  std::map<std::string, std::vector<ManifestRoute>> routes;
};

}  // namespace coworkerd::control
