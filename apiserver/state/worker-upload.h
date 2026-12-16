#pragma once

#include "deployment-input.h"
#include "log-cleaning.h"
#include "registration-response.h"
#include "tenant-trial.h"
#include "worker-namespaces.h"
#include "state/route-rule.h"

#include <kj/vector.h>

namespace coworkerd::control {

inline bool validUploadTarget(const std::string& tenant, const std::string& worker, const std::string& label) {
  return state::validTenantId(tenant) && apiName(worker) && deploymentSafeName(label) && label.size() <= 255;
}

struct UploadArchive {
  bool activate;
  kj::Vector<kj::byte> bytes;
};

// Bound the HTTP body before opening a directory. Do not carry a manifest
// through the read. Publication checks quotas again on each winning base.
template <typename Objects>
kj::Promise<std::variant<UploadArchive, ApiAnswer>> receiveUpload(BucketWriter<Objects>& writer,
    Caller caller, std::string tenant, std::string worker, std::string label, std::optional<std::string> activate,
    uint64_t maxUploadBytes, kj::AsyncInputStream& body) {
  if (!writer.servesApi() || tenant == DEFAULT_TENANT || !caller.mayAct(tenant))
    co_return ApiAnswer::error(403, "FORBIDDEN", "wrong tenant scope");
  if (!validUploadTarget(tenant, worker, label))
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid upload target");
  if (activate && *activate != "true" && *activate != "false")
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "activate=true or activate=false");
  uint64_t quota;
  try {
    auto base = co_await writer.read(tenant);
    if (!base) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "there is no tenant " + tenant);
    if (base->status != "active") co_return ApiAnswer::error(409, "CONFLICT", "tenant is closing");
    quota = base->quotas.packageBytes;
  } catch (const kj::Exception&) {
    co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "tenant state unavailable");
  }
  auto tooLarge = [&]() {
    if (quota < maxUploadBytes)
      return ApiAnswer::error(422, "QUOTA_EXCEEDED", "packageBytes: the package exceeds the tenant quota of " +
          std::to_string(quota) + " bytes");
    return ApiAnswer::error(413, "PACKAGE_TOO_LARGE", "the package exceeds control.maxUploadBytes");
  };
  auto limit = std::min(maxUploadBytes, quota);
  auto expected = body.tryGetLength();
  KJ_IF_SOME(length, expected) {
    if (length > limit) co_return tooLarge();
  }
  // Read exactly up to the limit, then probe EOF. A stream failure
  // propagates separately from a proven excess byte.
  kj::Vector<kj::byte> bytes;
  while (bytes.size() < limit && !writer.isStopped()) {
    auto at = bytes.size();
    auto size = std::min<uint64_t>(64 * 1024, limit - at);
    bytes.resize(at + size);
    auto n = co_await body.tryRead(bytes.begin() + at, size, size);
    if (n < size) {
      bytes.truncate(at + n);
      break;
    }
  }
  kj::byte extra;
  if (bytes.size() == limit && !writer.isStopped() && co_await body.tryRead(&extra, 1, 1)) co_return tooLarge();
  if (writer.isStopped()) co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "control writer stopped");
  KJ_IF_SOME(length, expected) {
    if (bytes.size() != length) co_return ApiAnswer::error(400, "INVALID_REQUEST", "incomplete upload");
  }
  co_return UploadArchive{activate == "true", kj::mv(bytes)};
}

// PUT of one unpacked version. The activation options belong to the request,
// never to the hashed definition. Keep only the parts needed after unpacking.
struct WorkerUpload {
  std::string tenant, worker, label;
  bool activate, pathRouting;
  uint64_t archiveBytes, files;
  std::optional<WorkerLimits> limits;
  std::vector<ManifestRoute> routes;

  static WorkerUpload parse(const DeploymentInput& input, std::string tenant, std::string worker,
      std::string label, bool activate, bool pathRouting, uint64_t archiveBytes, uint64_t files) {
    KJ_REQUIRE(validUploadTarget(tenant, worker, label), "invalid upload identity");
    auto id = workerFullId(tenant, worker);
    auto source = input.versions.find(id + "@" + label);
    KJ_REQUIRE(input.versions.size() == 1 && source != input.versions.end() && source->second.get() != nullptr &&
        source->second->workerId == id && source->second->versionId == label, "expected only the requested version");
    KJ_REQUIRE(input.active.size() == 1 && input.active.contains(id) &&
        input.active.at(id) == versionPin(*source->second), "invalid activation target");
    KJ_REQUIRE(activate || (input.routes.empty() && input.limits.empty()),
        "routes and limits require activation");
    WorkerUpload request{std::move(tenant), std::move(worker), std::move(label),
        activate, pathRouting, archiveBytes, files};
    for (const auto& [name, limits]: input.limits) {
      KJ_REQUIRE(name == id, "limits for another Worker");
      request.limits = limits;
    }
    for (const auto& r: input.routes) {
      KJ_REQUIRE(r.workerId == id && !r.host.empty() && !r.host.contains('/') && r.pathPrefix.starts_with('/'),
          "invalid upload route");
      request.routes.push_back({r.host, r.host == "*" ? defaultHostPrefix(request.tenant, r.pathPrefix) : r.pathPrefix});
    }
    std::ranges::sort(request.routes);
    KJ_REQUIRE(std::ranges::adjacent_find(request.routes) == request.routes.end(), "duplicate route");
    return request;
  }

  // The exact claim and collisions are verified by prepareRouteEdit before
  // upload, including kept routes on a submitted activation.
  std::optional<TenantRefusal> activateIn(state::Manifest& view, const VersionPin& pin,
      std::string_view defaultHost) const {
    auto& target = view.workers.at(worker);
    if (limits) {
      TenantRecord policy;
      policy.name = tenant;
      policy.quotas = view.quotas;
      auto reason = workerLimitsRefusal(policy, *limits);
      if (!reason.empty()) return TenantRefusal{422, "QUOTA_EXCEEDED", std::move(reason)};
    }
    auto effective = limits.value_or(target.active ? target.active->limits : WorkerLimits{});
    target.active = ManifestPointer{label, pin.definitionHash, effective};
    if (!routes.empty()) target.routes = routes;
    for (const auto& route: target.routes) {
      if (route.host == "*" || route.host == defaultHost) {
        if (!pathRouting || state::pathTenant(route.pathPrefix) != tenant)
          return TenantRefusal{403, "HOSTNAME_NOT_OWNED", "path routing disabled or prefix outside tenant"};
      } else if (!view.hostnames.contains(route.host)) {
        return TenantRefusal{403, "HOSTNAME_NOT_OWNED", "tenant does not hold the route hostname"};
      }
    }
    return {};
  }

  ApiAnswer receipt(const PublishedTenant& result) const {
    // The member addresses and failure diagnostics in a trial record are
    // operator data. The deployment position is safe for this tenant.
    auto revision = json::quote(std::to_string(result.manifest.revision));
    std::string body = R"({"tenant":)" + json::quote(tenant) +
        R"(,"worker":)" + json::quote(worker) + R"(,"workerId":)" + json::quote(workerFullId(tenant, worker)) +
        R"(,"versionId":)" + json::quote(label) + R"(,"activated":)" + (activate ? "true" : "false") +
        R"(,"files":)" + std::to_string(files) + R"(,"revision":)" + revision +
        R"(,"change":)" + result.changeJson() + R"(,"record":{"revision":)" + revision +
        R"(,"trial":)" + (activate ? R"({"enabled":true})" : R"({"enabled":false,"atActivation":true})") + "}}";
    return ApiAnswer::ok(std::move(body));
  }
};

// Expose the verdict fields used by deploy and rollback. The trial record
// also contains the membership list, addresses and failed attempts.
inline ApiAnswer trialFailure(const TrialResult& trial) {
  const auto& refusal = trial.refusal.value();
  auto answer = ApiAnswer::error(refusal.status, refusal.code, refusal.reason);
  if (refusal.status == 422 && refusal.code == "LOAD_FAILED" && !trial.category.empty()) {
    answer.body = R"({"code":"LOAD_FAILED","reason":)" + json::quote(cleanReason(refusal.reason)) +
        R"(,"category":)" + json::quote(trial.category) +
        R"(,"message":)" + json::quote(cleanReason(trial.message)) + "}";
  }
  return answer;
}

// One per activating PUT or POST. A competing revision still needs a new
// trial, but only the caller can accept a change to the budget it tried.
class ActivationBudget {
public:
  template <typename Trial>
  kj::Promise<TrialResult> run(const state::Manifest& proposal, const std::string& worker, Trial trial) {
    const auto& limits = proposal.workers.at(worker).active->limits;
    WorkerLimits effective{limits.cpuMs ? limits.cpuMs : proposal.defaultLimits.cpuMs,
        limits.memoryMiB ? limits.memoryMiB : proposal.defaultLimits.memoryMiB};
    if (tried && *tried != effective) failConflict("activation limits changed during trial load");
    auto verdict = co_await trial();
    if (verdict.loaded) tried = effective;
    co_return verdict;
  }

private:
  std::optional<WorkerLimits> tried;
};

// Keep the unpacked version immutable. Rebuild only the edit and its
// validation from each winner. The injected trial never publishes a revision.
template <typename Objects, typename Prepared, typename Trial>
kj::Promise<ApiAnswer> publishUpload(BucketWriter<Objects>& writer, Caller caller, WorkerUpload request,
    const Prepared& input, Trial trial) {
  if (!writer.servesApi() || request.tenant == DEFAULT_TENANT || !caller.mayAct(request.tenant))
    co_return ApiAnswer::error(403, "FORBIDDEN", "wrong tenant scope");
  auto pin = versionPin(input.definition());
  if (pin.workerId != workerFullId(request.tenant, request.worker) || pin.versionId != request.label)
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "wrong deployment target");
  std::optional<TenantRefusal> refused;
  std::optional<ApiAnswer> rejected;
  try {
    auto build = [&](const state::Manifest& base) {
      auto proposed = input.propose(base, request.archiveBytes);
      if (auto problem = std::get_if<TenantRefusal>(&proposed)) {
        refused = *problem;
        failConflict("upload refused");
      }
      auto edit = std::get<Revision>(std::move(proposed));
      refused = workerNamespaces(edit, input.definition(), request.activate);
      if (refused) failConflict("namespace edit refused");
      if (request.activate) {
        refused = request.activateIn(edit.manifest, pin, writer.defaultHostname());
        if (refused) failConflict("activation refused");
      }
      return edit;
    };
    PublishedTenant result;
    if (request.activate) {
      ActivationBudget budget;
      result = co_await writer.activate(request.tenant, request.worker, request.pathRouting, build,
          [&](const state::Manifest& base, const state::Manifest& proposal) -> kj::Promise<void> {
        auto verdict = co_await budget.run(proposal, request.worker,
            [&] { return trial(base, proposal, input.definition()); });
        if (verdict.refusal) {
          rejected = trialFailure(verdict);
          failConflict("trial refused");
        }
      });
    } else {
      result = co_await writer.publishOrAnnounce(request.tenant, build);
    }
    requireStorage(!writer.isStopped(), "control writer stopped during upload");
    co_return request.receipt(result);
  } catch (const kj::Exception& error) {
    if (rejected) co_return std::move(*rejected);
    if (refused) co_return ApiAnswer::error(refused->status, refused->code, refused->reason);
    if (isVersionConflict(error)) co_return ApiAnswer::error(409, "VERSION_EXISTS", error.getDescription().cStr());
    co_return tenantRequest::failure(error);
  }
}

}  // namespace coworkerd::control
