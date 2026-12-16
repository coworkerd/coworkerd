#pragma once

#include "worker-management.h"
#include "state/bucket-claim-directory.h"

#include <set>

namespace coworkerd::control {

inline std::optional<WorkerLimits> workerLimitsBody(const std::string& body) {
  if (body.find_first_not_of(" \t\r\n") == std::string::npos) return {};
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), root);
  KJ_REQUIRE(root.isObject(), "expected a Worker options object");
  std::optional<WorkerLimits> limits;
  for (auto field: root.asReader().getObject()) {
    KJ_REQUIRE(field.getName() == "limits" && !limits, "expected one limits object");
    limits = readWorkerLimits(field.getValue());
  }
  return limits;
}

// Read the requested labels and the active service dependencies from a
// single manifest. A binding must never select a different tenant's keys.
template <typename Objects>
class WorkerRequests final {
public:
  WorkerRequests(BucketWriter<Objects>& writer, Objects& objects, std::span<const SecretsKey> keys, bool pathRouting)
      : writer(writer), objects(objects), keys(keys), pathRouting(pathRouting) {}

  kj::Promise<ApiAnswer> inspect(Caller caller, std::string tenant, std::optional<std::string> worker,
      bool secrets = false, std::optional<std::string> secret = {}) {
    if (!writer.servesApi() || !caller.mayAct(tenant))
      co_return ApiAnswer::error(403, "FORBIDDEN", "cannot read this tenant");
    if (!state::validTenantId(tenant) || (worker && !apiName(*worker)) || (secrets && !worker) ||
        (secret && (!secrets || !environmentName(*secret))))
      co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid Worker or secret name");
    try {
      auto head = co_await writer.read(tenant);
      if (!head) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "no such tenant");
      if (secrets) co_return inspectSecrets(*head, keys, *worker, secret);

      co_return co_await describe(WorkerSnapshot{std::move(*head), {}}, std::move(worker));
    } catch (const kj::Exception&) {
      co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "cannot inspect tenant Worker state");
    }
  }

  kj::Promise<ApiAnswer> show(const state::Manifest& tenant) {
    KJ_REQUIRE(!writer.servesApi(), "expected the deployment tool");
    return describe(WorkerSnapshot{tenant, {}}, {});
  }

  kj::Promise<ApiAnswer> routes(Caller caller, WorkerTarget target, std::string body) {
    if (auto error = scope(caller, target)) co_return std::move(*error);
    std::vector<ManifestRoute> routes;
    try {
      capnp::MallocMessageBuilder message;
      auto root = message.initRoot<json::Json>();
      capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), root);
      KJ_REQUIRE(root.isObject() && root.getObject().size() == 1, "expected one routes array");
      auto field = root.asReader().getObject()[0];
      KJ_REQUIRE(field.getName() == "routes" && field.getValue().isArray() &&
          field.getValue().getArray().size() <= 64, "expected at most 64 routes");
      for (auto entry: field.getValue().getArray()) {
        KJ_REQUIRE(entry.isObject() && entry.getObject().size() == 2, "expected host and pathPrefix");
        auto host = json::text(entry, "host");
        auto path = json::text(entry, "pathPrefix");
        KJ_REQUIRE((host == "*" || hostnameValid(host)) && path.starts_with('/'), "invalid route");
        if (host == "*") path = defaultHostPrefix(target.tenant, path);
        routes.push_back({std::move(host), std::move(path)});
      }
      std::ranges::sort(routes);
    } catch (const kj::Exception&) {
      co_return ApiAnswer::error(400, "INVALID_REQUEST", "expected routes with host and pathPrefix, at most 64");
    }
    std::optional<state::RouteError> rejected;
    bool missing = false;
    try {
      auto head = co_await writer.read(target.tenant);
      if (!head) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "no such tenant");
      if (head->status != "active") co_return ApiAnswer::error(409, "CONFLICT", "tenant is closing");
      head.reset();
      auto result = co_await writer.replaceRoutes(target.tenant, target.worker, pathRouting,
          [&](const state::Manifest& base) {
        auto entry = base.workers.find(target.worker);
        if (entry == base.workers.end() || !entry->second.active) {
          missing = true;
          failConflict("no deployed Worker");
        }
        Revision edit{base};
        if (entry->second.routes != routes) {
          edit.manifest.workers.at(target.worker).routes = routes;
          edit.manifest.updatedAtUnixMs = std::max(base.updatedAtUnixMs, target.nowUnixMs);
        }
        return edit;
      }, rejected);
      co_return receipt(target, result, R"("operation":"routes")");
    } catch (const kj::Exception& error) {
      if (missing) co_return ApiAnswer::error(404, "WORKER_NOT_FOUND", "no deployed Worker");
      if (rejected == state::RouteError::DUPLICATE_ROUTE)
        co_return ApiAnswer::error(422, "DEPLOYMENT_REFUSED", "duplicate tenant route");
      if (rejected == state::RouteError::INVALID_ROUTE)
        co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid route");
      if (rejected)
        co_return ApiAnswer::error(403, "HOSTNAME_NOT_OWNED", "unclaimed hostname or disallowed tenant path");
      co_return tenantRequest::failure(error);
    }
  }

  kj::Promise<ApiAnswer> limits(Caller caller, WorkerTarget target, std::string body) {
    if (auto error = scope(caller, target)) co_return std::move(*error);
    std::optional<WorkerLimits> limits;
    try {
      limits = workerLimitsBody(body);
      KJ_REQUIRE(limits.has_value(), "missing limits");
    } catch (const kj::Exception&) {
      co_return ApiAnswer::error(400, "INVALID_REQUEST", "expected one limits object");
    }
    std::optional<ApiAnswer> refusal;
    try {
      auto result = co_await management.setLimits(target, *limits, refusal);
      co_return receipt(target, result, R"("operation":"limits","limits":)" + workerLimitsJson(*limits));
    } catch (const kj::Exception& error) {
      co_return refusal ? std::move(*refusal) : tenantRequest::failure(error);
    }
  }

  kj::Promise<ApiAnswer> deleteVersion(Caller caller, WorkerTarget target, std::string label) {
    if (auto error = scope(caller, target)) co_return std::move(*error);
    std::optional<ApiAnswer> refusal;
    try {
      auto result = co_await writer.publish(target.tenant, deleteWorkerVersion(target, label, refusal));
      // This drops the pin. Cleanup reports unreferenced objects and
      // never deletes code. Do not infer counts from a removed label.
      co_return receipt(target, result, R"("operation":"delete-version","versionId":)" + json::quote(label) +
          R"(,"objects":{"deletedObjects":0,"keptObjects":null,"deferredObjects":null})");
    } catch (const kj::Exception& error) {
      co_return refusal ? std::move(*refusal) : tenantRequest::failure(error);
    }
  }

  kj::Promise<ApiAnswer> putSecret(Caller caller, WorkerTarget target, std::string name, std::string value) {
    if (auto error = scope(caller, target)) return std::move(*error);
    return writeSecret(std::move(target), std::move(name), std::move(value), {});
  }

  kj::Promise<ApiAnswer> remove(Caller caller, WorkerTarget target, std::optional<std::string> secret = {}) {
    if (auto error = scope(caller, target)) return std::move(*error);
    return removeEntry(std::move(target), std::move(secret), {});
  }

  // The command has its own marker-bound TOOL writer. Never emulate
  // an admin Caller, even on an ordinary tenant.
  kj::Promise<ApiAnswer> toolSecret(WorkerTarget target, std::string name,
      std::optional<std::string> value, unsigned maxRetries) {
    if (writer.servesApi()) return ApiAnswer::error(403, "FORBIDDEN", "expected the deployment tool");
    if (!state::validTenantId(target.tenant) || !deploymentSafeName(target.worker))
      return ApiAnswer::error(400, "INVALID_REQUEST", "invalid Worker target");
    if (value) return writeSecret(std::move(target), std::move(name), std::move(*value), maxRetries + 1);
    return removeEntry(std::move(target), std::move(name), maxRetries + 1);
  }

  // The proposed definitions have been staged. Check the same active
  // closure as GET even for --no-trial. Only an invalid retained Worker
  // requires reading its previous view to decide whether it regressed.
  kj::Promise<void> checkDeployment(const state::Manifest& base, const state::Manifest& next,
      const std::set<std::string>& submitted) {
    KJ_REQUIRE(!writer.servesApi() && next.tenantId == base.tenantId, "expected a tenant deployment");
    auto problems = activeWorkerProblems(co_await removalSnapshot(next, {}, false), keys);
    std::optional<std::map<std::string, std::string>> previous;
    for (const auto& [name, reason]: problems) {
      if (!submitted.contains(name)) {
        if (!previous) previous = activeWorkerProblems(co_await removalSnapshot(base, {}, false), keys);
        if (previous->contains(name)) continue;
      }
      failConflict("deployment would invalidate Worker " + workerFullId(next.tenantId, name) + ": " + reason);
    }
  }

  // Read only the definitions that could still bind a removed Worker.
  // For secret deletion only the Worker's own definition matters.
  kj::Promise<WorkerSnapshot> removalSnapshot(state::Manifest head, std::set<std::string> names, bool secret) {
    WorkerSnapshot view{std::move(head), {}};
    for (const auto& [name, entry]: view.manifest.workers) {
      if (entry.active && names.contains(name) == secret) co_await fetch(view, entry.active->definitionHash);
    }
    co_return std::move(view);
  }

private:
  kj::Promise<ApiAnswer> writeSecret(WorkerTarget target, std::string name, std::string value,
      std::optional<unsigned> remaining) {
    if (!environmentName(name))
      co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid secret name");
    KJ_REQUIRE(!keys.empty(), "missing secrets key");
    const auto length = value.size();
    bool created = false;
    auto answer = co_await management.putSecret(target, name, keys.front(), std::move(value), &created, remaining);
    if (auto error = std::get_if<ApiAnswer>(&answer)) co_return std::move(*error);
    const auto& result = std::get<PublishedTenant>(answer);
    // Use the pin in the published revision. A later tenant read could
    // already describe a different active version.
    const auto& active = result.manifest.workers.at(target.worker).active;
    bool declared = false;
    if (active) {
      state::CodeKey id{target.tenant, state::CodeKey::DEFINITION, active->definitionHash};
      try {
        auto reply = co_await objects.get(state::key(id));
        requireStorage(reply.status == 200, "cannot read active Worker definition");
        auto v = state::readDefinition({id, std::move(reply.bytes)});
        requireStorage(v.workerId == workerFullId(target.tenant, target.worker) &&
            v.versionId == active->versionId, "wrong active Worker definition");
        declared = std::ranges::find(v.secrets, name) != v.secrets.end();
      } catch (const std::invalid_argument&) {
        co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "secret published but active definition invalid");
      } catch (const kj::Exception&) {
        co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "secret published but active definition unavailable");
      }
    }
    co_return receipt(target, result, R"("operation":"secret put","name":)" + json::quote(name) +
        R"(,"bytes":)" + std::to_string(length) + R"(,"created":)" + (created ? "true" : "false") +
        R"(,"declaredByActiveVersion":)" + (declared ? "true" : "false") +
        R"(,"setAtUnixMs":)" + std::to_string(target.nowUnixMs));
  }

  // A secret deletion depends on this Worker's active definition. Taking
  // a Worker offline depends on the other active Workers that can bind it.
  kj::Promise<ApiAnswer> removeEntry(WorkerTarget target, std::optional<std::string> secret,
      std::optional<unsigned> remaining) {
    if (secret && !environmentName(*secret))
      co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid secret name");
    std::optional<ApiAnswer> refusal;
    try {
      // Same contention allowance as activation. A changed base means
      // the edit did not submit a revision. Never retry a failed publish.
      const auto attempts = remaining.value_or(9);
      for (unsigned attempt = 0; attempt < attempts; ++attempt) {
        auto head = co_await writer.read(target.tenant);
        if (!head) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "no such tenant");
        auto view = co_await removalSnapshot(std::move(*head), {target.worker}, secret.has_value());
        bool changedBase = false;
        auto role = writer.servesApi() ? state::MemberFeatures::CONTROL_PLANE : state::MemberFeatures::TOOL;
        auto edit = secret ? deleteWorkerSecret(target, *secret, view, refusal, changedBase, role)
                           : removeWorker(target, view, refusal, changedBase);
        auto result = co_await management.publish(target.tenant, std::move(edit), remaining);
        if (changedBase) continue;
        co_return receipt(target, result, secret ? R"("operation":"secret delete","name":)" + json::quote(*secret)
                                                 : R"("operation":"remove")");
      }
      co_return ApiAnswer::error(409, "CONFLICT", "tenant changed during Worker removal");
    } catch (const kj::Exception& error) {
      co_return refusal ? std::move(*refusal) : tenantRequest::failure(error);
    }
  }

  BucketWriter<Objects>& writer;
  Objects& objects;
  std::span<const SecretsKey> keys;
  bool pathRouting;
  WorkerManagement<Objects> management{writer};

  std::optional<ApiAnswer> scope(const Caller& caller, const WorkerTarget& target) const {
    if (!writer.servesApi() || target.tenant == DEFAULT_TENANT || !caller.mayAct(target.tenant))
      return ApiAnswer::error(403, "FORBIDDEN", "cannot change this tenant");
    if (!state::validTenantId(target.tenant) || !apiName(target.worker))
      return ApiAnswer::error(400, "INVALID_REQUEST", "invalid Worker name");
    return {};
  }

  static ApiAnswer receipt(const WorkerTarget& target, const PublishedTenant& result, std::string fields) {
    requireStorage(result.change && result.manifest.tenantId == target.tenant, "missing Worker publication");
    return ApiAnswer::ok("{" + fields + R"(,"workerId":)" + json::quote(workerFullId(target.tenant, target.worker)) +
        R"(,"revision":)" + json::quote(std::to_string(result.manifest.revision)) +
        R"(,"change":)" + result.changeJson() + "}");
  }

  kj::Promise<ApiAnswer> describe(WorkerSnapshot view, std::optional<std::string> worker) {
    std::set<std::string> hosts;
    for (auto& [name, entry]: view.manifest.workers) {
      if (worker && *worker != name) continue;
      for (auto& [label, version]: entry.versions) co_await fetch(view, version.definitionHash);
      for (auto& route: entry.routes) {
        if (view.manifest.hostnames.contains(route.host)) hosts.insert(route.host);
      }
    }
    if (worker) co_await dependencies(view, *worker);
    state::BucketClaimDirectory<Objects> directory(objects);
    std::vector<state::Claim> claims;
    for (auto& host: hosts) {
      auto fact = co_await state::largestClaim(directory, host);
      if (fact && state::ownsHostname(*fact, view.manifest)) claims.push_back(std::move(*fact));
    }
    requireStorage(!writer.isStopped(), "control writer stopped during inspection");
    WorkerRoutes routes{std::string(writer.defaultHostname()), claims, pathRouting};
    co_return inspectWorkers(view, keys, routes, worker);
  }

  kj::Promise<void> fetch(WorkerSnapshot& view, const std::string& hash) {
    if (view.definitions.contains(hash)) co_return;
    state::CodeKey key{view.manifest.tenantId, state::CodeKey::DEFINITION, hash};
    auto reply = co_await objects.get(state::key(key));
    requireStorage(reply.status == 200, "cannot read Worker definition");
    view.definitions.emplace(hash, state::CodeObject{std::move(key), std::move(reply.bytes)});
  }

  kj::Promise<void> dependencies(WorkerSnapshot& view, const std::string& root) {
    std::vector<std::string> pending{root};
    std::set<std::string> seen;
    auto& tenant = view.manifest;
    while (!pending.empty()) {
      auto name = std::move(pending.back());
      pending.pop_back();
      if (!seen.insert(name).second) continue;
      // inspectWorkers reports the same closure bound in the response.
      if (seen.size() > MAX_DEPLOYMENT_CLOSURE) break;
      auto entry = tenant.workers.find(name);
      if (entry == tenant.workers.end() || !entry->second.active) continue;
      auto& pin = *entry->second.active;
      co_await fetch(view, pin.definitionHash);
      try {
        auto source = state::readDefinition(view.definitions.at(pin.definitionHash));
        requireStorage(source.workerId == workerFullId(tenant.tenantId, name) && source.versionId == pin.versionId,
            "wrong active Worker definition");
        for (auto it = source.bindings.rbegin(); it != source.bindings.rend(); ++it) {
          if (it->assets) continue;
          requireStorage(tenantOf(it->workerId) == tenant.tenantId, "foreign service binding");
          pending.push_back(workerNameOf(it->workerId));
        }
      } catch (const std::invalid_argument&) {
        failStorage("invalid active Worker definition");
      }
    }
  }
};

}  // namespace coworkerd::control
