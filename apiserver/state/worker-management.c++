#include "worker-management.h"

#include "state/route-rule.h"

#include <kj/debug.h>

#include <algorithm>
#include <set>

namespace coworkerd::control {
namespace {
using json::quote;
using state::Manifest;
using state::Worker;
using Refusal = std::optional<ApiAnswer>;

ApiAnswer missingWorker(const std::string& id) {
  return ApiAnswer::error(404, "WORKER_NOT_FOUND", "Worker " + id + " is not deployed");
}

ApiAnswer missingSecret(const std::string& name) {
  return ApiAnswer::error(404, "SECRET_NOT_FOUND", "secret " + name + " is not set");
}

const Worker* findWorker(const Manifest& m, const std::string& name) {
  auto it = m.workers.find(name);
  return it == m.workers.end() ? nullptr : &it->second;
}

// An immutable lookup by the full content key. A definition with valid
// bytes for another name or label cannot decide this Worker's validity.
VersionDefinition verified(const WorkerSnapshot& view, const std::string& name, const std::string& label) {
  auto& m = view.manifest;
  auto& w = m.workers.at(name);
  auto it = w.versions.find(label);
  requireStorage(it != w.versions.end(), "version absent from manifest");
  auto& hash = it->second.definitionHash;
  if (w.active && w.active->versionId == label)
    requireStorage(w.active->definitionHash == hash, "active definition mismatch");
  auto object = view.definitions.find(hash);
  state::CodeKey key{m.tenantId, state::CodeKey::DEFINITION, hash};
  requireStorage(object != view.definitions.end() && object->second.key == key, "missing Worker definition");
  VersionDefinition definition;
  try {
    definition = state::readDefinition(object->second);
    validateStoredWorkerSettings(definition);
  } catch (const std::invalid_argument&) {
    failStorage("invalid Worker definition");
  } catch (const kj::Exception&) {
    failStorage("invalid Worker settings");
  }
  requireStorage(definition.workerId == workerFullId(m.tenantId, name) && definition.versionId == label,
      "definition identity mismatch");
  return definition;
}

[[noreturn]] void reject(Refusal& refusal, ApiAnswer answer) {
  refusal = std::move(answer);
  failConflict("Worker edit refused");
}

[[noreturn]] void quota(Refusal& refusal, std::string reason) {
  reject(refusal, ApiAnswer::error(422, "QUOTA_EXCEEDED", std::move(reason)));
}

// Compare the possible refusal messages while the submitted value is
// still available. Retries keep only the prepared answers and the seal.
struct EditErrors {
  ApiAnswer scope = ApiAnswer::error(403, "FORBIDDEN", "wrong tenant scope");
  ApiAnswer target = ApiAnswer::error(400, "INVALID_REQUEST", "invalid Worker target");
  ApiAnswer missing = ApiAnswer::error(404, "TENANT_NOT_FOUND", "missing tenant");
  ApiAnswer closing = ApiAnswer::error(409, "CONFLICT", "tenant is closing");
  ApiAnswer name = ApiAnswer::error(400, "INVALID_REQUEST", "invalid secret name");
  ApiAnswer workers = ApiAnswer::error(422, "QUOTA_EXCEEDED", "workers: above the tenant quota");
  ApiAnswer secrets = ApiAnswer::error(422, "QUOTA_EXCEEDED", "secrets: above the tenant quota");
  ApiAnswer bytes = ApiAnswer::error(422, "QUOTA_EXCEEDED", "secretBytes: above the tenant quota");

  explicit EditErrors(std::string_view value = {}) {
    if (value.size() < 8) return;
    for (auto answer: {&scope, &target, &missing, &closing, &name, &workers, &secrets, &bytes}) {
      if (answer->reason.contains(value)) *answer = ApiAnswer::error(422, "SECRET_REFUSED", {});
    }
  }
};
const EditErrors defaults;

bool validWorkerName(const std::string& name, state::MemberFeatures::Role role) {
  return role == state::MemberFeatures::TOOL ? deploymentSafeName(name) : apiName(name);
}

void checkTarget(const Manifest& m, const WorkerTarget& target, Refusal& refusal,
    const EditErrors& errors = defaults, state::MemberFeatures::Role role = state::MemberFeatures::CONTROL_PLANE) {
  refusal.reset();
  if ((target.tenant == DEFAULT_TENANT && role != state::MemberFeatures::TOOL) || target.tenant != m.tenantId)
    reject(refusal, errors.scope);
  if (!state::validTenantId(target.tenant) || !validWorkerName(target.worker, role))
    reject(refusal, errors.target);
  if (!m.revision) reject(refusal, errors.missing);
  if (m.status != "active") reject(refusal, errors.closing);
  requireStorage(!m.readOnly, "unsupported tenant manifest");
}

std::optional<Revision> changed(const Manifest& m, const WorkerTarget& target, Worker next) {
  auto prior = findWorker(m, target.worker);
  if (prior && *prior == next) return {};
  Revision edit{m};
  // The name itself counts. Clearing its last field does not delete it.
  edit.manifest.workers[target.worker] = std::move(next);
  edit.manifest.updatedAtUnixMs = std::max(target.nowUnixMs, m.updatedAtUnixMs);
  return edit;
}

const Worker& serving(const Manifest& m, const WorkerTarget& target, Refusal& refusal) {
  auto w = findWorker(m, target.worker);
  if (!w || !w->active) reject(refusal, missingWorker(workerFullId(m.tenantId, target.worker)));
  return *w;
}

void checkName(const std::string& name, Refusal& refusal, const EditErrors& errors = defaults) {
  if (!environmentName(name))
    reject(refusal, errors.name);
}

// Count the proposed state, including the tag and nonce. Subtraction
// avoids integer wrap and gives a replacement credit for the old seal.
void checkQuotas(const Manifest& m, const std::string& worker, const Worker& next, Refusal& refusal,
    const EditErrors& errors) {
  auto workers = m.quotas.workers;
  auto count = m.quotas.secrets;
  auto bytes = m.quotas.secretBytes;
  auto charge = [&](const Worker& w) {
    if (!workers) reject(refusal, errors.workers);
    --workers;
    if (w.secrets.size() > count) reject(refusal, errors.secrets);
    count -= w.secrets.size();
    for (auto& [name, secret]: w.secrets) {
      auto size = state::sealedBytes(secret);
      if (size > bytes) reject(refusal, errors.bytes);
      bytes -= size;
    }
  };
  for (auto& [name, w]: m.workers) if (name != worker) charge(w);
  charge(next);
}

}  // namespace

ConditionalEdit removeWorkers(std::string tenant, std::set<std::string> names, uint64_t now,
    state::MemberFeatures::Role role, const WorkerSnapshot& view, Refusal& refusal, bool& changedBase) {
  return [tenant = std::move(tenant), names = std::move(names), now, role, &view, &refusal, &changedBase]
      (const Manifest& m) -> std::optional<Revision> {
    changedBase = false;
    KJ_REQUIRE(!names.empty(), "missing Workers for removal");
    for (const auto& name: names) checkTarget(m, {tenant, name, now}, refusal, defaults, role);
    if (m != view.manifest) {
      changedBase = true;
      return {};
    }
    for (const auto& name: names) {
      auto w = findWorker(m, name);
      if (w && w->active) continue;
      if (w && role == state::MemberFeatures::TOOL && !w->routes.empty()) continue;
      // Only a tenant DELETE releases an empty name. Active bindings still protect it.
      if (w && role == state::MemberFeatures::CONTROL_PLANE && w->versions.empty() &&
          w->secrets.empty() && w->namespaces.empty()) continue;
      reject(refusal, missingWorker(workerFullId(tenant, name)));
    }
    for (auto& [name, w]: m.workers) {
      if (!w.active || names.contains(name)) continue;
      auto v = verified(view, name, w.active->versionId);
      for (auto& b: v.bindings) {
        if (!b.assets && tenantOf(b.workerId) == tenant && names.contains(workerNameOf(b.workerId)))
          reject(refusal, ApiAnswer::error(422, "DEPLOYMENT_REFUSED", "Worker is bound by " + name));
      }
    }
    Revision edit{m};
    for (const auto& name: names) {
      auto& worker = edit.manifest.workers.at(name);
      if (!worker.active && role == state::MemberFeatures::CONTROL_PLANE) {
        edit.manifest.workers.erase(name);
        continue;
      }
      worker.active.reset();
      worker.routes.clear();
    }
    edit.manifest.updatedAtUnixMs = std::max(now, m.updatedAtUnixMs);
    return edit;
  };
}

ConditionalEdit removeWorker(WorkerTarget target, const WorkerSnapshot& view, Refusal& refusal, bool& changedBase) {
  return removeWorkers(std::move(target.tenant), {target.worker}, target.nowUnixMs,
      state::MemberFeatures::CONTROL_PLANE, view, refusal, changedBase);
}

ConditionalEdit deleteWorkerVersion(WorkerTarget target, std::string version, Refusal& refusal) {
  return [target = std::move(target), version = std::move(version), &refusal](const Manifest& m) {
    checkTarget(m, target, refusal);
    if (!deploymentSafeName(version) || version.size() > 255)
      reject(refusal, ApiAnswer::error(400, "INVALID_REQUEST", "invalid version name"));
    auto w = findWorker(m, target.worker);
    if (!w || !w->versions.contains(version))
      reject(refusal, ApiAnswer::error(404, "VERSION_NOT_FOUND", "version was never uploaded"));
    if (w->active && w->active->versionId == version)
      reject(refusal, ApiAnswer::error(422, "DEPLOYMENT_REFUSED", "activate another version first"));
    auto next = *w;
    next.versions.erase(version);
    return changed(m, target, std::move(next));
  };
}

ConditionalEdit setWorkerLimits(WorkerTarget target, WorkerLimits limits, Refusal& refusal) {
  return [target = std::move(target), limits, &refusal](const Manifest& m) {
    checkTarget(m, target, refusal);
    auto next = serving(m, target, refusal);
    if (limits.subrequests || limits.d1Queries)
      reject(refusal, ApiAnswer::error(400, "INVALID_REQUEST", "only Worker CPU and memory limits are allowed"));
    TenantRecord policy;
    policy.name = m.tenantId;
    policy.quotas = m.quotas;
    auto reason = workerLimitsRefusal(policy, limits);
    if (!reason.empty()) quota(refusal, std::move(reason));
    next.active->limits = limits;
    return changed(m, target, std::move(next));
  };
}

ConditionalEdit putWorkerSecret(WorkerTarget target, std::string name, const SecretsKey& key,
    std::string value, Refusal& refusal, bool* created, state::MemberFeatures::Role role) {
  // Seal once for this request. The edit borrows neither the key nor the
  // submitted value and keeps only an identity-bound sealed record.
  KJ_DEFER(std::fill(value.begin(), value.end(), '\0'));
  auto problem = secretValueProblem(value);
  std::optional<state::SealedSecret> sealed;
  if (problem.empty() && state::validTenantId(target.tenant) &&
      (target.tenant != DEFAULT_TENANT || role == state::MemberFeatures::TOOL) &&
      validWorkerName(target.worker, role) && environmentName(name))
    sealed = state::seal(key, {target.tenant, target.worker, name}, value, target.nowUnixMs);
  return [target = std::move(target), name = std::move(name), sealed = std::move(sealed),
      problem = std::move(problem), errors = EditErrors(value), &refusal, created, role](const Manifest& m) {
    checkTarget(m, target, refusal, errors, role);
    checkName(name, refusal, errors);
    if (!problem.empty()) reject(refusal, ApiAnswer::error(422, "SECRET_REFUSED", problem));
    requireStorage(sealed.has_value(), "missing prepared Worker secret");
    auto prior = findWorker(m, target.worker);
    Worker next = prior ? *prior : Worker{};
    const auto inserted = next.secrets.insert_or_assign(name, *sealed).second;
    if (created) *created = inserted;
    checkQuotas(m, target.worker, next, refusal, errors);
    return changed(m, target, std::move(next));
  };
}

ConditionalEdit deleteWorkerSecret(WorkerTarget target, std::string name, const WorkerSnapshot& view,
    Refusal& refusal, bool& changedBase, state::MemberFeatures::Role role) {
  return [target = std::move(target), name = std::move(name), &view, &refusal, &changedBase, role]
      (const Manifest& m) -> std::optional<Revision> {
    changedBase = false;
    checkTarget(m, target, refusal, defaults, role);
    checkName(name, refusal);
    if (m != view.manifest) {
      changedBase = true;
      return {};
    }
    auto w = findWorker(m, target.worker);
    if (!w || !w->secrets.contains(name)) reject(refusal, missingSecret(name));
    if (w->active) {
      auto v = verified(view, target.worker, w->active->versionId);
      if (std::ranges::find(v.secrets, name) != v.secrets.end())
        reject(refusal, ApiAnswer::error(422, "SECRET_REFUSED", "active version declares this secret"));
    }
    auto next = *w;
    next.secrets.erase(name);
    return changed(m, target, std::move(next));
  };
}

namespace {
using Names = std::vector<std::string>;
using Lengths = std::map<std::string, std::optional<size_t>>;

std::optional<size_t> secretLength(const Manifest& m, const std::string& worker, const std::string& name,
    const state::SealedSecret& sealed, std::span<const SecretsKey> keys) {
  if (keys.empty()) return sealedLength(sealed.value);
  auto plain = state::open(keys, {m.tenantId, worker, name}, sealed);
  if (!plain) return {};
  std::fill(plain->begin(), plain->end(), '\0');
  return plain->size();
}

Lengths secretLengths(const Manifest& m, const std::string& name, std::span<const SecretsKey> keys) {
  Lengths result;
  for (auto& [label, sealed]: m.workers.at(name).secrets)
    result[label] = secretLength(m, name, label, sealed, keys);
  return result;
}

std::string secretFields(const Worker& w, const std::string& name, std::optional<size_t> length, bool times) {
  auto out = R"("name":)" + quote(name) + R"(,"bytes":)" + (length ? std::to_string(*length) : "null");
  if (times) out += R"(,"setAtUnixMs":)" +
      (length ? std::to_string(w.secrets.at(name).value.setAtUnixMs) : "null");
  if (!length) out += R"(,"problem":"the sealed record cannot be read")";
  return out;
}

std::string secretArray(const Worker& w, const Lengths& lengths, bool times) {
  std::string out = "[";
  for (auto& [name, length]: lengths) {
    if (out.size() > 1) out += ',';
    out += "{" + secretFields(w, name, length, times) + "}";
  }
  return out + "]";
}

std::string strings(const Names& names) {
  std::string out = "[";
  for (auto& name: names) {
    if (out.size() > 1) out += ',';
    out += quote(name);
  }
  return out + "]";
}

std::string versionJson(const VersionDefinition& v, uint64_t uploaded) {
  auto out = R"({"versionId":)" + quote(v.versionId) +
      R"(,"uploadedRevision":)" + quote(std::to_string(uploaded)) +
      R"(,"definitionHash":)" + quote(v.definitionHash) + R"(,"contentHash":)" + quote(v.contentHash) +
      R"(,"format":)" + quote(v.format) + R"(,"compatibilityDate":)" + quote(v.compatibilityDate) +
      R"(,"mainModule":)" + quote(v.mainModule) + R"(,"assets":)" + (v.assets ? "true" : "false") +
      R"(,"secrets":)" + strings(v.secrets);
  if (v.hasDurableObjects())
    out += R"(,"durableObjects":)" + durableObjectsJson(v) + R"(,"classes":)" + durableClassesJson(v);
  return out + "}";
}

// Keep a request-local cache of checked definitions and lengths. No
// plaintext is retained and no key is looked up outside this manifest.
struct Inspection {
  const WorkerSnapshot& view;
  std::span<const SecretsKey> keys;
  const WorkerRoutes& routes;
  std::map<std::string, VersionDefinition> active;
  std::map<std::string, Lengths> lengths;

  const Lengths& available(const std::string& name) {
    auto [it, inserted] = lengths.try_emplace(name);
    if (inserted) it->second = secretLengths(view.manifest, name, keys);
    return it->second;
  }

  const VersionDefinition& current(const std::string& name, const Worker& w) {
    auto [it, inserted] = active.try_emplace(name);
    if (inserted) it->second = verified(view, name, w.active->versionId);
    return it->second;
  }

  // A service binding needs code. Shared targets and cycles count once
  // toward the same closure bound that applies when serving a Worker.
  std::string problem(const std::string& root, Names& missing) {
    auto& m = view.manifest;
    std::set<std::string> seen;
    auto visit = [&](auto&& self, const std::string& name) -> std::string {
      if (!seen.insert(name).second) return {};
      if (seen.size() > MAX_DEPLOYMENT_CLOSURE) return "deployment closure exceeds limit 64";
      auto w = findWorker(m, name);
      if (!w || !w->active)
        return name == root ? "no active version" : "Binding target has no active version: " + name;
      auto& v = current(name, *w);
      if (name != root && !v.hasCode()) return "Binding target has no Worker code: " + name;
      auto& sizes = available(name);
      for (auto& label: v.secrets) {
        auto it = sizes.find(label);
        if (keys.empty() || it == sizes.end() || !it->second) {
          if (name != root) return "Binding target is missing a secret: " + name;
          missing.push_back(label);
        }
      }
      if (!missing.empty()) {
        std::string issue = missing.size() == 1 ? "missing secret: " : "missing secrets: ";
        for (size_t i = 0; i < missing.size(); ++i) issue += (i ? ", " : "") + missing[i];
        return issue;
      }
      for (auto& b: v.bindings) {
        if (b.assets) continue;
        auto issue = self(self, workerNameOf(b.workerId));
        if (!issue.empty()) return issue;
      }
      return {};
    };
    return visit(visit, root);
  }

  std::string describe(const std::string& name, const Worker& w) {
    auto& m = view.manifest;
    Names missing;
    auto reason = problem(name, missing);
    auto out = R"({"tenant":)" + quote(m.tenantId) + R"(,"worker":)" + quote(name) +
        R"(,"workerId":)" + quote(workerFullId(m.tenantId, name)) + R"(,"activeVersion":)" +
        (w.active ? quote(w.active->versionId) : "null") +
        R"(,"valid":)" + (reason.empty() ? "true" : "false") +
        R"(,"reason":)" + (reason.empty() ? "null" : quote(reason)) +
        R"(,"limits":)" + (w.active ? workerLimitsJson(w.active->limits) : "{}");
    if (!missing.empty()) out += R"(,"missingSecrets":)" + strings(missing);

    std::vector<std::pair<uint64_t, std::string>> order;
    for (auto& [label, version]: w.versions) order.emplace_back(version.uploadedRevision, label);
    std::ranges::sort(order);
    out += R"(,"versions":[)";
    for (auto& [revision, label]: order) {
      if (out.back() != '[') out += ',';
      if (w.active && w.active->versionId == label) out += versionJson(current(name, w), revision);
      else out += versionJson(verified(view, name, label), revision);
    }
    out += R"(],"routes":[)";
    for (auto& route: w.routes) {
      if (out.back() != '[') out += ',';
      // Disabling path routing restricts new routes. Stored prefixes still
      // serve subject to the ordinary tenant path and ownership checks.
      bool effective = reason.empty() && state::activeRoute(m, route,
          routes.defaultHost, routes.verified, true);
      out += R"({"host":)" + quote(route.host) + R"(,"pathPrefix":)" + quote(route.pathPrefix) +
          R"(,"effective":)" + (effective ? "true" : "false") + "}";
    }
    out += R"(],"secrets":)" + secretArray(w, available(name), false) + R"(,"namespaces":{)";
    for (auto& [cls, ns]: w.namespaces) {
      if (out.back() != '{') out += ',';
      auto visible = ns;
      if (m.status == "deleting") visible.status = "deleting";
      out += quote(cls) + ":" + manifestNamespaceJson(visible);
    }
    return out + "}}";
  }
};
}  // namespace

std::map<std::string, std::string> activeWorkerProblems(const WorkerSnapshot& view,
    std::span<const SecretsKey> keys) {
  WorkerRoutes none{};
  Inspection read{view, keys, none};
  std::map<std::string, std::string> problems;
  for (const auto& [name, worker]: view.manifest.workers) {
    if (!worker.active) continue;
    Names missing;
    auto reason = read.problem(name, missing);
    if (!reason.empty()) problems.emplace(name, std::move(reason));
  }
  return problems;
}

ApiAnswer inspectWorkers(const WorkerSnapshot& view, std::span<const SecretsKey> keys, const WorkerRoutes& routes,
    std::optional<std::string> worker) {
  auto& m = view.manifest;
  Inspection read{view, keys, routes};
  if (worker) {
    if (!apiName(*worker)) return ApiAnswer::error(400, "INVALID_REQUEST", "invalid Worker name");
    auto w = findWorker(m, *worker);
    if (!w) return missingWorker(workerFullId(m.tenantId, *worker));
    return ApiAnswer::ok(read.describe(*worker, *w));
  }
  auto out = R"({"tenant":)" + quote(m.tenantId) + R"(,"revision":)" + quote(std::to_string(m.revision)) +
      R"(,"generation":)" + std::to_string(m.generation) + R"(,"workers":[)";
  for (auto& [name, w]: m.workers) {
    if (out.back() != '[') out += ',';
    out += read.describe(name, w);
  }
  return ApiAnswer::ok(out + "]}");
}

ApiAnswer inspectSecrets(const Manifest& m, std::span<const SecretsKey> keys, std::string worker,
    std::optional<std::string> secret, state::MemberFeatures::Role role) {
  if (!validWorkerName(worker, role) || (secret && !environmentName(*secret)))
    return ApiAnswer::error(400, "INVALID_REQUEST", "invalid Worker or secret name");
  auto w = findWorker(m, worker);
  auto id = workerFullId(m.tenantId, worker);
  auto out = R"({"workerId":)" + quote(id);
  if (secret) {
    if (!w || !w->secrets.contains(*secret)) return missingSecret(*secret);
    auto length = secretLength(m, worker, *secret, w->secrets.at(*secret), keys);
    return ApiAnswer::ok(out + "," + secretFields(*w, *secret, length, true) + "}");
  }
  if (!w) return missingWorker(id);
  return ApiAnswer::ok(out + R"(,"revision":)" + quote(std::to_string(m.revision)) +
      R"(,"secrets":)" + secretArray(*w, secretLengths(m, worker, keys), true) + "}");
}
}  // namespace coworkerd::control
