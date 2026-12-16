#pragma once

#include "bucket-removal.h"
#include "registration-response.h"

namespace coworkerd::control {

inline std::string namespaceFields(const ManifestNamespace& entry, bool closing) {
  return R"("namespaceId":)" + json::quote(entry.id) +
      R"(,"status":)" + json::quote(closing ? "deleting" : entry.status) +
      R"(,"shards":)" + std::to_string(entry.shards) +
      R"(,"createdRevision":)" + json::quote(std::to_string(entry.createdRevision));
}

inline std::string namedNamespace(const std::string& name, const ManifestNamespace& entry, bool closing) {
  return R"({"name":)" + json::quote(name) + "," + namespaceFields(entry, closing) + "}";
}

// A database and a class both consume one slot. A retry can find the
// previous manifest while its notice is still missing. Announce that
// revision, keeping its registered identity and any restore receipt.
template <typename Objects>
kj::Promise<ApiAnswer> createTenantDatabase(BucketWriter<Objects>& writer, Caller caller,
    std::string tenant, std::string name, uint64_t started) {
  if (!writer.servesApi() || !caller.mayAct(tenant) || tenant == DEFAULT_TENANT)
    co_return ApiAnswer::error(403, "FORBIDDEN", "cannot create a database for this tenant");
  if (!state::validTenantId(tenant) || !apiName(name))
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid database target");
  std::optional<ApiAnswer> refusal;
  try {
    if (!(co_await writer.read(tenant)))
      co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "no such tenant");
    auto result = co_await writer.publishOrAnnounce(tenant, [&](const state::Manifest& base) {
      if (!base.revision || base.status != "active") failConflict("tenant is closing");
      Revision edit{base};
      if (auto found = base.databases.find(name); found != base.databases.end()) {
        if (found->second.status != "active") failConflict("database is being restored or deleted");
        return edit;
      }
      size_t count = base.databases.size() + 1;
      for (auto& [worker, entry]: base.workers) count += entry.namespaces.size();
      if (count > base.quotas.durableObjectNamespaces) {
        refusal = ApiAnswer::error(422, "QUOTA_EXCEEDED", "durableObjectNamespaces: attempted " +
            std::to_string(count) + ", limit " + std::to_string(base.quotas.durableObjectNamespaces));
        failConflict("database quota exceeded");
      }
      KJ_REQUIRE(base.revision < UINT64_MAX, "no next tenant revision");
      auto& db = edit.manifest.databases[name];
      db.id = state::randomNamespaceId();
      db.createdRevision = base.revision + 1;
      edit.registrations.push_back({db.id, tenant, state::NamespaceRegistration::DATABASE, db.shards, 0});
      edit.manifest.updatedAtUnixMs = std::max(started, base.updatedAtUnixMs);
      return edit;
    });
    auto& db = result.manifest.databases.at(name);
    requireStorage(result.change && (co_await writer.activeNamespace(tenant, db, state::NamespaceRegistration::DATABASE)),
        "database registration unavailable");
    co_return ApiAnswer::ok(R"({"tenant":)" + json::quote(tenant) +
        R"(,"revision":)" + json::quote(std::to_string(result.manifest.revision)) +
        R"(,"change":)" + result.changeJson() + R"(,"database":)" + namedNamespace(name, db, false) + "}");
  } catch (const kj::Exception& error) {
    co_return refusal ? std::move(*refusal) : tenantRequest::failure(error);
  }
}

// Listing projects one tenant revision. Only an exact lookup may use
// the namespace id to read object data or dispatch a SQL request.
struct NamespaceAnswer {
  ApiAnswer response;
  std::optional<std::string> activeId;
};

template <typename Objects>
kj::Promise<NamespaceAnswer> readTenantNamespaces(BucketWriter<Objects>& writer, Caller caller, std::string tenant,
    std::optional<std::string> worker = {}, std::optional<std::string> name = {}) {
  using Record = state::NamespaceRegistration;
  if (!writer.servesApi() || !caller.mayAct(tenant))
    co_return NamespaceAnswer{ApiAnswer::error(403, "FORBIDDEN", "cannot read this tenant")};
  if (!state::validTenantId(tenant) || (worker && !apiName(*worker)) ||
      (name && !(worker ? environmentName(*name) : apiName(*name))))
    co_return NamespaceAnswer{ApiAnswer::error(400, "INVALID_REQUEST", "invalid namespace target")};
  try {
    auto head = co_await writer.read(tenant);
    if (!head) co_return NamespaceAnswer{ApiAnswer::error(404, "TENANT_NOT_FOUND", "no such tenant")};
    bool closing = head->status != "active";
    auto body = R"({"tenant":)" + json::quote(tenant);
    if (worker) {
      if (!head->workers.contains(*worker))
        co_return NamespaceAnswer{ApiAnswer::error(404, "NOT_FOUND", "no such Worker")};
      body += R"(,"worker":)" + json::quote(*worker);
    }
    const ManifestNamespace* selected = nullptr;
    auto project = [&](const auto& entries) {
      if (name) {
        auto it = entries.find(*name);
        if (it != entries.end()) selected = &it->second;
      } else {
        body += worker ? R"(,"namespaces":[)" : R"(,"databases":[)";
        for (auto& [label, entry]: entries) {
          if (body.back() != '[') body += ',';
          body += namedNamespace(label, entry, closing);
        }
        body += "]}";
      }
    };
    if (worker) project(head->workers.at(*worker).namespaces);
    else project(head->databases);
    if (!name) co_return NamespaceAnswer{ApiAnswer::ok(std::move(body))};
    if (!selected) co_return NamespaceAnswer{ApiAnswer::error(404, "NOT_FOUND", "no such namespace")};
    std::optional<std::string> active;
    if (!closing && selected->status == "active") {
      auto kind = worker ? Record::CLASS : Record::DATABASE;
      requireStorage(co_await writer.activeNamespace(tenant, *selected, kind), "namespace registration unavailable");
      active = selected->id;
    }
    if (worker) body += R"(,"className":)" + json::quote(*name) + "," + namespaceFields(*selected, closing);
    else body += R"(,"database":)" + namedNamespace(*name, *selected, closing);
    co_return NamespaceAnswer{ApiAnswer::ok(body + "}"), std::move(active)};
  } catch (const kj::Exception&) {
    co_return NamespaceAnswer{ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "cannot read tenant namespaces")};
  }
}

// DELETE a database or a Worker's class. Resolve the name exactly once.
// A concurrent release can give that name to a different namespace before
// the registration lookup or a conditional write finishes.
template <typename Objects>
kj::Promise<ApiAnswer> deleteTenantNamespace(BucketWriter<Objects>& writer, Caller caller, std::string tenant,
    std::optional<std::string> worker, std::string name, uint64_t started) {
  if (!writer.servesApi() || !caller.mayAct(tenant) || tenant == DEFAULT_TENANT)
    co_return ApiAnswer::error(403, "FORBIDDEN", "cannot delete this tenant's namespace");
  if (!state::validTenantId(tenant) || (worker ? !apiName(*worker) || !environmentName(name) : !apiName(name)))
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid namespace target");

  using Record = state::NamespaceRegistration;
  try {
    auto head = co_await writer.read(tenant);
    if (!head) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "there is no tenant " + tenant);
    if (head->status != "active") co_return ApiAnswer::error(409, "CONFLICT", "tenant is not active");
    std::optional<ManifestNamespace> selected;
    if (worker) {
      auto it = head->workers.find(*worker);
      if (it != head->workers.end()) {
        auto entry = it->second.namespaces.find(name);
        if (entry != it->second.namespaces.end()) selected = entry->second;
      }
    } else {
      auto entry = head->databases.find(name);
      if (entry != head->databases.end()) selected = entry->second;
    }
    if (!selected) co_return ApiAnswer::error(404, "NOT_FOUND", "no such namespace in this tenant");
    head.reset();

    BucketRemoval<Objects> removal(writer);
    auto release = co_await removal.releaseNamespace(tenant, worker ? Record::CLASS : Record::DATABASE,
        selected->id, started);
    requireStorage(release && release->change, "missing namespace release");
    auto body = R"({"tenant":)" + json::quote(tenant) +
        R"(,"revision":)" + json::quote(std::to_string(release->manifest.revision)) +
        R"(,"change":)" + release->changeJson();
    if (worker) body += R"(,"worker":)" + json::quote(*worker) + R"(,"namespace":)";
    else body += R"(,"database":)";
    co_return ApiAnswer::ok(body + namedNamespace(name, *selected, true) + "}");
  } catch (const kj::Exception& error) {
    co_return tenantRequest::failure(error);
  }
}

}  // namespace coworkerd::control
