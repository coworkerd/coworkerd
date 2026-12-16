#pragma once

#include "bucket-removal.h"
#include "registration-response.h"

namespace coworkerd::control {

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
    co_return ApiAnswer::ok(body + R"({"name":)" + json::quote(name) +
        R"(,"namespaceId":)" + json::quote(selected->id) + R"(,"status":"deleting","shards":)" +
        std::to_string(selected->shards) + R"(,"createdRevision":)" +
        json::quote(std::to_string(selected->createdRevision)) + "}}");
  } catch (const kj::Exception& error) {
    co_return tenantRequest::failure(error);
  }
}

}  // namespace coworkerd::control
