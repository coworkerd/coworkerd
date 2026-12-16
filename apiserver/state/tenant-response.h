#pragma once

#include "bucket-writer.h"
#include "usage-response.h"

#include <functional>

namespace coworkerd::control {

inline std::string tenantResponseRecord(const state::Manifest& manifest, const InventoryAccess& access) {
  auto record = tenantApiJson(manifest, access);
  if (manifest.deletion.empty() || manifest.deletion == "null") {
    record.pop_back();
    record += R"(,"deletion":null})";
  }
  return record;
}

using TenantDay = std::function<kj::Promise<ApiAnswer>(std::string)>;

// GET /v1/tenants/{id}. The caller comes from authentication. Bind the
// record and all counts to one §5 read, independent of the accounting
// query. Do not retain the manifest across that separate request.
template <typename Objects>
kj::Promise<ApiAnswer> getTenant(BucketWriter<Objects>& writer, Caller caller, std::string id, TenantDay usage) {
  if (!state::validTenantId(id))
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid tenant id");
  if (!caller.mayAct(id) || (!caller.admin && id == DEFAULT_TENANT))
    co_return ApiAnswer::error(403, "FORBIDDEN", "wrong tenant scope");
  std::string reply;
  try {
    auto view = co_await writer.read(id);
    if (!view) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "there is no tenant " + id);
    InventoryAccess access = caller.admin ? InventoryAccess{InventoryAdmin{}} : InventoryAccess{TenantScope{caller.tenant}};
    uint64_t versions = 0, secrets = 0;
    for (const auto& [name, worker]: view->workers) {
      versions += worker.versions.size();
      secrets += worker.secrets.size();
    }
    reply = R"({"tenant":)" + tenantResponseRecord(*view, access) +
        R"(,"counts":{"workers":)" + std::to_string(view->workers.size()) +
        R"(,"versions":)" + std::to_string(versions) +
        R"(,"secrets":)" + std::to_string(secrets) + "}";
  } catch (const kj::Exception& e) {
    if (e.getDetail(TenantStorage::OVERSIZED_CANDIDATE_DETAIL) != kj::none)
      co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "tenant manifest exceeds the read budget");
    co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "tenant state unavailable");
  }
  ApiAnswer day;
  try {
    day = co_await usage(id);
  } catch (const kj::Exception& e) {
    if (e.getDetail(UsageResponse::COUNTER_OVERFLOW_DETAIL) != kj::none)
      co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "usage total exceeds the counter range");
    day.status = 503;
  }
  if (writer.isStopped()) co_return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "control writer stopped");
  co_return ApiAnswer::ok(reply + tenantUsageField(std::move(day)) + "}");
}

}  // namespace coworkerd::control
