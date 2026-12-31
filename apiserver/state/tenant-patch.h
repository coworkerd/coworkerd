#pragma once

#include "registration-response.h"

namespace coworkerd::control {

// Recompute against every winning revision. Keep existing pairs verbatim.
// Only the store can assign the sequence of a fresh claim.
inline std::optional<Revision> editTenant(const state::Manifest& base,
    const tenantRequest::Fields& fields, uint64_t now, std::optional<ApiAnswer>& refusal) {
  if (!base.revision) failConflict("missing tenant revision");
  if (base.status != "active") failConflict("tenant is closing");
  Revision edit{base};
  auto& next = edit.manifest;
  fields.apply(next);
  if (fields.hostnames) {
    const auto& wanted = *fields.hostnames;
    for (const auto& [name, worker]: base.workers) {
      for (const auto& route: worker.routes) {
        if (base.hostnames.contains(route.host) && !wanted.contains(route.host))
          failConflict("hostname " + route.host + " is still routed by a Worker");
      }
    }
    std::erase_if(next.hostnames, [&](const auto& pair) { return !wanted.contains(pair.first); });
    for (const auto& host: wanted) {
      auto [it, added] = next.hostnames.try_emplace(host);
      if (added) it->second.number = state::freshClaimNumber();
      // A retry can find the immutable pair but no hint or notice.
      // Ask TenantStore to verify it and finish publication in either case.
      edit.claims.push_back({host, base.tenantId, it->second.number, it->second.sequence});
    }
  }
  if (auto error = tenantRequest::checkLimits(next, fields.hostnames.has_value())) {
    refusal = std::move(*error);
    failConflict("tenant quota exceeded");
  }
  if (next == base && edit.claims.empty()) return {};
  if (next != base) next.updatedAtUnixMs = std::max(base.updatedAtUnixMs, now);
  return edit;
}

// Administrator PATCH /v1/tenants/{id}. Check the target before following
// a new policy. Edits to other fields leave that dependency alone.
template <typename Objects>
kj::Promise<ApiAnswer> patchTenant(BucketWriter<Objects>& writer, Caller caller,
    std::string id, std::string body, uint64_t now) {
  if (!writer.servesApi() || !caller.admin || id == DEFAULT_TENANT)
    co_return ApiAnswer::error(403, "FORBIDDEN", "administrator and ordinary tenant required");
  if (!state::validTenantId(id))
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid tenant id");
  tenantRequest::Fields fields;
  try {
    fields = tenantRequest::parse(body, writer.defaultHostname(), false);
    if (fields.quotas) {
      state::ManifestQuotas check;
      applyManifestQuotas(check, *fields.quotas);
    }
  } catch (const kj::Exception&) {
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid tenant update");
  }
  std::optional<ApiAnswer> refusal;
  try {
    for (;;) {
      auto target = co_await writer.read(id);
      if (!target) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "there is no tenant " + id);
      if (target->status != "active") failConflict("tenant is closing");
      const auto checked = target->revision;
      target.reset();
      if (fields.outbound) co_await writer.checkOutbound(*fields.outbound);
      // Only a proven new base can restart policy validation. In particular
      // a concurrent activation in this tenant can add a binding collision.
      auto published = co_await writer.publish(id, [&](const state::Manifest& base) -> std::optional<Revision> {
        if (fields.outbound && base.revision != checked) return {};
        return editTenant(base, fields, now, refusal);
      });
      if (fields.outbound && !published.change && published.manifest.revision != checked) continue;
      // An explicit same-value retry can meet an edit committed before
      // its notice. Return a fresh position without creating a revision.
      if (!published.change && (fields.quotas || fields.defaults || fields.replaceOutbound ||
          fields.privateNetwork || fields.hostnames)) {
        co_await writer.announceCurrent(published);
      }
      co_return tenantRequest::receipt(published);
    }
  } catch (const kj::Exception& e) {
    if (refusal) co_return std::move(*refusal);
    co_return tenantRequest::failure(e);
  }
}

}  // namespace coworkerd::control
