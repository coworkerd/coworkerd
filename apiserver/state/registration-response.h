#pragma once

#include "tenant-response.h"

#include <capnp/message.h>

#include <set>
#include <string_view>
#include <variant>

namespace coworkerd::control {

namespace tenantRequest {

// The JSON decoder already checked structure, escapes and nesting. Use
// the member's ordinal to retain its original numbers, including after
// an escaped field name, a nested "quotas" or punctuation inside strings.
inline std::string_view memberValue(std::string_view body, size_t ordinal) {
  size_t depth = 0, begin = body.npos;
  bool quoted = false;
  for (size_t i = 0; i < body.size(); ++i) {
    auto c = body[i];
    if (quoted) {
      if (c == '\\') ++i;
      else if (c == '"') quoted = false;
    } else if (c == '"') {
      quoted = true;
    } else if (c == '[' || c == '{') {
      ++depth;
    } else if (depth == 1 && c == ':') {
      begin = i + 1;
    } else if (depth == 1 && (c == ',' || c == '}')) {
      KJ_REQUIRE(begin != body.npos, "missing tenant field");
      if (!ordinal) return body.substr(begin, i - begin);
      --ordinal;
      begin = body.npos;
    } else if (c == ']' || c == '}') {
      KJ_REQUIRE(depth, "invalid tenant field");
      --depth;
    }
  }
  KJ_FAIL_REQUIRE("missing tenant field");
}

// Only explicitly supplied fields replace values on a PATCH. Keep the
// original quota tokens so a competing revision can supply new defaults.
struct Fields {
  TenantCreation identity;
  std::optional<std::string> quotas;
  std::optional<std::set<std::string>> hostnames;
  std::optional<WorkerLimits> defaults;
  bool replaceOutbound = false;
  std::optional<TenantOutbound> outbound;
  std::optional<bool> privateNetwork;

  template <typename Record>
  void apply(Record& record) const {
    if (quotas) applyManifestQuotas(record.quotas, *quotas);
    if (defaults) record.defaultLimits = *defaults;
    if (replaceOutbound) record.outbound = outbound;
    if (privateNetwork) record.privateNetwork = *privateNetwork;
  }
};

inline Fields parse(std::string_view body, std::string_view defaultHost, bool creating) {
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  capnp::JsonCodec codec;
  codec.setMaxNestingDepth(TENANT_POLICY_JSON_DEPTH);
  codec.decodeRaw(kj::arrayPtr(body.data(), body.size()), root);
  KJ_REQUIRE(root.isObject(), "expected a tenant object");
  Fields result;
  if (creating) result.identity = tenantCreation(root.asReader());
  std::set<std::string> seen;
  size_t index = 0;
  for (auto entry: root.asReader().getObject()) {
    auto key = entry.getName();
    std::string name(key.begin(), key.size());
    KJ_REQUIRE(seen.insert(name).second, "repeated tenant field");
    auto value = entry.getValue();
    if (name == "quotas") {
      result.quotas = memberValue(body, index);
    } else if (name == "hostnames") {
      KJ_REQUIRE(value.isArray(), "expected hostnames");
      auto& hosts = result.hostnames.emplace();
      for (auto field: value.getArray()) {
        KJ_REQUIRE(field.isString(), "expected hostname");
        auto text = field.getString();
        std::string host(text.begin(), text.size());
        KJ_REQUIRE(hostnameValid(host) && host != defaultHost && hosts.insert(host).second,
            "invalid or repeated hostname");
      }
    } else if (name == "defaultLimits") {
      result.defaults = readWorkerLimits(value, true);
    } else if (name == "outbound") {
      result.replaceOutbound = true;
      result.outbound = readTenantOutbound(value);
    } else if (name == "egress") {
      TenantRecord record;
      applyTenantEgress(record, value);
      if (value.getObject().size()) result.privateNetwork = record.privateNetwork;
    } else {
      KJ_REQUIRE(creating && (name == "id" || name == "name" || name == "note"), "unknown tenant field");
    }
    ++index;
  }
  return result;
}

template <typename Record>
std::optional<ApiAnswer> checkLimits(const Record& result, bool submittingHosts) {
  // Every submitted name can require a fresh announcement. Reserve one
  // item for the revision in the same change before reserving an id.
  if (submittingHosts && result.hostnames.size() >= state::MAX_CHANGE_ITEMS)
    return ApiAnswer::error(422, "QUOTA_EXCEEDED", "hostnames: at most " +
        std::to_string(state::MAX_CHANGE_ITEMS - 1) + " names in one request");
  if (result.hostnames.size() > result.quotas.hostnames)
    return ApiAnswer::error(422, "QUOTA_EXCEEDED", "hostnames: above the tenant quota");
  if (result.defaultLimits.cpuMs > result.quotas.maxWorkerCpuMs ||
      result.defaultLimits.memoryMiB > result.quotas.maxWorkerMemoryMiB)
    return ApiAnswer::error(422, "QUOTA_EXCEEDED", "defaultLimits: above the tenant quota");
  return {};
}

inline ApiAnswer receipt(const PublishedTenant& published) {
  auto record = tenantResponseRecord(published.manifest, InventoryAdmin{});
  return ApiAnswer::ok(R"({"tenant":)" + record +
      R"(,"revision":)" + json::quote(std::to_string(published.manifest.revision)) +
      R"(,"change":)" + published.changeJson() + "}");
}

inline ApiAnswer failure(const kj::Exception& error) {
  if (auto attempt = state::tenantWriteAttempt(error)) {
    auto reply = ApiAnswer::error(503, "DEPLOYMENT_OUTCOME_UNKNOWN", "read the tenant before retrying");
    reply.body = R"({"code":"DEPLOYMENT_OUTCOME_UNKNOWN","reason":)" + json::quote(reply.reason) +
        R"(,"tenantId":)" + json::quote(attempt->tenantId);
    if (attempt->revision)
      reply.body += R"(,"attemptedRevision":)" + json::quote(std::to_string(*attempt->revision));
    reply.body += '}';
    return reply;
  }
  if (auto limit = tenantRefusal(error))
    return ApiAnswer::error(limit->status, limit->code, limit->reason);
  if (isWriteConflict(error))
    return ApiAnswer::error(409, "CONFLICT", error.getDescription().cStr());
  return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "tenant write unavailable");
}

}  // namespace tenantRequest

// Administrator POST /v1/tenants. Use only the proposal attached to the
// confirmed publication. A new read may already refer to a later edit.
template <typename Objects>
kj::Promise<ApiAnswer> registerTenant(BucketWriter<Objects>& writer, Caller caller, std::string body,
    uint64_t started = BucketWriter<Objects>::nowUnixMs()) {
  if (!writer.servesApi() || !caller.admin) co_return ApiAnswer::error(403, "FORBIDDEN", "administrator required");
  TenantRegistrationRequest request;
  try {
    auto fields = tenantRequest::parse(body, writer.defaultHostname(), true);
    request.identity = std::move(fields.identity);
    fields.apply(request);
    if (fields.hostnames) request.hostnames.assign(fields.hostnames->begin(), fields.hostnames->end());
    if (auto refused = tenantRequest::checkLimits(request, true)) co_return std::move(*refused);
  } catch (const kj::Exception&) {
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid tenant registration");
  }
  try {
    auto result = co_await writer.create(std::move(request), started);
    if (auto refused = std::get_if<state::CreatedTenant>(&result)) {
      if (refused->result == state::Creation::INVALID_ID)
        co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid tenant id");
      co_return ApiAnswer::error(409, "CONFLICT",
          refused->result == state::Creation::DELETED ? "tenant id permanently deleted" : "tenant already exists");
    }
    co_return tenantRequest::receipt(std::get<PublishedTenant>(result));
  } catch (const kj::Exception& e) {
    co_return tenantRequest::failure(e);
  }
}

}  // namespace coworkerd::control
