#pragma once

#include "../control.h"
#include "bucket-writer.h"

#include <capnp/message.h>

#include <set>
#include <string_view>
#include <variant>

namespace coworkerd::control {

namespace tenantPost {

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

inline std::variant<TenantRegistrationRequest, ApiAnswer> parse(std::string_view body, std::string_view defaultHost) {
  capnp::MallocMessageBuilder message;
  auto root = message.initRoot<json::Json>();
  capnp::JsonCodec codec;
  codec.setMaxNestingDepth(TENANT_POLICY_JSON_DEPTH);
  codec.decodeRaw(kj::arrayPtr(body.data(), body.size()), root);
  TenantRegistrationRequest result;
  result.identity = tenantCreation(root.asReader());
  std::set<std::string> seen, hosts;
  size_t index = 0;
  for (auto entry: root.asReader().getObject()) {
    auto key = entry.getName();
    std::string name(key.begin(), key.size());
    KJ_REQUIRE(seen.insert(name).second, "repeated tenant field");
    auto value = entry.getValue();
    if (name == "quotas") {
      applyManifestQuotas(result.quotas, memberValue(body, index));
    } else if (name == "hostnames") {
      KJ_REQUIRE(value.isArray(), "expected hostnames");
      for (auto field: value.getArray()) {
        KJ_REQUIRE(field.isString(), "expected hostname");
        auto text = field.getString();
        std::string host(text.begin(), text.size());
        KJ_REQUIRE(hostnameValid(host) && host != defaultHost && hosts.insert(host).second,
            "invalid or repeated hostname");
      }
      result.hostnames.assign(hosts.begin(), hosts.end());
    } else if (name == "defaultLimits") {
      result.defaultLimits = readWorkerLimits(value, true);
    } else if (name == "outbound") {
      result.outbound = readTenantOutbound(value);
    } else if (name == "egress") {
      TenantRecord record;
      applyTenantEgress(record, value);
      result.privateNetwork = record.privateNetwork;
    } else {
      KJ_REQUIRE(name == "id" || name == "name" || name == "note", "unknown tenant field");
    }
    ++index;
  }
  if (result.hostnames.size() > result.quotas.hostnames)
    return ApiAnswer::error(422, "QUOTA_EXCEEDED", "hostnames exceed the tenant quota");
  if (result.defaultLimits.cpuMs > result.quotas.maxWorkerCpuMs ||
      result.defaultLimits.memoryMiB > result.quotas.maxWorkerMemoryMiB)
    return ApiAnswer::error(422, "QUOTA_EXCEEDED", "default limits exceed the tenant quota");
  return result;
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
  return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "tenant registration unavailable");
}

}  // namespace tenantPost

// Administrator POST /v1/tenants. Use only the proposal attached to the
// confirmed publication. A new read may already refer to a later edit.
template <typename Objects>
kj::Promise<ApiAnswer> registerTenant(BucketWriter<Objects>& writer, Caller caller, std::string body) {
  if (!caller.admin) co_return ApiAnswer::error(403, "FORBIDDEN", "administrator required");
  TenantRegistrationRequest request;
  try {
    auto parsed = tenantPost::parse(body, writer.defaultHostname());
    if (auto refused = std::get_if<ApiAnswer>(&parsed)) co_return std::move(*refused);
    request = std::move(std::get<TenantRegistrationRequest>(parsed));
  } catch (const kj::Exception&) {
    co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid tenant registration");
  }
  try {
    auto result = co_await writer.create(std::move(request));
    if (auto refused = std::get_if<state::CreatedTenant>(&result)) {
      if (refused->result == state::Creation::INVALID_ID)
        co_return ApiAnswer::error(400, "INVALID_REQUEST", "invalid tenant id");
      co_return ApiAnswer::error(409, "CONFLICT",
          refused->result == state::Creation::DELETED ? "tenant id permanently deleted" : "tenant already exists");
    }
    auto& created = std::get<PublishedTenant>(result);
    auto record = tenantApiJson(created.manifest, InventoryAdmin{});
    record.pop_back();
    record += R"(,"deletion":null})";
    co_return ApiAnswer::ok(R"({"tenant":)" + record +
        R"(,"revision":)" + json::quote(std::to_string(created.manifest.revision)) +
        R"(,"change":)" + created.changeJson() + "}");
  } catch (const kj::Exception& e) {
    co_return tenantPost::failure(e);
  }
}

}  // namespace coworkerd::control
