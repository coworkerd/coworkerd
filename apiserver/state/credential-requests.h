#pragma once

#include "../control.h"
#include "bucket-writer.h"
#include "list-query.h"
#include "state/number-tokens.h"
#include "support.h"

#include <capnp/message.h>

#include <strings.h>

namespace coworkerd::control {

// The admitted API owns this binding. The registry supplies only its
// stateless per-key store. Each listing keeps its own progress guard.
template <typename Objects>
class CredentialRequests final {
public:
  explicit CredentialRequests(BucketWriter<Objects>& writer)
      : writer(writer), registry(writer.reader.names, writer.markers, writer.expected, writer.local, 0),
        keys(registry.credentials()) {
    KJ_REQUIRE(writer.local.role == state::MemberFeatures::CONTROL_PLANE, "expected the control plane");
  }
  KJ_DISALLOW_COPY_AND_MOVE(CredentialRequests);

  // Parse headers while they belong to the HTTP request. The configured
  // administrator stays local, including during a storage outage.
  kj::Promise<Authenticated> authenticate(const kj::HttpHeaders& headers, const std::string& administrator,
      uint64_t now) {
    if (writer.isStopped()) return unavailable();
    writer.requireReady();
    auto reason = bearerRefusal(administrator, headers);
    if (reason.empty() && !administrator.empty()) return Authenticated{Caller{true, {}, {}}, {}, "admin"};
    if (reason != "wrong") return denied(reason.empty() ? "malformed" : std::move(reason));
    // bearerRefusal returns "wrong" only for one well-formed Bearer value.
    std::string presented;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      if (name.size() == 13 && strncasecmp(name.cStr(), "authorization", 13) == 0)
        presented = std::string_view(value.begin(), value.size()).substr(7);
    });
    return tenantCaller(std::move(presented), now);
  }

  kj::Promise<ApiAnswer> create(Caller caller, std::string id, std::string body, uint64_t now) {
    if (!caller.admin || id == DEFAULT_TENANT) co_return forbidden();
    if (!state::validTenantId(id)) co_return invalid();
    std::string description;
    uint64_t expiry = 0;
    try {
      if (body.find_first_not_of(" \t\n\r") != body.npos) {
        capnp::MallocMessageBuilder message;
        auto root = message.initRoot<json::Json>();
        capnp::JsonCodec().decodeRaw(kj::arrayPtr(body.data(), body.size()), root);
        if (!root.isObject()) co_return invalid();
        state::NumberTokens numbers(body, root.asReader());
        bool described = false;
        for (auto field: root.asReader().getObject()) {
          auto name = field.getName();
          auto value = field.getValue();
          if (name == "description" && !described && value.isString()) {
            auto text = value.getString();
            if (text.size() > 200) co_return invalid();
            description.assign(text.begin(), text.size());
            described = true;
          } else if (name == "expiresAtUnixMs" && !expiry && value.isNumber()) {
            auto requested = state::exactInteger(numbers(value));
            // Expiry is a JSON number in both the record and the API.
            if (!requested || *requested <= now || *requested > 9007199254740991ull) co_return invalid();
            expiry = *requested;
          } else {
            co_return invalid();
          }
        }
      }
    } catch (const kj::Exception&) {
      co_return invalid();
    }
    try {
      if (auto error = co_await requireActive(id)) co_return std::move(*error);
      auto scope = "tenant:" + id;
      auto token = co_await issue(keys, id, scope, description, now, expiry);
      if (writer.isStopped()) co_return offline();
      co_return ApiAnswer::ok(R"({"keyId":)" + json::quote(token.keyId) +
          R"(,"credential":)" + json::quote(encodeToken(token)) +
          R"(,"scope":)" + json::quote(scope) + R"(,"description":)" + json::quote(description) +
          R"(,"createdAtUnixMs":)" + std::to_string(now) +
          R"(,"expiresAtUnixMs":)" + std::to_string(expiry) + "}");
    } catch (const kj::Exception& e) {
      co_return failure(e);
    }
  }

  kj::Promise<ApiAnswer> list(Caller caller, std::string id, std::string rawQuery) {
    if (!caller.admin || id == DEFAULT_TENANT) co_return forbidden();
    auto query = listQuery(rawQuery);
    if (!state::validTenantId(id) || !query) co_return invalid();
    try {
      if (auto error = co_await requireActive(id)) co_return std::move(*error);
      CredentialScan scan(keys, id, std::move(query->cursor));
      auto page = co_await scan.next(query->limit);
      if (writer.isStopped()) co_return offline();
      std::string out = R"({"tenant":)" + json::quote(id) + R"(,"credentials":[)";
      for (const auto& record: page.entries) {
        if (out.back() != '[') out += ',';
        out += R"({"keyId":)" + json::quote(record.keyId) + R"(,"scope":)" + json::quote(record.scope) +
            R"(,"description":)" + json::quote(record.description) +
            R"(,"createdAtUnixMs":)" + std::to_string(record.createdUnixMs) +
            R"(,"expiresAtUnixMs":)" + std::to_string(record.expiresUnixMs) +
            R"(,"revokedAtUnixMs":)" + std::to_string(record.revokedUnixMs.value_or(0)) + "}";
      }
      co_return ApiAnswer::ok(out + R"(],"cursor":)" + json::quote(page.continuation) + "}");
    } catch (const kj::Exception& e) {
      co_return failure(e);
    }
  }

  kj::Promise<ApiAnswer> revoke(Caller caller, std::string id, std::string keyId, uint64_t now) {
    if (!caller.mayAct(id) || id == DEFAULT_TENANT) co_return forbidden();
    if (!state::validTenantId(id) || keyId.size() != 16 ||
        keyId.find_first_not_of("0123456789abcdef") != keyId.npos) co_return invalid();
    try {
      if (auto error = co_await requireActive(id)) co_return std::move(*error);
      auto result = co_await revokeWithResult(keys, {id, keyId, now});
      if (writer.isStopped()) co_return offline();
      if (!result) co_return ApiAnswer::error(404, "CREDENTIAL_NOT_FOUND", "no such tenant credential");
      if (!(co_await keys.active(id)) || writer.isStopped()) co_return offline();
      co_return ApiAnswer::ok(R"({"keyId":)" + json::quote(keyId) + R"(,"revoked":true,"revokedAtUnixMs":)" +
          std::to_string(result->mark.revokedUnixMs) + (result->unchanged ? R"(,"unchanged":true})" : "}"));
    } catch (const kj::Exception& e) {
      co_return failure(e);
    }
  }

private:
  BucketWriter<Objects>& writer;
  BucketRegistry<Objects> registry;
  CredentialStore& keys;

  static ApiAnswer forbidden() { return ApiAnswer::error(403, "FORBIDDEN", "insufficient credential scope"); }
  static ApiAnswer invalid() { return ApiAnswer::error(400, "INVALID_REQUEST", "invalid credential request"); }
  static ApiAnswer offline() { return ApiAnswer::error(503, "STORAGE_UNAVAILABLE", "credential state unavailable"); }
  static ApiAnswer failure(const kj::Exception& e) {
    if (isWriteConflict(e)) return ApiAnswer::error(409, "CONFLICT", "credential or tenant changed");
    return offline();
  }

  static Authenticated denied(std::string kind) {
    return {std::nullopt, ApiAnswer::error(401, "UNAUTHORIZED",
        "this endpoint requires Authorization: Bearer <credential> (the administrator's or a tenant's)"),
        std::move(kind)};
  }
  static Authenticated unavailable() { return {std::nullopt, offline(), "storage"}; }

  kj::Promise<Authenticated> tenantCaller(std::string presented, uint64_t now) {
    auto token = decodeToken(presented);
    if (!token) co_return denied("wrong");
    try {
      co_await writer.check();
      auto identity = co_await authenticateCredential(keys, presented, {}, "tenant:" + token->tenantId, now);
      if (writer.isStopped()) co_return unavailable();
      if (!identity) co_return denied("wrong");
      co_return Authenticated{Caller{false, std::move(identity->tenantId), std::move(identity->keyId)}, {}, "tenant"};
    } catch (const kj::Exception&) {
      co_return unavailable();
    }
  }

  kj::Promise<std::optional<ApiAnswer>> requireActive(const std::string& id) {
    auto view = co_await writer.read(id);
    if (!view) co_return ApiAnswer::error(404, "TENANT_NOT_FOUND", "no such tenant");
    if (view->status != "active") co_return ApiAnswer::error(409, "CONFLICT", "tenant is closing");
    co_return std::nullopt;
  }
};

}  // namespace coworkerd::control
