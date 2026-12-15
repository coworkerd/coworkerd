#include "tenant-identity.h"

#include <kj/debug.h>

#include <charconv>

namespace coworkerd::control {
namespace {
constexpr kj::Exception::DetailTypeId QUOTA = 0x636f776b2d717461ull;
constexpr kj::Exception::DetailTypeId MANIFEST_SIZE = 0x636f776b2d73697aull;

[[noreturn]] void refuse(kj::Exception::DetailTypeId type, const char* field,
    uint64_t attempted, uint64_t limit) {
  auto reason = kj::str(field, ": attempted ", attempted, ", limit ", limit);
  auto error = KJ_EXCEPTION(FAILED, reason);
  error.setDetail(type, kj::heapArray(reason.asBytes()));
  kj::throwFatalException(kj::mv(error));
}
}  // namespace

TenantCreation tenantCreation(json::Json::Reader body) {
  KJ_REQUIRE(body.isObject(), "expected a tenant object");
  TenantCreation result;
  std::optional<std::string> name;
  for (auto entry: body.getObject()) {
    auto key = entry.getName();
    if (key != "name" && key != "id" && key != "note") continue;
    auto& field = key == "name" ? name : key == "id" ? result.id : result.note;
    KJ_REQUIRE(!field && entry.getValue().isString(), "expected one string", key);
    auto text = entry.getValue().getString();
    field.emplace(text.begin(), text.size());
  }
  KJ_REQUIRE(!name || !result.id || name == result.id, "conflicting tenant id and name");
  if (!result.id) result.id = std::move(name);
  if (result.id) {
    KJ_REQUIRE(state::validTenantId(*result.id) && *result.id != DEFAULT_TENANT, "invalid tenant id");
  }
  return result;
}

kj::Promise<state::CreatedTenant> TenantCreation::start(state::TenantRegistry& registry, uint64_t now) const {
  return state::createTenant(registry, id, now);
}

void TenantCreation::initialize(state::Manifest& m) const {
  KJ_REQUIRE(m.revision == 1 && m.status == "active" && state::validTenantId(m.tenantId) &&
      m.tenantId != DEFAULT_TENANT && (!id || *id == m.tenantId), "wrong initial tenant");
  m.note = note;
}

void applyManifestQuotas(state::ManifestQuotas& quotas, json::Json::Reader body) {
  auto candidate = quotas;
  applyTenantQuotas(candidate, body, &candidate.secretBytes);
  quotas = candidate;
}

std::string tenantApiJson(const state::Manifest& m, const InventoryAccess& access) {
  KJ_REQUIRE(state::validTenantId(m.tenantId), "invalid tenant id");
  auto scope = std::get_if<TenantScope>(&access);
  KJ_REQUIRE(std::holds_alternative<InventoryAdmin>(access) ||
      (scope && scope->id == m.tenantId && m.tenantId != DEFAULT_TENANT), "wrong tenant scope");
  TenantRecord t;
  t.name = m.tenantId;
  t.status = m.status;
  t.createdAtUnixMs = m.createdAtUnixMs;
  t.updatedAtUnixMs = m.updatedAtUnixMs;
  for (const auto& [host, pair]: m.hostnames) t.hostnames.push_back(host);
  t.quotas = m.quotas;
  t.defaultLimits = m.defaultLimits;
  t.deletion = m.deletion;
  t.outbound = m.outbound;
  t.privateNetwork = m.privateNetwork;
  return tenantApiRecordJson(t, scope != nullptr, m.note, m.quotas.secretBytes);
}

kj::Promise<std::string> tenantListJson(TenantInventory& inventory, InventoryAdmin admin,
    std::optional<std::string> limit, std::string cursor) {
  uint32_t n = 1000;
  if (limit) {
    auto end = limit->data() + limit->size();
    auto [ptr, ec] = std::from_chars(limit->data(), end, n);
    KJ_REQUIRE(ec == std::errc{} && ptr == end && n >= 1 && n <= 1000, "limit must be 1 to 1000");
  }
  std::string out = R"({"tenants":[)";
  auto next = co_await inventory.visitPage(admin, std::move(cursor), n, [&](const state::Manifest& m) {
    if (out.back() != '[') out += ',';
    out += tenantApiJson(m, admin);
    return kj::READY_NOW;
  });
  out += R"(],"cursor":)" + json::quote(next) + "}";
  co_return out;
}

std::optional<TenantRefusal> tenantRefusal(const kj::Exception& error) {
  KJ_IF_SOME(detail, error.getDetail(QUOTA)) {
    return TenantRefusal{422, "QUOTA_EXCEEDED", std::string(detail.asChars().begin(), detail.size())};
  }
  KJ_IF_SOME(detail, error.getDetail(MANIFEST_SIZE)) {
    return TenantRefusal{413, "MANIFEST_TOO_LARGE", std::string(detail.asChars().begin(), detail.size())};
  }
  return std::nullopt;
}

void reportTenantLimit(state::ManifestError error, const state::Manifest& m, state::ManifestLimits limits) {
  using Error = state::ManifestError;
  if (error == Error::TOO_LARGE) {
    refuse(MANIFEST_SIZE, "manifest bytes", state::encodedManifestSize(m), limits.encodedBytes);
  }
  if (error != Error::SECRETS && error != Error::SECRET_BYTES) return;
  uint64_t count = 0, bytes = 0;
  for (const auto& [worker, w]: m.workers) {
    count += w.secrets.size();
    for (const auto& [key, secret]: w.secrets) bytes += state::sealedBytes(secret);
  }
  if (count > m.quotas.secrets) refuse(QUOTA, "secrets", count, m.quotas.secrets);
  if (bytes > m.quotas.secretBytes) refuse(QUOTA, "secretBytes", bytes, m.quotas.secretBytes);
}

std::string encodeTenantWrite(const state::Manifest& m, state::ManifestLimits limits) {
  auto result = state::tryEncodeManifest(m, limits);
  if (auto error = std::get_if<state::ManifestError>(&result)) {
    reportTenantLimit(*error, m, limits);
    KJ_FAIL_REQUIRE("tenant manifest cannot be published");
  }
  return std::get<std::string>(std::move(result));
}
}  // namespace coworkerd::control
