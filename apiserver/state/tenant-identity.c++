#include "tenant-identity.h"

#include <capnp/message.h>
#include <kj/debug.h>

#include <charconv>
#include <set>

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

namespace {
// The JSON decoder has checked the grammar. Move the decimal point in
// decimal digits so 30.0 and 3e1 still work, but 29.999999999999999 fails.
uint64_t exactQuota(std::string_view token, kj::StringPtr name) {
  auto e = token.find_first_of("eE");
  auto significand = token.substr(0, e);
  auto dot = significand.find('.');
  auto whole = significand.substr(0, dot);
  auto fraction = dot == token.npos ? std::string_view{} : significand.substr(dot + 1);
  KJ_REQUIRE(!whole.empty() && whole.front() != '-' && (whole.size() == 1 || whole.front() != '0') &&
      (dot == token.npos || !fraction.empty()), "invalid quota", name);
  int64_t exponent = 0;
  if (e != token.npos) {
    auto power = token.substr(e + 1);
    if (power.starts_with('+')) power.remove_prefix(1);
    auto end = power.data() + power.size();
    auto [p, ec] = std::from_chars(power.data(), end, exponent);
    KJ_REQUIRE(ec == std::errc{} && p == end, "invalid quota exponent", name);
  }
  std::string digits(whole);
  digits += fraction;
  auto first = digits.find_first_not_of('0');
  auto last = digits.find_last_not_of('0');
  KJ_REQUIRE(first != digits.npos, "quota must be positive", name);
  // At most 20 significant and trailing digits fit an unsigned 64-bit value.
  auto point = static_cast<int64_t>(whole.size());
  KJ_REQUIRE(exponent > static_cast<int64_t>(last) - point &&
      exponent <= static_cast<int64_t>(first) + 20 - point, "expected a positive integer quota", name);
  digits.resize(point + exponent, '0');
  uint64_t result;
  auto end = digits.data() + digits.size();
  auto [p, ec] = std::from_chars(digits.data() + first, end, result);
  KJ_REQUIRE(ec == std::errc{} && p == end, "quota out of range", name);
  return result;
}
}  // namespace

void applyManifestQuotas(state::ManifestQuotas& quotas, std::string_view quotaJson) {
  capnp::MallocMessageBuilder message;
  auto object = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(quotaJson.data(), quotaJson.size()), object);
  KJ_REQUIRE(object.isObject(), "quotas is an object");
  auto candidate = quotas;
  std::set<std::string> seen;
  for (auto entry: object.asReader().getObject()) {
    auto key = entry.getName();
    std::string name(key.begin(), key.size());
    KJ_REQUIRE(seen.insert(name).second, "duplicate quota", key);
    KJ_REQUIRE(entry.getValue().isNumber(), "expected a positive integer quota", key);
    // Quotas is a flat object of numbers. No accepted key contains a colon,
    // so each separator starts the next value, in decoder order.
    auto colon = quotaJson.find(':');
    KJ_REQUIRE(colon != quotaJson.npos && name.find(':') == name.npos, "invalid quota", key);
    quotaJson.remove_prefix(colon + 1);
    auto start = quotaJson.find_first_not_of(" \t\r\n");
    KJ_REQUIRE(start != quotaJson.npos, "missing quota", key);
    quotaJson.remove_prefix(start);
    auto end = quotaJson.find_first_of(" \t\r\n,}");
    KJ_REQUIRE(end != quotaJson.npos, "incomplete quota", key);
    auto value = exactQuota(quotaJson.substr(0, end), key);
    quotaJson.remove_prefix(end);
    if (name == "secretBytes") candidate.secretBytes = value;
    else setTenantQuota(candidate, name, value);
  }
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
    KJ_REQUIRE(ec == std::errc{} && ptr == end, "limit must be 1 to 1000");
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
  if (error == Error::VERSIONS || error == Error::ROUTES) {
    uint64_t versions = 0, routes = 0;
    for (const auto& [name, w]: m.workers) {
      // Match the codec's first failing check, but report the full
      // candidate count even if it crossed the aggregate limit earlier.
      if (error == Error::VERSIONS && versions <= limits.versions &&
          w.versions.size() > m.quotas.versionsPerWorker) {
        refuse(QUOTA, "versionsPerWorker", w.versions.size(), m.quotas.versionsPerWorker);
      }
      versions += w.versions.size();
      routes += w.routes.size();
    }
    if (error == Error::VERSIONS) refuse(QUOTA, "versions", versions, limits.versions);
    refuse(QUOTA, "routes", routes, limits.routes);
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

namespace {
state::Manifest firstDeletion(const state::Manifest& m) {
  KJ_REQUIRE(m.revision < state::MAX_COUNTER, "tenant manifest revision exhausted");
  auto next = m;
  state::markTenantDeleting(next);
  ++next.revision;
  return next;
}
}  // namespace

void checkDeletionSize(const state::Manifest& m, state::ManifestLimits limits) {
  if (m.tenantId == DEFAULT_TENANT) {
    KJ_REQUIRE(m.status == "active", "cannot delete the system tenant");
    return;
  }
  if (m.status == "deleting") return;
  // Writer and computation have fixed widths. Releasing hostnames
  // can more than offset the growth in status and revision.
  auto required = state::encodedManifestSize(firstDeletion(m));
  if (required > limits.encodedBytes) {
    refuse(MANIFEST_SIZE, "deleting manifest bytes", required, limits.encodedBytes);
  }
}

state::ManifestLimits tenantWriteLimits(const state::Manifest& base, const state::Manifest& next,
    state::ManifestLimits limits, uint64_t readBudget) {
  if (base.status != "active" || next.status != "deleting" || base.tenantId == DEFAULT_TENANT) return limits;
  // Compare the complete edit, including the retained note and progress.
  // The store assigns a fresh writer and computation to every proposal.
  auto expected = firstDeletion(base);
  expected.writer = next.writer;
  expected.computation = next.computation;
  if (next != expected) return limits;
  auto required = state::encodedManifestSize(next);
  if (required > readBudget) {
    refuse(MANIFEST_SIZE, "deleting manifest bytes (read budget)", required, readBudget);
  }
  // The comparison above proves that the worker inventory is unchanged.
  // Lower aggregate version and route limits apply only to new admissions.
  return state::ManifestLimits{readBudget};
}

std::string encodeTenantWrite(const state::Manifest& m, state::ManifestLimits limits) {
  auto result = state::tryEncodeManifest(m, limits);
  if (auto error = std::get_if<state::ManifestError>(&result)) {
    reportTenantLimit(*error, m, limits);
    KJ_FAIL_REQUIRE("tenant manifest cannot be published");
  }
  checkDeletionSize(m, limits);
  return std::get<std::string>(std::move(result));
}
}  // namespace coworkerd::control
