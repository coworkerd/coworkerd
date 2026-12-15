#include "tenancy.h"
#include "deployment.h"
#include "support.h"

#include <capnp/message.h>

#include <algorithm>
#include <cmath>
#include <ctime>
#include <set>

namespace coworkerd {
using namespace json;

namespace {
bool lowerAlnum(unsigned char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'); }

uint64_t nonnegativeInteger(Json::Reader value, const char* name) {
  KJ_REQUIRE(value.isNumber() && std::isfinite(value.getNumber()) && value.getNumber() >= 0 &&
      value.getNumber() < 9007199254740992.0 && std::floor(value.getNumber()) == value.getNumber(),
      "expected a non-negative integer", name);
  return static_cast<uint64_t>(value.getNumber());
}
// A JSON integer field: absent or null gives `fallback`; otherwise a non-negative integer below 2^53.
uint64_t number(Json::Reader object, const char* name, uint64_t fallback = 0) {
  auto value = field(object, name);
  return value.isNull() ? fallback : nonnegativeInteger(value, name);
}
double decimal(Json::Reader object, const char* name) {
  auto value = field(object, name);
  if (value.isNull()) return 0;
  KJ_REQUIRE(value.isNumber() && std::isfinite(value.getNumber()) && value.getNumber() >= 0, "expected a non-negative number", name);
  return value.getNumber();
}
std::string string(Json::Reader object, const char* name) {
  auto value = field(object, name);
  if (value.isNull()) return {};
  KJ_REQUIRE(value.isString(), "expected a string", name);
  return value.getString().cStr();
}
template <typename F>
auto decoded(const std::string& bytes, F&& read, unsigned maxDepth = 64) {
  capnp::MallocMessageBuilder message;
  auto json = message.initRoot<Json>();
  capnp::JsonCodec codec;
  codec.setMaxNestingDepth(maxDepth);
  codec.decodeRaw(kj::arrayPtr(bytes.data(), bytes.size()), json);
  KJ_REQUIRE(json.isObject(), "expected a JSON object");
  return read(json.asReader());
}
std::string digits(double value) {
  // Milliseconds with microsecond precision, as JSON.
  char text[64];
  std::snprintf(text, sizeof(text), "%.3f", value);
  std::string out = text;
  while (out.back() == '0') out.pop_back();
  if (out.back() == '.') out.pop_back();
  return out;
}
}  // namespace

bool apiName(const std::string& value) {
  return !value.empty() && value.size() <= 63 && lowerAlnum(value[0]) &&
      std::all_of(value.begin(), value.end(), [](unsigned char c) { return lowerAlnum(c) || c == '-'; });
}
bool tenantName(const std::string& value) {
  return apiName(value) && value != "routes" && value != "generation";
}
bool workerFullName(const std::string& value) {
  const auto slash = value.find('/');
  return slash != std::string::npos && tenantName(value.substr(0, slash)) && value.size() - slash - 1 <= 255 &&
      deploymentSafeName(value.substr(slash + 1));
}
std::string tenantOf(const std::string& fullName) {
  const auto slash = fullName.find('/');
  return slash == std::string::npos ? std::string() : fullName.substr(0, slash);
}
std::string workerNameOf(const std::string& fullName) {
  const auto slash = fullName.find('/');
  return slash == std::string::npos ? fullName : fullName.substr(slash + 1);
}
std::string workerFullId(const std::string& tenant, const std::string& worker) { return tenant + "/" + worker; }

std::string workerLimitsJson(const WorkerLimits& limits) {
  std::string out = "{";
  for (const auto& [name, value] : {std::pair{"cpuMs", limits.cpuMs}, std::pair{"memoryMiB", limits.memoryMiB},
      std::pair{"subrequests", limits.subrequests}, std::pair{"d1Queries", limits.d1Queries}}) {
    if (value) out += std::string(out.size() > 1 ? ",\"" : "\"") + name + "\":" + std::to_string(value);
  }
  return out + '}';
}
WorkerLimits readWorkerLimits(Json::Reader object, bool tenantDefaults) {
  KJ_REQUIRE(object.isObject(), "limits must be an object");
  WorkerLimits limits;
  for (auto entry : object.getObject()) {
    const std::string name = entry.getName().cStr();
    if (tenantDefaults && (name == "subrequests" || name == "d1Queries")) {
      if (entry.getValue().isNull()) continue;
      const bool queries = name == "d1Queries";
      const auto max = queries ? DEFAULT_D1_QUERY_LIMIT : DEFAULT_SUBREQUEST_LIMIT;
      const auto value = number(object, name.c_str());
      KJ_REQUIRE(value > 0 && value <= max, "tenant default must be a whole number between 1 and", max, name.c_str());
      (queries ? limits.d1Queries : limits.subrequests) = static_cast<uint32_t>(value);
      continue;
    }
    KJ_REQUIRE(name == "cpuMs" || name == "memoryMiB", "unknown limit", name.c_str());
    if (entry.getValue().isNull()) continue;
    const auto value = number(object, name.c_str());
    if (value == 0 || value > 4294967295ull)
      KJ_FAIL_REQUIRE((name + " must be a positive whole number (" + (name == "cpuMs" ? "milliseconds" : "MiB") +
          "); 0 is refused -- leave the field out to name no limit").c_str());
    (name == "cpuMs" ? limits.cpuMs : limits.memoryMiB) = static_cast<uint32_t>(value);
  }
  return limits;
}

std::string workerLimitsRefusal(const TenantRecord& tenant, const WorkerLimits& limits) {
  if (limits.cpuMs > tenant.quotas.maxWorkerCpuMs)
    return "maxWorkerCpuMs: " + std::to_string(limits.cpuMs) + " ms is above tenant " + tenant.name +
        "'s ceiling of " + std::to_string(tenant.quotas.maxWorkerCpuMs) + " ms";
  if (limits.memoryMiB > tenant.quotas.maxWorkerMemoryMiB)
    return "maxWorkerMemoryMiB: " + std::to_string(limits.memoryMiB) + " MiB is above tenant " + tenant.name +
        "'s ceiling of " + std::to_string(tenant.quotas.maxWorkerMemoryMiB) + " MiB";
  return {};
}

namespace {
struct QuotaField { const char* name; uint64_t TenantQuotas::* field; };
constexpr QuotaField QUOTA_FIELDS[] = {
  {"workers", &TenantQuotas::workers}, {"versionsPerWorker", &TenantQuotas::versionsPerWorker},
  {"packageBytes", &TenantQuotas::packageBytes}, {"assetFiles", &TenantQuotas::assetFiles},
  {"assetBytes", &TenantQuotas::assetBytes}, {"secrets", &TenantQuotas::secrets}, {"hostnames", &TenantQuotas::hostnames},
  {"logLinesPerSecond", &TenantQuotas::logLinesPerSecond}, {"logBufferBytes", &TenantQuotas::logBufferBytes},
  {"maxWorkerCpuMs", &TenantQuotas::maxWorkerCpuMs}, {"maxWorkerMemoryMiB", &TenantQuotas::maxWorkerMemoryMiB},
  {"durableObjectNamespaces", &TenantQuotas::durableObjectNamespaces},
  {"durableObjectBytes", &TenantQuotas::durableObjectBytes},
};
}  // namespace

static std::string quotasJson(const TenantQuotas& quotas, std::optional<uint64_t> secretBytes) {
  std::string out = "{";
  for (const auto& entry : QUOTA_FIELDS)
    out += std::string(out.size() > 1 ? "," : "") + "\"" + entry.name + "\":" + std::to_string(quotas.*(entry.field));
  if (secretBytes) out += ",\"secretBytes\":" + std::to_string(*secretBytes);
  return out + '}';
}
std::string tenantQuotasJson(const TenantQuotas& quotas) { return quotasJson(quotas, std::nullopt); }
void setTenantQuota(TenantQuotas& quotas, const std::string& name, uint64_t value) {
  auto found = std::find_if(std::begin(QUOTA_FIELDS), std::end(QUOTA_FIELDS), [&](const auto& f) { return name == f.name; });
  KJ_REQUIRE(found != std::end(QUOTA_FIELDS), "unknown quota", name.c_str());
  KJ_REQUIRE(value > 0, "a quota is a positive integer", name.c_str());
  if (name == "logLinesPerSecond" || name == "maxWorkerCpuMs" || name == "maxWorkerMemoryMiB") {
    KJ_REQUIRE(value <= 4294967295ull, "quota too large", name.c_str());
  }
  if (name == "logBufferBytes") {
    KJ_REQUIRE(value >= 4096, "logBufferBytes is at least 4096", name.c_str());
  }
  quotas.*(found->field) = value;
}

void applyTenantQuotas(TenantQuotas& quotas, Json::Reader object) {
  KJ_REQUIRE(object.isObject(), "quotas is an object");
  auto candidate = quotas;
  std::set<std::string> seen;
  for (auto entry : object.getObject()) {
    const std::string name(entry.getName().begin(), entry.getName().size());
    KJ_REQUIRE(seen.insert(name).second, "duplicate quota", name.c_str());
    setTenantQuota(candidate, name, nonnegativeInteger(entry.getValue(), name.c_str()));
  }
  quotas = candidate;
}

bool hostnameValid(const std::string& host) {
  if (host.empty() || host.size() > 253 || host.front() == '.' || host.back() == '.' || host.find('.') == std::string::npos)
    return false;
  size_t label = 0;
  for (size_t i = 0; i <= host.size(); ++i) {
    if (i == host.size() || host[i] == '.') {
      if (label == 0 || label > 63 || host[i - 1] == '-' || host[i - label] == '-') return false;
      label = 0;
      continue;
    }
    if (!lowerAlnum(static_cast<unsigned char>(host[i])) && host[i] != '-') return false;
    ++label;
  }
  return true;
}

namespace {
void checkOutboundParams(Json::Reader value, unsigned depth) {
  switch (value.which()) {
    case Json::NULL_:
    case Json::BOOLEAN:
    case Json::STRING:
      return;
    case Json::NUMBER:
      KJ_REQUIRE(std::isfinite(value.getNumber()), "outbound.params requires finite JSON numbers");
      return;
    case Json::ARRAY:
      KJ_REQUIRE(depth <= MAX_OUTBOUND_PARAMS_DEPTH, "outbound.params exceeds 64 nesting levels");
      for (auto item : value.getArray()) checkOutboundParams(item, depth + 1);
      return;
    case Json::OBJECT: {
      KJ_REQUIRE(depth <= MAX_OUTBOUND_PARAMS_DEPTH, "outbound.params exceeds 64 nesting levels");
      std::set<std::string> names;
      for (auto entry : value.getObject()) {
        const auto key = entry.getName();
        const std::string name(key.begin(), key.size());
        KJ_REQUIRE(names.insert(name).second, "duplicate outbound.params key", name.c_str());
        if (depth == 1) KJ_REQUIRE(name != OUTBOUND_SOURCE_BINDING, "reserved outbound.params key", name.c_str());
        checkOutboundParams(entry.getValue(), depth + 1);
      }
      return;
    }
    case Json::CALL:
    case Json::RAW:
      KJ_FAIL_REQUIRE("outbound.params requires JSON values");
  }
  KJ_UNREACHABLE;
}
}  // namespace

std::optional<TenantOutbound> readTenantOutbound(Json::Reader value) {
  if (value.isNull()) return std::nullopt;
  KJ_REQUIRE(value.isObject(), "outbound must be an object or null");
  TenantOutbound outbound;
  std::set<std::string> names;
  for (auto entry : value.getObject()) {
    const auto key = entry.getName();
    const std::string name(key.begin(), key.size());
    KJ_REQUIRE(names.insert(name).second, "duplicate outbound field", name.c_str());
    auto field = entry.getValue();
    if (name == "worker") {
      KJ_REQUIRE(field.isString(), "outbound.worker must name a Worker");
      const auto worker = field.getString();
      outbound.worker.assign(worker.begin(), worker.size());
      KJ_REQUIRE(workerFullName(outbound.worker), "outbound.worker must be a full tenant/worker name");
    } else if (name == "entrypoint") {
      KJ_REQUIRE(field.isString(), "outbound.entrypoint must be a nonempty export name");
      const auto entrypoint = field.getString();
      outbound.entrypoint.assign(entrypoint.begin(), entrypoint.size());
      KJ_REQUIRE(!outbound.entrypoint.empty() && outbound.entrypoint.find('\0') == std::string::npos,
          "outbound.entrypoint must be a nonempty export name");
    } else if (name == "params") {
      KJ_REQUIRE(field.isObject(), "outbound.params must be a JSON object");
      checkOutboundParams(field, 1);
      outbound.params = encodeCompact(field);
      KJ_REQUIRE(outbound.params.size() <= MAX_OUTBOUND_PARAMS_BYTES,
          "outbound.params exceeds 64 KiB of serialized UTF-8 JSON");
    } else {
      KJ_FAIL_REQUIRE("unknown outbound field", name.c_str());
    }
  }
  KJ_REQUIRE(!outbound.worker.empty(), "outbound.worker is required");
  return outbound;
}

std::string tenantOutboundJson(const TenantOutbound& outbound) {
  auto result = "{\"worker\":" + quote(outbound.worker);
  if (!outbound.entrypoint.empty()) result += ",\"entrypoint\":" + quote(outbound.entrypoint);
  return result + ",\"params\":" + outbound.params + '}';
}

std::set<std::string> outboundEnvironmentNames(const TenantOutbound& outbound) {
  std::set<std::string> overlay{OUTBOUND_SOURCE_BINDING};
  decoded(outbound.params, [&](Json::Reader params) {
    for (auto entry : params.getObject()) {
      const auto name = entry.getName();
      overlay.emplace(name.begin(), name.size());
    }
    return true;
  }, TENANT_POLICY_JSON_DEPTH);
  return overlay;
}

std::optional<std::string> outboundBindingCollision(const TenantOutbound& outbound, const VersionDefinition& target) {
  return outboundBindingCollision(outboundEnvironmentNames(outbound), target);
}

std::optional<std::string> outboundBindingCollision(const std::set<std::string>& overlay, const VersionDefinition& target) {
  for (const auto& variable : target.variables) if (overlay.contains(variable.name)) return variable.name;
  for (const auto& secret : target.secrets) if (overlay.contains(secret)) return secret;
  for (const auto& binding : target.bindings) if (overlay.contains(binding.name)) return binding.name;
  for (const auto& binding : target.durableObjects) if (overlay.contains(binding.binding)) return binding.binding;
  return std::nullopt;
}

void applyTenantEgress(TenantRecord& tenant, Json::Reader object) {
  KJ_REQUIRE(object.isObject(), "egress must be an object");
  bool seen = false;
  auto privateNetwork = tenant.privateNetwork;
  for (auto entry : object.getObject()) {
    KJ_REQUIRE(entry.getName() == "privateNetwork", "unknown tenant egress field", entry.getName());
    KJ_REQUIRE(!seen, "duplicate egress.privateNetwork");
    seen = true;
    KJ_REQUIRE(entry.getValue().isBoolean(), "egress.privateNetwork must be boolean");
    privateNetwork = entry.getValue().getBoolean();
  }
  tenant.privateNetwork = privateNetwork;
}

namespace {
std::string tenantRecordJsonImpl(const TenantRecord& tenant, bool publicView,
    std::optional<uint64_t> secretBytes = {}, const std::optional<std::string>& note = {}) {
  std::string out = "{\"name\":" + quote(tenant.name) + ",\"status\":" + quote(tenant.status) +
      ",\"createdAtUnixMs\":" + std::to_string(tenant.createdAtUnixMs) + ",\"updatedAtUnixMs\":" +
      std::to_string(tenant.updatedAtUnixMs) + ",\"hostnames\":[";
  for (size_t i = 0; i < tenant.hostnames.size(); ++i) out += (i ? "," : "") + quote(tenant.hostnames[i]);
  out += "],\"quotas\":" + quotasJson(tenant.quotas, secretBytes) + ",\"defaultLimits\":" + workerLimitsJson(tenant.defaultLimits);
  out += ",\"outbound\":";
  if (publicView) out += tenant.outbound ? "{\"attached\":true}" : "{\"attached\":false}";
  else out += tenant.outbound ? tenantOutboundJson(*tenant.outbound) : "null";
  out += std::string(",\"egress\":{\"privateNetwork\":") + (tenant.privateNetwork ? "true}" : "false}");
  if (secretBytes) out += ",\"id\":" + quote(tenant.name);
  if (note) out += ",\"note\":" + quote(*note);
  if (tenant.deletion != "null" && !tenant.deletion.empty()) out += ",\"deletion\":" + tenant.deletion;
  return out + '}';
}
}  // namespace
std::string tenantApiRecordJson(const TenantRecord& tenant, bool publicView,
    const std::optional<std::string>& note, uint64_t secretBytes) {
  return tenantRecordJsonImpl(tenant, publicView, secretBytes, note);
}
std::string tenantRecordJson(const TenantRecord& tenant) { return tenantRecordJsonImpl(tenant, false); }
std::string tenantRecordPublicJson(const TenantRecord& tenant) { return tenantRecordJsonImpl(tenant, true); }

TenantRecord decodeTenantRecord(const std::string& bytes) {
  return decoded(bytes, [](Json::Reader json) {
    TenantRecord tenant;
    tenant.name = string(json, "name");
    KJ_REQUIRE(tenantName(tenant.name), "invalid tenant record: name");
    tenant.status = string(json, "status");
    if (tenant.status.empty()) tenant.status = "active";
    KJ_REQUIRE(tenant.status == "active" || tenant.status == "deleting", "invalid tenant record: status");
    tenant.createdAtUnixMs = number(json, "createdAtUnixMs");
    tenant.updatedAtUnixMs = number(json, "updatedAtUnixMs");
    auto hosts = field(json, "hostnames");
    if (hosts.isArray()) for (auto host : hosts.getArray()) {
      KJ_REQUIRE(host.isString() && hostnameValid(host.getString().cStr()), "invalid tenant record: hostnames");
      tenant.hostnames.emplace_back(host.getString().cStr());
    }
    auto quotas = field(json, "quotas");
    if (quotas.isObject()) {
      // Lenient: a quota a later version adds is ignored here.
      for (const auto& entry : QUOTA_FIELDS) {
        auto value = field(quotas, entry.name);
        if (!value.isNull()) tenant.quotas.*(entry.field) = number(quotas, entry.name);
      }
    }
    auto limits = field(json, "defaultLimits");
    if (limits.isObject()) {
      tenant.defaultLimits.cpuMs = static_cast<uint32_t>(std::min<uint64_t>(number(limits, "cpuMs"), 4294967295ull));
      tenant.defaultLimits.memoryMiB = static_cast<uint32_t>(std::min<uint64_t>(number(limits, "memoryMiB"), 4294967295ull));
      tenant.defaultLimits.subrequests = static_cast<uint32_t>(std::min<uint64_t>(number(limits, "subrequests"), DEFAULT_SUBREQUEST_LIMIT));
      tenant.defaultLimits.d1Queries = static_cast<uint32_t>(std::min<uint64_t>(number(limits, "d1Queries"), DEFAULT_D1_QUERY_LIMIT));
    }
    auto deletion = field(json, "deletion");
    if (deletion.isObject()) tenant.deletion = capnp::JsonCodec().encodeRaw(deletion).cStr();
    std::set<std::string> policyFields;
    for (auto entry : json.getObject()) {
      if (entry.getName() == "outbound" || entry.getName() == "egress") {
        KJ_REQUIRE(policyFields.insert(entry.getName().cStr()).second,
            "duplicate tenant policy field", entry.getName());
        if (entry.getName() == "outbound") tenant.outbound = readTenantOutbound(entry.getValue());
        else applyTenantEgress(tenant, entry.getValue());
      }
    }
    return tenant;
  }, TENANT_POLICY_JSON_DEPTH);
}

std::string credentialRecordJson(const CredentialRecord& record) {
  return "{\"keyId\":" + quote(record.keyId) + ",\"scope\":" + quote(record.scope) + ",\"sha256\":" + quote(record.sha256) +
      ",\"description\":" + quote(record.description) + ",\"createdAtUnixMs\":" + std::to_string(record.createdAtUnixMs) +
      ",\"expiresAtUnixMs\":" + std::to_string(record.expiresAtUnixMs) + ",\"revokedAtUnixMs\":" +
      std::to_string(record.revokedAtUnixMs) + '}';
}
CredentialRecord decodeCredentialRecord(const std::string& bytes) {
  return decoded(bytes, [](Json::Reader json) {
    CredentialRecord record{string(json, "keyId"), string(json, "scope"), string(json, "sha256"), string(json, "description"),
        number(json, "createdAtUnixMs"), number(json, "expiresAtUnixMs"), number(json, "revokedAtUnixMs")};
    KJ_REQUIRE(record.keyId.size() == 16 && record.sha256.size() == 64 && record.scope.starts_with("tenant:") &&
        tenantName(record.scope.substr(7)), "invalid credential record");
    return record;
  });
}
std::optional<CredentialToken> parseCredential(const std::string& value) {
  auto hex = [](std::string_view text, size_t size) {
    return text.size() == size && std::all_of(text.begin(), text.end(), [](unsigned char c) {
      return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
    });
  };
  if (value.size() != 4 + 16 + 1 + 64 || !value.starts_with("cwk_") || value[20] != '_') return std::nullopt;
  std::string_view text(value);
  if (!hex(text.substr(4, 16), 16) || !hex(text.substr(21), 64)) return std::nullopt;
  return CredentialToken{std::string(text.substr(4, 16)), std::string(text.substr(21))};
}
std::string credentialText(const CredentialToken& token) { return "cwk_" + token.keyId + "_" + token.secret; }

void UsageCounts::add(const UsageCounts& other) {
  requests += other.requests; logLines += other.logLines; egressBytes += other.egressBytes;
  cpuMs += other.cpuMs; isolateMs += other.isolateMs;
}
std::string usageCountsFields(const UsageCounts& counts) {
  return "\"requests\":" + std::to_string(counts.requests) + ",\"cpuMs\":" + digits(counts.cpuMs) + ",\"egressBytes\":" +
      std::to_string(counts.egressBytes) + ",\"logLines\":" + std::to_string(counts.logLines) + ",\"isolateMs\":" +
      digits(counts.isolateMs);
}
std::string nodeUsageHourJson(const NodeUsageHour& usage) {
  std::string out = "{\"nodeId\":" + quote(usage.nodeId) + ",\"hour\":" + quote(usage.hour) + ",\"updatedAtUnixMs\":" +
      std::to_string(usage.updatedAtUnixMs) + ",\"tenants\":{";
  bool first = true;
  for (const auto& [tenant, counts] : usage.tenants) {
    out += std::string(first ? "" : ",") + quote(tenant) + ":{" + usageCountsFields(counts) + "}";
    first = false;
  }
  return out + "}}";
}
NodeUsageHour decodeNodeUsageHour(const std::string& bytes) {
  return decoded(bytes, [](Json::Reader json) {
    NodeUsageHour usage{string(json, "nodeId"), string(json, "hour"), number(json, "updatedAtUnixMs"), {}};
    KJ_REQUIRE(safeName(usage.nodeId), "invalid usage object: nodeId");
    usageHourStartMs(usage.hour);
    auto tenants = field(json, "tenants");
    KJ_REQUIRE(tenants.isObject(), "invalid usage object: tenants");
    for (auto entry : tenants.getObject()) {
      const std::string tenant = entry.getName().cStr();
      KJ_REQUIRE(tenantName(tenant) && entry.getValue().isObject(), "invalid usage object: tenant", tenant.c_str());
      auto value = entry.getValue();
      usage.tenants[tenant] = {number(value, "requests"), number(value, "logLines"), number(value, "egressBytes"),
          decimal(value, "cpuMs"), decimal(value, "isolateMs")};
    }
    return usage;
  });
}
std::string usageHour(uint64_t unixMs) {
  const time_t seconds = static_cast<time_t>(unixMs / 1000);
  std::tm utc{};
  gmtime_r(&seconds, &utc);
  char text[32];
  std::strftime(text, sizeof(text), "%Y-%m-%dT%H", &utc);
  return text;
}
uint64_t usageHourStartMs(const std::string& hour) {
  KJ_REQUIRE(hour.size() == 13 && hour[4] == '-' && hour[7] == '-' && hour[10] == 'T', "invalid usage hour", hour.c_str());
  for (size_t i : {0, 1, 2, 3, 5, 6, 8, 9, 11, 12}) KJ_REQUIRE(hour[i] >= '0' && hour[i] <= '9', "invalid usage hour", hour.c_str());
  std::tm utc{};
  utc.tm_year = std::stoi(hour.substr(0, 4)) - 1900;
  utc.tm_mon = std::stoi(hour.substr(5, 2)) - 1;
  utc.tm_mday = std::stoi(hour.substr(8, 2));
  utc.tm_hour = std::stoi(hour.substr(11, 2));
  KJ_REQUIRE(utc.tm_mon >= 0 && utc.tm_mon < 12 && utc.tm_mday >= 1 && utc.tm_mday <= 31 && utc.tm_hour < 24,
      "invalid usage hour", hour.c_str());
  const auto seconds = timegm(&utc);
  KJ_REQUIRE(seconds >= 0 && usageHour(uint64_t(seconds) * 1000) == hour, "invalid usage hour", hour.c_str());
  return uint64_t(seconds) * 1000;
}

std::string nodeUsagePrefix(const std::string& nodeId) { return std::string(NODES_OBJECT_PREFIX) + nodeId + "/usage/"; }
std::string nodeUsageKey(const std::string& nodeId, const std::string& hour) { return nodeUsagePrefix(nodeId) + hour; }
std::optional<std::pair<std::string, std::string>> parseNodeUsageKey(const std::string& key) {
  const std::string_view root(NODES_OBJECT_PREFIX);
  if (!key.starts_with(root)) return std::nullopt;
  const auto slash = key.find('/', root.size());
  if (slash == std::string::npos || key.compare(slash, 7, "/usage/") != 0) return std::nullopt;
  std::string node = key.substr(root.size(), slash - root.size()), hour = key.substr(slash + 7);
  if (!safeName(node)) return std::nullopt;
  try { usageHourStartMs(hour); } catch (const kj::Exception&) { return std::nullopt; }
  return std::pair{std::move(node), std::move(hour)};
}

}  // namespace coworkerd
