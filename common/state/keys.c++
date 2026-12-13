#include "keys.h"

#include "object-state.h"
#include "support.h"
#include "tenant-manifest.h"

#include <charconv>
#include <format>
#include <stdexcept>

namespace coworkerd::state {
namespace {
using View = std::string_view;

void require(bool valid) {
  if (!valid) throw std::invalid_argument("invalid desired state key");
}

bool hex(View digits, size_t size) {
  return digits.size() == size && digits.find_first_not_of("0123456789abcdef") == View::npos;
}

bool segment(const std::string& name) {
  return safeName(name) && name != "." && name != "..";
}

std::string number(std::string prefix, uint64_t value) {
  require(value != 0);
  prefix.pop_back();  // revisionKey supplies the slash
  return revisionKey(prefix, value);
}

std::string build(Marker marker) {
  switch (marker) {
    case Marker::BUCKET: return "cluster/bucket";
    case Marker::LEGACY_CLUSTER: return CLUSTER_FORMAT_KEY;
    case Marker::LEGACY_ROOT: return DO_ROOT_FORMAT_KEY;
  }
  throw std::invalid_argument("unknown bucket marker");
}
std::string build(const FeatureKey& feature) {
  require(segment(feature.name));
  return featuresPrefix() + feature.name;
}
std::string build(const ChangeKey& change) {
  return number(writerPrefix(change.writer), change.sequence);
}
std::string build(const CleanupKey& cleanup) {
  require(hex(cleanup.random, 12));
  return cleanupPrefix() + std::format("{:020}-{}", cleanup.dueUnixMs, cleanup.random);
}
std::string build(const RetiredNodeKey& retired) {
  require(nodeIdName(retired.nodeId));
  return retiredNodesPrefix() + retired.nodeId;
}
std::string build(const DurableUsageKey& usage) {
  require(nodeIdName(usage.nodeId));
  return "nodes/" + usage.nodeId + "/durable-usage";
}
std::string build(const TenantIdKey& tenant) {
  require(validTenantId(tenant.tenantId));
  return tenantIdsPrefix() + tenant.tenantId + (tenant.deleted ? ".deleted" : "");
}
std::string build(const HostnameKey& claim) {
  auto prefix = hostnamePrefix(claim.hostname);
  return claim.sequence ? number(prefix, *claim.sequence) : prefix + "current";
}
std::string build(const ManifestKey& manifest) {
  return manifest.revision ? number(manifestsPrefix(manifest.tenantId), *manifest.revision)
                           : tenantPrefix(manifest.tenantId) + "current";
}
std::string build(const CodeKey& code) {
  require(hex(code.hash, 64));
  return codePrefix(code.tenantId, code.kind) + code.hash;
}
std::string build(const CredentialKey& credential) {
  require(hex(credential.keyId, 16));
  return credentialsPrefix(credential.tenantId) + credential.keyId + (credential.revoked ? ".revoked" : "");
}
std::string build(const NamespaceKey& registration) {
  require(hex(registration.namespaceId, 64));
  return namespacesPrefix() + registration.namespaceId + (registration.deleted ? ".deleted" : "");
}

bool consume(View& text, View prefix) {
  if (!text.starts_with(prefix)) return false;
  text.remove_prefix(prefix.size());
  return true;
}
bool strip(View& text, View suffix) {
  if (!text.ends_with(suffix)) return false;
  text.remove_suffix(suffix.size());
  return true;
}
std::string component(View& text) {
  auto at = text.find('/');
  if (at == View::npos) return {};
  std::string part(text.substr(0, at));
  text.remove_prefix(at + 1);
  return part;
}
std::optional<uint64_t> decimal(View digits) {
  if (digits.size() != REVISION_DIGITS) return std::nullopt;
  uint64_t value;
  auto end = digits.data() + digits.size();
  auto result = std::from_chars(digits.data(), end, value);
  if (result.ec != std::errc{} || result.ptr != end) return std::nullopt;
  return value;
}
}  // namespace

bool validTenantId(View id) {
  return !id.empty() && id.size() <= 63 && id.front() != '-' && id.back() != '-' &&
      id.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") == View::npos;
}

std::string clusterPrefix() { return "cluster/"; }
std::string featuresPrefix() { return "cluster/features/"; }
std::string changesPrefix() { return "cluster/changes/"; }
std::string cleanupPrefix() { return "cluster/cleanup/"; }
std::string retiredNodesPrefix() { return "cluster/retired-nodes/"; }
std::string tenantIdsPrefix() { return "tenant-ids/"; }
std::string tenantsPrefix() { return "tenants/"; }
std::string namespacesPrefix() { return "namespaces/"; }

std::string dataPrefix(View namespaceId) {
  require(hex(namespaceId, 64));
  return "do/" + std::string(namespaceId) + '/';
}
std::optional<std::string> parseDataPrefix(View prefix) {
  if (consume(prefix, "do/") && strip(prefix, "/") && hex(prefix, 64)) return std::string(prefix);
  return std::nullopt;
}

std::string writerPrefix(const std::string& writer) {
  require(segment(writer));
  return changesPrefix() + writer + '/';
}
std::optional<std::string> parseWriterPrefix(View prefix) {
  if (consume(prefix, changesPrefix()) && strip(prefix, "/") && segment(std::string(prefix)))
    return std::string(prefix);
  return std::nullopt;
}
std::string hostnamePrefix(const std::string& hostname) {
  require(hostnameValid(hostname));
  return "hostnames/" + hostname + '/';
}
std::string tenantPrefix(const std::string& tenantId) {
  require(validTenantId(tenantId));
  return tenantsPrefix() + tenantId + '/';
}
std::optional<std::string> parseTenantPrefix(View prefix) {
  if (consume(prefix, tenantsPrefix()) && strip(prefix, "/") && validTenantId(prefix))
    return std::string(prefix);
  return std::nullopt;
}
std::string manifestsPrefix(const std::string& tenantId) { return tenantPrefix(tenantId) + "manifest/"; }
std::string codePrefix(const std::string& tenantId, CodeKey::Kind kind) {
  auto prefix = tenantPrefix(tenantId);
  switch (kind) {
    case CodeKey::DEFINITION: return prefix + "definitions/";
    case CodeKey::PACKAGE: return prefix + "packages/";
    case CodeKey::MODULE: return prefix + "modules/";
  }
  throw std::invalid_argument("unknown code kind");
}
std::string credentialsPrefix(const std::string& tenantId) {
  require(validTenantId(tenantId));
  return "credentials/" + tenantId + '/';
}

std::string key(const Key& entry) {
  return std::visit([](const auto& item) { return build(item); }, entry);
}

std::optional<Key> parseKey(View name) {
  for (auto marker : {Marker::BUCKET, Marker::LEGACY_CLUSTER, Marker::LEGACY_ROOT})
    if (name == build(marker)) return marker;
  if (consume(name, featuresPrefix())) {
    if (segment(std::string(name))) return FeatureKey{std::string(name)};
  } else if (consume(name, changesPrefix())) {
    auto writer = component(name);
    auto seq = decimal(name);
    if (segment(writer) && seq && *seq) return ChangeKey{writer, *seq};
  } else if (consume(name, cleanupPrefix())) {
    auto due = decimal(name.substr(0, REVISION_DIGITS));
    if (due) {
      name.remove_prefix(REVISION_DIGITS);
      if (consume(name, "-") && hex(name, 12)) return CleanupKey{*due, std::string(name)};
    }
  } else if (consume(name, retiredNodesPrefix())) {
    if (nodeIdName(std::string(name))) return RetiredNodeKey{std::string(name)};
  } else if (consume(name, "nodes/")) {
    if (strip(name, "/durable-usage") && nodeIdName(std::string(name))) return DurableUsageKey{std::string(name)};
  } else if (consume(name, tenantIdsPrefix())) {
    bool deleted = strip(name, ".deleted");
    if (validTenantId(name)) return TenantIdKey{std::string(name), deleted};
  } else if (consume(name, "hostnames/")) {
    auto host = component(name);
    if (!hostnameValid(host)) return std::nullopt;
    if (name == "current") return HostnameKey{host, std::nullopt};
    if (auto seq = decimal(name); seq && *seq) return HostnameKey{host, seq};
  } else if (consume(name, tenantsPrefix())) {
    auto tenant = component(name);
    if (!validTenantId(tenant)) return std::nullopt;
    if (name == "current") return ManifestKey{tenant, std::nullopt};
    if (consume(name, "manifest/")) {
      if (auto rev = decimal(name); rev && *rev) return ManifestKey{tenant, rev};
      return std::nullopt;
    }
    auto kind = component(name);
    if (!hex(name, 64)) return std::nullopt;
    if (kind == "definitions") return CodeKey{tenant, CodeKey::DEFINITION, std::string(name)};
    if (kind == "packages") return CodeKey{tenant, CodeKey::PACKAGE, std::string(name)};
    if (kind == "modules") return CodeKey{tenant, CodeKey::MODULE, std::string(name)};
  } else if (consume(name, "credentials/")) {
    auto tenant = component(name);
    bool revoked = strip(name, ".revoked");
    if (validTenantId(tenant) && hex(name, 16)) return CredentialKey{tenant, std::string(name), revoked};
  } else if (consume(name, namespacesPrefix())) {
    bool deleted = strip(name, ".deleted");
    if (hex(name, 64)) return NamespaceKey{std::string(name), deleted};
  }
  return std::nullopt;
}

}  // namespace coworkerd::state
