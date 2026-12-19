#include "keys.h"

#include "support.h"
#include "tenant-manifest.h"

#include <charconv>
#include <kj/encoding.h>
#include <openssl/rand.h>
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

bool validFeature(View name) {
  return !name.empty() && name.size() <= 63 &&
      name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") == View::npos;
}

bool validHour(const std::string& hour) {
  try {
    usageHourStartMs(hour);
    return true;
  } catch (const kj::Exception&) {
    return false;
  }
}

std::optional<uint64_t> unpadded(View digits) {
  if (digits.empty() || (digits.size() > 1 && digits.front() == '0')) return {};
  uint64_t value;
  auto end = digits.data() + digits.size();
  auto result = std::from_chars(digits.data(), end, value);
  if (result.ec != std::errc{} || result.ptr != end) return {};
  return value;
}

bool validProbe(ProbeKey::Area area, View stamp) {
  auto dash = stamp.rfind('-');
  if (dash == View::npos || !unpadded(stamp.substr(dash + 1))) return false;
  auto run = stamp.substr(0, dash);
  if (area == ProbeKey::MEMBER) return run.starts_with("check-") && hex(run.substr(6), 16);
  return hex(run, 12);
}

std::string number(std::string prefix, uint64_t value) {
  require(value != 0);
  if (value > MAX_COUNTER) throw std::invalid_argument("control counter exhausted");
  return prefix + std::format("{:0{}}", value, DECIMAL_WIDTH);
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
  require(validFeature(feature.name));
  return featuresPrefix() + feature.name;
}
std::string build(const ChangeKey& change) {
  return number(writerPrefix(change.writer), change.sequence);
}
std::string build(const StorageCheckKey& check) {
  auto prefix = storageCheckPrefix(check.unixMs, check.pid);
  if (check.stamp.empty()) return prefix + "create";
  require(validProbe(ProbeKey::NODE, check.stamp));
  return prefix + "concurrent-" + check.stamp;
}
std::string build(const CleanupKey& cleanup) {
  require(hex(cleanup.random, 12));
  return cleanupPrefix() + std::format("{:016x}-{}", cleanup.dueUnixMs, cleanup.random);
}
std::string build(const RetiredNodeKey& retired) {
  require(nodeIdName(retired.nodeId));
  return retiredNodesPrefix() + retired.nodeId;
}
std::string build(const MemberKey& member) {
  require((member.kind == MemberKey::RESTARTING) == (member.backByUnixMs != 0));
  auto base = number(member.kind == MemberKey::REGISTRATION ? memberEpochsPrefix(member.nodeId)
                                                            : memberPrefix(member.nodeId), member.epoch);
  switch (member.kind) {
    case MemberKey::REGISTRATION:
    case MemberKey::HEARTBEAT: return base;
    case MemberKey::DRAINING: return base + ".draining";
    case MemberKey::SUSPECTS: return base + ".suspects";
    case MemberKey::SUMMARY: return base + ".summary";
    case MemberKey::RESTARTING: return base + std::format(".restarting-{:020}", member.backByUnixMs);
  }
  throw std::invalid_argument("unknown member key kind");
}
std::string build(const ControlPlaneKey& plane) {
  require(plane.id.size() <= 128 && nodeIdName(plane.id));
  return controlPlanePrefix() + plane.id;
}
std::string build(const ToolKey& tool) {
  require(tool.id.size() <= 128 && nodeIdName(tool.id));
  return toolPrefix() + tool.id;
}
std::string build(const ProbeKey& probe) {
  require(validProbe(probe.area, probe.stamp));
  return (probe.area == ProbeKey::MEMBER ? memberProbePrefix(probe.nodeId) : nodeProbePrefix(probe.nodeId)) +
      probe.stamp;
}
std::string build(const DurableUsageKey& usage) {
  return nodePrefix(usage.nodeId) + "durable-usage";
}
std::string build(const UsageRowKey& row) {
  return number(usageRevisionsPrefix(row.nodeId, row.tenantId, row.hour), row.revision);
}
std::string build(const UsageRetentionKey& marker) {
  require(validHour(marker.firstHour));
  return usageRetentionPrefix(marker.nodeId) + marker.firstHour;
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
  return number(manifestsPrefix(manifest.tenantId), manifest.revision);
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
std::optional<uint64_t> decimal(View digits, size_t width = DECIMAL_WIDTH) {
  if (digits.size() != width) return std::nullopt;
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
std::string membersPrefix() { return "members/"; }
std::string memberPrefix(const std::string& nodeId) {
  require(nodeIdName(nodeId));
  return membersPrefix() + nodeId + '/';
}
std::string memberEpochsPrefix(const std::string& nodeId) { return memberPrefix(nodeId) + "epochs/"; }
std::string memberProbePrefix(const std::string& nodeId) { return memberPrefix(nodeId) + "probe/"; }
std::string controlPlanePrefix() { return "members/control-plane-"; }
std::string toolPrefix() { return "members/tool-"; }
std::string nodesPrefix() { return "nodes/"; }
std::string nodeProbePrefix(const std::string& nodeId) { return nodePrefix(nodeId) + "probe/"; }
std::string probeRun() {
  kj::byte bytes[6];
  KJ_REQUIRE(RAND_bytes(bytes, sizeof(bytes)) == 1, "cannot name probe");
  return kj::encodeHex(bytes).cStr();
}
std::string checkStamp(uint64_t unixMs, uint64_t pid) {
  return std::format("check-{:016x}-{}", unixMs, pid);
}
std::string storageCheckPrefix(uint64_t unixMs, uint64_t pid) {
  return std::format("check/storage-{:016x}-{}/", unixMs, pid);
}
std::string nodePrefix(const std::string& nodeId) {
  require(nodeIdName(nodeId));
  return nodesPrefix() + nodeId + '/';
}
std::optional<std::string> parseNodePrefix(View prefix) {
  if (!consume(prefix, nodesPrefix()) || !strip(prefix, "/")) return std::nullopt;
  std::string node(prefix);
  if (!nodeIdName(node)) return std::nullopt;
  return node;
}
std::string usageRowsPrefix(const std::string& nodeId) { return nodePrefix(nodeId) + "usage-rows/"; }
std::string usageRowsPrefix(const std::string& nodeId, const std::string& tenantId) {
  require(validTenantId(tenantId));
  return usageRowsPrefix(nodeId) + tenantId + '/';
}
std::string usageRevisionsPrefix(const std::string& nodeId, const std::string& tenantId, const std::string& hour) {
  require(validHour(hour));
  return usageRowsPrefix(nodeId, tenantId) + hour + '/';
}
std::string usageRetentionPrefix(const std::string& nodeId) { return nodePrefix(nodeId) + "usage-retention/"; }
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
  require(hex(writer, 16));
  return changesPrefix() + writer + '/';
}
std::optional<std::string> parseWriterPrefix(View prefix) {
  if (consume(prefix, changesPrefix()) && strip(prefix, "/") && hex(prefix, 16))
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
  if (consume(name, "check/storage-")) {
    auto time = name.substr(0, 16);
    if (!hex(time, 16)) return {};
    uint64_t unixMs;
    std::from_chars(time.data(), time.data() + time.size(), unixMs, 16);
    name.remove_prefix(time.size());
    if (!consume(name, "-")) return {};
    auto pid = unpadded(component(name));
    if (!pid) return {};
    if (name == "create") return StorageCheckKey{unixMs, *pid, {}};
    if (consume(name, "concurrent-") && validProbe(ProbeKey::NODE, name))
      return StorageCheckKey{unixMs, *pid, std::string(name)};
  } else if (consume(name, featuresPrefix())) {
    if (validFeature(name)) return FeatureKey{std::string(name)};
  } else if (consume(name, changesPrefix())) {
    auto writer = component(name);
    auto seq = decimal(name);
    if (hex(writer, 16) && seq && *seq) return ChangeKey{writer, *seq};
  } else if (consume(name, cleanupPrefix())) {
    auto time = name.substr(0, 16);
    if (hex(time, 16)) {
      uint64_t due;
      std::from_chars(time.data(), time.data() + time.size(), due, 16);
      name.remove_prefix(time.size());
      if (consume(name, "-") && hex(name, 12)) return CleanupKey{due, std::string(name)};
    }
  } else if (consume(name, retiredNodesPrefix())) {
    if (nodeIdName(std::string(name))) return RetiredNodeKey{std::string(name)};
  } else if (consume(name, membersPrefix())) {
    // A node id may itself start with either prefix.
    if (name.find('/') == View::npos) {
      bool tool = consume(name, "tool-");
      if (!tool && !consume(name, "control-plane-")) return std::nullopt;
      if (name.size() > 128 || !nodeIdName(std::string(name))) return std::nullopt;
      if (tool) return ToolKey{std::string(name)};
      return ControlPlaneKey{std::string(name)};
    }
    auto node = component(name);
    if (!nodeIdName(node)) return std::nullopt;
    if (consume(name, "probe/")) {
      if (validProbe(ProbeKey::MEMBER, name)) return ProbeKey{node, ProbeKey::MEMBER, std::string(name)};
      return std::nullopt;
    }
    auto kind = MemberKey::HEARTBEAT;
    if (consume(name, "epochs/")) kind = MemberKey::REGISTRATION;
    else if (strip(name, ".draining")) kind = MemberKey::DRAINING;
    else if (strip(name, ".suspects")) kind = MemberKey::SUSPECTS;
    else if (strip(name, ".summary")) kind = MemberKey::SUMMARY;
    else if (name.size() > DECIMAL_WIDTH) {
      auto epoch = decimal(name.substr(0, DECIMAL_WIDTH));
      name.remove_prefix(DECIMAL_WIDTH);
      if (!epoch || !*epoch || !consume(name, ".restarting-")) return std::nullopt;
      if (auto deadline = decimal(name, 20); deadline && *deadline)
        return MemberKey{node, *epoch, MemberKey::RESTARTING, *deadline};
      return std::nullopt;
    }
    if (auto epoch = decimal(name); epoch && *epoch) return MemberKey{node, *epoch, kind};
  } else if (consume(name, nodesPrefix())) {
    auto node = component(name);
    if (!nodeIdName(node)) return std::nullopt;
    if (name == "durable-usage") return DurableUsageKey{node};
    if (consume(name, "usage-rows/")) {
      auto tenant = component(name);
      auto hour = component(name);
      auto revision = decimal(name);
      if (validTenantId(tenant) && validHour(hour) && revision && *revision)
        return UsageRowKey{node, tenant, hour, *revision};
    } else if (consume(name, "usage-retention/")) {
      if (validHour(std::string(name))) return UsageRetentionKey{node, std::string(name)};
    } else if (consume(name, "probe/") && validProbe(ProbeKey::NODE, name)) {
      return ProbeKey{node, ProbeKey::NODE, std::string(name)};
    }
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
    if (consume(name, "manifest/")) {
      if (auto rev = decimal(name); rev && *rev) return ManifestKey{tenant, *rev};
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
