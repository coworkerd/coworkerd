#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>

// docs/bucket-format.md §§4, 8, 11–12. These types describe names alone.
// Invalid components throw std::invalid_argument on construction of a key.
// Listings can include unknown keys, which parseKey leaves unclassified.
namespace coworkerd::state {

enum class Marker { BUCKET, LEGACY_CLUSTER, LEGACY_ROOT };
struct FeatureKey {
  std::string name;
  bool operator==(const FeatureKey&) const = default;
};
struct ChangeKey {
  std::string writer;
  uint64_t sequence;
  bool operator==(const ChangeKey&) const = default;
};
struct CleanupKey {
  uint64_t dueUnixMs;
  std::string random;
  bool operator==(const CleanupKey&) const = default;
};
struct RetiredNodeKey {
  std::string nodeId;
  bool operator==(const RetiredNodeKey&) const = default;
};
// Existing member and node records (§12). These names also occur during
// upgrades and maintenance. The 0.7 data writer never emits a node WAL.
struct MemberKey {
  enum Kind { REGISTRATION, HEARTBEAT, DRAINING, SUSPECTS, SUMMARY };
  std::string nodeId;
  uint64_t epoch;
  Kind kind;
  bool operator==(const MemberKey&) const = default;
};
struct ControlPlaneKey {
  std::string id;
  bool operator==(const ControlPlaneKey&) const = default;
};
struct ProbeKey {
  enum Area { MEMBER, NODE };
  std::string nodeId;
  Area area;
  std::string stamp;
  bool operator==(const ProbeKey&) const = default;
};
struct HourlyUsageKey {
  std::string nodeId, hour;
  bool operator==(const HourlyUsageKey&) const = default;
};
struct LegacySegmentKey {
  std::string nodeId;
  uint64_t epoch, segment;
  bool operator==(const LegacySegmentKey&) const = default;
};
struct DurableUsageKey {
  std::string nodeId;
  bool operator==(const DurableUsageKey&) const = default;
};
struct TenantIdKey {
  std::string tenantId;
  bool deleted;
  bool operator==(const TenantIdKey&) const = default;
};
struct HostnameKey {
  std::string hostname;
  std::optional<uint64_t> sequence;  // nullopt for current, never the random claim number
  bool operator==(const HostnameKey&) const = default;
};
struct ManifestKey {
  std::string tenantId;
  std::optional<uint64_t> revision;  // nullopt for current
  bool operator==(const ManifestKey&) const = default;
};
struct CodeKey {
  enum Kind { DEFINITION, PACKAGE, MODULE };
  std::string tenantId;
  Kind kind;
  std::string hash;
  bool operator==(const CodeKey&) const = default;
};
struct CredentialKey {
  std::string tenantId, keyId;
  bool revoked;
  bool operator==(const CredentialKey&) const = default;
};
struct NamespaceKey {
  std::string namespaceId;
  bool deleted;
  bool operator==(const NamespaceKey&) const = default;
};

using Key = std::variant<Marker, FeatureKey, ChangeKey, CleanupKey, RetiredNodeKey, DurableUsageKey,
    MemberKey, ControlPlaneKey, ProbeKey, HourlyUsageKey, LegacySegmentKey,
    TenantIdKey, HostnameKey, ManifestKey, CodeKey, CredentialKey, NamespaceKey>;
std::string key(const Key&);
std::optional<Key> parseKey(std::string_view);

// 'default' is a valid id for storage. Only the system tenant may take it.
bool validTenantId(std::string_view);
std::string clusterPrefix();
std::string featuresPrefix();
std::string changesPrefix();
std::string writerPrefix(const std::string& writer);
std::optional<std::string> parseWriterPrefix(std::string_view prefix);
std::string cleanupPrefix();
std::string retiredNodesPrefix();
std::string membersPrefix();
std::string memberPrefix(const std::string& nodeId);
std::string memberEpochsPrefix(const std::string& nodeId);
std::string memberProbePrefix(const std::string& nodeId);
std::string controlPlanePrefix();
std::string nodesPrefix();
std::string nodePrefix(const std::string& nodeId);
std::string usagePrefix(const std::string& nodeId);
std::string legacyLogPrefix(const std::string& nodeId);
std::string legacyEpochPrefix(const std::string& nodeId, uint64_t epoch);
std::string tenantIdsPrefix();
std::string hostnamePrefix(const std::string& hostname);
std::string tenantsPrefix();
std::string tenantPrefix(const std::string& tenantId);
std::optional<std::string> parseTenantPrefix(std::string_view prefix);
std::string manifestsPrefix(const std::string& tenantId);
std::string codePrefix(const std::string& tenantId, CodeKey::Kind kind);
std::string credentialsPrefix(const std::string& tenantId);
std::string namespacesPrefix();
// Shared by namespace purge in the control plane and data keys on the node.
std::string dataPrefix(std::string_view namespaceId);
std::optional<std::string> parseDataPrefix(std::string_view prefix);

}  // namespace coworkerd::state
