#include "keys.h"
#include "object-store.h"
#include "object-state.h"
#include "support.h"

#include <fstream>
#include <stdexcept>

namespace {
using namespace coworkerd::state;
using coworkerd::ObjectStore;

void check(bool ok, const std::string& context) {
  if (!ok) throw std::runtime_error(context);
}

void roundTrip(const Key& value, const std::string& expected) {
  check(key(value) == expected, "wrong key for " + expected);
  check(ObjectStore::stateKey(expected, false) && ObjectStore::safeKey(expected), "store rejected " + expected);
  check(parseKey(expected) == value, "wrong parse for " + expected);
  check(!parseKey(expected + "/"), "accepted extra slash");
}

void checkFillKeys(const char* path) {
  std::ifstream input(path);
  check(input.is_open(), "cannot open bucket fill key fixture");
  // The data-keys test checks the six database keys before the blank line.
  std::string expected;
  do {
    check(bool(std::getline(input, expected)), "missing tenant section");
  } while (!expected.empty());

  auto compare = [&](const Key& value) {
    check(bool(std::getline(input, expected)), "missing tenant key");
    roundTrip(value, expected);
  };
  for (int index : {7, 9, 19}) {
    const auto id = "t" + coworkerd::sha256Hex("tenant/" + std::to_string(index)).substr(0, 16);
    compare(TenantIdKey{id, false});
    compare(ManifestKey{id, 1});
    if (index == 9 || index == 19) compare(TenantIdKey{id, true});
  }
  check(!std::getline(input, expected) && input.eof(), "unexpected extra tenant key");
}

void prefix(const std::string& actual, const std::string& expected) {
  check(actual == expected, "wrong prefix for " + expected);
  check(ObjectStore::stateKey(actual, true), "store rejected prefix " + actual);
}

void invalid(const Key& value) {
  try {
    key(value);
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error("built an invalid key");
}
}  // namespace

int main(int argc, char** argv) {
  check(argc == 2, "expected the bucket fill key fixture");
  checkFillKeys(argv[1]);

  const std::string digest(64, 'a'), id(16, 'b');
  roundTrip(Marker::BUCKET, "cluster/bucket");
  roundTrip(Marker::LEGACY_CLUSTER, "cluster/format/1");
  roundTrip(Marker::LEGACY_ROOT, "cluster/format/do-root-1");
  const std::string writer = "0123456789abcdef";
  roundTrip(FeatureKey{"test-feature-2"}, "cluster/features/test-feature-2");
  roundTrip(FeatureKey{"a"}, "cluster/features/a");
  roundTrip(FeatureKey{std::string(63, 'a')}, "cluster/features/" + std::string(63, 'a'));
  roundTrip(ChangeKey{writer, 10}, "cluster/changes/0123456789abcdef/0000000010");
  roundTrip(ChangeKey{id, MAX_COUNTER}, "cluster/changes/bbbbbbbbbbbbbbbb/9999999999");
  roundTrip(CleanupKey{13, "aaaaaaaaaaaa"}, "cluster/cleanup/000000000000000d-aaaaaaaaaaaa");
  roundTrip(RetiredNodeKey{"node.2"}, "cluster/retired-nodes/node.2");
  const std::string node = "node.2", epoch = "0000000003";
  roundTrip(MemberKey{node, 3, MemberKey::REGISTRATION}, "members/node.2/epochs/" + epoch);
  roundTrip(MemberKey{node, 3, MemberKey::HEARTBEAT}, "members/node.2/" + epoch);
  roundTrip(MemberKey{node, 3, MemberKey::DRAINING}, "members/node.2/" + epoch + ".draining");
  roundTrip(MemberKey{node, 3, MemberKey::SUSPECTS}, "members/node.2/" + epoch + ".suspects");
  roundTrip(MemberKey{node, 3, MemberKey::SUMMARY}, "members/node.2/" + epoch + ".summary");
  auto restart = "members/node.2/" + epoch + ".restarting-";
  roundTrip(MemberKey{node, 3, MemberKey::RESTARTING, 42}, restart + "00000000000000000042");
  invalid(MemberKey{node, 3, MemberKey::RESTARTING});
  invalid(MemberKey{node, 3, MemberKey::DRAINING, 42});
  for (auto bad: {"", "42", "0000000000", "18446744073709551616", "000000003a"})
    check(!parseKey(restart + bad), "invalid restart deadline");
  check(!parseKey("members/node.2/3.restarting-" + epoch), "unpadded restart epoch");
  check(!parseKey("members/node.2/epochs/" + epoch + ".restarting-" + epoch), "restart inside registrations");
  roundTrip(MemberKey{"control-plane-a", 3, MemberKey::HEARTBEAT}, "members/control-plane-a/" + epoch);
  roundTrip(ControlPlaneKey{"a_1"}, "members/control-plane-a_1");
  roundTrip(ToolKey{"a_1"}, "members/tool-a_1");
  roundTrip(ToolKey{"control-plane-a"}, "members/tool-control-plane-a");
  roundTrip(ControlPlaneKey{"tool-a"}, "members/control-plane-tool-a");
  roundTrip(MemberKey{"tool-a", 3, MemberKey::HEARTBEAT}, "members/tool-a/" + epoch);
  const std::string toolId(128, 'a');
  roundTrip(ToolKey{toolId}, "members/tool-" + toolId);
  for (const auto& bad: {std::string(), std::string("."), std::string(".."), std::string("a?"), toolId + "a"}) {
    invalid(ToolKey{bad});
    check(!parseKey("members/tool-" + bad), "invalid tool id");
  }
  coworkerd::ObjectListing mixed{{{"members/tool-a"}, {"members/control-plane-a"},
      {"members/a/" + epoch}, {"members/tool-a/" + epoch}, {"members/tool-.."}}};
  uint64_t ignored = 0;
  auto members = coworkerd::readMemberListing(mixed, &ignored);
  auto planes = coworkerd::readControlPlaneListing(mixed);
  check(ignored == 1 && members.size() == 2 && members.at("a").epochs.at(3).heartbeat &&
      members.at("tool-a").epochs.at(3).heartbeat, "mixed membership roles");
  check(planes.size() == 1 && planes.front().id == "a", "tool entered address discovery");
  prefix(nodeProbePrefix(node), "nodes/node.2/probe/");
  roundTrip(ProbeKey{node, ProbeKey::NODE, "abcd01234567-0"}, "nodes/node.2/probe/abcd01234567-0");
  roundTrip(ProbeKey{node, ProbeKey::MEMBER, checkStamp(910, 7)}, "members/node.2/probe/check-000000000000038e-7");
  check(storageCheckPrefix(UINT64_MAX, 7) == "check/storage-ffffffffffffffff-7/", "storage check time");
  roundTrip(StorageCheckKey{0, 7, {}}, "check/storage-0000000000000000-7/create");
  roundTrip(StorageCheckKey{UINT64_MAX, 7, "0123456789ab-19"},
      "check/storage-ffffffffffffffff-7/concurrent-0123456789ab-19");
  invalid(StorageCheckKey{0, 7, "123-0"});
  for (auto bad: {"check/storage-123-7/create", "check/storage-0000000000000000-07/create",
           "check/storage-0000000000000000-7/concurrent-", "check/storage-0000000000000000-7/other"})
    check(!parseKey(bad), "malformed storage probe");
  roundTrip(CleanupKey{UINT64_MAX, "aaaaaaaaaaaa"}, "cluster/cleanup/ffffffffffffffff-aaaaaaaaaaaa");
  check(key(CleanupKey{15, "ffffffffffff"}) < key(CleanupKey{16, "000000000000"}), "cleanup ordering");
  for (auto bad: {"members/node.2/probe/abcd01234567-0", "members/node.2/probe/check-910-7",
           "nodes/node.2/check-910-7", "nodes/node.2/probe/abcd01234567-01", "tenants/default/current",
           "nodes/node.2/usage/2024-02-29T23", "nodes/node.2/usage-proof/x-1/2024-02-29T23",
           "cluster/cleanup/000000000000000D-aaaaaaaaaaaa", "cluster/cleanup/00000000000000000013-aaaaaaaaaaaa"})
    check(!parseKey(bad), bad);
  roundTrip(DurableUsageKey{node}, "nodes/node.2/durable-usage");
  const std::string hour = "2024-02-29T23", rows = "nodes/node.2/usage-rows/";
  const auto revisions = rows + "x-1/" + hour + "/";
  roundTrip(UsageRowKey{node, "x-1", hour, 1}, revisions + "0000000001");
  roundTrip(UsageRowKey{node, "x-1", hour, MAX_COUNTER}, revisions + "9999999999");
  prefix(usageRowsPrefix(node), rows);
  prefix(usageRowsPrefix(node, "x-1"), rows + "x-1/");
  prefix(usageRevisionsPrefix(node, "x-1", hour), revisions);
  check(key(UsageRowKey{node, "x", hour, 9}) < key(UsageRowKey{node, "x", hour, 10}), "usage revision order");
  invalid(UsageRowKey{node, "x", hour, 0});
  for (auto bad: {"", "1", "0000000000", "000000000a", "18446744073709551616", "1/2"})
    check(!parseKey(revisions + bad), "bad usage revision");
  for (auto bad: {"", "2024-02-30T00", "2024-01-01T24", "2024-01-01T00/extra"}) {
    invalid(UsageRowKey{node, "x", bad, 3});
    check(!parseKey(rows + "x/" + bad + "/" + epoch), "bad usage hour");
  }
  roundTrip(UsageRetentionKey{node, "2024-02-29T23"}, "nodes/node.2/usage-retention/2024-02-29T23");
  check(!parseKey("nodes/node.2/wal/" + epoch + "/0000000009"), "obsolete segment");
  check(!parseKey("nodes/node.2/usage"), "obsolete hourly usage");
  roundTrip(TenantIdKey{"app-2", false}, "tenant-ids/app-2");
  roundTrip(TenantIdKey{"app-2", true}, "tenant-ids/app-2.deleted");
  roundTrip(HostnameKey{"app.example", 9}, "hostnames/app.example/0000000009");
  roundTrip(HostnameKey{"app.example", std::nullopt}, "hostnames/app.example/current");
  roundTrip(ManifestKey{"default", 1}, "tenants/default/manifest/0000000001");
  roundTrip(ManifestKey{"default", MAX_COUNTER}, "tenants/default/manifest/9999999999");
  for (auto bad: {"000000001", "00000000001", "00000000000000000001", "10000000000", "0000000000", "000000000x"})
    check(!parseKey(manifestsPrefix("default") + bad), "invalid revision");
  invalid(MemberKey{node, MAX_COUNTER + 1, MemberKey::HEARTBEAT});
  invalid(ChangeKey{id, MAX_COUNTER + 1});
  invalid(UsageRowKey{node, "x", hour, MAX_COUNTER + 1});
  invalid(ManifestKey{"app", MAX_COUNTER + 1});
  invalid(HostnameKey{"app.example", MAX_COUNTER + 1});
  roundTrip(CodeKey{"app", CodeKey::DEFINITION, digest}, "tenants/app/definitions/" + digest);
  roundTrip(CodeKey{"app", CodeKey::PACKAGE, digest}, "tenants/app/packages/" + digest);
  roundTrip(CodeKey{"app", CodeKey::MODULE, digest}, "tenants/app/modules/" + digest);
  roundTrip(CredentialKey{"app", id, false}, "credentials/app/" + id);
  roundTrip(CredentialKey{"app", id, true}, "credentials/app/" + id + ".revoked");
  roundTrip(NamespaceKey{digest, false}, "namespaces/" + digest);
  roundTrip(NamespaceKey{digest, true}, "namespaces/" + digest + ".deleted");

  prefix(clusterPrefix(), "cluster/");
  prefix(featuresPrefix(), "cluster/features/");
  prefix(changesPrefix(), "cluster/changes/");
  prefix(writerPrefix(writer), "cluster/changes/0123456789abcdef/");
  prefix(cleanupPrefix(), "cluster/cleanup/");
  prefix(retiredNodesPrefix(), "cluster/retired-nodes/");
  prefix(membersPrefix(), "members/");
  prefix(memberPrefix(node), "members/node.2/");
  prefix(memberEpochsPrefix(node), "members/node.2/epochs/");
  prefix(memberProbePrefix(node), "members/node.2/probe/");
  prefix(controlPlanePrefix(), "members/control-plane-");
  prefix(toolPrefix(), "members/tool-");
  prefix(nodesPrefix(), "nodes/");
  prefix(nodePrefix(node), "nodes/node.2/");
  for (const auto& id: {node, std::string("A_0-z"), std::string(255, 'a')})
    check(parseNodePrefix(nodePrefix(id)) == id, "node prefix");
  for (auto bad: {"nodes/", "nodes//", "members/a/", "nodes/../", "nodes/./", "nodes/n", "nodes/a/b/"})
    check(!parseNodePrefix(bad), "bad node prefix");
  check(!parseNodePrefix(nodesPrefix() + std::string(256, 'a') + "/"), "overlong node prefix");
  prefix(usageRetentionPrefix(node), "nodes/node.2/usage-retention/");
  prefix(tenantIdsPrefix(), "tenant-ids/");
  prefix(hostnamePrefix("app.example"), "hostnames/app.example/");
  prefix(tenantsPrefix(), "tenants/");
  prefix(tenantPrefix("app"), "tenants/app/");
  prefix(manifestsPrefix("app"), "tenants/app/manifest/");
  prefix(codePrefix("app", CodeKey::DEFINITION), "tenants/app/definitions/");
  prefix(codePrefix("app", CodeKey::PACKAGE), "tenants/app/packages/");
  prefix(codePrefix("app", CodeKey::MODULE), "tenants/app/modules/");
  prefix(credentialsPrefix("app"), "credentials/app/");
  prefix(namespacesPrefix(), "namespaces/");
  prefix(dataPrefix(digest), "do/" + digest + "/");
  check(ObjectStore::stateKey(dataPrefix(digest) + "shards/1/owner", false) &&
      ObjectStore::safeKey(dataPrefix(digest) + "shards/1/owner"), "store rejected data key");
  for (auto bad : {"tenant-ids/", "hostnames/a/../b", "credentials//name", "namespaces/.", "tenants-ids/x"})
    check(!ObjectStore::stateKey(bad, false) && !ObjectStore::safeKey(bad), bad);
  check(parseDataPrefix(dataPrefix(digest)) == digest, "namespace listing");
  check(!parseDataPrefix("do/../") && !parseDataPrefix("do/" + digest), "bad namespace prefix");
  check(key(ChangeKey{writer, 9}) < key(ChangeKey{writer, 10}), "sequence order");
  check(key(ManifestKey{"app", 99}) < key(ManifestKey{"app", 100}), "revision order");
  check(parseTenantPrefix(tenantPrefix("a-1")) == "a-1", "tenant prefix");
  check(parseWriterPrefix(writerPrefix(writer)) == writer, "writer prefix");
  check(!parseWriterPrefix("cluster/changes/a/b/") && !parseTenantPrefix("tenants/a"), "bad prefix");
  check(validTenantId("0") && validTenantId(std::string(63, 'a')), "length boundaries");
  check(!validTenantId(std::string(64, 'a')), "long id");
  for (auto bad : {"", "App", "-a", "a-", "a.b", "../a", "a/b", "a_b"}) {
    check(!validTenantId(bad), "invalid tenant id");
    invalid(TenantIdKey{bad, true});
    invalid(UsageRowKey{node, bad, hour, 3});
    check(!parseKey(rows + bad + "/" + hour + "/" + epoch), "bad usage tenant");
    check(!parseKey("tenants/" + std::string(bad) + "/manifest/0000000001"), "malformed tenant");
  }
  for (auto bad : {"cluster/bucket/1", "cluster/features/..", "cluster/retired-nodes/.",
           "cluster/changes/0123456789abcdef/18446744073709551616", "cluster/changes//0000000001",
           "cluster/changes/0123456789abcdef/0000000000", "cluster/cleanup/000000000000000d-AAAAAAAAAAAA",
           "tenant-ids/app.deleted.deleted", "hostnames/a.example/1", "hostnames/A.example/current",
           "hostnames/../0000000001", "tenants/app/manifest/current", "tenants/app/manifest/1",
           "tenants/app/manifest/000000000a", "tenants/app/modules/1", "credentials/app/1.revoked",
           "namespaces/.deleted", "cluster/tenants/current", "cluster/credentials/current"})
    check(!parseKey(bad), bad);
  const std::string label(63, 'a'), longNode(255, 'N');
  const std::string host = label + "." + label + "." + label + "." + std::string(61, 'a');
  roundTrip(HostnameKey{host, 1}, "hostnames/" + host + "/0000000001");
  roundTrip(HostnameKey{"a.b", 1}, "hostnames/a.b/0000000001");
  roundTrip(RetiredNodeKey{longNode}, "cluster/retired-nodes/" + longNode);
  roundTrip(DurableUsageKey{"1"}, "nodes/1/durable-usage");
  for (auto bad : {host + "x", label + "a.net", std::string("a"), std::string("a.-b"), std::string("x..y")}) {
    invalid(HostnameKey{bad, 1});
    check(!parseKey("hostnames/" + bad + "/current"), "invalid hostname");
  }
  for (auto bad : {longNode + "x", std::string(""), std::string("n?")}) {
    invalid(DurableUsageKey{bad});
    invalid(UsageRowKey{bad, "x", hour, 3});
    invalid(UsageRetentionKey{bad, "2024-02-29T23"});
    check(!parseKey("members/" + bad + "/" + epoch), "invalid member");
    check(!parseKey("cluster/retired-nodes/" + bad), "invalid retirement");
  }
  for (auto bad : {"cluster/features/App", "cluster/features/a.b", "cluster/features/a_b",
           "cluster/changes/0123456789abcdeF/0000000001", "cluster/changes/app/0000000001",
           "cluster/cleanup/000000000000000d-aaaaaaaaaaaz", "members/a/epochs/0000000000",
           "members/a/0000000003.unknown", "members/a/epochs/0000000003.summary",
           "members/control-plane-..", "members/a/probe/unknown", "nodes/a/check-1-x",
           "nodes/a/usage/2025-02-29T23", "nodes/a/usage/2024-03-01T24", "nodes/a/wal/1/2",
           "nodes/a/usage-retention/", "nodes/a/usage-retention/2024-02-30T01",
           "nodes/a/usage-retention/2024-03-01T24", "nodes/a/usage-retention/2024-03-01T01/extra"})
    check(!parseKey(bad), bad);
  const auto badDigest = digest.substr(1) + "G";
  check(!parseKey("namespaces/" + badDigest), "namespace character");
  check(!parseKey("tenants/app/modules/" + badDigest), "hash character");
  check(!parseKey("credentials/app/" + id.substr(1) + "G"), "key id character");
  check(!parseKey("cluster/features/" + std::string(64, 'a')), "feature too long");
  check(!parseKey("tenants/app/bundles/" + digest), "old bundle");
  check(!parseKey("credentials/app/" + id + ".revoked.revoked"), "double revocation suffix");
  check(!parseKey("namespaces/" + digest + ".unknown"), "unknown namespace suffix");
  invalid(ChangeKey{writer, 0});
  invalid(ChangeKey{"writer_a", 1});
  invalid(FeatureKey{"test.feature"});
  invalid(MemberKey{node, 0, MemberKey::REGISTRATION});
  invalid(UsageRetentionKey{node, "2024-02-30T00"});
  invalid(ProbeKey{node, ProbeKey::NODE, "unknown"});
  invalid(ManifestKey{"app", 0});
  invalid(HostnameKey{"app.example", 0});
  invalid(HostnameKey{"*", 1});
  invalid(RetiredNodeKey{".."});
  invalid(CodeKey{"app", CodeKey::MODULE, std::string(64, 'A')});
  invalid(CredentialKey{"app", "id/part", false});
  invalid(NamespaceKey{"", false});
}
