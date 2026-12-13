#include "keys.h"

#include <stdexcept>

namespace {
using namespace coworkerd::state;

void check(bool ok, const std::string& context) {
  if (!ok) throw std::runtime_error(context);
}

void roundTrip(const Key& value, const std::string& expected) {
  check(key(value) == expected, "wrong key for " + expected);
  check(parseKey(expected) == value, "wrong parse for " + expected);
  check(!parseKey(expected + "/"), "accepted extra slash");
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

int main() {
  const std::string digest(64, 'a'), id(16, 'b');
  roundTrip(Marker::BUCKET, "cluster/bucket");
  roundTrip(Marker::LEGACY_CLUSTER, "cluster/format/1");
  roundTrip(Marker::LEGACY_ROOT, "cluster/format/do-root-1");
  roundTrip(FeatureKey{"test.feature-2"}, "cluster/features/test.feature-2");
  roundTrip(ChangeKey{"writer_a", 10}, "cluster/changes/writer_a/00000000000000000010");
  roundTrip(ChangeKey{"writer_b", UINT64_MAX}, "cluster/changes/writer_b/18446744073709551615");
  roundTrip(CleanupKey{13, "aaaaaaaaaaaa"}, "cluster/cleanup/00000000000000000013-aaaaaaaaaaaa");
  roundTrip(RetiredNodeKey{"node.2"}, "cluster/retired-nodes/node.2");
  roundTrip(DurableUsageKey{"node.2"}, "nodes/node.2/durable-usage");
  check(!parseKey("nodes/node.2/usage"), "hourly usage is separate");
  roundTrip(TenantIdKey{"app-2", false}, "tenant-ids/app-2");
  roundTrip(TenantIdKey{"app-2", true}, "tenant-ids/app-2.deleted");
  roundTrip(HostnameKey{"app.example", 9}, "hostnames/app.example/00000000000000000009");
  roundTrip(HostnameKey{"app.example", std::nullopt}, "hostnames/app.example/current");
  roundTrip(ManifestKey{"default", 1}, "tenants/default/manifest/00000000000000000001");
  roundTrip(ManifestKey{"default", std::nullopt}, "tenants/default/current");
  roundTrip(CodeKey{"app", CodeKey::DEFINITION, digest}, "tenants/app/definitions/" + digest);
  roundTrip(CodeKey{"app", CodeKey::PACKAGE, digest}, "tenants/app/packages/" + digest);
  roundTrip(CodeKey{"app", CodeKey::MODULE, digest}, "tenants/app/modules/" + digest);
  roundTrip(CredentialKey{"app", id, false}, "credentials/app/" + id);
  roundTrip(CredentialKey{"app", id, true}, "credentials/app/" + id + ".revoked");
  roundTrip(NamespaceKey{digest, false}, "namespaces/" + digest);
  roundTrip(NamespaceKey{digest, true}, "namespaces/" + digest + ".deleted");

  check(dataPrefix(digest) == "do/" + digest + "/", "namespace purge prefix");
  check(parseDataPrefix(dataPrefix(digest)) == digest, "namespace listing");
  check(!parseDataPrefix("do/../") && !parseDataPrefix("do/" + digest), "bad namespace prefix");
  check(key(ChangeKey{"a", 9}) < key(ChangeKey{"a", 10}), "sequence order");
  check(key(ManifestKey{"app", 99}) < key(ManifestKey{"app", 100}), "revision order");
  check(parseTenantPrefix(tenantPrefix("a-1")) == "a-1", "tenant prefix");
  check(parseWriterPrefix(writerPrefix("a.b")) == "a.b", "writer prefix");
  check(!parseWriterPrefix("cluster/changes/a/b/") && !parseTenantPrefix("tenants/a"), "bad prefix");
  check(validTenantId("0") && validTenantId(std::string(63, 'a')), "length boundaries");
  check(!validTenantId(std::string(64, 'a')), "long id");
  for (auto bad : {"", "App", "-a", "a-", "a.b", "../a", "a/b", "a_b"}) {
    check(!validTenantId(bad), "invalid tenant id");
    invalid(TenantIdKey{bad, true});
    check(!parseKey("tenants/" + std::string(bad) + "/current"), "malformed tenant");
  }
  for (auto bad : {"cluster/bucket/1", "cluster/features/..", "cluster/retired-nodes/.",
           "cluster/changes/a/18446744073709551616", "cluster/changes//00000000000000000001",
           "cluster/changes/a/00000000000000000000", "cluster/cleanup/00000000000000000013-AAAAAAAAAAAA",
           "tenant-ids/app.deleted.deleted", "hostnames/a.example/1", "hostnames/A.example/current",
           "hostnames/../00000000000000000001", "tenants/app/manifest/current", "tenants/app/manifest/1",
           "tenants/app/manifest/0000000000000000000a", "tenants/app/modules/1", "credentials/app/1.revoked",
           "namespaces/.deleted", "cluster/tenants/current", "cluster/credentials/current"})
    check(!parseKey(bad), bad);
  check(!parseKey("tenants/app/bundles/" + digest), "old bundle");
  check(!parseKey("credentials/app/" + id + ".revoked.revoked"), "double revocation suffix");
  check(!parseKey("namespaces/" + digest + ".unknown"), "unknown namespace suffix");
  invalid(ChangeKey{"a", 0});
  invalid(ManifestKey{"app", 0});
  invalid(HostnameKey{"app.example", 0});
  invalid(HostnameKey{"*", 1});
  invalid(RetiredNodeKey{".."});
  invalid(CodeKey{"app", CodeKey::MODULE, std::string(64, 'A')});
  invalid(CredentialKey{"app", "id/part", false});
  invalid(NamespaceKey{"", false});
}
