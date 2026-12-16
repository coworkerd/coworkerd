#include "manifest.h"

#include "support.h"

#include <kj/debug.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <tuple>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;

void check(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}

void refuses(auto operation, const char* why) {
  try {
    operation();
  } catch (const std::exception&) {
    return;
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error(why);
}

std::string replace(std::string s, std::string_view before, std::string_view after) {
  auto pos = s.find(before);
  check(pos != std::string::npos, "missing fixture field");
  s.replace(pos, before.size(), after);
  return s;
}

SecretsKey freshKey() {
  auto file = (std::filesystem::temp_directory_path() / "state-manifest-XXXXXX").string();
  auto fd = mkstemp(file.data());
  check(fd >= 0, "temporary key");
  KJ_DEFER(unlink(file.c_str()));
  KJ_DEFER(close(fd));
  auto data = SecretsKey::generateJson();
  check(write(fd, data.data(), data.size()) == static_cast<ssize_t>(data.size()), "write temporary key");
  return SecretsKey::load(file);
}

Manifest base() {
  Manifest m{};
  m.tenantId = "org";
  m.status = "active";
  m.revision = 1;
  m.createdAtUnixMs = 10;
  m.updatedAtUnixMs = 15;
  m.writer = std::string(16, 'a');
  m.computation.front() = 0x12;
  m.computation.back() = 0xab;
  m.deletion = "null";
  return m;
}

// Fixed examples, independent of the encoder's field lists.
void fixtures() {
  const std::string revision =
      R"({"format":1,"tenantId":"org","revision":"1","writer":"aaaaaaaaaaaaaaaa",)"
      R"("computation":"120000000000000000000000000000ab",)"
      R"("createdAtUnixMs":"10","updatedAtUnixMs":"15","status":"active","note":null,)"
      R"("quotas":{"workers":"100","versionsPerWorker":"50","packageBytes":"167772160",)"
      R"("assetFiles":"20000","assetBytes":"104857600","secrets":"1000","secretBytes":"2097152",)"
      R"("hostnames":"100","logLinesPerSecond":"100","logBufferBytes":"1048576","maxWorkerCpuMs":"30000",)"
      R"("maxWorkerMemoryMiB":"512","durableObjectNamespaces":"16","durableObjectBytes":"10737418240"},)"
      R"("defaultLimits":{"cpuMs":0,"memoryMiB":0,"subrequests":0,"d1Queries":0},)"
      R"("outbound":null,"privateNetwork":false,"deletion":null,"hostnames":{},"workers":{},"databases":{}})";
  check(encodeManifest(base(), {}) == revision && decodeManifest(revision, "org", 1) == base(), "manifest fixture");

  // A reader may inspect an older revision. It cannot drop an unknown
  // field by republishing that revision under the new field list.
  auto old = decodeManifest(replace(revision, R"("writer":)", R"("generation":"9","writer":)"), "org", 1);
  auto expected = base();
  expected.readOnly = true;
  check(old == expected && validate(old, {}, [](auto&) { return true; }) == ManifestError::UNKNOWN_FIELD,
      "generation was not treated as an unknown field");
  refuses([&] { encodeManifest(old, {}); }, "rewrote a revision containing generation");

  auto leaf = module("org", "");
  const std::string directory =
      R"({"format":1,"directory":{"modules":[{"bytes":0,"name":"index.js",)"
      R"("sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","type":"esm"}]}})";
  auto dir = package("org", {{{"index.js", "esm", leaf.key.hash, 0}}});
  check(dir.bytes == directory && readDirectory(dir).modules.at(0).name == "index.js", "package fixture");

  const auto definitionFixture =
      R"({"format":1,"workerId":"org/site","versionId":"v1","compatibilityDate":"2025-01-01",)"
      R"("compatibilityFlags":[],"mainModule":"index.js","package":")" + sha256Hex(directory) +
      R"(","bindings":[],"variables":[],"assets":false,"assetsNotFoundHandling":"",)"
      R"("assetsRunWorkerFirst":false,"assetsRunWorkerFirstRules":[],"secrets":[],"durableObjects":[],)"
      R"("declaredClasses":[],"deletedClasses":[],"renamedClasses":[],"subrequestLimit":null})";
  CodeObject d{{"org", CodeKey::DEFINITION, sha256Hex(definitionFixture)}, definitionFixture};
  auto v = readDefinition(d);
  check(v.contentHash == dir.key.hash && definition("org", "site", v).bytes == definitionFixture,
      "definition fixture");
}

void pages() {
  auto revision = [](uint64_t n) { return ListedObject{key(ManifestKey{"org", n})}; };
  std::vector<ListedObject> page{{key(ManifestKey{"another", 48})}, {key(ManifestKey{"org", {}})},
      {key(TenantIdKey{"org", false})}, {manifestsPrefix("org") + "47"},
      {manifestsPrefix("org") + "00000000000000000000"}, {manifestsPrefix("org") + "18446744073709551616"}};
  check(!latestManifestRevision("org", page), "counted a foreign key, hint or malformed revision");
  page.push_back(revision(7));
  page.push_back(revision(1));
  check(latestManifestRevision("org", page) == 7, "page maximum across a gap");
  page.push_back(revision(UINT64_MAX));
  check(latestManifestRevision("org", page) == UINT64_MAX, "uint64 revision");
  check(!latestManifestRevision("org", {}), "empty page");
}

void identities() {
  auto m = base();
  const auto first = encodeManifest(m, {});
  check(encodeManifest(m, {}) == first, "retry changed the create body");
  ++m.computation.back();
  check(encodeManifest(m, {}) != first, "same writer reused bytes across computations");
  --m.computation.back();
  m.writer.back() = 'b';
  check(encodeManifest(m, {}) != first, "writer omitted");
  m.writer.back() = 'A';
  refuses([&] { encodeManifest(m, {}); }, "upper-case writer");
  m.writer = "a";
  refuses([&] { encodeManifest(m, {}); }, "short writer");
  m = base();
  m.revision = 0;
  refuses([&] { encodeManifest(m, {}); }, "revision zero");
  m = base();
  m.tenantId = "bad-";
  refuses([&] { encodeManifest(m, {}); }, "bad tenant");
  refuses([&] { decodeManifest(first, "other", 1); }, "tenant key mismatch");
  refuses([&] { decodeManifest(first, "org", 2); }, "revision key mismatch");
  auto bad = [&](auto from, auto to) {
    auto bytes = replace(first, from, to);
    refuses([&] { decodeManifest(bytes, "org", 1); }, "malformed revision accepted");
  };
  bad("\"format\":1", "\"format\":8");
  bad("\"format\":1", "\"format\":1,\"format\":1");
  bad("\"revision\":\"1\"", "\"revision\":1");
  bad("\"revision\":\"1\"", "\"revision\":\"01\"");
  bad("\"computation\":\"12", "\"computation\":\"x");
  bad("\"computation\":\"12", "\"computation\":\"AB");
  bad("\"computation\":", "\"missing\":");
  bad("\"writer\":", "\"missing\":");
  bad("\"writer\":\"a", "\"writer\":\"A");
}

void restart() {
  const std::string hostname = "app.example";
  const HostnamePair pending{std::string(32, 'c'), UINT64_MAX};
  auto bytes = [&] {
    auto m = base();
    m.hostnames[hostname] = pending;
    auto edit = decodeManifest(encodeManifest(m, {}), "org", 1);
    edit.note = "reused display note";
    ++edit.revision;
    ++edit.computation.front();
    return encodeManifest(edit, {});
  }();
  auto recovered = decodeManifest(bytes, "org", 2);
  check(recovered.hostnames.at(hostname).number == pending.number, "claim number changed");
  check(recovered.hostnames.at(hostname).sequence == pending.sequence, "pending slot lost");
  const auto& pair = recovered.hostnames.at(hostname);
  check(pair == pending, "recovered pair differs");
  check(pair != HostnamePair{pending.number, 1}, "pair equality ignored the slot");
  check(pair != HostnamePair{"different", pending.sequence}, "pair equality ignored the number");
  const auto seq = ",\"sequence\":\"" + std::to_string(pending.sequence) + '"';
  for (auto replacement: {"", ",\"sequence\":\"0\"", ",\"sequence\":\"18446744073709551616\""}) {
    auto invalid = replace(bytes, seq, replacement);
    refuses([&] { decodeManifest(invalid, "org", 2); }, "missing, zero or overflowing claim slot");
  }
  auto invalid = replace(bytes, pending.number, "");
  refuses([&] { decodeManifest(invalid, "org", 2); }, "empty claim number");
  recovered.hostnames[hostname].number += '\0';
  refuses([&] { encodeManifest(recovered, {}); }, "published claim number with NUL");
  recovered.hostnames[hostname] = {pending.number, 0};
  refuses([&] { encodeManifest(recovered, {}); }, "published zero claim slot");
  recovered.hostnames = {{"Bad.Host", pending}};
  refuses([&] { encodeManifest(recovered, {}); }, "invalid hostname");
}

void roundTrip() {
  auto m = base();
  m.revision = UINT64_MAX;
  m.note = "notes \"a\"\nβ";
  m.status = "deleting";
  m.deletion = R"({"steps":["credentials"]})";
  m.quotas = {{31, 29, 27, 25, 23, 21, 19, 17, 8192, 13, 11, 9, UINT64_MAX}, 2048};
  m.defaultLimits = {123, 456, 789, 10};
  m.outbound = TenantOutbound{"policy/filter", "check", R"({"a":[4,true],"z":5})"};
  m.privateNetwork = true;
  m.hostnames["app.example"] = {std::string(32, 'a'), 3};
  auto& w = m.workers["site"];
  w.active = ManifestPointer{"release", std::string(64, 'b'), {8, 16, 32, 4}};
  w.versions["release"] = {w.active->definitionHash, 1};
  w.versions["old"] = {std::string(64, 'a'), 1};
  w.routes = {{"app.example", "/a"}, {"app.example", "/b"}};
  w.secrets["CONFIG"] = seal(freshKey(), {"org", "site", "CONFIG"}, "test value", UINT64_MAX);
  w.namespaces["Cart"] = {std::string(64, 'c'), 1, "deleting", 1024};
  auto& db = m.databases["copy"];
  db = {{std::string(64, 'd'), 2, "restoring", 1024}, RestoreIntent{"Restore-00000001", std::string(64, 'e'), INT64_MIN,
      {databaseRootId(std::string(64, 'e')), 0, UINT64_MAX, UINT64_MAX, std::string(64, 'a')}}};
  auto bytes = encodeManifest(m, {});
  auto decoded = decodeManifest(bytes, m.tenantId, m.revision);
  check(decoded == m, "manifest round trip including requested time and resolved position");
  check(encodeManifest(decoded, {}) == bytes, "re-encoding a complete manifest changed bytes");
  check(bytes.find("test value") == bytes.npos, "plaintext on disk");
  std::reverse(w.routes.begin(), w.routes.end());
  m.outbound->params = R"({"z":5,"a":[4,true]})";
  check(encodeManifest(m, {}) == bytes, "route or parameter order changed bytes");
  m = decoded;
  auto& restore = *m.databases.at("copy").restore;
  restore.requested = restore.resolved;
  check(decodeManifest(encodeManifest(m, {}), "org", UINT64_MAX) == m, "bookmark or resolved position lost");
  auto& entry = m.databases.at("copy");
  entry.status = "active";
  refuses([&] { encodeManifest(m, {}); }, "active database retained restore");
  entry.status = "restoring";
  entry.restore->sourceNamespaceId = entry.id;
  entry.restore->resolved.objectId = databaseRootId(entry.id);
  entry.restore->requested = entry.restore->resolved;
  refuses([&] { encodeManifest(m, {}); }, "restore into the source");
  entry.restore.reset();
  refuses([&] { encodeManifest(m, {}); }, "restoring without intent");

  for (auto field: {"\"writer\":", "\"secretBytes\":", "\"keyFingerprint\":", "\"resolved\":", "\"sequence\":"}) {
    auto extended = replace(bytes, field, std::string("\"newField\":true,") + field);
    auto future = decodeManifest(extended, "org", UINT64_MAX);
    check(future.workers == decoded.workers && future.databases == decoded.databases, "read optional field");
    ++future.computation.front();
    refuses([&] { encodeManifest(future, {}); }, "rewrite dropped unknown field");
    check(validate(future, {}, [](auto&) { return true; }) == ManifestError::UNKNOWN_FIELD, "published unknown field");
  }
  // The operation id is reserved in every defined record, including
  // records that otherwise admit unknown extensions on a read-only path.
  for (auto name: {"writer", "secretBytes", "cpuMs", "params", "sequence", "versions", "versionId",
                   "uploadedRevision", "pathPrefix", "keyFingerprint", "createdRevision", "restore", "through"}) {
    auto field = std::string("\"") + name + "\":";
    auto bad = replace(bytes, field, R"("operationId":"Restore-00000001",)" + field);
    refuses([&] { decodeManifest(bad, "org", UINT64_MAX); }, "operation id outside Restore");
  }
  auto data = base();
  data.workers["operationId"].namespaces["operationId"] = {std::string(64, 'b'), 1, "active", 1024};
  data.outbound = TenantOutbound{"org/policy", "", R"({"operationId":"application data"})"};
  check(decodeManifest(encodeManifest(data, {}), "org", 1) == data, "reserved an application name");
}

void restoreImage() {
  // Three 512-byte pages filled with A, B and C. Exchanging pages 2 and 3
  // leaves the LTX aggregate unchanged but changes the ordered image digest.
  const std::string abc = "95aeb9a3b5838e489bc6203b4c4d5e71a00a105230144250f58acfdfc9ddfb1e";
  const std::string acb = "5e388c1096585665cfd7836972863668c89edff849d521e877492a43d6a59025";
  auto m = base();
  auto& db = m.databases["copy"];
  RestorePosition point{databaseRootId(std::string(64, 'e')), 0, 3, 16908839861277043643ull, abc};
  db = {{std::string(64, 'd'), 1, "restoring", 1024},
      RestoreIntent{"Restore-00000001", std::string(64, 'e'), point, point}};
  auto& intent = *db.restore;
  const auto field = R"(,"imageSha256":")" + abc + '"';
  const auto position = R"({"objectId":")" + point.objectId +
      R"(","database":0,"through":"3","checksum":"16908839861277043643")" + field + '}';
  const auto bytes = encodeManifest(m, {});
  check(bytes.find(R"("requested":)" + position + R"(,"resolved":)" + position) != bytes.npos,
      "missing bookmark or resolved image digest");
  check(decodeManifest(bytes, "org", 1) == m, "restore image round trip");

  for (bool requested: {true, false}) {
    auto& target = requested ? std::get<RestorePosition>(intent.requested) : intent.resolved;
    target.imageSha256 = acb;
    check(target != point, "position equality ignored the image digest");
    refuses([&] { encodeManifest(m, {}); }, "wrote exchanged pages under the same bookmark");
    target = point;
    auto offset = requested ? bytes.find(field) : bytes.rfind(field);
    for (auto change: {std::string(), replace(field, abc, acb)}) {
      auto bad = bytes;
      bad.replace(offset, field.size(), change);
      refuses([&] { decodeManifest(bad, "org", 1); }, "read missing or mismatched restore digest");
    }
  }

  // Matching fields alone cannot make a malformed digest valid.
  auto upper = replace(abc, "a", "A");
  std::get<RestorePosition>(intent.requested).imageSha256 = upper;
  intent.resolved.imageSha256 = upper;
  refuses([&] { encodeManifest(m, {}); }, "wrote matching malformed digests");
  auto both = replace(replace(bytes, abc, upper), abc, upper);
  refuses([&] { decodeManifest(both, "org", 1); }, "read matching malformed digests");

  intent.resolved = point;
  intent.requested = int64_t(20);
  const auto timed = encodeManifest(m, {});
  check(timed.find(R"("requested":"20","resolved":)" + position) != timed.npos &&
      decodeManifest(timed, "org", 1) == m, "timestamp lost resolved digest");
  refuses([&] { decodeManifest(replace(timed, field, ""), "org", 1); }, "timestamp without digest");
  for (auto bad: {std::string(), abc.substr(1), abc + "0", upper, replace(abc, "a", "g")}) {
    intent.resolved.imageSha256 = bad;
    refuses([&] { encodeManifest(m, {}); }, "wrote malformed resolved digest");
    refuses([&] { decodeManifest(replace(timed, abc, bad), "org", 1); }, "read malformed resolved digest");
  }
}

// §4.1: protocol numbers by their tokens before rounding. §5 rule 6: a
// read-only reader skips repeated unknown fields, never a repeated defined one.
void tokensAndRepeats() {
  auto m = base();
  m.defaultLimits = {123, 456, 789, UINT32_MAX};
  auto& db = m.databases["copy"];
  RestorePosition point{databaseRootId(std::string(64, 'e')), 0, 3, 1ull << 63, std::string(64, 'a')};
  db = {{std::string(64, 'd'), 1, "restoring", 1024},
      RestoreIntent{"Restore-00000001", std::string(64, 'e'), int64_t(20), point}};
  const auto bytes = encodeManifest(m, {});
  auto read = [&](std::string_view from, std::string_view to) {
    return decodeManifest(replace(bytes, from, to), "org", 1);
  };
  // The changed bytes are built first: a fixture that no longer holds
  // `from` fails the test instead of passing as a refusal.
  auto refused = [&](std::string_view from, std::string_view to, const char* why) {
    auto changed = replace(bytes, from, to);
    refuses([&] { decodeManifest(changed, "org", 1); }, why);
  };
  for (auto one: {"1.0", "1e0", "10e-1", "0.1E+1"}) {
    check(read(R"("format":1,)", std::string(R"("format":)") + one + ',') == m, "format 1 in another spelling");
  }
  for (auto other: {"1.00000000000000001", "0.99999999999999999", "1.", "-1"}) {
    refused(R"("format":1,)", std::string(R"("format":)") + other + ',', "read another format as 1");
  }
  check(read(R"("shards":1024)", R"("shards":1.024e3)") == m && read(R"("database":0)", R"("database":-0)") == m &&
      read(R"("d1Queries":4294967295)", R"("d1Queries":4.294967295e9)") == m, "32-bit field in another spelling");
  refused(R"("shards":1024)", R"("shards":1024.00000000000001)", "rounded shard count");
  refused(R"("cpuMs":123)", R"("cpuMs":123.000000000000001)", "rounded limit");
  refused(R"("d1Queries":4294967295)", R"("d1Queries":4294967295.0000001)", "rounded 32-bit maximum");
  refused(R"("d1Queries":4294967295)", R"("d1Queries":4294967296)", "32-bit overflow");
  refused(R"("database":0)", R"("database":1e-400)", "underflow read as zero");
  refused(R"("packageBytes":"167772160")", R"("packageBytes":167772160)", "byte count as a number");
  refused(R"("packageBytes":"167772160")", R"("packageBytes":"1.6777216e8")", "byte count with an exponent");

  auto extended = read(R"("writer":)", R"("future":1,"future":[2],"writer":)");
  check(extended.readOnly && extended.databases == m.databases, "repeated unknown manifest field");
  extended = read(R"("checksum":)", R"("extension":1,"extension":{"a":2},"checksum":)");
  check(extended.readOnly && extended.databases.at("copy").restore == db.restore,
      "repeated unknown field changed the restore position");
  refused(R"("checksum":"9223372036854775808")", R"("checksum":"9223372036854775808","checksum":"9223372036854775808")",
      "second checksum with an equal value");
  refused(R"("shards":1024)", R"("shards":1024,"shards":1024)", "second shard count with an equal value");
  refused(R"("operationId":"Restore-00000001")",
      R"("operationId":"Restore-00000001","operationId":"Restore-00000001")", "second operation id");
  // A skipped field is still JSON: the decoder alone would accept "1.".
  refused(R"("writer":)", R"("extra":1.,"extra":2,"writer":)", "malformed number in a repeated unknown field");
  refused(R"("checksum":)", R"("extra":[01],"extra":2,"checksum":)", "malformed nested number");

  // Application numbers keep their value, fractions included.
  m.outbound = TenantOutbound{"org/policy", "", R"({"rate":0.125,"scale":[0.0015,-2,1e300]})"};
  auto fractions = encodeManifest(m, {});
  check(decodeManifest(fractions, "org", 1) == m && fractions.find(R"("rate":0.125)") != fractions.npos,
      "application fraction lost");
}

void secrets() {
  const std::array keys{freshKey(), freshKey()};
  SecretIdentity id{"org", "site", "CONFIG"};
  auto a = seal(keys[1], id, "β\ntest", 12);
  auto b = seal(keys[0], id, "changed", 13);
  check(a.keyFingerprint == keys[1].fingerprint() && a.value.setAtUnixMs == 12, "wrong seal metadata");
  check(open(keys, id, a) == "β\ntest" && open(keys, id, b) == "changed", "key ring selection");
  check(!open(std::span(keys).first(1), id, a), "missing key");
  check(!open(keys, {"other", "site", "CONFIG"}, a), "tenant binding");
  check(!open(keys, {"org", "other", "CONFIG"}, a), "Worker binding");
  check(!open(keys, {"org", "site", "OTHER"}, a), "name binding");
  auto changed = a;
  changed.keyFingerprint = b.keyFingerprint;
  check(!open(keys, id, changed), "ignored fingerprint");
  changed = a;
  changed.value.ciphertext[0] = changed.value.ciphertext[0] == 'a' ? 'b' : 'a';
  check(!open(keys, id, changed), "damaged value");
  refuses([&] { seal(keys[0], {"org", "site/dir", "CONFIG"}, "test", 0); }, "ambiguous binding");

  auto m = base();
  m.workers["site"].secrets["CONFIG"] = a;
  m.workers["next"].secrets["EMPTY"] = seal(keys[0], {"org", "next", "EMPTY"}, "", 17);
  check(m.quotas.secrets == 1000 && m.quotas.secretBytes == 2 * 1024 * 1024, "secret defaults");
  m.quotas.secrets = 2;
  m.quotas.secretBytes = 2 * (12 + 16) + std::string("β\ntest").size();
  auto result = [&] { return validate(m, {}, [](auto&) { return true; }); };
  check(!result(), "exact count and sealed bytes refused");
  --m.quotas.secretBytes;
  check(result() == ManifestError::SECRET_BYTES, "one sealed byte over");
  refuses([&] { encodeManifest(m, {}); }, "encoded despite secret byte limit");
  ++m.quotas.secretBytes;
  --m.quotas.secrets;
  check(result() == ManifestError::SECRETS, "count independent of bytes");
  m.workers.erase("next");
  check(!result(), "removed value still charged");
  m.workers["site"].secrets["CONFIG"] = b;
  m.quotas.secretBytes = sealedBytes(b);
  check(!result(), "replacement charged twice");
}

void restoreRoots() {
  for (bool active: {false, true}) {
    for (bool direct: {false, true}) {
      auto m = base();
      auto& db = m.databases["copy"];
      db = {{std::string(64, 'c'), 1, active ? "active" : "restoring", 1024}, {}};
      auto& intent = (active ? db.restoreReceipt : db.restore).emplace();
      if (active) db.restoredAtUnixMs = 100;
      intent.operationId = "Restore-00000001";
      intent.sourceNamespaceId = std::string(64, 'd');
      RestorePosition root{databaseRootId(intent.sourceNamespaceId), 0, 7, uint64_t{1} << 63, std::string(64, 'b')};
      intent.resolved = root;
      if (direct) intent.requested = root;
      else intent.requested = int64_t{20};
      const auto bytes = encodeManifest(m, {});
      check(decodeManifest(bytes, "org", 1) == m, "valid D1 root did not round trip");
      for (auto field: {R"("resolved":{)", R"("requested":{)"}) {
        if (bytes.find(field) == bytes.npos) continue;
        for (auto id: {"Restore-00000001", "Restore-00000002"}) {
          auto extra = std::string(field) + R"("operationId":")" + id + R"(",)";
          auto bad = replace(bytes, field, extra);
          refuses([&] { decodeManifest(bad, "org", 1); }, "operation id inside restore position");
        }
      }
      // Change both positions together. Equality does not establish the
      // D1 address, even when the replacement is another valid D1 root.
      for (bool facet: {false, true}) {
        auto bad = bytes;
        auto wrong = root;
        if (facet) wrong.database = 1;
        else wrong.objectId = databaseRootId(db.id);
        for (int n = 0; n < (direct ? 2 : 1); ++n) {
          bad = facet ? replace(bad, R"("database":0)", R"("database":1)") :
              replace(bad, root.objectId, wrong.objectId);
        }
        refuses([&] { decodeManifest(bad, "org", 1); }, "read a different D1 source");
        intent.resolved = wrong;
        if (direct) intent.requested = wrong;
        refuses([&] { encodeManifest(m, {}); }, "wrote a different D1 source");
      }
    }
  }
}

void restoreReceipts() {
  auto m = base();
  auto& db = m.databases["copy"];
  db = {{std::string(64, 'c'), 1, "restoring", 1024}, {}};
  RestorePosition point{databaseRootId(std::string(64, 'd')), 0, 7, uint64_t{1} << 63, std::string(64, 'b')};
  const RestoreIntent intent{"Restore-00000001", std::string(64, 'd'), point, point};
  db.restore = intent;
  const auto pending = encodeManifest(m, {});
  const auto start = pending.find(R"("restore":{)");
  const auto end = pending.find(R"(,"restoreReceipt":null)");
  check(start != pending.npos && end != pending.npos && end > start, "required restore fields");
  const auto value = start + std::string_view(R"("restore":)").size();
  auto object = pending.substr(value, end - value);
  check(object.starts_with(R"({"operationId":"Restore-00000001",)"), "operation id inside Restore");
  for (auto status: {"active", "restoring", "deleting"}) {
    for (bool reservation: {false, true}) {
      for (bool receipt: {false, true}) {
        db.status = status;
        db.restore = reservation ? std::optional(intent) : std::nullopt;
        db.restoreReceipt = receipt ? std::optional(intent) : std::nullopt;
        db.restoredAtUnixMs = receipt ? std::optional<uint64_t>(100) : std::nullopt;
        auto bytes = replace(pending, R"("status":"restoring")", std::string(R"("status":")") + status + '"');
        if (!reservation) bytes = replace(bytes, object, "null");
        if (receipt) {
          bytes = replace(bytes, R"("restoreReceipt":null)", R"("restoreReceipt":)" + object);
          bytes = replace(bytes, R"("restoredAtUnixMs":null)", R"("restoredAtUnixMs":"100")");
        }
        const bool valid = (db.status == "restoring" && reservation && !receipt) ||
            (db.status == "active" && !reservation) || (db.status == "deleting" && !reservation && !receipt);
        if (!valid) {
          refuses([&] { encodeManifest(m, {}); }, "wrote conflicting restore state");
          refuses([&] { decodeManifest(bytes, "org", 1); }, "read conflicting restore state");
          continue;
        }
        check(encodeManifest(m, {bytes.size()}) == bytes && decodeManifest(bytes, "org", 1, bytes.size()) == m,
            "restore state did not fit exactly");
        refuses([&] { encodeManifest(m, {bytes.size() - 1}); }, "restore exceeded write budget");
        refuses([&] { decodeManifest(bytes, "org", 1, bytes.size() - 1); }, "restore exceeded read budget");
      }
    }
  }
  // Decision 136: the restore time comes exactly with the receipt and is
  // above zero.
  db.status = "active";
  db.restore.reset();
  db.restoreReceipt = intent;
  db.restoredAtUnixMs = 100;
  const auto restored = encodeManifest(m, {});
  check(decodeManifest(restored, "org", 1) == m, "restore time did not round trip");
  const auto time = std::string(R"("restoredAtUnixMs":"100")");
  for (auto [receipt, at, bytes]: {
           std::tuple{true, std::optional<uint64_t>(), replace(restored, time, R"("restoredAtUnixMs":null)")},
           std::tuple{true, std::optional<uint64_t>(0), replace(restored, time, R"("restoredAtUnixMs":"0")")},
           std::tuple{false, std::optional<uint64_t>(100),
               replace(restored, R"("restoreReceipt":)" + object, R"("restoreReceipt":null)")}}) {
    db.restoreReceipt = receipt ? std::optional(intent) : std::nullopt;
    db.restoredAtUnixMs = at;
    refuses([&] { encodeManifest(m, {}); }, "wrote a restore time apart from its receipt");
    refuses([&] { decodeManifest(bytes, "org", 1); }, "read a restore time apart from its receipt");
  }
  db.restoredAtUnixMs.reset();
  for (auto bytes: {replace(pending, R"(,"restoreReceipt":null)", ""),
                    replace(pending, R"(,"restoredAtUnixMs":null)", ""),
                    replace(pending, R"("restore":)" + object + ',', ""),
                    replace(pending, R"("operationId":"Restore-00000001",)", ""),
                    replace(pending, R"("restore":)", R"("operationId":"Restore-00000001","restore":)")}) {
    refuses([&] { decodeManifest(bytes, "org", 1); }, "accepted missing or misplaced restore field");
  }

  db.status = "restoring";
  db.restoreReceipt.reset();
  db.restore = intent;
  for (const auto& bad: {std::string(15, 'a'), std::string(129, 'b'), std::string("invalid_id-00001"),
           std::string("non-ascii-0000é")}) {
    db.restore->operationId = bad;
    refuses([&] { encodeManifest(m, {}); }, "wrote invalid operation id");
    refuses([&] { decodeManifest(replace(pending, intent.operationId, bad), "org", 1); },
        "read invalid operation id");
  }
  db.restore->operationId = std::string(128, 'Z');
  check(decodeManifest(encodeManifest(m, {}), "org", 1) == m, "maximum operation id");
  for (bool direct: {false, true}) {
    db.restore = intent;
    if (!direct) db.restore->requested = int64_t{20};
    auto bytes = encodeManifest(m, {});
    auto& resolved = db.restore->resolved;
    const auto high = std::to_string(resolved.checksum);
    resolved.checksum = direct ? 64 : 77;
    if (direct) db.restore->requested = resolved;
    for (int i = 0; i < (direct ? 2 : 1); ++i) bytes = replace(bytes, high, std::to_string(resolved.checksum));
    refuses([&] { encodeManifest(m, {}); }, "wrote uncommitted checksum");
    refuses([&] { decodeManifest(bytes, "org", 1); }, "read uncommitted checksum");
  }
  auto& other = m.databases["other"];
  for (bool firstActive: {false, true}) {
    for (bool secondActive: {false, true}) {
      auto set = [&](DatabaseEntry& entry, char id, bool active) -> RestoreIntent& {
        entry = {{std::string(64, id), 1, active ? "active" : "restoring", 1024}, {}};
        if (active) entry.restoredAtUnixMs = 100;
        return (active ? entry.restoreReceipt : entry.restore).emplace(intent);
      };
      set(db, 'c', firstActive);
      auto& second = set(other, 'e', secondActive);
      refuses([&] { encodeManifest(m, {}); }, "wrote duplicate operation id");
      second.operationId.front() = 'r';
      auto bytes = encodeManifest(m, {});
      check(decodeManifest(bytes, "org", 1) == m, "operation id comparison folded case");
      refuses([&] { decodeManifest(replace(bytes, second.operationId, intent.operationId), "org", 1); },
          "read duplicate operation id");
    }
  }
}

void deletionProgress() {
  auto m = base();
  m.status = "deleting";
  m.deletion = R"({"operationIds":[],"step":"operationId"})";
  m.outbound = TenantOutbound{"org/policy", "", R"({"operationId":"Restore-00000001"})"};
  auto bytes = encodeManifest(m, {});
  check(decodeManifest(bytes, "org", 1) == m, "reserved a value, a different field or an application key");
  for (auto bad: {R"({"operationId":"Restore-00000001"})", R"({"step":1,"operatio\u006eId":null})"}) {
    auto stored = replace(bytes, m.deletion, bad);
    refuses([&] { decodeManifest(stored, "org", 1); }, "read operationId in deletion progress");
    auto invalid = m;
    invalid.deletion = bad;
    refuses([&] { encodeManifest(invalid, {}); }, "wrote operationId in deletion progress");
  }
}

void embedded() {
  auto nested = [](size_t n) {
    std::string s = "0";
    while (n--) s = R"({"x":)" + s + "}";
    return s;
  };
  auto m = base();
  m.status = "deleting";
  for (unsigned depth = 1; depth < TENANT_POLICY_JSON_DEPTH; ++depth) {
    m.deletion = nested(depth);
    check(decodeManifest(encodeManifest(m, {}), "org", 1) == m, "deletion cannot survive restart");
  }
  m.deletion = nested(TENANT_POLICY_JSON_DEPTH);
  refuses([&] { encodeManifest(m, {}); }, "deletion exceeds envelope depth");

  m = base();
  m.outbound = TenantOutbound{"org/policy", "", nested(TENANT_POLICY_JSON_DEPTH - 2)};
  check(decodeManifest(encodeManifest(m, {}), "org", 1) == m, "parameter depth boundary");
  auto& params = m.outbound->params;
  params = nested(TENANT_POLICY_JSON_DEPTH - 1);
  refuses([&] { encodeManifest(m, {}); }, "parameters exceed envelope depth");
  for (auto bad: {R"({"account\u0000suffix":1})", R"({"nested":[{"a\u0000b":0}]})",
                  R"({"x":"\ud83d"})", R"({"x":"\ude00"})", R"({"x":"\ud800\u0041"})"}) {
    params = bad;
    refuses([&] { encodeManifest(m, {}); }, "ambiguous JSON string accepted");
  }
  params = R"({"x":"\ud83d\ude00","y":"\\ud83d\\ude00"})";
  auto bytes = encodeManifest(m, {});
  params = R"({"x":"😀","y":"\\ud83d\\ude00"})";
  check(encodeManifest(m, {}) == bytes && decodeManifest(bytes, "org", 1) == m, "UTF-16 surrogate pair");
  check(decodeManifest(replace(bytes, "😀", R"(\uD83D\uDE00)"), "org", 1) == m, "escaped character on read");
  m.note = std::string(1, char(0xff));
  refuses([&] { encodeManifest(m, {}); }, "invalid UTF-8");
}

void invalidEntries() {
  auto m = base();
  auto& w = m.workers["site"];
  auto refuse = [&](const char* message) { refuses([&] { encodeManifest(m, {}); }, message); };
  w.versions["a label"] = {std::string(64, 'c'), 1};
  refuse("space in version label");
  w.versions.clear();
  w.active = ManifestPointer{"unknown", std::string(64, 'a'), {}};
  refuse("missing active label");
  w.active.reset();
  w.namespaces["Cart"] = {std::string(64, 'a'), 1, "active", 1024};
  auto& db = m.databases["copy"];
  db = {{std::string(64, 'a'), 1, "active", 1024}, {}};
  refuse("duplicate namespace id");
  db.id = std::string(64, 'b');
  db.createdRevision = 2;
  refuse("future namespace");
  db.createdRevision = 1;
  auto stored = encodeManifest(m, {});
  for (unsigned count: {0, 1, 1023, 1025}) {
    db.shards = count;
    refuse("unsupported database shard count");
    db.shards = 1024;
    w.namespaces["Cart"].shards = count;
    refuse("unsupported class shard count");
    w.namespaces["Cart"].shards = 1024;
    auto wrong = replace(stored, R"("shards":1024)", R"("shards":)" + std::to_string(count));
    refuses([&] { decodeManifest(wrong, "org", 1); }, "read unsupported shard count");
  }
  db.status = "restoring";
  RestorePosition bookmark{databaseRootId(std::string(64, 'd')), 0, 12, uint64_t{1} << 63, std::string(64, 'a')};
  db.restore = RestoreIntent{"Restore-00000001", std::string(64, 'd'), bookmark, bookmark};
  auto& pos = db.restore->resolved;
  ++pos.checksum;
  refuse("bookmark checksum changed");
  pos = bookmark;
  ++pos.through;
  refuse("bookmark commit changed");
  db.restore->requested = int64_t(123);
  pos.through = 0;
  refuse("restore at zero");
  pos = bookmark;
  m.hostnames["app.example"] = {"pending", 3};
  auto repeated = replace(encodeManifest(m, {}), R"("hostnames":{)",
      R"("hostnames":{"app.example":{"number":"pending","sequence":"3"},)");
  refuses([&] { decodeManifest(repeated, "org", 1); }, "duplicate hostname");
}

void malformedSeals() {
  auto m = base();
  auto& s = m.workers["site"].secrets["CONFIG"];
  s = seal(freshKey(), {"org", "site", "CONFIG"}, "sample", 2);
  const auto original = s;
  const auto bytes = encodeManifest(m, {});
  auto reject = [&](std::string& field, std::string bad) {
    auto changed = replace(bytes, field, bad);
    field = bad;
    refuses([&] { encodeManifest(m, {}); }, "published malformed seal");
    refuses([&] { decodeManifest(changed, "org", 1); }, "read malformed seal");
    s = original;
  };
  reject(s.keyFingerprint, "ABCDEFabcdef");
  reject(s.value.nonce, json::base64(std::string(11, 'n')));
  reject(s.value.ciphertext, json::base64(std::string(15, 'x')));
  reject(s.value.ciphertext, s.value.ciphertext + " ");
}

void bounds() {
  auto m = base();
  check(ManifestLimits{}.encodedBytes == 8 * 1024 * 1024, "manifest default");
  m.note = "\"\nβ";
  m.workers["a"].routes = {{"*", "/org/a"}};
  m.workers["b"].routes = {{"*", "/org/b"}};
  m.workers["a"].versions["v"] = {std::string(64, 'a'), 1};
  m.workers["b"].versions["v"] = {std::string(64, 'b'), 1};
  auto size = encodeManifest(m, {}).size();
  auto result = [&](ManifestLimits limits) { return validate(m, limits, [](auto&) { return true; }); };
  check(!result({size, 2, 2}), "exact fit");
  check(result({size, 1, 2}) == ManifestError::VERSIONS, "versions across Workers");
  check(result({size, 2, 1}) == ManifestError::ROUTES, "routes across Workers");
  check(result({size - 1, 2, 2}) == ManifestError::TOO_LARGE, "one encoded byte over");
  *m.note += 'x';
  refuses([&] { encodeManifest(m, {size}); }, "published one byte over");
  m.quotas.versionsPerWorker = 1;
  m.workers["a"].versions["next"] = {std::string(64, 'c'), 1};
  check(result({}) == ManifestError::VERSIONS, "per Worker limit");
  m = base();
  m.note = "";
  *m.note = std::string(ManifestLimits{}.encodedBytes - encodeManifest(m, {}).size(), 'a');
  check(encodeManifest(m, {}).size() == ManifestLimits{}.encodedBytes, "exact default limit");
  *m.note += 'a';
  check(result({}) == ManifestError::TOO_LARGE, "exceeded default limit");
  auto raised = ManifestLimits{}.encodedBytes + 1;
  auto larger = encodeManifest(m, {raised});
  refuses([&] { decodeManifest(larger, "org", 1); }, "reader ignored its budget");
  check(decodeManifest(larger, "org", 1, raised) == m, "larger retained revision unreadable");

  // A writer can admit ordinary edits below the hard ceiling to leave
  // space for a mandatory deletion edit, without removing user fields.
  m = base();
  m.note = "unchanged";
  size = encodeManifest(m, {}).size();
  m.status = "deleting";
  ++m.revision;
  ++m.computation.front();
  m.deletion = R"({"steps":[]})";
  check(result({size}) == ManifestError::TOO_LARGE, "bypassed maintenance limit");
  check(!result({size + 32}), "reserved maintenance space unusable");
}

struct Store {
  std::map<std::string, CodeObject> objects;
  void put(const CodeObject& o) { objects[key(o.key)] = o; }
  std::optional<CodeObject> operator()(const CodeKey& k) const {
    auto it = objects.find(key(k));
    if (it == objects.end()) return std::nullopt;
    return it->second;
  }
};

void content() {
  auto a = module("org", "export default {}");
  auto b = module("org", std::string("f\0o", 3));
  PackageContents contents{{{"main.js", "esm", a.key.hash, a.bytes.size()}}, {}, 0};
  auto single = package("org", contents);
  auto truncated = contents;
  truncated.modules.front().name.append("\0suffix", 7);
  refuses([&] { package("org", truncated); }, "truncated module name");
  VersionDefinition v;
  v.versionId = "v";
  v.mainModule = "main.js";
  v.compatibilityDate = "2025-01-01";
  v.contentHash = single.key.hash;
  auto first = definition("org", "site", v);
  v.format = "v2";
  v.packagePath = "unused";
  check(definition("org", "site", v).bytes == first.bytes, "two definition encodings");
  check(definition("other", "site", v).key.hash != first.key.hash, "tenant omitted from hash");
  check(definition("org", "other", v).key.hash != first.key.hash, "Worker omitted from hash");
  v.workerId = "org/other";
  refuses([&] { definition("org", "site", v); }, "conflicting Worker name");
  v.workerId = "org/site";
  v.definitionHash = std::string(64, 'f');
  refuses([&] { definition("org", "site", v); }, "conflicting definition hash");
  v.definitionHash.clear();
  contents.modules.push_back({"b.txt", "text", b.key.hash, b.bytes.size()});
  contents.assets = {{"/b", b.key.hash, "text/plain", b.bytes.size()}, {"/a", a.key.hash, "text/plain", a.bytes.size()}};
  auto dir = package("org", contents);
  std::reverse(contents.modules.begin(), contents.modules.end());
  std::reverse(contents.assets.begin(), contents.assets.end());
  check(package("org", contents).bytes == dir.bytes, "package order");
  v.contentHash = dir.key.hash;
  v.assets = true;
  v.assetsNotFoundHandling = "none";
  v.bindings = {{"FOO", "org/a", "run"}, {"BAR", "org/b", "call"}, {"ASSETS", "", "", true}};
  v.variables = {{"C", "text", "test"}, {"A", "json", "{}"}};
  v.secrets = {"CONFIG", "BETA"};
  v.compatibilityFlags = {"nodejs_compat", "global_fetch_strictly_public"};
  v.assetsRunWorkerFirstRules = {"/assets/*", "!/assets/raw/*"};
  v.deletedClasses = {"OldCart", "Archive"};
  v.declaredClasses = {"Order", "Cart"};
  v.durableObjects = {{"ORDER", "Order", ""}, {"DB", DATABASE_CLASS_NAME, "orders"}, {"CART", "Cart", ""}};
  v.renamedClasses = {{"Old", "New"}, {"New", "Cart"}};
  v.subrequestLimit = 11;
  auto def = definition("org", "site", v);
  const auto expected =
      R"({"format":1,"workerId":"org/site","versionId":"v","compatibilityDate":"2025-01-01",)"
      R"("compatibilityFlags":["global_fetch_strictly_public","nodejs_compat"],"mainModule":"main.js",)"
      R"("package":")" + dir.key.hash + R"(","bindings":[)"
      R"({"name":"ASSETS","workerId":"","entrypoint":"","assets":true},)"
      R"({"name":"BAR","workerId":"org/b","entrypoint":"call","assets":false},)"
      R"({"name":"FOO","workerId":"org/a","entrypoint":"run","assets":false}],)"
      R"("variables":[{"name":"A","type":"json","value":"{}"},{"name":"C","type":"text","value":"test"}],)"
      R"("assets":true,"assetsNotFoundHandling":"none","assetsRunWorkerFirst":false,)"
      R"("assetsRunWorkerFirstRules":["!/assets/raw/*","/assets/*"],"secrets":["BETA","CONFIG"],)"
      R"("durableObjects":[{"binding":"CART","className":"Cart","database":""},)"
      R"({"binding":"DB","className":"__coworkerdSqlDatabase","database":"orders"},)"
      R"({"binding":"ORDER","className":"Order","database":""}],)"
      R"("declaredClasses":["Cart","Order"],"deletedClasses":["Archive","OldCart"],)"
      R"("renamedClasses":[{"from":"Old","to":"New"},{"from":"New","to":"Cart"}],"subrequestLimit":11})";
  auto runFirst = v;
  runFirst.assetsRunWorkerFirstRules.clear();
  runFirst.assetsRunWorkerFirst = true;
  check(readDefinition(definition("org", "site", runFirst)).assetsRunWorkerFirst, "lost asset switch");
  auto permute = [&](auto& list) {
    std::reverse(list.begin(), list.end());
    check(definition("org", "site", v).bytes == def.bytes, "unordered definition inputs");
  };
  permute(v.bindings);
  permute(v.variables);
  permute(v.secrets);
  permute(v.compatibilityFlags);
  permute(v.assetsRunWorkerFirstRules);
  permute(v.durableObjects);
  permute(v.declaredClasses);
  permute(v.deletedClasses);
  std::reverse(v.renamedClasses.begin(), v.renamedClasses.end());
  check(definition("org", "site", v).bytes != def.bytes, "lost migration order");
  std::reverse(v.renamedClasses.begin(), v.renamedClasses.end());
  auto decoded = readDefinition(def);
  check(decoded.workerId == v.workerId && decoded.definitionHash == def.key.hash &&
      decoded.versionId == v.versionId && decoded.compatibilityDate == v.compatibilityDate &&
      decoded.mainModule == v.mainModule && decoded.contentHash == v.contentHash &&
      decoded.compatibilityFlags == v.compatibilityFlags && decoded.secrets == v.secrets &&
      decoded.assets == v.assets && decoded.assetsNotFoundHandling == v.assetsNotFoundHandling &&
      decoded.assetsRunWorkerFirstRules == v.assetsRunWorkerFirstRules &&
      decoded.assetsRunWorkerFirst == v.assetsRunWorkerFirst && decoded.durableObjects == v.durableObjects &&
      decoded.declaredClasses == v.declaredClasses && decoded.deletedClasses == v.deletedClasses &&
      decoded.renamedClasses == v.renamedClasses && decoded.subrequestLimit == v.subrequestLimit &&
      decoded.bindings.size() == v.bindings.size() && decoded.variables.size() == v.variables.size(),
      "lost a definition field");
  for (size_t i = 0; i < v.bindings.size(); ++i) {
    auto& x = decoded.bindings[i];
    auto& y = v.bindings[i];
    check(x.name == y.name && x.workerId == y.workerId && x.entrypoint == y.entrypoint &&
        x.assets == y.assets, "lost a binding field");
  }
  for (size_t i = 0; i < v.variables.size(); ++i) {
    auto& x = decoded.variables[i];
    auto& y = v.variables[i];
    check(x.name == y.name && x.type == y.type && x.value == y.value, "lost a variable field");
  }
  check(def.bytes == expected, "definition list fixture");
  auto collision = v;
  collision.secrets.push_back("BAR");
  refuses([&] { definition("org", "site", collision); }, "overlapping environment names");
  check(definition("org", "site", decoded).bytes == def.bytes, "definition round trip");
  check(readDirectory(dir).assets.size() == 2, "directory round trip");
  ManifestContentGraph graph;
  check(graph.references(first) == std::vector{single.key} && graph.references(single) == std::vector{a.key},
      "single file bypassed package");
  check(graph.references(dir) == std::vector{b.key, a.key} && graph.references(a).empty(),
      "direct module and asset references");
  for (auto obj: {def, dir, a, b}) {
    check(verifyContent(obj) && obj.key.hash == sha256Hex(obj.bytes), "not addressed by stored bytes");
    auto bad = obj;
    bad.key.hash[0] = 'F';
    check(!verifyContent(bad), "uppercase hash");
    bad = obj;
    bad.bytes += ' ';
    check(!verifyContent(bad), "corrupt bytes");
    refuses([&] { graph.references(bad); }, "walked unverified object");
  }
  for (auto field: {"\"future\":false,", "\"future\":false,\"future\":false,"}) {
    for (auto obj: {def, dir}) {
      obj.bytes.insert(1, field);
      obj.key.hash = sha256Hex(obj.bytes);
      check(!verifyContent(obj), "ignored unknown or repeated unknown hashed field");
    }
  }
  for (auto [obj, field]: {std::pair{def, "\"workerId\":\"org/site\","}, {dir, "\"format\":1,"}}) {
    obj.bytes.insert(1, field);
    obj.key.hash = sha256Hex(obj.bytes);
    check(!verifyContent(obj), "repeated defined hashed field");
  }
  for (auto obj: {def, dir}) {
    obj.bytes = replace(obj.bytes, "\"format\":1", "\"format\":1.00000000000000001");
    obj.key.hash = sha256Hex(obj.bytes);
    check(!verifyContent(obj), "rounded hashed format");
  }
  for (auto obj: {def, dir}) {
    obj.bytes = replace(obj.bytes, "\"format\":1", "\"format\":2");
    obj.key.hash = sha256Hex(obj.bytes);
    check(!verifyContent(obj), "unknown hashed format");
  }
  // An optional count converts exactly, by its token (§4.1).
  for (auto [spelled, accepted] : {std::pair{"11e0", true}, {"1.1e1", true}, {"11.0000000000000001", false},
           {"11.", false}}) {
    auto copy = def;
    copy.bytes = replace(copy.bytes, R"("subrequestLimit":11})", std::string(R"("subrequestLimit":)") + spelled + "}");
    copy.key.hash = sha256Hex(copy.bytes);
    if (accepted) {
      auto read = readDefinition(copy);
      check(read.subrequestLimit == 11 && read.definitionHash == copy.key.hash, spelled);
    } else {
      refuses([&] { readDefinition(copy); }, spelled);
      check(!verifyContent(copy), spelled);
    }
  }
  auto escaped = def;
  escaped.bytes = replace(escaped.bytes, "org/site", R"(org\/site)");
  escaped.key.hash = sha256Hex(escaped.bytes);
  check(readDefinition(escaped).definitionHash == escaped.key.hash, "hashed a regenerated definition");
  escaped = dir;
  escaped.bytes = replace(escaped.bytes, "/a", R"(\/a)");
  escaped.key.hash = sha256Hex(escaped.bytes);
  check(verifyContent(escaped), "hashed a regenerated directory");
  auto malformed = [&](std::string_view before, std::string_view after) {
    auto copy = dir;
    copy.bytes = replace(copy.bytes, before, after);
    copy.key.hash = sha256Hex(copy.bytes);
    check(!verifyContent(copy), "ambiguous directory");
  };
  malformed("main.js", R"(main.js\u0000suffix)");
  malformed(R"("assets":[)", R"("modules":[],"assets":[)");
  malformed(R"("bytes":17)", R"("bytes":17.0)");
  malformed(R"("bytes":17)", R"("bytes":18446744073709551616)");
  auto foreign = def;
  foreign.key.tenantId = "other";
  check(!verifyContent(foreign), "foreign definition");
  auto nested = dir;
  nested.bytes = replace(nested.bytes, "\"modules\":[{", "\"modules\":[{\"new\":true,");
  nested.key.hash = sha256Hex(nested.bytes);
  check(!verifyContent(nested), "unknown module field");
}

void sharedContent() {
  auto leaf = module("org", "");
  PackageContents p;
  for (int i = 0; i < 2000; ++i) p.modules.push_back({"entry" + std::to_string(i), "esm", leaf.key.hash, 0});
  p.assets = {{"/a", leaf.key.hash, "text/plain", 0}, {"/b", leaf.key.hash, "text/plain", 0}};
  auto dir = package("org", p);
  auto m = base();
  Store store;
  store.put(leaf);
  store.put(dir);
  VersionDefinition v;
  v.contentHash = dir.key.hash;
  v.assets = true;
  v.assetsNotFoundHandling = "none";
  v.compatibilityDate = "2025-01-01";
  for (int i = 0; i < 50; ++i) {
    v.versionId = "v" + std::to_string(i);
    v.mainModule = "entry" + std::to_string(i);
    auto d = definition("org", "site", v);
    store.put(d);
    m.workers["site"].versions[v.versionId] = {d.key.hash, 1};
  }
  const auto name = "COWORKERD_ASSET_MAX_COUNT";
  std::optional<std::string> old;
  if (auto value = getenv(name)) old = value;
  KJ_DEFER(if (old) setenv(name, old->c_str(), 1); else unsetenv(name));
  check(setenv(name, "1", 1) == 0, "lower asset count");
  refuses([&] { package("org", p); }, "new package ignored admission policy");
  check(verifyContent(dir), "existing directory depends on new policy");
  check(ManifestContentGraph().references(dir) == std::vector{leaf.key}, "duplicate graph edges");
  std::map<std::string, size_t> reads;
  auto error = validateContent(m, {}, [&](const CodeKey& id) {
    ++reads[key(id)];
    return store(id);
  });
  check(!error && reads.size() == 52 && reads.at(key(dir.key)) == 1 && reads.at(key(leaf.key)) == 1,
      "shared directory or leaf fetched repeatedly");
}

void directorySizes() {
  const auto perFile = "COWORKERD_ASSET_MAX_FILE_BYTES";
  const auto total = "COWORKERD_ASSET_MAX_TOTAL_BYTES";
  std::map<std::string, std::optional<std::string>> saved;
  for (auto name: {perFile, total}) {
    auto& old = saved[name];
    if (auto value = getenv(name)) old = value;
  }
  KJ_DEFER(for (auto& [name, old]: saved) {
    if (old) setenv(name.c_str(), old->c_str(), 1);
    else unsetenv(name.c_str());
  });
  auto limits = [&](uint64_t fileBytes, uint64_t totalBytes) {
    check(setenv(perFile, std::to_string(fileBytes).c_str(), 1) == 0 &&
        setenv(total, std::to_string(totalBytes).c_str(), 1) == 0, "set asset byte limits");
  };
  constexpr uint64_t exact = uint64_t{1} << 53;
  limits(exact, exact);
  PackageContents p;
  p.assets = {{"/quoted\"123", sha256Hex(""), "text/plain", exact}};
  auto dir = package("org", p);
  check(readDirectory(dir).assets.at(0).bytes == exact, "lost exact asset size");
  auto& count = p.assets[0].bytes;
  ++count;
  refuses([&] { package("org", p); }, "rounded down an asset above the limit");
  auto loss = replace(dir.bytes, std::to_string(exact), std::to_string(count));
  dir.bytes = loss;
  dir.key.hash = sha256Hex(loss);
  check(!verifyContent(dir), "accepted a rounded size from storage");
  limits(exact + 3, UINT64_MAX);
  count = exact + 4;
  refuses([&] { package("org", p); }, "rounded up an asset limit");
  limits(UINT64_MAX, UINT64_MAX);
  count = uint64_t{1} << 63;
  check(readDirectory(package("org", p)).assetBytes == count, "lost a large exact count");
  p.assets.push_back({"/second", sha256Hex(""), "text/plain", count});
  refuses([&] { package("org", p); }, "asset byte sum overflowed");
}

void mismatches() {
  auto script = module("org", "test");
  PackageContents p{{{"entry", "esm", script.key.hash, 4}}};
  VersionDefinition v;
  v.compatibilityDate = "2025-01-01";
  v.versionId = "v";
  v.mainModule = "entry";
  auto verify = [&] {
    auto dir = package("org", p);
    v.contentHash = dir.key.hash;
    auto def = definition("org", "site", v);
    auto m = base();
    m.workers["site"].versions["v"] = {def.key.hash, 1};
    Store store;
    for (auto& o: {script, dir, def}) store.put(o);
    return validateContent(m, {}, store);
  };
  check(!verify(), "baseline package");
  p.modules[0].bytes = 3;
  check(verify().has_value(), "wrong declared leaf size");
  p.modules[0].bytes = 4;
  p.modules[0].type = "text";
  check(verify().has_value(), "main is not executable");
  p.modules[0].type = "esm";
  v.mainModule = "absent";
  check(verify().has_value(), "no main at declared path");
  v.mainModule = "entry";
  v.assets = true;
  check(verify().has_value(), "missing assets configuration match");
  p.assets = {{"/index", script.key.hash, "text/plain", 3}};
  check(verify().has_value(), "alias with inconsistent size");
}

void publication() {
  auto script = module("org", "script");
  auto asset = module("org", "asset");
  PackageContents contents{{{"main.js", "esm", script.key.hash, script.bytes.size()}}, {}, 0};
  auto initial = package("org", contents);
  contents.assets.push_back({"/index", asset.key.hash, "text/plain", asset.bytes.size()});
  auto late = package("org", contents);
  // A retained directory can use another numeric spelling of format 1.
  late.bytes = replace(late.bytes, R"("format":1)", R"("format":1.0)");
  late.key.hash = sha256Hex(late.bytes);
  check(verifyContent(late), "rejected numeric directory format 1.0");
  VersionDefinition v;
  v.versionId = "first";
  v.mainModule = "main.js";
  v.contentHash = initial.key.hash;
  auto one = definition("org", "site", v);
  v.versionId = "second";
  v.contentHash = late.key.hash;
  v.assets = true;
  v.assetsNotFoundHandling = "none";
  auto two = definition("org", "site", v);
  auto m1 = base();
  m1.workers["site"].versions["first"] = {one.key.hash, 1};
  auto m2 = m1;
  m2.revision++;
  ++m2.computation.front();
  m2.workers["site"].versions["second"] = {two.key.hash, 2};
  m2.workers["site"].active = ManifestPointer{"second", two.key.hash, {}};

  auto conflicting = m2;
  conflicting.workers["other"] = conflicting.workers.at("site");
  conflicting.workers.erase("site");
  check(matchesDefinition(m1, one) && !matchesDefinition(conflicting, one), "definition identity");

  // The store changes only when one of the six immutable keys arrives.
  // Check the codec once for each distinct store and each proposal, then
  // replay every order of those six arrivals and the three commit attempts.
  std::array uploads{script, initial, one, asset, late, two};
  std::array proposals{&m1, &m2, &conflicting};
  bool publishable[64][3]{};
  for (unsigned mask = 0; mask < 64; ++mask) {
    Store store;
    for (unsigned i = 0; i < uploads.size(); ++i) {
      if (mask & (1u << i)) store.put(uploads[i]);
    }
    for (size_t i = 0; i < proposals.size(); ++i) {
      publishable[mask][i] = !validateContent(*proposals[i], {}, store);
      bool expected = i == 0 ? (mask & 7) == 7 : i == 1 && mask == 63;
      check(publishable[mask][i] == expected, "wrong validation result for object subset");
    }
  }
  std::array events{0, 1, 2, 3, 4, 5, 6, 7, 8};
  size_t orders = 0;
  do {
    unsigned seen = 0;
    uint64_t head = 0;
    for (auto event: events) {
      if (event < 6) {
        seen |= 1u << event;
      } else {
        auto revision = proposals[event - 6]->revision;
        bool expected = revision == head + 1 && ((event == 6 && (seen & 7) == 7) || (event == 7 && seen == 63));
        bool commit = revision == head + 1 && publishable[seen][event - 6];
        check(commit == expected, "published without the complete tenant graph or correct identity");
        if (commit) head = revision;
      }
    }
    ++orders;
  } while (std::next_permutation(events.begin(), events.end()));
  check(orders == 362880, "incomplete publication schedule");

  Store store;
  for (const auto& obj: uploads) store.put(obj);
  check(!validateContent(m2, {}, store), "retry after late writes");
  auto edit = m2;
  ++edit.revision;
  ++edit.computation.front();
  edit.note = "unrelated";
  check(!validateContent(edit, {}, store), "unrelated edit lost the retained directory");
  struct Unavailable {};
  for (const auto& failed: uploads) {
    bool propagated = false;
    try {
      validateContent(m2, {}, [&](const CodeKey& k) {
        if (k == failed.key) throw Unavailable{};
        return store(k);
      });
    } catch (const Unavailable&) {
      propagated = true;
    }
    check(propagated, "lost store exception");
  }
  check(ManifestContentGraph().references(m2) == std::vector{one.key, two.key}, "ignored retained definition");
  auto bad = m2;
  bad.workers["site"].active->definitionHash = one.key.hash;
  check(validateContent(bad, {}, store) == ManifestError::IDENTITY, "conflicting active hash");
  refuses([&] { ManifestContentGraph().references(bad); }, "walked a dangling active pointer");
  check(validateContent(conflicting, {}, store).has_value(), "wrong Worker definition");
  bad = m1;
  bad.workers["site"].versions = {{"other", {one.key.hash, 1}}};
  check(validateContent(bad, {}, store).has_value(), "wrong version label");
  for (auto obj: uploads) {
    auto corrupt = store;
    corrupt.objects.at(key(obj.key)).bytes += 'x';
    check(validateContent(m2, {}, corrupt).has_value(), "trusted corrupt referenced bytes");
    auto other = store;
    other.objects.at(key(obj.key)).key.tenantId = "other";
    check(validateContent(m2, {}, other).has_value(), "trusted a foreign cache hit");
  }
  store.objects.erase(key(asset.key));
  store.put(module("other", asset.bytes));
  check(validateContent(m2, {}, store) == ManifestError::MISSING_CONTENT, "missing asset here, present elsewhere");
  check(!validateContent(m1, {}, store), "invalidated unrelated revision");
}
}  // namespace

int main() {
  try {
    fixtures();
    pages();
    identities();
    restart();
    roundTrip();
    restoreImage();
    tokensAndRepeats();
    restoreRoots();
    restoreReceipts();
    deletionProgress();
    embedded();
    invalidEntries();
    secrets();
    malformedSeals();
    bounds();
    content();
    sharedContent();
    directorySizes();
    mismatches();
    publication();
    return 0;
  } catch (const kj::Exception& e) {
    std::cerr << e.getDescription().cStr() << '\n';
    return 1;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
