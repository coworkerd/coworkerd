#include "manifest.h"

#include "support.h"

#include <kj/debug.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <iostream>
#include <stdexcept>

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
  m.generation = 9;
  m.createdAtUnixMs = 10;
  m.updatedAtUnixMs = 15;
  m.writer = std::string(16, 'a');
  m.computation.front() = 0x12;
  m.computation.back() = 0xab;
  m.deletion = "null";
  return m;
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
  db = {{std::string(64, 'd'), 2, "restoring", 1}, RestoreIntent{std::string(64, 'e'), INT64_MIN,
      {std::string(64, 'f'), UINT32_MAX, UINT64_MAX, 77}}};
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
  restore.requested = RestorePosition{restore.resolved.objectId, UINT32_MAX, 13, 88};
  check(decodeManifest(encodeManifest(m, {}), "org", UINT64_MAX) == m, "bookmark or resolved position lost");
  auto& entry = m.databases.at("copy");
  entry.status = "active";
  refuses([&] { encodeManifest(m, {}); }, "active database retained restore");
  entry.status = "restoring";
  entry.restore->sourceNamespaceId = entry.id;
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
  v.bindings = {{"FOO", "org/a", "run"}, {"BAR", "org/b", "call"}};
  v.variables = {{"C", "text", "test"}, {"A", "json", "{}"}};
  v.secrets = {"CONFIG", "BETA"};
  v.declaredClasses = {"Cart", "Order"};
  v.durableObjects = {{"CART", "Cart", ""}};
  v.renamedClasses = {{"Old", "New"}, {"New", "Cart"}};
  v.subrequestLimit = 11;
  auto def = definition("org", "site", v);
  std::reverse(v.bindings.begin(), v.bindings.end());
  std::reverse(v.variables.begin(), v.variables.end());
  std::reverse(v.secrets.begin(), v.secrets.end());
  std::reverse(v.declaredClasses.begin(), v.declaredClasses.end());
  check(definition("org", "site", v).bytes == def.bytes, "unordered definition inputs");
  std::reverse(v.renamedClasses.begin(), v.renamedClasses.end());
  check(definition("org", "site", v).bytes != def.bytes, "lost migration order");
  auto decoded = readDefinition(def);
  check(decoded.workerId == "org/site" && decoded.definitionHash == def.key.hash &&
      definition("org", "site", decoded).bytes == def.bytes, "definition round trip");
  check(readDirectory(dir).assets.size() == 2, "directory round trip");
  ManifestContentGraph graph;
  check(graph.references(first) == std::vector{single.key} && graph.references(single) == std::vector{a.key},
      "single file bypassed package");
  check(graph.references(dir) == std::vector{b.key, a.key, a.key, b.key} && graph.references(a).empty(),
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
  for (auto obj: {def, dir}) {
    obj.bytes.insert(1, "\"future\":false,");
    obj.key.hash = sha256Hex(obj.bytes);
    check(!verifyContent(obj), "ignored unknown hashed field");
  }
  auto foreign = def;
  foreign.key.tenantId = "other";
  check(!verifyContent(foreign), "foreign definition");
  auto nested = dir;
  nested.bytes = replace(nested.bytes, "\"modules\":[{", "\"modules\":[{\"new\":true,");
  nested.key.hash = sha256Hex(nested.bytes);
  check(!verifyContent(nested), "unknown module field");
}

void publication() {
  auto script = module("org", "script");
  auto asset = module("org", "asset");
  PackageContents contents{{{"main.js", "esm", script.key.hash, script.bytes.size()}}, {}, 0};
  auto initial = package("org", contents);
  contents.assets.push_back({"/index", asset.key.hash, "text/plain", asset.bytes.size()});
  auto late = package("org", contents);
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
    pages();
    identities();
    restart();
    roundTrip();
    secrets();
    bounds();
    content();
    publication();
  } catch (const kj::Exception& e) {
    std::cerr << e.getDescription().cStr() << '\n';
    return 1;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
