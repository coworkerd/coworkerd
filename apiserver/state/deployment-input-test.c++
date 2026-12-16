#include "deployment-input.h"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <set>
#include <stdexcept>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
namespace fs = std::filesystem;

void check(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}

template <typename Operation>
void refused(Operation run, const char* why, bool conflict = false) {
  try {
    run();
  } catch (const kj::Exception& error) {
    check(isWriteConflict(error) == conflict, "wrong conflict classification");
    return;
  }
  throw std::runtime_error(why);
}

Manifest tenant(std::string id = "org") {
  Manifest m{};
  m.tenantId = id;
  m.status = "active";
  m.revision = 8;
  m.generation = 6;
  m.createdAtUnixMs = 10;
  m.updatedAtUnixMs = 15;
  m.writer = std::string(16, 'a');
  m.computation.front() = 0x12;
  m.deletion = "null";
  m.note = "preserve";
  return m;
}

Revision stage(const DeploymentVersion& input, const Manifest& m) {
  return std::get<Revision>(input.propose(m, 512));
}

void roundTrip(const Revision& edit, const VersionPin& pin) {
  auto m = edit.manifest;
  auto& w = m.workers.at("app");
  check(!w.active && w.routes.empty() && edit.registrations.empty() && edit.claims.empty(),
      "upload performed an activation or reservation");
  check(w.versions.at("v1").uploadedRevision == m.revision + 1, "wrong upload order");
  ++m.revision;
  w.active = ManifestPointer{pin.versionId, pin.definitionHash};
  check(decodeManifest(encodeManifest(m, {}), m.tenantId, m.revision) == m, "invalid manifest");
  std::map<std::string, CodeObject> contents;
  for (const auto& object: edit.content) {
    auto name = key(object.key);
    check(name.starts_with(tenantPrefix(m.tenantId)) && ObjectStore::stateKey(name, false),
        "unscoped object");
    check(contents.emplace(name, object).second, "duplicate object");
    check(verifyContent(object), "invalid object bytes");
  }
  std::set<std::string> reached;
  auto problem = validateContent(m, {}, [&](const CodeKey& k) -> std::optional<CodeObject> {
    auto name = key(k);
    if (!contents.contains(name)) return {};
    reached.insert(name);
    return contents.at(name);
  });
  check(!problem && reached.size() == contents.size(), "missing or extraneous object");
  auto root = readDefinition(contents.at(key(CodeKey{m.tenantId, CodeKey::DEFINITION, pin.definitionHash})));
  check(versionPin(root) == pin, "pin does not describe the stored graph");
}

// Read the same on-disk format as the launchers. The conversion outlives
// this directory. The other files must never appear in the proposal.
DeploymentVersion unpack(bool single, std::string packageName = "first.json", std::string id = "org") {
  auto pattern = (fs::temp_directory_path() / "deployment-input-XXXXXX").string();
  check(mkdtemp(pattern.data()) != nullptr, "temporary directory");
  fs::path dir(pattern);
  KJ_DEFER(fs::remove_all(dir));
  auto root = dir / "app/v1";
  fs::create_directories(root / "__coworkerd_assets");
  const std::string source = "export default {};";
  const std::string bytes("a\0b", 3);
  std::ofstream(root / "main.js") << source;
  std::string hash = deploymentSha256(source);
  std::string extra;
  if (!single) {
    std::ofstream(root / "data.bin", std::ios::binary) << bytes;
    std::ofstream(root / "__coworkerd_assets/logo", std::ios::binary) << bytes;
    auto other = deploymentSha256(bytes);
    auto raw = packageJson({{"main.js", "esm", hash, source.size()}, {"data.bin", "data", other, bytes.size()}},
        {{"/logo", other, "image/png", bytes.size()}});
    std::ofstream(root / (packageName.empty() ? "package.json" : packageName)) << raw;
    hash = deploymentSha256(raw);
    if (!packageName.empty()) extra = R"(,"packagePath":"app/v1/)" + packageName + '"';
    extra += R"(,"format":"v2","compatibilityDate":"2025-01-01","assets":{"notFoundHandling":"none"},)"
        R"("bindings":[{"name":"FILES","assets":true},{"name":"API","workerId":"backend"}],)"
        R"("secrets":["SIGNING_KEY"],"variables":[{"name":"ENV","type":"text","value":"blue"}])";
  }
  std::ofstream(dir / "manifest.json") <<
      R"({"compatibilityDate":"2025-01-01","workers":[{"workerId":"app","activeVersion":"v1",)"
      R"("versions":[{"versionId":"v1","mainModule":"main.js","contentHash":")" << hash << '"' << extra << "}]}]}";
  auto input = readDeploymentManifest(dir / "manifest.json", id);
  auto files = readDeploymentCode(input, dir);
  auto& original = *input.versions.at(id + "/app@v1");
  if (!single) check(original.packagePath == (packageName.empty() ? fs::path{} : root / packageName),
      "wrong package path");
  files.objects.emplace("modules/" + std::string(64, 'f'), "not reachable");
  auto result = DeploymentVersion::prepare(id, "app", "v1", original, files);
  check(result.pin().contentHash != hash && result.pin().definitionHash != original.definitionHash,
      "old digest leaked into stored version");
  return result;
}

void fromFiles() {
  for (std::string id: {"routes", "generation"}) {
    auto input = unpack(true, {}, id);
    check(workerFullName(input.pin().workerId) && input.pin().workerId == id + "/app", "lost upload tenant");
    roundTrip(stage(input, tenant(id)), input.pin());
  }
  check(!tenantName("a-") && !workerFullName("a-/app") && apiName("a-"), "tenant and API name rules mixed");
  refused([] { unpack(true, {}, "a-"); }, "invalid upload tenant");
  for (bool single: {true, false}) {
    auto prepared = unpack(single);
    auto edit = stage(prepared, tenant());
    roundTrip(edit, prepared.pin());
    check(edit.content.size() == (single ? 3 : 4), "not one object per distinct leaf");
    const auto& v = prepared.definition();
    check(v.format == "v2" && v.packagePath.empty() && v.compatibilityDate == "2025-01-01", "stored settings");
    auto package = readDirectory(edit.content.at(edit.content.size() - 2));
    if (single) {
      check(package.modules.size() == 1 && package.modules[0].type == "esm" && package.modules[0].name == v.mainModule &&
          package.modules[0].sha256 == deploymentSha256("export default {};") && package.assets.empty(),
          "single file did not become a module");
    } else {
      for (auto name: {"second.json", ""}) {
        auto other = unpack(false, name);
        check(other.definition().packagePath.empty() && other.pin() == prepared.pin(), "package path affected identity");
      }
      check(v.assets && v.assetsBinding() && v.bindings.at(0).workerId == "org/backend" &&
          v.secrets.at(0) == "SIGNING_KEY" && v.variables.at(0).value == "blue", "definition fields lost");
      check(package.modules.size() == 2 && package.assets.size() == 1 && package.assets.at(0).path == "/logo" &&
          package.assets.at(0).sha256 == package.modules.at(0).sha256 && package.assetBytes == 3, "asset aliases");
    }
  }
}

struct Package {
  VersionDefinition source;
  DeploymentCode files;
  PackageContents directory;
  std::string data;
  std::string digest = deploymentSha256(data);

  explicit Package(std::string bytes = "abc"): data(std::move(bytes)) {
    source.workerId = "org/app";
    source.versionId = "v1";
    source.format = "v2";
    source.compatibilityDate = "2025-01-01";
    source.mainModule = "index.js";
    source.assets = true;
    source.assetsNotFoundHandling = "none";
    directory.modules.push_back({"index.js", "esm", digest, data.size()});
    directory.assets.push_back({"/first", digest, "text/plain", data.size()});
    directory.assets.push_back({"/second", digest, "text/plain", data.size()});
    files.objects.emplace("modules/" + digest, data);
  }

  void bind(std::string bytes) {
    source.contentHash = deploymentSha256(bytes);
    files.objects["packages/" + source.contentHash] = std::move(bytes);
    source.definitionHash = deploymentSha256(definitionEncoding(source));
  }

  DeploymentVersion prepare() const {
    return DeploymentVersion::prepare("org", "app", "v1", source, files);
  }

  DeploymentVersion make() {
    bind(packageJson(directory));
    return prepare();
  }
};

void assets() {
  Package p;
  p.source.mainModule.clear();
  p.directory.modules.clear();
  auto input = p.make();
  auto edit = stage(input, tenant());
  roundTrip(edit, input.pin());
  check(!input.definition().hasCode() && input.definition().assets && edit.content.size() == 3,
      "asset-only version acquired code");
  p.files.objects.clear();
  check(stage(input, tenant()).content.at(0).bytes == p.data, "borrowed input bytes");

  Package shared;
  auto script = shared.make();
  auto base = tenant();
  base.quotas.assetFiles = 2;
  base.quotas.assetBytes = 6;
  base.quotas.packageBytes = 512;
  auto exact = stage(script, base);
  roundTrip(exact, script.pin());
  check(exact.content.size() == 3, "repeated asset bytes uploaded twice");
  auto refusal = [&](const char* expected) {
    auto error = std::get<TenantRefusal>(script.propose(base, 512));
    check(error.status == 422 && error.code == "QUOTA_EXCEEDED" && error.reason == expected, "quota response");
  };
  // Count both paths, even though their bytes also serve as a code module.
  base.quotas.assetFiles = 1;
  refusal("assetFiles: attempted 2, limit 1");
  base.quotas.assetFiles = 2;
  base.quotas.assetBytes = 5;
  refusal("assetBytes: attempted 6, limit 5");
  base.quotas.assetBytes = 6;
  base.quotas.packageBytes = 511;
  refusal("packageBytes: attempted 512, limit 511");
  check(std::holds_alternative<Revision>(script.propose(base, {})), "tool billed a nonexistent archive");
}

void retainedUpload() {
  Package p;
  auto input = p.make();
  auto edit = stage(input, tenant());
  auto base = edit.manifest;
  ++base.revision;
  auto& worker = base.workers.at("app");
  worker.active = ManifestPointer{"v1", input.pin().definitionHash};
  std::map<std::string, CodeObject> objects;
  for (const auto& object: edit.content) objects.emplace(key(object.key), object);
  auto read = [&] {
    return validateContent(base, {}, [&](const CodeKey& k) -> std::optional<CodeObject> {
      auto at = objects.find(key(k));
      if (at == objects.end()) return {};
      return at->second;
    });
  };
  base.quotas.assetFiles = 1;
  ++base.revision;
  auto reject = [&](const DeploymentVersion& version, const char* reason) {
    auto error = std::get<TenantRefusal>(version.propose(base, 512));
    check(error.status == 422 && error.code == "QUOTA_EXCEEDED" && error.reason == reason, "retained upload quota");
  };
  // Two paths share one leaf. An identical retry must meet today's limit
  // whether that leaf still exists or would need repair.
  check(!read(), "lower limit hid retained content");
  reject(input, "assetFiles: attempted 2, limit 1");
  p.source.versionId = "v2";
  p.bind(packageJson(p.directory));
  reject(DeploymentVersion::prepare("org", "app", "v2", p.source, p.files), "assetFiles: attempted 2, limit 1");
  reject(Package("xyz").make(), "assetFiles: attempted 2, limit 1");
  objects.erase(key(edit.content.front().key));
  check(read() == ManifestError::MISSING_CONTENT, "missing shared leaf went unnoticed");
  reject(input, "assetFiles: attempted 2, limit 1");
  base.quotas.assetFiles = 2;
  base.quotas.assetBytes = 5;
  reject(input, "assetBytes: attempted 6, limit 5");
  base.quotas.assetBytes = 6;
  base.quotas.packageBytes = 511;
  reject(input, "packageBytes: attempted 512, limit 511");
  base.quotas.packageBytes = 512;
  auto repair = stage(input, base);
  check(repair.manifest == base, "repair changed the retained version");
  for (const auto& object: repair.content) objects.emplace(key(object.key), object);
  check(!read(), "repair did not restore the missing leaf");
}

void defaultQuotas() {
  Package p;
  auto input = p.make();
  auto base = tenant();
  auto& versions = base.workers["app"].versions;
  for (unsigned i = 2; i <= 50; ++i)
    versions.emplace("v" + std::to_string(i), ManifestVersion{std::string(64, 'c'), 4});
  auto full = stage(input, base).manifest;
  ++full.revision;
  check(stage(input, full).manifest == full, "duplicate counted as a 51st version");
  versions.emplace("v51", ManifestVersion{std::string(64, 'd'), 5});
  auto error = std::get<TenantRefusal>(input.propose(base, {}));
  check(error.reason == "versionsPerWorker: attempted 51, limit 50", "default version quota");
  full.quotas.versionsPerWorker = 49;
  error = std::get<TenantRefusal>(input.propose(full, {}));
  check(error.reason == "versionsPerWorker: attempted 50, limit 49", "duplicate bypassed lowered version quota");

  auto names = tenant();
  for (unsigned i = 1; i < 100; ++i) names.workers.try_emplace("w" + std::to_string(i));
  auto atLimit = stage(input, names).manifest;
  ++atLimit.revision;
  check(atLimit.workers.size() == 100 && stage(input, atLimit).manifest == atLimit, "refused the 100th Worker");
  // A tenant can lower the name count without removing any Worker.
  // A retry still has 100 names, including those with no versions.
  atLimit.quotas.workers = 99;
  ++atLimit.revision;
  auto retained = decodeManifest(encodeManifest(atLimit, {}), atLimit.tenantId, atLimit.revision);
  auto overLimit = [&] {
    auto result = input.propose(retained, {});
    auto* refusal = std::get_if<TenantRefusal>(&result);
    return refusal && refusal->status == 422 && refusal->code == "QUOTA_EXCEEDED" &&
        refusal->reason == "workers: attempted 100, limit 99";
  };
  check(overLimit(), "duplicate bypassed lowered Worker quota");
  retained.workers.at("app").versions.clear();
  check(overLimit(), "existing name bypassed lowered Worker quota");
  retained.quotas.workers = 100;
  check(stage(input, retained).manifest.workers.size() == 100, "existing name billed twice");
  names.workers.try_emplace("w100");
  error = std::get<TenantRefusal>(input.propose(names, {}));
  check(error.reason == "workers: attempted 101, limit 100", "default Worker quota");
}

void settings() {
  Package p;
  auto& v = p.source;
  v.compatibilityFlags = {"nodejs_compat"};
  v.bindings = {{"API", "org/backend", "fetchApi"}, {"FILES", "", "", true}};
  v.assetsRunWorkerFirstRules = {"/images/*", "!/images/public/*"};
  v.durableObjects = {{"CART", "Cart", ""}, {"DB", DATABASE_CLASS_NAME, "orders"}};
  v.declaredClasses = {"Cart"};
  v.deletedClasses = {"Archive"};
  v.renamedClasses = {{"Shop", "Basket"}, {"Basket", "Cart"}};
  v.subrequestLimit = 17;
  auto input = p.make();
  auto edit = stage(input, tenant());
  auto decoded = readDefinition(edit.content.back());
  auto expected = v;
  expected.contentHash = input.pin().contentHash;
  check(definitionEncoding(decoded) == definitionEncoding(expected) &&
      definitionEncoding(input.definition()) == definitionEncoding(expected), "stored Worker settings changed");
}

void labels() {
  auto prepare = [](std::string worker, std::string label, std::string bytes) {
    Package p(std::move(bytes));
    p.source.workerId = "org/" + worker;
    p.source.versionId = label;
    p.bind(packageJson(p.directory));
    return DeploymentVersion::prepare("org", worker, label, p.source, p.files);
  };
  auto first = prepare("app", "v1", "abc");
  auto second = prepare("app", "v2", "abc");
  auto other = prepare("web", "v1", "abc");
  check(first.pin().contentHash == second.pin().contentHash && first.pin().contentHash == other.pin().contentHash &&
      std::set{first.pin().definitionHash, second.pin().definitionHash, other.pin().definitionHash}.size() == 3,
      "Worker or label missing from definition identity");

  auto base = stage(first, tenant()).manifest;
  ++base.revision;
  const auto uploaded = base.revision;
  auto& app = base.workers.at("app");
  app.active = ManifestPointer{"v1", first.pin().definitionHash, WorkerLimits{51}};
  app.routes = {{"*", "/org/"}};
  app.secrets["TOKEN"] = {std::string(12, 'a'), {std::string(16, 'A'), std::string(24, 'A'), 12}};
  app.namespaces["Cart"] = {std::string(64, 'c'), uploaded, "active", 1024};

  auto add = [&](const std::string& worker, const std::string& label, const DeploymentVersion& input) {
    auto proposed = stage(input, base);
    auto expected = base;
    expected.workers[worker].versions[label] = {input.pin().definitionHash, base.revision + 1};
    check(proposed.manifest == expected, "upload changed more than the requested version");
    auto& next = proposed.manifest;
    ++next.revision;
    base = decodeManifest(encodeManifest(next, {}), next.tenantId, next.revision);
  };
  add("app", "v2", second);
  add("web", "v1", other);
  base.workers.at("app").versions.erase("v2");
  ++base.revision;
  auto replacement = prepare("app", "v2", "xyz");
  check(replacement.pin().contentHash != second.pin().contentHash &&
      replacement.pin().definitionHash != second.pin().definitionHash, "removed label retained old content");
  add("app", "v2", replacement);
  auto retry = stage(first, base);
  check(retry.manifest == base && retry.manifest.workers.at("app").versions.at("v1").uploadedRevision == uploaded,
      "later retry moved the first upload");
}

void identity() {
  Package p;
  auto first = p.make();
  for (std::string id: {"org2", "routes", "generation", "default"}) {
    auto source = p.source;
    source.workerId = id + "/app";
    source.definitionHash = deploymentSha256(definitionEncoding(source));
    auto second = DeploymentVersion::prepare(id, "app", "v1", source, p.files);
    check(first.pin().contentHash == second.pin().contentHash &&
        first.pin().definitionHash != second.pin().definitionHash, "tenant identity missing");
    roundTrip(stage(second, tenant(id)), second.pin());
    refused([&] { stage(first, tenant(id)); }, "rebound version to another tenant");
  }
  refused([&] { DeploymentVersion::prepare("other", "app", "v1", p.source, p.files); }, "wrong tenant");
  refused([&] { DeploymentVersion::prepare("org", "web", "v1", p.source, p.files); }, "wrong Worker");
  refused([&] { DeploymentVersion::prepare("org", "app", "v2", p.source, p.files); }, "wrong version");
  p.source.workerId = "a-/app";
  p.source.definitionHash = deploymentSha256(definitionEncoding(p.source));
  refused([&] { DeploymentVersion::prepare("a-", "app", "v1", p.source, p.files); }, "invalid tenant");
  p.source.workerId = "org/app";
  p.source.bindings.push_back({"API", "org2/api"});
  refused([&] { p.make(); }, "cross-tenant Binding");
  p.source.bindings.clear();
  p.source.compatibilityDate = "2025-02-30";
  refused([&] { p.make(); }, "invalid compatibility date");
  p.source.compatibilityDate = "2025-01-01";
  p.make();
  p.source.subrequestLimit = 42;
  refused([&] { p.prepare(); }, "ignored input definition digest");
}

void jsonAliases() {
  // Canonical directory order decides which use of the bytes comes first.
  for (auto type: {"esm", "cjs"}) {
    for (auto name: {"bad.json", "z.json"}) {
      Package p;
      p.directory.modules.front().type = type;
      p.directory.modules.push_back({name, "json", p.digest, p.data.size()});
      refused([&] { p.make(); }, "invalid JSON module aliased to existing bytes");

      Package valid("123");
      valid.directory.modules.front().type = type;
      valid.directory.modules.push_back({name, "json", valid.digest, valid.data.size()});
      auto input = valid.make();
      auto edit = stage(input, tenant());
      roundTrip(edit, input.pin());
      check(edit.content.size() == 3 && readDirectory(edit.content[1]).modules.size() == 2,
          "valid JSON alias lost or duplicated");
    }
  }
}

void corrupt() {
  Package p;
  p.make();
  auto directory = "packages/" + p.source.contentHash;
  auto module = "modules/" + p.digest;
  p.files.objects.erase(directory);
  refused([&] { p.prepare(); }, "missing directory");
  p.files.objects[directory] = packageJson(p.directory.modules, {});
  p.source.assets = false;
  p.source.assetsNotFoundHandling.clear();
  p.source.definitionHash = deploymentSha256(definitionEncoding(p.source));
  refused([&] { p.prepare(); }, "replaced valid directory at the wrong digest");
  refused([&] { p.make(); }, "undeclared assets");
  p.source.assets = true;
  p.source.assetsNotFoundHandling = "none";
  p.bind(" " + packageJson(p.directory));
  refused([&] { p.prepare(); }, "malleable unpacked directory");
  p.files.objects.erase(module);
  refused([&] { p.make(); }, "missing module");
  p.files.objects[module] = "def";
  refused([&] { p.make(); }, "wrong module at equal length");
  p.files.objects[module] = p.data;
  ++p.directory.assets[1].bytes;
  refused([&] { p.make(); }, "wrong length on repeated digest");
  --p.directory.assets[1].bytes;
  p.directory.assets[0].sha256 = deploymentSha256("xyz");
  refused([&] { p.make(); }, "missing asset");
  p.files.objects["modules/" + deploymentSha256("xyz")] = "abc";
  refused([&] { p.make(); }, "wrong asset at equal length");
  p.files.objects["modules/" + deploymentSha256("xyz")] = "xyz";
  p.source.mainModule = "absent";
  refused([&] { p.make(); }, "missing main");
  p.source.mainModule = "index.js";
  p.directory.modules[0].type = "text";
  refused([&] { p.make(); }, "non-executable main");
  p.directory.modules[0].type = "cjs";
  auto cjs = p.make();
  roundTrip(stage(cjs, tenant()), cjs.pin());

  p.source.format = "v1";
  p.source.assets = false;
  p.source.assetsNotFoundHandling.clear();
  p.source.contentHash = p.digest;
  p.source.definitionHash = deploymentSha256(definitionEncoding(p.source));
  refused([&] { p.prepare(); }, "borrowed single file from a module");
  p.files.objects["bundles/" + p.digest] = "def";
  refused([&] { p.prepare(); }, "wrong single-file bytes");
  p.files.objects["bundles/" + p.digest] = p.data;
  p.source.compatibilityDate = "invalid";
  p.source.definitionHash = deploymentSha256(definitionEncoding(p.source));
  refused([&] { p.prepare(); }, "stored single-file settings unusable");
}

void singleFileLimit() {
  constexpr size_t limit = 10 * 1024 * 1024;
  auto prepare = [](size_t size) {
    std::string bytes(size, ' ');
    VersionDefinition source;
    source.workerId = "org/app";
    source.versionId = "v1";
    source.mainModule = "main.js";
    source.compatibilityDate = "2025-01-01";
    source.contentHash = deploymentSha256(bytes);
    source.definitionHash = deploymentSha256(definitionEncoding(source));
    DeploymentCode files;
    files.objects.emplace("bundles/" + source.contentHash, std::move(bytes));
    return DeploymentVersion::prepare("org", "app", "v1", source, files);
  };
  check(stage(prepare(limit), tenant()).content.at(0).bytes.size() == limit, "lost exact-limit bundle");
  try {
    prepare(limit + 1);
  } catch (const kj::Exception& error) {
    check(error.getDescription().contains("single-file code exceeds 10 MiB"), "size checked only at packaging");
    return;
  }
  throw std::runtime_error("accepted oversized bundle");
}

void emptyModules() {
  // The tool has no archive length. Each name survives even when the
  // entire directory accounts for zero uncompressed bytes of code.
  Package p("");
  p.source.assets = false;
  p.source.assetsNotFoundHandling.clear();
  p.directory.assets.clear();
  constexpr size_t count = 100000;
  p.directory.modules.reserve(count);
  for (size_t i = 1; i < count; ++i)
    p.directory.modules.push_back({std::to_string(i), "data", p.digest, 0});
  p.bind(packageJson(std::move(p.directory.modules)));
  auto input = p.prepare();
  auto edit = std::get<Revision>(input.propose(tenant(), {}));
  check(edit.content.size() == 3 && edit.content[0].bytes.empty() && edit.content[0].key.hash == p.digest,
      "empty modules did not share one leaf");
  auto stored = readDirectory(edit.content[1]);
  check(stored.modules.size() == count && packageJson(stored) == p.files.objects.at("packages/" + p.source.contentHash),
      "large directory changed");
}

void compete() {
  Package p;
  auto input = p.make();
  auto initial = tenant();
  auto edit = stage(input, initial);
  check(edit.manifest.revision == initial.revision && initial.workers.empty(), "changed input revision");
  auto winner = edit.manifest;
  ++winner.revision;
  auto& w = winner.workers.at("app");
  w.active = ManifestPointer{"v1", input.pin().definitionHash, WorkerLimits{51}};
  w.routes = {{"*", "/org/"}};
  winner.note = "changed during trial";
  winner.quotas.workers = 1;
  winner.quotas.versionsPerWorker = 1;
  auto duplicate = stage(input, winner);
  check(winner == duplicate.manifest && duplicate.content.size() == edit.content.size(), "retry changed version");
  p.source.variables.push_back({"TEST", "text", "new"});
  auto different = p.make();
  auto collision = kj::runCatchingExceptions([&] { stage(different, winner); });
  auto& conflict = KJ_REQUIRE_NONNULL(collision);
  check(isWriteConflict(conflict) && isVersionConflict(conflict), "missing version conflict");
  auto closing = winner;
  closing.status = "deleting";
  auto closed = kj::runCatchingExceptions([&] { stage(different, closing); });
  check(!isVersionConflict(KJ_REQUIRE_NONNULL(closed)), "new version suggested for a closing tenant");
  auto capped = std::get<TenantRefusal>(different.propose(winner, winner.quotas.packageBytes + 1));
  check(capped.status == 422 && capped.code == "QUOTA_EXCEEDED", "version collision hid quota");

  auto lowered = winner;
  lowered.workers["app"].versions = {{"older", {std::string(64, 'c'), 4}}};
  lowered.workers["app"].active.reset();
  lowered.workers["app"].routes.clear();
  auto error = std::get<TenantRefusal>(input.propose(lowered, {}));
  check(error.reason == "versionsPerWorker: attempted 2, limit 1", "version quota");
  lowered.workers["other"] = lowered.workers.at("app");
  lowered.workers.erase("app");
  error = std::get<TenantRefusal>(input.propose(lowered, {}));
  check(error.reason == "workers: attempted 2, limit 1", "Worker quota");
  lowered.quotas.workers = 2;
  auto recomputed = stage(input, lowered).manifest;
  check(recomputed.workers.at("app").versions.at("v1").uploadedRevision == 10, "stale upload position");
  recomputed.workers.erase("app");
  check(recomputed == lowered, "lost concurrent changes");

  auto bytes = encodeManifest(winner, {});
  bytes.insert(1, R"("future":true,)");
  auto extended = decodeManifest(bytes, winner.tenantId, winner.revision);
  check(extended.readOnly, "decoder did not record a skipped field");
  refused([&] { stage(input, extended); }, "rewrote a manifest with a skipped field");
  winner.status = "deleting";
  refused([&] { stage(input, winner); }, "edited deleting tenant", true);
  winner.status = "active";
  winner.revision = 0;
  refused([&] { stage(input, winner); }, "missing base", true);
  winner.revision = UINT64_MAX;
  refused([&] { stage(input, winner); }, "wrapped revision", true);
}

}  // namespace

int main() {
  fromFiles();
  assets();
  retainedUpload();
  defaultQuotas();
  settings();
  labels();
  identity();
  jsonAliases();
  corrupt();
  compete();
  singleFileLimit();
  emptyModules();
}
