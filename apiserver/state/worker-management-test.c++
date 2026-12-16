#include "worker-management.h"
#include "bucket-writer.h"
#include "bucket-test-support.h"

#include <capnp/message.h>
#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using namespace coworkerd::state;

SecretsKey freshKey() {
  auto file = (std::filesystem::temp_directory_path() / "worker-management-XXXXXX").string();
  auto fd = mkstemp(file.data());
  check(fd >= 0, "temporary key");
  KJ_DEFER(unlink(file.c_str()));
  KJ_DEFER(close(fd));
  auto data = SecretsKey::generateJson();
  check(write(fd, data.data(), data.size()) == static_cast<ssize_t>(data.size()), "temporary key write");
  return SecretsKey::load(file);
}

struct Fixture {
  WorkerSnapshot view{};
  Manifest& m = view.manifest;
  WorkerTarget target{"a", "app", 900};
  std::optional<ApiAnswer> refusal;
  bool stale = false;
  std::vector<SecretsKey> keys{freshKey(), freshKey()};
  std::vector<Claim> claims{{"example.org", "a", freshClaimNumber(), 4}};
  WorkerRoutes routes{"shared.example", claims};

  void add(std::string worker, std::string version, uint64_t revision,
      std::vector<std::string> secrets = {}, std::vector<BindingDefinition> bindings = {}) {
    VersionDefinition v;
    v.versionId = version;
    v.compatibilityDate = "2025-01-01";
    v.mainModule = "entry";
    v.contentHash = std::string(64, 'c');
    v.secrets = std::move(secrets);
    v.bindings = std::move(bindings);
    auto o = definition("a", worker, v);
    m.workers[worker].versions[version] = {o.key.hash, revision};
    view.definitions.emplace(o.key.hash, o);
  }

  void activate(std::string worker, std::string version) {
    auto& w = m.workers.at(worker);
    w.active = ManifestPointer{version, w.versions.at(version).definitionHash, {22, 128}};
  }

  Fixture() {
    m.tenantId = "a";
    m.status = "active";
    m.revision = 9007199254740995ull;
    m.updatedAtUnixMs = 700;
    m.hostnames["example.org"] = {claims.front().number, 4};
    add("app", "z", 2);
    add("app", "a", m.revision, {"TOKEN"});
    add("app", "b", m.revision);
    activate("app", "a");
    auto& w = m.workers.at("app");
    w.routes = {{"*", "/a/"}, {"example.org", "/"}};
    w.namespaces["Counter"] = {std::string(64, 'd'), 3, "active", 1024};
    w.secrets["TOKEN"] = seal(keys[0], {"a", "app", "TOKEN"}, "example-value", 41);
    w.secrets["OTHER"] = seal(keys[1], {"a", "app", "OTHER"}, "", 46);
    add("other", "live", 3);
    activate("other", "live");
    auto& sibling = m.workers.at("other");
    sibling.routes = {{"*", "/a/other"}};
    sibling.secrets["TOKEN"] = seal(keys[0], {"a", "other", "TOKEN"}, "sibling", 91);
  }

  void refused(ConditionalEdit edit, uint status, std::string code, const char* why, std::string part = {}) {
    refusal = ApiAnswer::error(500, "previous", "previous");
    auto ex = kj::runCatchingExceptions([&] { edit(m); });
    KJ_IF_SOME(e, ex) {
      check(isWriteConflict(e) && refusal && refusal->status == status && refusal->code == code &&
          refusal->reason.contains(part), why);
      return;
    }
    check(false, why);
  }

  void only(ConditionalEdit edit, Worker expected, const char* why) {
    auto before = m;
    auto result = edit(m);
    check(m == before && !refusal && result && result->claims.empty() && result->registrations.empty() &&
        result->content.empty() && result->change == Change{}, why);
    before.workers.at("app") = std::move(expected);
    before.updatedAtUnixMs = target.nowUnixMs;
    check(result->manifest == before, why);
  }
};

void inspect() {
  Fixture f;
  auto& w = f.m.workers.at("app");
  auto before = f.m;
  auto list = inspectWorkers(f.view, f.keys, f.routes);
  capnp::MallocMessageBuilder message;
  auto record = message.initRoot<json::Json>();
  capnp::JsonCodec().decodeRaw(kj::arrayPtr(list.body.data(), list.body.size()), record);
  auto workers = json::field(record, "workers").getArray();
  for (auto field: record.getObject()) {
    check(field.getName() != "generation", "Workers list printed generation");
  }
  check(list.status == 200 && json::integer(record, "revision") == f.m.revision &&
      workers.size() == 2 && json::text(workers[0], "workerId") == "a/app", "wrong tenant list");
  auto app = workers[0];
  check(json::text(app, "activeVersion") == "a" && json::boolean(app, "valid") &&
      json::field(json::field(app, "limits"), "cpuMs").getNumber() == 22, "wrong active pointer");
  auto versions = json::field(app, "versions").getArray();
  check(versions.size() == 3 && json::text(versions[0], "versionId") == "z" &&
      json::text(versions[1], "versionId") == "a" && json::text(versions[2], "versionId") == "b" &&
      json::integer(versions[1], "uploadedRevision") == f.m.revision &&
      json::text(versions[1], "definitionHash") == w.active->definitionHash, "wrong upload order or hash");
  auto routes = json::field(app, "routes").getArray();
  check(routes.size() == 2 && json::boolean(routes[0], "effective") &&
      json::boolean(routes[1], "effective"), "lost effective routes");
  auto one = inspectWorkers(f.view, f.keys, f.routes, "app");
  check(list.body.contains(one.body) && !one.body.contains("a/other") &&
      one.body.contains(std::string(64, 'd')), "wrong Worker detail");
  f.claims[0].sequence++;
  f.routes.pathRouting = false;
  auto stored = inspectWorkers(f.view, f.keys, f.routes, "app").body;
  check(stored.contains(R"("host":"*","pathPrefix":"/a/","effective":true)"), "hid a stored path route");
  check(stored.contains(R"("host":"example.org","pathPrefix":"/","effective":false)"),
      "served an unverified route");
  check(inspectWorkers(f.view, f.keys, f.routes, "missing").code == "WORKER_NOT_FOUND", "missing detail");
  check(f.m == before, "inspection changed the tenant");
  markTenantDeleting(f.m);
  auto deleting = inspectWorkers(f.view, f.keys, f.routes, "app");
  check(deleting.body.contains(R"("status":"deleting")") &&
      inspectWorkers(f.view, f.keys, f.routes).body.contains(deleting.body) &&
      w.namespaces.at("Counter").status == "active", "wrong deleting namespace projection");
}

void secretMetadata() {
  Fixture f;
  auto& w = f.m.workers.at("app");
  auto list = inspectSecrets(f.m, f.keys, "app");
  auto one = inspectSecrets(f.m, f.keys, "app", "TOKEN");
  auto details = inspectWorkers(f.view, f.keys, f.routes, "app");
  check(one.body == R"({"workerId":"a/app","name":"TOKEN","bytes":13,"setAtUnixMs":41})" &&
      list.body.contains(R"("name":"OTHER","bytes":0,"setAtUnixMs":46)") &&
      list.body.contains(R"("name":"TOKEN","bytes":13,"setAtUnixMs":41)"), "metadata for two keys");
  for (auto& text: {list.body, one.body, details.body}) {
    auto& sealed = w.secrets.at("TOKEN");
    check(!text.contains("example-value") && !text.contains(sealed.value.ciphertext) &&
        !text.contains(sealed.value.nonce) && !text.contains(sealed.keyFingerprint), "secret leaked");
  }
  check(inspectSecrets(f.m, f.keys, "app", "UNKNOWN").code == "SECRET_NOT_FOUND", "missing secret");
  check(inspectSecrets(f.m, f.keys, "unknown").code == "WORKER_NOT_FOUND", "missing Worker list");
  check(inspectSecrets(f.m, f.keys, "app", "bad name").status == 400, "invalid name");
  w.secrets.at("TOKEN") = f.m.workers.at("other").secrets.at("TOKEN");
  check(inspectSecrets(f.m, f.keys, "app", "TOKEN").body.contains(R"("bytes":null)"), "accepted swapped seal");
  check(inspectSecrets(f.m, f.keys, "app", "OTHER").body.contains(R"("bytes":0)"),
      "another bad seal hid the selected name");
  auto invalid = inspectWorkers(f.view, f.keys, f.routes, "app");
  check(invalid.body.contains(R"("missingSecrets":["TOKEN"])") &&
      !invalid.body.contains(R"("effective":true)"), "missing secret left Worker effective");
}

void definitionIdentity() {
  Fixture f;
  auto& w = f.m.workers.at("app");
  auto version = w.versions.at("a");
  auto reject = [&] {
    auto error = kj::runCatchingExceptions([&] { inspectWorkers(f.view, f.keys, f.routes, "app"); });
    KJ_IF_SOME(e, error) {
      check(isStorageFailure(e), "definition error was not a storage failure");
      return;
    }
    check(false, "inspected a substituted definition");
  };
  w.versions.at("a").definitionHash = w.active->definitionHash = f.m.workers.at("other").active->definitionHash;
  reject();
  w.versions.at("a") = version;
  reject();
  w.active->definitionHash = version.definitionHash;
  auto& object = f.view.definitions.at(version.definitionHash);
  auto saved = object;
  auto versionData = readDefinition(saved);
  versionData.definitionHash.clear();
  versionData.mainModule = "different";
  object = definition("a", "app", versionData);
  reject();
  object = saved;
  object.key.tenantId = "x";
  reject();
  object.key.tenantId = "a";
  // Leave the JSON and module name valid. Only the original hash is stale.
  object.bytes.at(object.bytes.find("entry")) = 'E';
  reject();
  f.refusal = ApiAnswer::error(404, "old", "old");
  auto erase = deleteWorkerSecret(f.target, "TOKEN", f.view, f.refusal, f.stale);
  auto damaged = kj::runCatchingExceptions([&] { erase(f.m); });
  KJ_IF_SOME(error, damaged) {
    check(isStorageFailure(error) && !f.refusal && !f.stale, "damaged definition became an edit refusal");
  } else {
    check(false, "edited a damaged definition");
  }
  object = saved;
  f.add("other", "a", 5);
  w.versions.at("a").definitionHash = w.active->definitionHash = f.m.workers.at("other").versions.at("a").definitionHash;
  reject();
  w.versions.at("a").definitionHash = w.active->definitionHash = w.versions.at("b").definitionHash;
  reject();
  w.versions.at("a") = version;
  w.active->definitionHash = version.definitionHash;
  auto inactive = w.versions.at("z");
  w.versions.at("z").definitionHash = w.versions.at("b").definitionHash;
  reject();
  w.versions.at("z") = inactive;
  versionData = readDefinition(saved);
  versionData.definitionHash.clear();
  versionData.format = "v2";
  versionData.subrequestLimit = 0;
  auto invalid = definition("a", "app", versionData);
  w.versions.at("a").definitionHash = w.active->definitionHash = invalid.key.hash;
  f.view.definitions.emplace(invalid.key.hash, invalid);
  reject();
}

void removal() {
  Fixture f;
  const auto checked = f.view;
  auto remove = removeWorker(f.target, checked, f.refusal, f.stale);
  auto want = f.m.workers.at("app");
  want.active.reset();
  want.routes.clear();
  f.only(remove, want, "removal changed retained Worker state");
  check(checked.manifest == f.m, "edited the borrowed snapshot");
  auto winner = f.m;
  winner.note = "other writer";
  check(!remove(winner) && f.stale && !f.refusal, "removed using stale definitions");
  auto shadow = f.view;
  shadow.definitions.clear();
  auto missing = removeWorker(f.target, shadow, f.refusal, f.stale);
  check(kj::runCatchingExceptions([&] { missing(f.m); }) != kj::none && !f.refusal && !f.stale,
      "removed Worker without checking other definitions");
  f.add("other", "bound", 7, {}, {{"SERVICE", "a/app"}});
  f.activate("other", "bound");
  f.refused(removeWorker(f.target, f.view, f.refusal, f.stale), 422, "DEPLOYMENT_REFUSED", "removed a binding target");
  check(!f.stale, "stale signal survived refusal");
  auto batch = removeWorkers("a", {"app", "other"}, 900, MemberFeatures::TOOL, f.view, f.refusal, f.stale);
  auto removed = batch(f.m);
  auto expected = f.m;
  for (auto name: {"app", "other"}) {
    expected.workers.at(name).active.reset();
    expected.workers.at(name).routes.clear();
  }
  expected.updatedAtUnixMs = 900;
  check(removed && !f.refusal && !f.stale && removed->manifest == expected,
      "joint removal lost retained state or rejected an internal binding");
  f.refused(removeWorkers("a", {"app", "missing"}, 900, MemberFeatures::TOOL, f.view, f.refusal, f.stale),
      404, "WORKER_NOT_FOUND", "accepted incomplete removal batch");
  f.m.workers.at("app").active.reset();
  f.refused(removeWorker(f.target, f.view, f.refusal, f.stale), 404, "WORKER_NOT_FOUND", "removed inactive Worker");
}

void versionsAndLimits() {
  Fixture f;
  auto& w = f.m.workers.at("app");
  auto drop = deleteWorkerVersion(f.target, "z", f.refusal);
  auto want = w;
  want.versions.erase("z");
  f.only(drop, want, "version deletion changed sibling state");
  f.refused(deleteWorkerVersion(f.target, "none", f.refusal), 404, "VERSION_NOT_FOUND", "missing version");
  auto limits = setWorkerLimits(f.target, {70, 128}, f.refusal);
  want = w;
  want.active->limits = {70, 128};
  f.only(limits, want, "limits changed routes or version");
  check(!setWorkerLimits(f.target, {22, 128}, f.refusal)(f.m) && !f.refusal, "identical limits published");
  f.activate("app", "z");
  f.refused(drop, 422, "DEPLOYMENT_REFUSED", "deleted newly active version");
  f.m.quotas.maxWorkerCpuMs = 69;
  f.refused(limits, 422, "QUOTA_EXCEEDED", "missed lowered CPU ceiling", "maxWorkerCpuMs");
  f.m.quotas.maxWorkerMemoryMiB = 127;
  f.m.quotas.maxWorkerCpuMs = 70;
  f.refused(limits, 422, "QUOTA_EXCEEDED", "missed lowered memory ceiling", "maxWorkerMemoryMiB");
  w.active.reset();
  f.refused(limits, 404, "WORKER_NOT_FOUND", "changed limits on inactive Worker");
  f.m.workers.erase("app");
  f.refused(limits, 404, "WORKER_NOT_FOUND", "set limits on absent Worker");
  f.refused(drop, 404, "VERSION_NOT_FOUND", "deleted version on absent Worker");
}

void secretChanges() {
  Fixture f;
  auto& w = f.m.workers.at("app");
  auto del = deleteWorkerSecret(f.target, "OTHER", f.view, f.refusal, f.stale);
  auto want = w;
  want.secrets.erase("OTHER");
  f.only(del, want, "secret deletion touched another seal");
  auto changed = f.m;
  changed.workers.at("app").active.reset();
  check(!del(changed) && f.stale && !f.refusal, "secret delete accepted another base");
  f.refused(deleteWorkerSecret(f.target, "TOKEN", f.view, f.refusal, f.stale), 422, "SECRET_REFUSED",
      "deleted a referenced secret");
  f.refused(deleteWorkerSecret(f.target, "UNSET", f.view, f.refusal, f.stale), 404, "SECRET_NOT_FOUND",
      "deleted an absent secret");
  auto key = freshKey();
  auto set = putWorkerSecret(f.target, "TOKEN", key, "new", f.refusal);
  f.m.quotas.secrets = 3;
  auto edit = set(f.m);
  check(edit && !f.refusal, "counted an overwrite as another secret");
  auto& replacement = edit->manifest.workers.at("app").secrets.at("TOKEN");
  check(open(std::span(&key, 1), {"a", "app", "TOKEN"}, replacement) == "new" &&
      !open(std::span(&key, 1), {"a", "other", "TOKEN"}, replacement) &&
      replacement.value.setAtUnixMs == 900, "wrong seal identity or time");
  want = w;
  want.secrets.at("TOKEN") = replacement;
  f.only(set, want, "retry resealed or changed another secret");
  check(!set(edit->manifest) && !f.refusal, "republished the same prepared seal");
  uint64_t bytes = 0;
  for (auto& [name, worker]: edit->manifest.workers)
    for (auto& [label, secret]: worker.secrets) bytes += sealedBytes(secret);
  f.m.quotas.secretBytes = bytes;
  f.only(set, want, "denied an exact byte quota");
  --f.m.quotas.secretBytes;
  f.refused(set, 422, "QUOTA_EXCEEDED", "ignored total sealed bytes", "secretBytes");
  f.m.quotas.secretBytes = bytes + 1000;
  WorkerTarget first{"a", "new", 800};
  auto create = putWorkerSecret(first, "X", key, "value", f.refusal);
  f.refused(create, 422, "QUOTA_EXCEEDED", "ignored tenant secret count", "secrets");
  f.m.quotas.secrets = 4;
  f.m.quotas.workers = 2;
  f.refused(create, 422, "QUOTA_EXCEEDED", "first secret bypassed Worker quota", "workers");
  f.m.quotas.workers = 3;
  auto created = create(f.m);
  check(created && created->manifest.workers.size() == 3 &&
      created->manifest.workers.at("new").secrets.contains("X"), "missing first secret");
  WorkerSnapshot snapshot{created->manifest};
  auto clear = deleteWorkerSecret(first, "X", snapshot, f.refusal, f.stale)(snapshot.manifest);
  check(clear && clear->manifest.workers.at("new") == Worker{}, "last secret removed Worker name");
}

void namedWorkers() {
  Fixture f;
  auto& key = f.keys.front();
  f.m.workers.clear();
  f.m.workers["old"] = {};
  f.m.quotas.workers = 1;
  auto create = putWorkerSecret({"a", "new", 800}, "X", key, "value", f.refusal);
  f.refused(create, 422, "QUOTA_EXCEEDED", "empty sibling ignored", "workers");
  WorkerTarget old{"a", "old", 900};
  f.m = putWorkerSecret(old, "X", key, "value", f.refusal)(f.m)->manifest;
  f.m = deleteWorkerSecret(old, "X", f.view, f.refusal, f.stale)(f.m)->manifest;
  auto one = inspectWorkers(f.view, f.keys, f.routes, "old");
  check(f.m.workers.size() == 1 && f.m.workers.at("old") == Worker{} &&
      one.status == 200 && one.body.contains(R"("workerId":"a/old")") &&
      inspectWorkers(f.view, f.keys, f.routes).body.contains(one.body), "lost named empty Worker");
  f.refused(create, 422, "QUOTA_EXCEEDED", "last secret released Worker quota", "workers");
  f.m.quotas.secretBytes = 39;
  f.refused(putWorkerSecret(old, "X", key, "tenant quota", f.refusal), 422, "SECRET_REFUSED",
      "quota refusal quoted submitted value");
  check(f.refusal->reason.empty(), "secret refusal retained the reason");
  f.refused(putWorkerSecret(old, "X", key, "other string", f.refusal), 422, "QUOTA_EXCEEDED",
      "unrelated reason suppressed", "secretBytes");
}

void releaseName() {
  for (bool secretFirst: {false, true}) {
    Fixture f;
    f.m.workers.clear();
    f.m.quotas.workers = 1;
    f.add("app", "v", 1);
    auto put = [&](std::string name) {
      return putWorkerSecret({"a", name, 800}, "X", f.keys.front(), "value", f.refusal);
    };
    f.m = put("app")(f.m)->manifest;
    auto remove = removeWorker(f.target, f.view, f.refusal, f.stale);
    auto dropSecret = deleteWorkerSecret(f.target, "X", f.view, f.refusal, f.stale);
    auto dropVersion = deleteWorkerVersion(f.target, "v", f.refusal);
    f.m = (secretFirst ? dropSecret : dropVersion)(f.m)->manifest;
    f.refused(remove, 404, "WORKER_NOT_FOUND", "removed the last version or secret");
    f.refused(put("new"), 422, "QUOTA_EXCEEDED", "inactive name not counted", "workers");
    f.m = (secretFirst ? dropVersion : dropSecret)(f.m)->manifest;
    check(f.m.workers.at("app") == Worker{}, "last field released the name");
    f.refused(put("new"), 422, "QUOTA_EXCEEDED", "unreleased name not counted", "workers");
    auto winner = f.m;
    ++winner.revision;
    check(!remove(winner) && f.stale && !f.refusal, "erased a newer name");
    f.target.nowUnixMs = 1100;
    auto result = removeWorker(f.target, f.view, f.refusal, f.stale)(f.m);
    auto expected = f.m;
    expected.workers.erase("app");
    expected.updatedAtUnixMs = 1100;
    check(result && result->manifest == expected && !f.refusal && !f.stale, "empty DELETE failed");
    f.m = result->manifest;
    f.refused(remove, 404, "WORKER_NOT_FOUND", "repeated empty DELETE succeeded");
    auto created = put("new")(f.m);
    check(created && created->manifest.workers.size() == 1 &&
        created->manifest.workers.contains("new"), "name still counted after DELETE");
  }
}

void namespaceName() {
  Fixture f;
  f.m.quotas.workers = 1;
  f.m.workers.erase("other");
  auto& w = f.m.workers.at("app");
  w.active.reset();
  w.routes.clear();
  w.versions.clear();
  w.secrets.clear();
  auto remove = removeWorker(f.target, f.view, f.refusal, f.stale);
  auto create = putWorkerSecret({"a", "new", 800}, "X", f.keys.front(), "value", f.refusal);
  f.refused(remove, 404, "WORKER_NOT_FOUND", "removed namespace-only entry");
  f.refused(create, 422, "QUOTA_EXCEEDED", "namespace name not counted", "workers");
  w.namespaces.clear();
  f.refused(create, 422, "QUOTA_EXCEEDED", "namespace cleanup released name", "workers");
  auto erased = remove(f.m);
  check(erased && erased->manifest.workers.empty(), "namespace cleanup blocked explicit DELETE");
}

void invalidBinder() {
  Fixture f;
  f.add("other", "bound", 8, {"TOKEN", "MISSING"}, {{"SERVICE", "a/app"}});
  f.activate("other", "bound");
  WorkerTarget other{"a", "other", 900};
  auto remove = removeWorker(f.target, f.view, f.refusal, f.stale);
  auto drop = deleteWorkerSecret(other, "TOKEN", f.view, f.refusal, f.stale);
  for (bool fixed: {false, true}) {
    if (fixed) f.m = putWorkerSecret(other, "MISSING", f.keys.front(), "now set", f.refusal)(f.m)->manifest;
    auto detail = inspectWorkers(f.view, f.keys, f.routes, "other");
    check(detail.body.contains(fixed ? R"("valid":true)" : R"("valid":false)"), "wrong binder validity");
    f.refused(remove, 422, "DEPLOYMENT_REFUSED", "ignored active binder");
    f.refused(drop, 422, "SECRET_REFUSED", "ignored active declaration");
  }
  f.m.workers.at("app") = {};
  f.refused(remove, 422, "DEPLOYMENT_REFUSED", "removed an empty bound name");
  f.m.workers.at("other").active.reset();
  f.m.workers.at("other").routes.clear();
  check(drop(f.m) && remove(f.m), "inactive binder blocked removal");
}

void rejection() {
  Fixture f;
  auto& key = f.keys.front();
  for (auto value: {std::string("x\0y", 3), std::string("\xff"), std::string(MAX_SECRET_BYTES + 1, 'x')})
    f.refused(putWorkerSecret(f.target, "X", key, value, f.refusal), 422, "SECRET_REFUSED", "bad secret accepted");
  f.refused(putWorkerSecret(f.target, "bad name", key, "", f.refusal), 400, "INVALID_REQUEST",
      "bad secret name accepted");
  f.refused(setWorkerLimits(f.target, {1, 32, 4}, f.refusal), 400, "INVALID_REQUEST", "set a tenant default");
  f.refused(deleteWorkerVersion(f.target, "../a", f.refusal), 400, "INVALID_REQUEST", "invalid version name");
  auto put = putWorkerSecret(f.target, "X", key, "test", f.refusal);
  f.m.tenantId = "b";
  f.refused(put, 403, "FORBIDDEN", "foreign edit");
  f.m.tenantId = DEFAULT_TENANT;
  f.refused(putWorkerSecret({DEFAULT_TENANT, "app", 999}, "X", key, "test", f.refusal),
      403, "FORBIDDEN", "system tenant edit");
  f.m.tenantId = "a";
  markTenantDeleting(f.m);
  f.refused(put, 409, "CONFLICT", "edited closing tenant");
  f.m.status = "active";
  f.m.revision = 0;
  f.refused(put, 404, "TENANT_NOT_FOUND", "edited absent tenant");
  f.m.revision = 12;
  f.m.readOnly = true;
  auto error = kj::runCatchingExceptions([&] { put(f.m); });
  check(error != kj::none && !f.refusal, "rewrote unknown fields or misreported a storage failure");
}

void boundaries() {
  Fixture f;
  auto& key = f.keys.front();
  WorkerTarget name{"a", std::string(63, 'w'), 900};
  std::string value;
  for (unsigned i = 0; i < 2560; ++i) value += "é";
  auto put = putWorkerSecret(name, "X", key, value, f.refusal)(f.m);
  check(put && value.size() == 5120 &&
      sealedBytes(put->manifest.workers.at(name.worker).secrets.at("X")) == 5148, "rejected exact secret limit");
  name.worker += 'w';
  f.refused(putWorkerSecret(name, "X", key, value, f.refusal), 400, "INVALID_REQUEST", "accepted 64-byte name");
  std::string label(255, 'v');
  f.add("app", label, 5);
  auto drop = deleteWorkerVersion(f.target, label, f.refusal)(f.m);
  check(drop && !drop->manifest.workers.at("app").versions.contains(label), "rejected 255-byte label");
  f.refused(deleteWorkerVersion(f.target, label + "v", f.refusal), 400, "INVALID_REQUEST", "accepted 256-byte label");
  f.m.quotas.maxWorkerCpuMs = 70;
  f.m.quotas.maxWorkerMemoryMiB = 128;
  auto atLimit = setWorkerLimits(f.target, {70, 128}, f.refusal)(f.m);
  check(atLimit && atLimit->manifest.workers.at("app").active->limits == WorkerLimits{70, 128},
      "rejected both ceilings");
  auto reset = setWorkerLimits(f.target, {}, f.refusal)(atLimit->manifest);
  check(reset && reset->manifest.workers.at("app").active->limits.empty(), "retained overrides");
}

void bindingClosure() {
  Fixture f;
  f.add("other", "bound", 6, {}, {{"APP", "a/app"}});
  f.activate("other", "bound");
  auto other = [&] { return inspectWorkers(f.view, f.keys, f.routes, "other").body; };
  check(other().contains(R"("valid":true)"), "lost valid dependency");
  f.m.workers.at("app").secrets.clear();
  check(other().contains(R"("valid":false)") && !other().contains(R"("effective":true)"),
      "broken dependency stayed effective");
  f.add("app", "cycle", 7, {}, {{"OTHER", "a/other"}});
  f.activate("app", "cycle");
  check(other().contains(R"("valid":true)"), "counted a cycle twice");
  f.m.workers.at("app").active.reset();
  check(other().contains(R"("valid":false)"), "binding to an inactive Worker");

  VersionDefinition site;
  site.versionId = "site";
  site.format = "v2";
  site.compatibilityDate = "2025-01-01";
  site.assets = true;
  site.assetsNotFoundHandling = "none";
  site.contentHash = std::string(64, 'c');
  auto assets = definition("a", "app", site);
  f.view.definitions.emplace(assets.key.hash, assets);
  f.m.workers.at("app").versions["site"] = {assets.key.hash, 8};
  f.activate("app", "site");
  check(other().contains("Binding target has no Worker code"), "bound to assets without code");

  auto link = [&](unsigned from, unsigned to) {
    auto name = "w" + std::to_string(from);
    auto label = "to" + std::to_string(to);
    f.add(name, label, 9, {}, {{"NEXT", "a/w" + std::to_string(to)}});
    f.activate(name, label);
  };
  for (unsigned i = 0; i < 64; ++i) link(i, (i + 1) % 64);
  auto first = [&] { return inspectWorkers(f.view, f.keys, f.routes, "w0").body; };
  check(first().contains(R"("valid":true)"), "64 distinct Workers counted twice");
  link(63, 64);
  link(64, 0);
  check(first().contains("deployment closure exceeds limit 64"), "accepted a 65th Worker");
}

// A conditional create loses to a real, encoded revision. The prepared
// secret must be charged against that revision and preserve its fields.
void competingPublication(kj::WaitScope& wait) {
  for (bool quota: {true, false}) {
    Objects objects{MemberFeatures::CONTROL_PLANE};
    BucketWriter<Objects> api{objects, objects.marker, objects.local,
        {"*", {}, 60000, ManifestLimits{}.encodedBytes, [&] { return objects.writerAllowed; },
            [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
    objects.data[key(Marker::BUCKET)] = encodeBucket(objects.marker);
    api.check().wait(wait);
    TenantRegistrationRequest request;
    request.identity.id = "a";
    std::get<PublishedTenant>(api.create(request).wait(wait));
    auto winner = objects.revision(1);
    auto ring = freshKey();
    winner.note = "other writer";
    winner.revision = 2;
    winner.writer = writer;
    winner.quotas.workers = quota ? 1 : 2;
    auto& sibling = winner.workers["sibling"];
    if (!quota) sibling.secrets["X"] = seal(ring, {"a", "sibling", "X"}, "retained", 42);
    objects.beforeCreate = [&](auto name) {
      if (name == key(ManifestKey{"a", 2})) objects.seed(winner);
    };
    std::optional<ApiAnswer> refusal;
    auto write = api.publish("a", putWorkerSecret({"a", "app", 42}, "X", ring, "new", refusal));
    if (quota) {
      auto error = kj::runCatchingExceptions([&] { write.wait(wait); });
      check(error != kj::none && refusal && refusal->status == 422 && refusal->code == "QUOTA_EXCEEDED" &&
          refusal->reason.contains("workers") &&
          !objects.data.contains(key(ManifestKey{"a", 3})), "conflict ignored winner quota");
    } else {
      auto receipt = write.wait(wait);
      auto& result = receipt.manifest;
      check(!refusal && receipt.change && result == objects.revision(3) && result.note == winner.note &&
          result.workers.at("sibling") == winner.workers.at("sibling") &&
          result.workers.at("app").secrets.contains("X"), "lost concurrent seal");
      auto change = decodeChange(objects.data.at(key(*receipt.change)));
      check(change && change->revisions == Cursor{{"a", 3}} && !objects.count("list " + tenantIdsPrefix()),
          "lost tenant scope on retry");
    }
  }
}
Revision initialWorker(const Manifest& base) {
  Revision edit{base};
  auto script = module("a", "export default {}");
  auto contents = package("a", {{{"entry", "esm", script.key.hash, script.bytes.size()}}});
  VersionDefinition v;
  v.versionId = "v";
  v.compatibilityDate = "2025-01-01";
  v.mainModule = "entry";
  v.contentHash = contents.key.hash;
  auto root = definition("a", "app", v);
  auto& w = edit.manifest.workers["app"];
  w.versions["v"] = {root.key.hash, 2};
  w.active = ManifestPointer{"v", root.key.hash, {22, 128}};
  edit.content = {script, contents, root};
  return edit;
}

void publicationRefusal(kj::WaitScope& wait) {
  using Writer = BucketWriter<Objects>;
  Objects objects{MemberFeatures::CONTROL_PLANE};
  objects.data[key(Marker::BUCKET)] = encodeBucket(objects.marker);
  Writer::Options options{"*", {}, 60000, ManifestLimits{}.encodedBytes, [&] { return objects.writerAllowed; },
      [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }};
  {
    Writer api(objects, objects.marker, objects.local, options);
    api.check().wait(wait);
    TenantRegistrationRequest request;
    request.identity.id = "a";
    std::get<PublishedTenant>(api.create(request).wait(wait));
    api.publish("a", [](const Manifest& base) {
      auto edit = initialWorker(base);
      auto v = readDefinition(edit.content.back());
      v.definitionHash.clear();
      v.versionId = "older";
      auto other = definition("a", "app", v);
      edit.manifest.workers.at("app").versions["older"] = {other.key.hash, 2};
      edit.content.push_back(std::move(other));
      return edit;
    }).wait(wait);
  }
  options.limits.versions = 1;
  Writer reduced(objects, objects.marker, objects.local, options);
  reduced.check().wait(wait);
  WorkerManagement<Objects> workers(reduced);
  auto ring = freshKey();
  auto put = [&](std::string value) {
    return std::get<ApiAnswer>(workers.putSecret({"a", "app", 42}, "X", ring, std::move(value)).wait(wait));
  };
  for (auto value: {"versions", "attempted", "limit 1"}) {
    auto response = put(value);
    if (std::string_view(value).size() < 8) {
      check(response.code == "QUOTA_EXCEEDED" && response.reason == "versions: attempted 2, limit 1",
          "changed a short-value quota refusal");
    } else {
      check(response.status == 422 && response.code == "SECRET_REFUSED" && response.reason.empty() &&
          response.body.empty(), "late refusal repeated submitted value");
    }
  }
  check(!objects.data.contains(key(ManifestKey{"a", 3})), "published a refused secret");
  options.limits.versions = 2;
  Writer allowed(objects, objects.marker, objects.local, options);
  allowed.check().wait(wait);
  WorkerManagement<Objects> retry(allowed);
  auto published = std::get<PublishedTenant>(retry.putSecret({"a", "app", 42}, "X", ring, "versions").wait(wait));
  check(published.change && published.manifest == objects.revision(3) &&
      published.manifest.workers.at("app").secrets.contains("X"), "lost successful secret receipt");
}

// Lose the publishing process at either side of the hint, including
// all its in-memory receipt state. The client's PATCH is the only retry.
void interruptedLimits(kj::WaitScope& wait) {
  using Writer = BucketWriter<Objects>;
  enum Stop { BEFORE_HINT, BEFORE_NOTICE, PRUNED_BEFORE_RETRY };
  for (auto scenario: {BEFORE_HINT, BEFORE_NOTICE, PRUNED_BEFORE_RETRY}) {
    bool beforeHint = scenario != BEFORE_NOTICE;
    Objects objects{MemberFeatures::CONTROL_PLANE};
    objects.data[key(Marker::BUCKET)] = encodeBucket(objects.marker);
    Writer::Options options{"*", {}, 60000, ManifestLimits{}.encodedBytes, [&] { return objects.writerAllowed; },
        [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }};
    WorkerTarget app{"a", "app", 900};
    std::optional<ApiAnswer> refusal;
    auto current = [&] { return decodeCurrentHint(CurrentHint::TENANT, objects.data.at(directory)); };
    auto notices = [&] {
      size_t found = 0;
      for (auto& [name, data]: objects.data)
        if (name.starts_with(changesPrefix()) && decodeChange(data)->revisions == Cursor{{"a", 3}}) ++found;
      return found;
    };
    {
      Writer api(objects, objects.marker, objects.local, options);
      api.check().wait(wait);
      TenantRegistrationRequest request;
      request.identity.id = "a";
      std::get<PublishedTenant>(api.create(request).wait(wait));
      api.publish("a", initialWorker).wait(wait);
      WorkerManagement<Objects> workers(api);
      if (beforeHint) objects.failHint = 3;
      else objects.beforeCreate = [](auto name) {
        if (name.starts_with(changesPrefix())) failStorage("interrupted before notice");
      };
      auto attempt = tenantWriteAttempt(failed(wait, workers.setLimits(app, {70, 128}, refusal)));
      check(attempt && attempt->revision == 3 && !refusal && current() == (beforeHint ? 2 : 3) && !notices(),
          "wrong interruption point");
    }
    auto committed = objects.revision(3);
    check(committed.workers.at("app").active->limits == WorkerLimits{70, 128}, "lost committed limits");
    objects.failHint = 0;
    objects.beforeCreate = {};
    auto install = [&](Manifest base, uint64_t revision, char id) {
      base.writer = std::string(16, id);
      base.computation.fill(static_cast<uint8_t>(revision));
      base.revision = revision;
      base.note = "winner " + std::to_string(revision);
      objects.seed(base);
      objects.data[directory] = encodeCurrentHint(CurrentHint::TENANT, revision);
    };
    auto noticeCount = [&] {
      return std::ranges::count_if(objects.data, [](const auto& item) {
        return item.first.starts_with(changesPrefix());
      });
    };
    if (scenario == PRUNED_BEFORE_RETRY) {
      // A different writer retained the requested limits on the next two
      // revisions. After pruning, a restarting client cannot attribute the
      // surviving head to its own PATCH.
      install(committed, 4, 'c');
      install(objects.revision(4), 5, 'c');
      objects.data.erase(key(ManifestKey{"a", 3}));
      auto count = noticeCount();
      Writer fresh(objects, objects.marker, objects.local, options);
      fresh.check().wait(wait);
      WorkerManagement<Objects> retry(fresh);
      bool hinted = false;
      objects.afterPut = [&](auto name) {
        if (name == directory) {
          hinted = true;
          objects.writerAllowed = false;
        }
      };
      auto lost = failed(wait, retry.setLimits(app, {70, 128}, refusal));
      check(hinted && current() == 5 && !tenantWriteAttempt(lost) && !refusal && noticeCount() == count &&
          !objects.data.contains(key(ManifestKey{"a", 6})), "attributed another writer's revision to replay");
      continue;
    }
    Writer restarted(objects, objects.marker, objects.local, options);
    restarted.check().wait(wait);
    WorkerManagement<Objects> workers(restarted);
    auto patch = [&] { return workers.setLimits(app, {70, 128}, refusal); };
    auto result = patch().wait(wait);
    check(current() == 3, "retry omitted current hint");
    check(result.change && notices() == 1 && result.manifest == committed && !refusal &&
        decodeChange(objects.data.at(key(*result.change)))->revisions == Cursor{{"a", 3}},
        "retry omitted notice");
    auto again = patch().wait(wait);
    check(again.change && again.change->writer == result.change->writer &&
        again.change->sequence == result.change->sequence + 1, "lost settled replay stream");
    objects.afterPut = [&](auto name) { if (name == directory) objects.writerAllowed = false; };
    auto stopped = failed(wait, patch());
    check(!tenantWriteAttempt(stopped) && notices() == 2, "replay crossed writer fence");
    objects.afterPut = {};
    objects.writerAllowed = true;
    auto resumed = patch().wait(wait);
    check(resumed.change && resumed.change->writer != again.change->writer && notices() == 3,
        "recycled uncertain replay stream");
    check(!objects.data.contains(key(ManifestKey{"a", 4})) && objects.revision(3) == committed,
        "retry created a new revision");

    // The write reads the deletion mark on entry and at the end of
    // latest(). The next read starts the independent replay lookup.
    auto count = noticeCount();
    unsigned reads = 0;
    objects.beforeRead = [&](auto name) {
      if (name != dead || ++reads != 3) return;
      auto winner = committed;
      winner.workers.at("app").active->limits = {42, 128};
      install(winner, 4, 'b');
    };
    check(isWriteConflict(failed(wait, patch())) && reads >= 3 && current() == 4 &&
        noticeCount() == count, "replayed superseded limits");
    objects.beforeRead = {};
  }
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  inspect();
  secretMetadata();
  definitionIdentity();
  removal();
  versionsAndLimits();
  secretChanges();
  namedWorkers();
  releaseName();
  namespaceName();
  invalidBinder();
  rejection();
  boundaries();
  bindingClosure();
  competingPublication(wait);
  publicationRefusal(wait);
  interruptedLimits(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
