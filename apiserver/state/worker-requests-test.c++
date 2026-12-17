#include "worker-requests.h"
#include "bucket-test-support.h"

#include <unistd.h>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

void inspect(kj::WaitScope& wait) {
  Rig rig(MemberFeatures::CONTROL_PLANE);
  auto& o = rig.o;
  rig.seed();
  o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
  BucketWriter<Objects> api{o, o.marker, o.local, {"*", {}, 60000, ManifestLimits{}.encodedBytes,
      [&] { return o.writerAllowed; }, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  api.check().wait(wait);
  WorkerRequests requests(api, o, {}, true);
  Caller owner{false, "a", "key"}, admin{true, {}, {}};
  o.events.clear();
  check(requests.inspect(owner, "b", "app").wait(wait).status == 403 &&
      requests.inspect(owner, "a", "BAD").wait(wait).status == 400 && o.events.empty(), "read before scope");
  check(requests.inspect(owner, "a", "app").wait(wait).code == "WORKER_NOT_FOUND", "first deploy needs absence");
  auto m = o.revision(1);
  m.revision = 2;
  auto add = [&](std::string name, std::string label, std::vector<BindingDefinition> bindings = {}) {
    VersionDefinition version;
    version.versionId = label;
    version.compatibilityDate = "2025-01-01";
    version.mainModule = "entry";
    version.contentHash = std::string(64, 'c');
    version.bindings = std::move(bindings);
    auto bytes = definition("a", name, version);
    auto& entry = m.workers[name];
    entry.versions[label] = {bytes.key.hash, 2};
    entry.active = ManifestPointer{label, bytes.key.hash, {22, 128}};
    return bytes;
  };
  auto old = add("app", "v1");
  auto current = add("app", "v2", {{"BOUND", "a/service"}});
  auto service = add("service", "v1");
  auto unrelated = add("other", "v1");
  for (auto item: {old, current, service, unrelated}) o.data[key(item.key)] = item.bytes;
  Claim hostname{"example.org", "a", freshClaimNumber(), 1};
  m.hostnames[hostname.hostname] = {hostname.number, 1};
  m.workers.at("app").routes = {{hostname.hostname, "/"}};
  o.data[key(HostnameKey{hostname.hostname, 1})] = encodeClaim(hostname);
  o.seed(m);
  auto one = requests.inspect(owner, "a", "app").wait(wait);
  check(one.status == 200 && one.body.contains(R"("activeVersion":"v2")") &&
      one.body.contains(R"("versionId":"v1")") && one.body.contains(R"("effective":true)") &&
      o.count("get " + key(service.key)) == 1 && o.count("get " + key(current.key)) == 1 &&
      !o.count("get " + key(unrelated.key)), "did not read the selected Worker and its closure");
  auto all = requests.inspect(admin, "a", {}).wait(wait);
  check(all.status == 200 && all.body.contains(R"("revision":"2")") &&
      all.body.contains(R"("workerId":"a/other")"), "collection omitted a Worker");
  o.events.clear();
  check(requests.inspect(owner, "a", "app", true).wait(wait).body.contains(R"("secrets":[])") &&
      requests.inspect(owner, "a", "app", true, "TOKEN").wait(wait).code == "SECRET_NOT_FOUND" &&
      !o.count("get " + key(current.key)), "secret metadata fetched unrelated code");
  o.data[key(current.key)] = unrelated.bytes;
  check(requests.inspect(owner, "a", "app").wait(wait).status == 503, "accepted a different definition");
}

void toolSecrets(kj::WaitScope& wait, const SecretsKey& ring) {
  Rig rig(MemberFeatures::TOOL);
  auto& o = rig.o;
  rig.seed("default");
  o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
  BucketWriter<Objects> tool{o, o.marker, o.local, {"*", {}, 60000, ManifestLimits{}.encodedBytes,
      [&] { return o.writerAllowed; }, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  tool.check().wait(wait);
  WorkerRequests requests(tool, o, {&ring, 1}, true);
  WorkerTarget site{"default", "App_1.test", 1234};
  check(requests.putSecret({true}, site, "TOKEN", "wrong").wait(wait).status == 403 &&
      requests.toolSecret({"default", "../app", 1234}, "TOKEN", "bad", 0).wait(wait).status == 400 &&
      requests.toolSecret(site, "bad-name", "bad", 0).wait(wait).status == 400 &&
      !o.data.contains(key(ManifestKey{"default", 2})), "invalid tool request wrote a secret");
  auto read = [&](uint64_t n) {
    return decodeManifest(o.data.at(key(ManifestKey{"default", n})), "default", n);
  };
  auto put = requests.toolSecret(site, "TOKEN", "first-value", 0).wait(wait);
  auto m = read(2);
  check(put.status == 200 && put.body.contains(R"("created":true)") && put.body.contains(R"("change":{)") &&
      !put.body.contains("first-value") && state::open({&ring, 1}, {"default", site.worker, "TOKEN"},
          m.workers.at(site.worker).secrets.at("TOKEN")) == "first-value", "tool put lost identity or receipt");
  check(inspectSecrets(m, {&ring, 1}, site.worker, {}, MemberFeatures::TOOL).body.contains(R"("bytes":11)") &&
      inspectSecrets(m, {&ring, 1}, site.worker).status == 400, "tool and API Worker names mixed");
  auto replace = requests.toolSecret(site, "TOKEN", "", 0).wait(wait);
  check(replace.body.contains(R"("created":false)") && replace.body.contains(R"("bytes":0)"),
      "empty tool value treated as deletion");
  auto gone = requests.toolSecret(site, "TOKEN", {}, 0).wait(wait);
  check(gone.status == 200 && gone.body.contains(R"("revision":"4")") &&
      read(4).workers.at(site.worker).secrets.empty(), "tool deletion failed");
  o.writerAllowed = false;
  check(requests.toolSecret(site, "TOKEN", "blocked", 0).wait(wait).status != 200 &&
      !o.data.contains(key(ManifestKey{"default", 5})), "tool wrote without a writer fence");
}

void manage(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
  BucketWriter<Objects> api{o, o.marker, o.local, {"*", {}, 60000, ManifestLimits{}.encodedBytes,
      [&] { return o.writerAllowed; }, [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  api.check().wait(wait);
  TenantRegistrationRequest registration;
  registration.identity.id = "a";
  std::get<PublishedTenant>(api.create(registration).wait(wait));
  auto script = module("a", "export default {}");
  auto content = package("a", {{{"entry", "esm", script.key.hash, script.bytes.size()}}});
  VersionDefinition source;
  source.versionId = "v1";
  source.compatibilityDate = "2025-01-01";
  source.mainModule = "entry";
  source.contentHash = content.key.hash;
  auto root = definition("a", "app", source);
  api.publish("a", [&](const Manifest& base) {
    Revision edit{base};
    auto& app = edit.manifest.workers["app"];
    app.versions["v1"] = {root.key.hash, 2};
    app.active = ManifestPointer{"v1", root.key.hash, {22, 128}};
    app.routes = {{"*", "/a/"}};
    edit.content = {script, content, root};
    return edit;
  }).wait(wait);

  auto file = (std::filesystem::temp_directory_path() / "worker-requests-XXXXXX").string();
  int fd = mkstemp(file.data());
  check(fd >= 0, "temporary key file");
  KJ_DEFER(unlink(file.c_str()));
  KJ_DEFER(close(fd));
  auto data = SecretsKey::generateJson();
  check(write(fd, data.data(), data.size()) == static_cast<ssize_t>(data.size()), "temporary key write");
  auto ring = SecretsKey::load(file);
  toolSecrets(wait, ring);
  WorkerRequests requests(api, o, {&ring, 1}, true);
  WorkerTarget system{"default", "app", 1234};
  check(requests.toolSecret(system, "TOKEN", "wrong", 0).wait(wait).status == 403 &&
      requests.putSecret({true}, system, "TOKEN", "wrong").wait(wait).status == 403,
      "control plane acquired tool authority");
  const Caller owner{false, "a", "key"}, otherTenant{false, "b", "x"};
  WorkerTarget target{"a", "app", 1234};
  auto confirmed = [&](ApiAnswer answer, uint64_t revision) {
    check(answer.status == 200 && answer.body.contains(R"("workerId":"a/app")") &&
        answer.body.contains(R"("revision":")" + std::to_string(revision) + '"') &&
        answer.body.contains(R"("change":{"writer":)") && answer.body.contains(R"("sequence":")"), "no receipt");
    return o.revision(revision).workers.at("app");
  };
  check(requests.remove(otherTenant, target).wait(wait).status == 403 &&
      requests.limits(owner, target, "{}").wait(wait).status == 400 &&
      requests.deleteVersion(owner, target, "v1").wait(wait).code == "DEPLOYMENT_REFUSED" &&
      !o.data.contains(key(ManifestKey{"a", 3})), "invalid edit committed");
  auto limited = confirmed(requests.limits(owner, target, R"({"limits":{"cpuMs":1500}})").wait(wait), 3);
  check(limited.active->limits.cpuMs == 1500, "missing CPU limit");
  check(requests.routes(owner, target, R"({"routes":[{"host":"*","pathPrefix":"/b/"}]})").wait(wait).code ==
      "HOSTNAME_NOT_OWNED", "accepted a path in another tenant");
  check(requests.routes(owner, target, R"({"routes":[{"host":"example.org","pathPrefix":"/"}]})").wait(wait).code ==
      "HOSTNAME_NOT_OWNED", "accepted an unclaimed host");
  auto moved = confirmed(requests.routes(owner, target,
      R"({"routes":[{"host":"*","pathPrefix":"/a/app"}]})").wait(wait), 4);
  check(moved.routes == std::vector<ManifestRoute>{{"*", "/a/app"}} && moved.active == limited.active,
      "route edit changed the active version");
  auto cleared = confirmed(requests.routes(owner, target, R"({"routes":[]})").wait(wait), 5);
  check(cleared.routes.empty() && cleared.active == limited.active, "empty replacement kept the old route");
  check(requests.putSecret(otherTenant, target, "TOKEN", "value").wait(wait).status == 403 &&
      requests.putSecret(owner, target, "bad-name", "value").wait(wait).status == 400 &&
      requests.putSecret(owner, target, "TOKEN", std::string(MAX_SECRET_BYTES + 1, 'x')).wait(wait).code ==
          "SECRET_REFUSED" && !o.data.contains(key(ManifestKey{"a", 6})), "invalid secret published");
  auto first = requests.putSecret(owner, target, "TOKEN", "first-value").wait(wait);
  auto set = confirmed(first, 6);
  check(first.body.contains(R"("created":true,"declaredByActiveVersion":false)") &&
      !first.body.contains("first-value") && set.secrets.contains("TOKEN"), "wrong secret creation receipt");
  auto change = requests.putSecret(owner, target, "TOKEN", "second-value").wait(wait);
  auto replaced = confirmed(change, 7);
  check(change.body.contains(R"("bytes":12,"created":false)") && !change.body.contains("second-value") &&
      state::open({&ring, 1}, {"a", "app", "TOKEN"}, replaced.secrets.at("TOKEN")) == "second-value",
      "wrong secret replacement receipt or identity");
  check(confirmed(requests.remove(owner, target, "TOKEN").wait(wait), 8).secrets.empty(), "secret retained");
  auto stopped = confirmed(requests.remove(owner, target).wait(wait), 9);
  check(!stopped.active && stopped.routes.empty() && stopped.versions.contains("v1"), "lost staged version");
  auto removed = confirmed(requests.deleteVersion(owner, target, "v1").wait(wait), 10);
  check(removed.versions.empty() && o.data.at(key(root.key)) == root.bytes &&
      o.data.at(key(script.key)) == script.bytes, "version deletion discarded code");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  inspect(wait);
  manage(wait);
}
