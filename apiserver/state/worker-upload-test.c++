#include "worker-upload.h"
#include "bucket-test-support.h"

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

struct Prepared {
  CodeObject leaf = module("a", "export default {}");
  CodeObject dir = package("a", {{{"entry", "esm", leaf.key.hash, leaf.bytes.size()}}});
  CodeObject root;
  VersionDefinition stored;
  Prepared() {
    stored.versionId = "v";
    stored.compatibilityDate = "2025-01-01";
    stored.mainModule = "entry";
    stored.contentHash = dir.key.hash;
    root = state::definition("a", "app", stored);
    stored = readDefinition(root);
  }
  const VersionDefinition& definition() const { return stored; }

  std::variant<Revision, TenantRefusal> propose(const Manifest& base, uint64_t bytes) const {
    check(bytes == 201, "missing archive size");
    if (base.quotas.packageBytes < bytes) return TenantRefusal{422, "QUOTA_EXCEEDED", "packageBytes"};
    Revision edit{base, {leaf, dir, root}};
    edit.manifest.workers["app"].versions.try_emplace("v", ManifestVersion{root.key.hash, base.revision + 1});
    return edit;
  }
};

struct Fixture {
  Objects o{MemberFeatures::CONTROL_PLANE};
  BucketWriter<Objects> api{o, o.marker, o.local,
      {"*", {}, 60000, ManifestLimits{}.encodedBytes, [this] { return o.writerAllowed; },
          [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  Prepared version;
  DeploymentInput input;
  unsigned trials = 0;
  bool reject = false, competitor = false;
  Caller caller{false, "a"};

  Fixture(kj::WaitScope& wait) {
    o.data[key(Marker::BUCKET)] = encodeBucket(o.marker);
    api.check().wait(wait);
    TenantRegistrationRequest request;
    request.identity.id = "a";
    std::get<PublishedTenant>(api.create(request).wait(wait));
    auto& v = version.definition();
    input.versions.emplace(v.key(), std::make_shared<const VersionDefinition>(v));
    input.active.emplace(v.workerId, versionPin(v));
    input.routes.push_back({"*", "/a", "a/app"});
    input.limits.emplace("a/app", WorkerLimits{36});
  }

  WorkerUpload request(bool activate = true) {
    return WorkerUpload::parse(input, "a", "app", "v", activate, true, 201, 3);
  }

  ApiAnswer send(kj::WaitScope& wait, WorkerUpload upload) {
    return publishUpload(api, caller, std::move(upload), version,
        [&](const Manifest& base, const Manifest& proposed, const VersionDefinition& v) -> kj::Promise<TrialResult> {
      ++trials;
      const auto& w = proposed.workers.at("app");
      check(versionPin(v) == versionPin(version.stored) && w.active->limits.cpuMs == 36 &&
          w.active->definitionHash == v.definitionHash && w.routes == std::vector<ManifestRoute>{{"*", "/a/"}},
          "incomplete trial view");
      check(o.data.contains(key(version.root.key)) && o.revision(base.revision) == base, "trial out of order");
      if (competitor) {
        auto winner = base;
        ++winner.revision;
        winner.writer = writer;
        winner.quotas.maxWorkerCpuMs = 10;
        o.seed(winner);
      }
      TrialResult result{"private member details"};
      if (reject) result.refusal = TenantRefusal{422, "LOAD_FAILED", "trial refused"};
      co_return result;
    }).wait(wait);
  }
};

struct Body final: kj::AsyncInputStream {
  std::string data;
  size_t at = 0;
  unsigned reads = 0;
  kj::Maybe<uint64_t> length;
  std::function<void()> onRead;

  kj::Maybe<uint64_t> tryGetLength() override { return length; }
  kj::Promise<size_t> tryRead(void* dst, size_t, size_t max) override {
    ++reads;
    if (onRead) onRead();
    auto n = std::min(max, data.size() - at);
    data.copy(static_cast<char*>(dst), n, at);
    at += n;
    co_return n;
  }
};

void reception(kj::WaitScope& wait) {
  Fixture f(wait);
  Body body;
  auto receive = [&](size_t cap, std::optional<std::string> activate = {}, std::string tenant = "a",
                     std::string worker = "app", std::string label = "v") {
    body.at = body.reads = 0;
    return receiveUpload(f.api, f.caller, tenant, worker, label, activate, cap, body).wait(wait);
  };
  auto error = [](auto result) { return std::get<ApiAnswer>(std::move(result)); };
  f.o.events.clear();
  Objects tool(MemberFeatures::TOOL);
  BucketWriter<Objects> offline(tool, tool.marker, tool.local,
      {"*", {}, 60000, ManifestLimits{}.encodedBytes, [] { return true; },
          [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }});
  check(error(receiveUpload(offline, f.caller, "a", "app", "v", {}, 1, body).wait(wait)).status == 403,
      "tool writer served HTTP upload");
  check(error(receive(1, {}, "aa")).status == 403, "read foreign upload");
  f.caller.admin = true;
  check(error(receive(1, {}, "default")).status == 403, "system upload");
  check(error(receive(1, "yes")).status == 400 && error(receive(1, "")).status == 400, "invalid activation");
  check(error(receive(1, {}, "A")).status == 400 && error(receive(1, {}, "a", "A")).status == 400 &&
      error(receive(1, {}, "a", "app", "bad/name")).status == 400 &&
      error(receive(1, {}, "a", "app", std::string(256, 'v'))).status == 400 &&
      f.o.events.empty() && !body.reads, "read before target validation");
  check(error(receive(1, {}, "absent")).status == 404 && !body.reads, "absent tenant upload");
  f.caller.admin = false;
  body.data = std::string(65536, 'a') + std::string("b\0c", 3);
  for (bool known: {true, false}) {
    if (known) body.length = body.data.size();
    else body.length = kj::none;
    for (auto activate: std::vector<std::optional<std::string>>{{}, "false", "true"}) {
      auto archive = std::get<UploadArchive>(receive(body.data.size(), activate));
      check(archive.activate == (activate == "true") &&
          archive.bytes.asPtr() == kj::asBytes(body.data.data(), body.data.size()),
          "changed activation or archive at exact limit");
    }
    auto shortBody = std::get<UploadArchive>(receive(body.data.size() + 97));
    check(shortBody.bytes.size() == body.data.size(), "padded short archive");
    auto excess = error(receive(5));
    check(excess.status == 413 && excess.code == "PACKAGE_TOO_LARGE" && body.at == (known ? 0 : 6),
        "missing control cap or excessive read");
  }
  body.length = body.data.size() + 1;
  check(error(receive(body.data.size() + 1)).status == 400, "accepted short request");
  body.length = kj::none;
  body.onRead = [] { failStorage("stream interrupted"); };
  auto interrupted = failed(wait, receiveUpload(f.api, f.caller, "a", "app", "v", {}, 100, body));
  check(isStorageFailure(interrupted), "stream error reported as excess");
  body.onRead = {};
  auto base = f.o.revision(1);
  base.revision = 2;
  base.quotas.packageBytes = 5;
  f.o.seed(base);
  auto quota = error(receive(6));
  check(quota.status == 422 && quota.code == "QUOTA_EXCEEDED" && body.at == 6, "missing tenant cap");
  check(error(receive(5)).status == 413, "wrong equal cap precedence");
  base.revision = 3;
  base.status = "deleting";
  f.o.seed(base);
  check(error(receive(6)).status == 409 && !body.reads, "read upload for closing tenant");
  base.revision = 4;
  base.status = "active";
  f.o.seed(base);
  body.data = "abcde";
  body.onRead = [&] { f.api.stop(); };
  check(error(receive(6)).status == 503 && body.reads == 1, "accepted body or probed after stop");
  check(error(receive(6)).status == 503 && !body.reads, "read with unavailable writer");
  Fixture other(wait);
  body.data.assign(65537, 'z');
  body.onRead = [&] { other.api.stop(); };
  auto stopped = receiveUpload(other.api, other.caller, "a", "app", "v", {}, 65537, body).wait(wait);
  check(error(std::move(stopped)).status == 503 && body.reads == 1, "read another chunk after stop");
}

void upload(kj::WaitScope& wait) {
  Fixture f(wait);
  auto activated = f.request();
  f.input.limits.clear();
  f.input.routes.clear();
  auto first = f.send(wait, f.request(false));
  check(first.status == 200 && first.body.find(R"("atActivation":true)") != std::string::npos &&
      !f.trials && !f.o.revision(2).workers.at("app").active, "staged version was activated");
  auto again = f.send(wait, f.request(false));
  check(again.status == 200 && again.body.find(R"("change":null)") != std::string::npos &&
      !f.o.data.contains(key(ManifestKey{"a", 3})), "staged duplicate published");
  auto answer = f.send(wait, activated);
  auto active = f.o.revision(3);
  check(answer.status == 200 && f.trials == 1 && active.workers.at("app").active->limits.cpuMs == 36 &&
      active.workers.at("app").versions.at("v").uploadedRevision == 2, "wrong activation");
  check(answer.body.starts_with(R"({"tenant":"a","worker":"app","workerId":"a/app","versionId":"v","activated":true,"files":3,"revision":"3","change":{"writer":")") &&
      answer.body.find(R"("sequence":")") != std::string::npos &&
      answer.body.find("private") == std::string::npos, "unconfirmed or unsafe receipt");
  bool matched = false;
  for (const auto& [name, bytes]: f.o.data) {
    if (!name.starts_with(changesPrefix())) continue;
    auto change = decodeChange(bytes);
    if (!change || !change->revisions.contains("a") || change->revisions.at("a") != 3) continue;
    auto position = std::get<ChangeKey>(parseKey(name).value());
    auto expected = std::string(R"("change":{"writer":")") + position.writer +
        R"(","sequence":")" + std::to_string(position.sequence) + R"("})";
    check(answer.body.find(expected) != std::string::npos, "returned a different writer position");
    matched = true;
  }
  check(matched, "receipt without a change record");
  auto kept = f.send(wait, f.request());
  check(kept.status == 200 && kept.body.find(R"("change":null)") != std::string::npos &&
      !f.o.data.contains(key(ManifestKey{"a", 4})), "lost current limits or routes");
}

void failure(kj::WaitScope& wait) {
  for (std::string kind: {"scope", "system", "target", "route", "prefix", "host", "limits", "archive", "reject", "winner", "lost", "namespace"}) {
    Fixture f(wait);
    auto request = f.request();
    int status = 403;
    if (kind == "scope") f.caller.tenant = "aa";
    if (kind == "system") {
      request.tenant = "default";
      f.caller.admin = true;
    }
    if (kind == "target") { request.worker = "other"; status = 400; }
    if (kind == "route") request.pathRouting = false;
    if (kind == "prefix") request.routes[0].pathPrefix = "/aa/";
    if (kind == "namespace") {
      f.version.stored.declaredClasses.push_back("Counter");
      status = 503;
    }
    if (kind == "host") request.routes[0].host = "other.test";
    if (kind == "limits") { request.limits->cpuMs = 50000; status = 422; }
    if (kind == "archive") {
      auto changed = f.o.revision(1);
      changed.revision = 2;
      changed.quotas.packageBytes = 200;
      f.o.seed(changed);
      status = 422;
    }
    if (kind == "reject") { f.reject = true; status = 422; }
    if (kind == "winner") { f.competitor = true; status = 422; }
    if (kind == "lost") { f.o.failHint = 2; status = 503; }
    auto result = f.send(wait, request);
    check(result.status == status, "wrong refusal");
    if (kind == "lost") {
      check(result.code == "DEPLOYMENT_OUTCOME_UNKNOWN" && result.body.find(R"("attemptedRevision":"2")") !=
          std::string::npos && f.trials == 1 && !f.o.data.contains(key(ManifestKey{"a", 3})), "lost revision replayed");
    } else if (kind == "winner" || kind == "archive") {
      check(result.code == "QUOTA_EXCEEDED" && f.trials == (kind == "winner") &&
          f.o.revision(2).workers.empty() && !f.o.data.contains(key(ManifestKey{"a", 3})), "ignored winning quota");
    } else {
      check(f.trials == (kind == "reject") && !f.o.data.contains(key(ManifestKey{"a", 2})), "refusal published");
      if (kind != "reject") check(!f.o.data.contains(key(f.version.root.key)), "staged a refused upload");
    }
  }
}

void input(kj::WaitScope& wait) {
  for (std::string kind: {"version", "pin", "limits", "target", "duplicate", "routes-only", "limits-only"}) {
    Fixture f(wait);
    if (kind == "version") f.input.versions["a/app@other"] = f.input.versions.begin()->second;
    if (kind == "pin") f.input.active.begin()->second.versionId = "other";
    if (kind == "limits") f.input.limits["a/other"] = {};
    if (kind == "target") f.input.routes.at(0).workerId = "a/other";
    if (kind == "duplicate") f.input.routes.push_back({"*", "/a/", "a/app"});
    if (kind == "routes-only") f.input.limits.clear();
    if (kind == "limits-only") f.input.routes.clear();
    try { f.request(!kind.ends_with("-only")); } catch (const kj::Exception&) { continue; }
    throw std::runtime_error("accepted invalid " + kind);
  }
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  reception(wait);
  input(wait);
  upload(wait);
  failure(wait);
}
