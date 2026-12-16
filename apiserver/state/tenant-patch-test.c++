#include "tenant-patch.h"
#include "bucket-test-support.h"

template kj::Promise<coworkerd::ApiAnswer> coworkerd::control::patchTenant(
    BucketWriter<ObjectStore>&, Caller, std::string, std::string, uint64_t);

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

const Caller admin{true}, owner{false, "a", {}};
const auto markerName = key(Marker::BUCKET);
const uint64_t now = 4000000000000ull;

struct Service {
  Objects o;
  BucketWriter<Objects> api{o, o.marker, o.local,
      {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes, [this] { return o.writerAllowed; },
          [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};

  Service(kj::WaitScope& wait, MemberFeatures::Role role = MemberFeatures::CONTROL_PLANE): o(role) {
    o.data[markerName] = encodeBucket(o.marker);
    api.check().wait(wait);
    if (role == MemberFeatures::CONTROL_PLANE) {
      auto first = registerTenant(api, admin, R"({"id":"a","note":"east","hostnames":["keep.test","old.test"],
          "quotas":{"workers":77,"hostnames":2},"defaultLimits":{"cpuMs":31},
          "egress":{"privateNetwork":true},"outbound":{"worker":"p/policy"}})").wait(wait);
      check(first.status == 200, "missing initial tenant");
    }
    o.events.clear();
  }

  ApiAnswer patch(kj::WaitScope& wait, std::string body) {
    return patchTenant(api, admin, "a", std::move(body), now).wait(wait);
  }
};

void accepted(kj::WaitScope& wait) {
  Service s(wait);
  auto& o = s.o;
  auto base = o.revision(1);
  auto before = o.data;
  auto same = s.patch(wait, R"({"hostnames":["old.test","keep.test"],"egress":{}})");
  check(same.status == 200 && same.body.ends_with(R"("revision":"1","change":null})") && o.data == before,
      "unchanged patch published a revision");
  auto result = s.patch(wait, R"({"hostnames":["keep.test","new.test"],"quot\u0061s":{"secretBytes":9007199254740993}})");
  check(result.status == 200, "tenant patch failed");
  auto m = o.revision(2);
  check(m.hostnames.size() == 2 && m.hostnames.at("keep.test") == base.hostnames.at("keep.test") &&
      m.hostnames.at("new.test").sequence == 1 && !m.hostnames.contains("old.test"), "wrong claim delta");
  auto next = m.hostnames.at("new.test");
  check(next.number != base.hostnames.at("old.test").number &&
      o.data.at(key(HostnameKey{"new.test", 1})) == encodeClaim({"new.test", "a", next.number, 1}),
      "did not acquire a fresh claim");
  check(m.quotas.workers == 77 && m.quotas.secretBytes == 9007199254740993ull && m.defaultLimits.cpuMs == 31 &&
      m.privateNetwork && m.outbound == base.outbound && m.note == base.note && m.updatedAtUnixMs == now,
      "changed omitted fields or rounded quota");
  check(result.body.find(R"("revision":"2","change":{"writer":")" + m.writer + "\"") != result.body.npos &&
      result.body.find(R"("secretBytes":9007199254740993)") != result.body.npos &&
      !o.count("list " + manifestsPrefix("p")) && !o.count("list " + tenantIdsPrefix()),
      "wrong receipt or scanned unrelated state");
  auto keep = s.patch(wait, R"({"egress":{},"defaultLimits":{"cpuMs":31}})");
  check(keep.status == 200 && keep.body.ends_with(R"("revision":"2","change":null})"), "empty network grant cleared");
  auto clear = s.patch(wait, R"({"defaultLimits":{"cpuMs":9},"egress":{"privateNetwork":false},
      "outbound":null,"hostnames":[]})");
  check(clear.status == 200, "cannot clear fields");
  auto last = o.revision(3);
  check(last.defaultLimits.cpuMs == 9 && !last.privateNetwork && !last.outbound && last.hostnames.empty() &&
      last.note == "east" && last.quotas == m.quotas, "wrong explicit clear");
}

void refused(kj::WaitScope& wait) {
  Service s(wait);
  auto& o = s.o;
  auto unchanged = o.data;
  check(patchTenant(s.api, owner, "a", "bad", now).wait(wait).status == 403 &&
      patchTenant(s.api, admin, "default", "{}", now).wait(wait).status == 403 &&
      patchTenant(s.api, admin, "bad/id", "{}", now).wait(wait).status == 400, "wrong patch scope");
  for (auto text: {"[]", "bad", R"({"name":"a"})", R"({"id":"a"})", R"({"note":"other"})",
      R"({"quotas":{"workers":1.00000000000000001}})", R"({"hostnames":["entry.test"]})",
      R"({"hostnames":["one.test","one.test"]})", R"({"outbound":null,"outbound":null})",
      R"({"egress":{"privateNetwork":0}})"}) {
    check(s.patch(wait, text).status == 400, "invalid patch accepted");
  }
  check(o.events.empty(), "bad request reached storage");
  auto memory = s.patch(wait, R"({"defaultLimits":{"memoryMiB":1024}})");
  check(memory.status == 422 && memory.reason.starts_with("defaultLimits:"), "wrong default memory check");
  auto defaults = s.patch(wait, R"({"quotas":{"maxWorkerCpuMs":30}})");
  check(defaults.status == 422 && defaults.reason.starts_with("defaultLimits:"), "wrong default limit check");
  auto hosts = s.patch(wait, R"({"quotas":{"hostnames":1}})");
  check(hosts.status == 422 && hosts.reason.starts_with("hostnames:"), "wrong hostname quota");
  auto target = R"({"outbound":{"worker":"p/next"}})";
  check(patchTenant(s.api, admin, "missing", target, now).wait(wait).status == 404, "updated missing tenant");
  check(!o.count("list " + manifestsPrefix("p")) && o.data == unchanged, "a refused patch had effects");
  auto m = o.revision(1);
  auto missing = m;
  missing.revision = 0;
  check(kj::runCatchingExceptions([&] {
    std::optional<ApiAnswer> error;
    editTenant(missing, {}, now, error);
  }) != kj::none, "patched a bare reservation");
  m.workers["site"].routes.push_back({"old.test", "/"});
  o.seed(m);
  check(s.patch(wait, R"({"hostnames":["keep.test"]})").status == 409 &&
      !o.data.contains(key(ManifestKey{"a", 2})), "removed routed hostname");
  m.status = "deleting";
  o.seed(m);
  check(s.patch(wait, target).status == 409 && !o.count("get " + key(TenantIdKey{"p", false})),
      "looked up provider on a closing tenant");
  Service tool(wait, MemberFeatures::TOOL);
  check(tool.patch(wait, "{}").status == 403 && registerTenant(tool.api, admin, "{}").wait(wait).status == 403 &&
      tool.o.events.empty(), "tool entered tenant HTTP mutation");
}

void race(kj::WaitScope& wait) {
  for (auto fault: {0, 1, 2, 3}) {
    Service s(wait);
    auto& o = s.o;
    auto second = key(ManifestKey{"a", 2});
    auto third = key(ManifestKey{"a", 3});
    o.beforeCreate = [&](const auto& name) {
      if (name != second) return;
      auto m = o.revision(1);
      ++m.revision;
      m.writer = writer;
      m.quotas.workers = 173;
      m.updatedAtUnixMs = now + 1;
      if (fault == 1) m.status = "deleting";
      if (fault == 2) m.workers["site"].routes.push_back({"old.test", "/"});
      if (fault == 3) m.quotas.maxWorkerCpuMs = 35;
      o.seed(m);
    };
    auto result = s.patch(wait, R"({"defaultLimits":{"cpuMs":40},"hostnames":["keep.test"]})");
    if (!fault) {
      check(result.status == 200 && result.body.find(R"("revision":"3")") != result.body.npos,
          "did not confirm winning base");
      auto m = o.revision(3);
      check(m.quotas.workers == 173 && m.defaultLimits.cpuMs == 40 && m.updatedAtUnixMs == now + 1 &&
          m.hostnames.size() == 1, "overwrote concurrent changes");
    } else {
      check(result.status == (fault == 3 ? 422 : 409) && !o.data.contains(third), "replayed stale patch");
    }
  }
}

void policy(kj::WaitScope& wait) {
  Service s(wait);
  auto& o = s.o;
  auto target = R"({"outbound":{"worker":"p/next","params":{"zone":"east"}}})";
  VersionDefinition definitionValue;
  definitionValue.versionId = "one";
  definitionValue.compatibilityDate = "2025-01-01";
  definitionValue.mainModule = "main.js";
  definitionValue.contentHash = std::string(64, 'b');
  definitionValue.secrets.push_back("zone");
  auto code = definition("p", "next", definitionValue);
  state::Manifest provider{};
  provider.tenantId = "p";
  provider.status = "active";
  provider.deletion = "null";
  provider.writer = writer;
  provider.revision = 1;
  auto& w = provider.workers["next"];
  w.versions["one"] = {code.key.hash, 1};
  w.active = ManifestPointer{"one", code.key.hash};
  o.data[key(TenantIdKey{"p", false})] = encodeRegistration(TenantRegistration{"p", 1});
  o.data[key(code.key)] = code.bytes;
  o.seed(provider);
  check(s.patch(wait, target).status == 409 && !o.data.contains(key(ManifestKey{"a", 2})), "accepted policy collision");
  auto change = s.patch(wait, R"({"outbound":{"worker":"p/next"}})");
  auto revised = o.revision(2);
  check(change.status == 200 && revised.outbound && revised.outbound->worker == "p/next", "lost replacement policy");
  o.failHint = 3;
  auto unknown = s.patch(wait, R"({"outbound":null})");
  check(unknown.status == 503 && unknown.code == "DEPLOYMENT_OUTCOME_UNKNOWN" &&
      unknown.body.find(R"("tenantId":"a","attemptedRevision":"3")") != unknown.body.npos &&
      unknown.body.find("\"change\"") == unknown.body.npos, "uncertain patch issued a receipt");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  accepted(wait);
  refused(wait);
  race(wait);
  policy(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
