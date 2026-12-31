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

void repairPatch(kj::WaitScope& wait) {
  Service s(wait);
  auto& o = s.o;
  auto untouched = o.data;
  auto empty = s.patch(wait, "{}");
  check(empty.status == 200 && empty.body.ends_with(R"("change":null})") && o.data == untouched,
      "empty PATCH wrote a notification");
  auto body = R"({"defaultLimits":{"cpuMs":40}})";
  o.failPublication = 2;
  auto first = s.patch(wait, body);
  check(first.status == 503 && first.code == "DEPLOYMENT_OUTCOME_UNKNOWN" &&
      o.revision(2).defaultLimits.cpuMs == 40, "PATCH did not stop after commit");
  auto before = o.data;
  o.failPublication = 0;
  auto retry = s.patch(wait, body);
  check(retry.status == 200 && retry.body.find(R"("revision":"2","change":{"writer":)") != retry.body.npos &&
      o.data.size() == before.size() + 1 && !o.data.contains(key(ManifestKey{"a", 3})),
      "same-value PATCH did not return a fresh receipt");
  for (const auto& [name, bytes]: o.data) {
    if (before.contains(name)) continue;
    auto change = decodeChange(bytes);
    check(name.starts_with(writerPrefix(GLOBAL_WRITER)) && change && change->revisions == Cursor{{"a", 2}},
        "same-value PATCH announced the wrong state");
  }
}

void accepted(kj::WaitScope& wait) {
  Service s(wait);
  auto& o = s.o;
  auto base = o.revision(1);
  auto hint = key(HostnameKey{"keep.test", {}});
  o.data.erase(hint);
  auto before = o.data;
  auto same = s.patch(wait, R"({"hostnames":["old.test","keep.test"],"egress":{}})");
  check(same.status == 200 && same.body.find(R"("revision":"1","change":{"writer":)") != same.body.npos &&
      o.revision(1) == base && !o.data.contains(key(ManifestKey{"a", 2})) &&
      decodeCurrentHint(o.data.at(hint)) == base.hostnames.at("keep.test").sequence,
      "unchanged patch lost the hint or replaced the pair");
  std::set<std::string> refreshed;
  unsigned tenantNotices = 0;
  for (const auto& [name, bytes]: o.data) {
    if (!name.starts_with(changesPrefix()) || before.contains(name)) continue;
    auto change = decodeChange(bytes);
    check(change && (change->revisions.empty() || change->revisions == Cursor{{"a", 1}}),
        "unchanged patch announced a different revision");
    if (!change->revisions.empty()) ++tenantNotices;
    refreshed.insert(change->claimedHostnames.begin(), change->claimedHostnames.end());
  }
  check(tenantNotices == 1 && refreshed == std::set<std::string>{"keep.test", "old.test"},
      "missing tenant or claim notice on an unchanged patch");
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
  check(result.body.find(R"("revision":"2","change":{"writer":")" + std::string(GLOBAL_WRITER) + "\"") != result.body.npos &&
      result.body.find(R"("secretBytes":9007199254740993)") != result.body.npos &&
      !o.count("list " + manifestsPrefix("p")) && !o.count("list " + tenantIdsPrefix()),
      "wrong receipt or scanned unrelated state");
  auto keep = s.patch(wait, R"({"egress":{},"defaultLimits":{"cpuMs":31}})");
  check(keep.status == 200 && keep.body.find(R"("revision":"2","change":{"writer":)") != keep.body.npos, "empty network grant cleared");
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

void interruptedClaim(kj::WaitScope& wait) {
  Service s(wait);
  auto& o = s.o;
  const auto claim = key(HostnameKey{"shop.test", 1});
  const auto hint = key(HostnameKey{"shop.test", {}});
  const auto body = R"({"hostnames":["shop.test"]})";
  o.afterCreate = [&](auto name) {
    if (name == claim) o.writerAllowed = false;
  };
  auto pending = s.patch(wait, body);
  check(pending.status == 503 && o.data.contains(claim) && !o.data.contains(hint), "claim did not stop before hint");
  auto base = o.revision(2);
  auto before = o.data;
  o.writerAllowed = true;
  auto repeated = s.patch(wait, body);
  check(repeated.status == 200 && o.revision(2) == base && !o.data.contains(key(ManifestKey{"a", 3})) &&
      o.count("write " + claim) == 1 && decodeCurrentHint(o.data.at(hint)) == 1,
      "repeated claim did not repair its original hint");
  for (const auto& [name, bytes]: o.data) {
    if (!name.starts_with(changesPrefix()) || before.contains(name)) continue;
    auto notice = decodeChange(bytes);
    if (notice && notice->claimedHostnames == std::vector<std::string>{"shop.test"}) return;
  }
  throw std::runtime_error("missing repeated claim announcement");
}

void interruptedPair(kj::WaitScope& wait, bool afterHint) {
  Service s(wait);
  auto& o = s.o;
  const auto first = key(HostnameKey{"h.test", 1}), second = key(HostnameKey{"j.test", 1});
  const auto h = key(HostnameKey{"h.test", {}}), j = key(HostnameKey{"j.test", {}});
  o.afterCreate = [&](auto name) {
    if (!afterHint && name == second) o.writerAllowed = false;
  };
  o.afterPut = [&](auto name) {
    if (afterHint && name == j) o.writerAllowed = false;
  };
  auto stopped = s.patch(wait, R"({"hostnames":["h.test","j.test"]})");
  check(stopped.status == 503 && o.data.contains(first) && o.data.contains(h) &&
      o.data.contains(second) && o.data.contains(j) == afterHint, "did not stop at the second hint");
  o.writerAllowed = true;
  o.afterCreate = {};
  auto base = o.revision(2);
  auto before = o.data;
  std::set<std::string> hints;
  o.afterPut = [&](auto name) { hints.insert(name); };
  check(s.patch(wait, R"({"egress":{}})").status == 200 && o.data == before && hints.empty(),
      "omitted hostnames requested publication");

  // Hold the second notice reply. Even though both hints and both
  // immutable pairs exist, the reversed retry must still be pending.
  auto gate = kj::newPromiseAndFulfiller<void>();
  std::set<std::string> announced;
  o.afterCreate = [&](const auto& name) {
    if (!name.starts_with(changesPrefix()) || before.contains(name)) return;
    auto notice = decodeChange(o.data.at(name));
    check(notice && (notice->revisions.empty() || notice->revisions == Cursor{{"a", 2}}),
        "reversed retry announced a different revision");
    if (!notice->revisions.empty()) return;
    announced.insert(notice->claimedHostnames.begin(), notice->claimedHostnames.end());
    if (announced.size() == 2) o.publishing = &gate.promise;
  };
  auto retry = patchTenant(s.api, admin, "a", R"({"hostnames":["j.test","h.test"]})", now);
  check(!retry.poll(wait) && hints == std::set{h, j} && announced == std::set<std::string>{"h.test", "j.test"} &&
      decodeCurrentHint(o.data.at(h)) == 1 &&
      decodeCurrentHint(o.data.at(j)) == 1, "retry did not await both publications");
  gate.fulfiller->fulfill();
  check(retry.wait(wait).status == 200 && o.revision(2) == base && !o.data.contains(key(ManifestKey{"a", 3})) &&
      o.count("write " + first) == 1 && o.count("write " + second) == 1, "retry replaced an original pair");
}

void activationRace(kj::WaitScope& wait) {
  for (int activation: {0, 2, 3}) {
    Service s(wait);
    auto& o = s.o;
    VersionDefinition target;
    target.versionId = "v";
    target.compatibilityDate = "2025-01-01";
    target.mainModule = "main.js";
    target.contentHash = std::string(64, 'c');
    target.secrets.push_back("zone");
    auto code = definition("a", "policy", target);
    o.data[key(code.key)] = code.bytes;
    o.beforeCreate = [&](const auto& name) {
      if (name != key(ManifestKey{"a", 2}) && name != key(ManifestKey{"a", 3})) return;
      auto m = o.revision(name == key(ManifestKey{"a", 2}) ? 1 : 2);
      ++m.revision;
      m.writer = writer;
      m.quotas.workers += m.revision;
      if (m.revision == activation) {
        auto& w = m.workers["policy"];
        w.versions["v"] = {code.key.hash, m.revision};
        w.active = ManifestPointer{"v", code.key.hash};
      }
      o.seed(m);
    };
    auto result = s.patch(wait, R"({"outbound":{"worker":"a/policy","params":{"zone":1}}})");
    if (activation) {
      check(result.status == 409 && !o.data.contains(key(ManifestKey{"a", uint64_t(activation + 1)})) &&
          o.count("get " + key(code.key)) == 1, "ignored concurrent policy activation");
    } else {
      check(result.status == 200 && o.revision(4).quotas.workers == 82 &&
          o.revision(4).outbound->worker == "a/policy", "lost successive winners");
    }
  }
}

void publicationLimit(kj::WaitScope& wait) {
  Service s(wait);
  auto& o = s.o;
  std::string names;
  Change change;
  change.revisions["a"] = 2;
  for (size_t i = 0; i < 4096; ++i) {
    auto host = "h" + std::to_string(i) + ".test";
    if (i) names += ',';
    names += json::quote(host);
    change.claimedHostnames.push_back(host);
    if (i < 4094) continue;
    auto fields = R"("quotas":{"hostnames":4096},"hostnames":[)" + names + "]}";
    auto body = R"({"id":"b",)" + fields;
    check(body.size() < 65536, "boundary request too large");
    auto before = o.data;
    bool reachedClaims = false, reachedReservation = false;
    o.beforeCreate = [&](auto k) {
      if (k == key(TenantIdKey{"b", false})) reachedReservation = true;
      failStorage("stop before reservation or write");
    };
    o.listing = [&](auto prefix, auto, auto) -> std::optional<ObjectListingPage> {
      if (prefix == hostnamePrefix("h0.test")) {
        reachedClaims = true;
        failStorage("stop before reading all claims");
      }
      return {};
    };
    auto post = registerTenant(s.api, admin, body).wait(wait);
    auto patch = s.patch(wait, "{" + fields);
    if (i == 4094) {
      check(post.status == 503 && reachedReservation && patch.status == 503 && reachedClaims &&
          decodeChange(encodeChange(change)) == change, "4095 names do not reach publication preparation");
    } else {
      check(post.status == 422 && patch.status == 422 && !reachedReservation && !reachedClaims &&
          post.reason.starts_with("hostnames:") && patch.reason == post.reason, "accepted 4097 change items");
    }
    check(before == o.data, "boundary check touched persistent state");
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
  o.failPublication = 3;
  auto unknown = s.patch(wait, R"({"outbound":null})");
  check(unknown.status == 503 && unknown.code == "DEPLOYMENT_OUTCOME_UNKNOWN" &&
      unknown.body.find(R"("tenantId":"a","attemptedRevision":"3")") != unknown.body.npos &&
      unknown.body.find("\"change\"") == unknown.body.npos, "uncertain patch issued a receipt");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  repairPatch(wait);
  accepted(wait);
  refused(wait);
  race(wait);
  interruptedClaim(wait);
  interruptedPair(wait, false);
  interruptedPair(wait, true);
  activationRace(wait);
  publicationLimit(wait);
  policy(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
