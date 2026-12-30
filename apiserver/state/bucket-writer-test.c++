#include "bucket-writer.h"
#include "bucket-test-support.h"
#include "registration-response.h"
#include "../../node/catalog/bucket-reader.h"

#include <sstream>

template class coworkerd::control::BucketWriter<coworkerd::ObjectStore>;
template kj::Promise<coworkerd::ApiAnswer> coworkerd::control::getTenant(
    coworkerd::control::BucketWriter<coworkerd::ObjectStore>&, coworkerd::Caller, std::string,
    coworkerd::control::TenantDay);
template kj::Promise<coworkerd::ApiAnswer> coworkerd::control::registerTenant(
    coworkerd::control::BucketWriter<coworkerd::ObjectStore>&, coworkerd::Caller, std::string, uint64_t);

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;
using Writer = BucketWriter<Objects>;

const auto markerName = key(Marker::BUCKET);

void seed(Objects& o, const std::string& id) {
  o.data[markerName] = encodeBucket(o.marker);
  o.data[key(TenantIdKey{id, false})] = encodeRegistration(TenantRegistration{id, 1});
  Manifest base{};
  base.tenantId = id;
  base.status = "active";
  base.deletion = "null";
  base.writer = writer;
  base.revision = 1;
  o.seed(base);
}

Revision update(const Manifest& base) {
  Revision result{base};
  result.manifest.note = "updated";
  return result;
}

Writer::Options options(Objects& o) {
  return {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes, [&o] { return o.writerAllowed; },
      [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }};
}

void registration(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[markerName] = encodeBucket(o.marker);
  Writer api(o, o.marker, o.local, options(o));
  TenantRegistrationRequest request;
  request.identity = {"a", "East"};
  request.quotas.secretBytes = UINT64_MAX;
  request.defaultLimits.cpuMs = 73;
  request.hostnames = {"shop.test"};
  request.privateNetwork = true;
  request.outbound = TenantOutbound{"provider/inspect", "Policy"};
  failed(wait, api.create(request));
  check(o.events.empty(), "registration before admission");
  api.check().wait(wait);
  auto reserved = key(TenantIdKey{"a", false});
  o.data[reserved] = encodeRegistration(TenantRegistration{"a", 5});
  o.lostFirst = true;
  auto first = std::get<PublishedTenant>(api.create(request).wait(wait));
  auto& m = first.manifest;
  check(m == o.revision(1) && m == api.read("a").wait(wait) && m.note == "East" &&
      m.status == "active" && m.quotas == request.quotas && m.defaultLimits == request.defaultLimits &&
      m.privateNetwork && m.outbound == request.outbound && m.createdAtUnixMs == m.updatedAtUnixMs &&
      m.createdAtUnixMs && o.count("write " + key(ManifestKey{"a", 1})) == 1 &&
      decodeTenantRegistration(o.data.at(reserved))->createdUnixMs == 5, "lost initial tenant fields");
  auto pair = m.hostnames.at("shop.test");
  auto claim = key(HostnameKey{"shop.test", 1});
  check(pair.sequence == 1 && o.data.contains(claim) && first.change == ChangeKey{m.writer, 1} &&
      !o.data.contains(obsoleteHint), "missing registration position");
  auto change = decodeChange(o.data.at(key(*first.change)));
  check(change && change->revisions == Cursor{{"a", 1}} &&
      change->claimedHostnames == request.hostnames, "incomplete initial change");
  auto before = o.data;
  request.identity.note = "different";
  auto collision = std::get<CreatedTenant>(api.create(request).wait(wait));
  check(collision.tenantId == "a" && collision.result == Creation::ALREADY_EXISTS && before == o.data,
      "duplicate request altered a live tenant");
  auto next = api.publish("a", update).wait(wait);
  check(next.change == ChangeKey{m.writer, 2} && next.manifest.revision == 2, "lost initial writer position");

  TenantRegistrationRequest generated;
  generated.identity.note = "East";
  auto other = std::get<PublishedTenant>(api.create(generated).wait(wait));
  auto& id = other.manifest.tenantId;
  check(validTenantId(id) && id != "default" && id != "a" && other.manifest.note == m.note &&
      other.manifest == api.read(id).wait(wait) && other.change == ChangeKey{m.writer, 3} &&
      o.data.contains(key(TenantIdKey{id, false})), "generated id not bound to registration");
  auto otherChange = decodeChange(o.data.at(key(*other.change)));
  check(otherChange && otherChange->revisions == Cursor{{id, 1}} && otherChange->claimedHostnames.empty(),
      "returned a previous creation");
}

void registrationRace(kj::WaitScope& wait) {
  for (int fault: {0, 1, 2, 3, 4}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    o.data[markerName] = encodeBucket(o.marker);
    Writer api(o, o.marker, o.local, options(o));
    api.check().wait(wait);
    TenantRegistrationRequest request;
    request.identity = {"a", "mine"};
    const auto first = key(ManifestKey{"a", 1});
    if (fault == 0) {
      o.beforeCreate = [&](auto k) {
        if (k != first) return;
        seed(o, "a");
        auto winner = o.revision(1);
        winner.hostnames["pending.test"] = {freshClaimNumber(), 1};
        o.seed(winner);
      };
      auto result = std::get<CreatedTenant>(api.create(request).wait(wait));
      check(result.result == Creation::ALREADY_EXISTS && !o.revision(1).note &&
          !o.data.contains(key(ManifestKey{"a", 2})) && !o.data.contains(obsoleteHint) &&
          !o.data.contains(key(HostnameKey{"pending.test", 1})), "repaired or edited a competing create");
    } else if (fault == 1) {
      o.data[dead] = encodeDeletion(TenantDeletion{"a", 10});
      auto result = std::get<CreatedTenant>(api.create(request).wait(wait));
      check(result.result == Creation::DELETED && !o.data.contains(first), "revived deleted id");
    } else if (fault == 2) {
      o.afterCreate = [&](auto name) { if (name == key(ManifestKey{"a", 1})) o.writerAllowed = false; };
      auto error = failed(wait, api.create(request));
      auto attempted = tenantWriteAttempt(error);
      auto writer = o.revision(1).writer;
      check(isWriteOutcomeUnknown(error) && attempted && attempted->tenantId == "a" &&
          attempted->revision == 1 && !o.data.contains(key(ChangeKey{writer, 1})), "lost initial attempt identity");
      o.writerAllowed = true;
      o.afterPut = {};
      auto next = api.publish("a", update).wait(wait);
      check(next.change && next.change->writer != writer && next.change->sequence == 1,
          "reused interrupted registration stream");
    } else if (fault == 3) {
      o.data[markerName] = encodeBucket(newBucket(integration::FORMAT));
      failed(wait, api.create(request));
      check(api.isStopped() && !o.data.contains(key(TenantIdKey{"a", false})), "resumed after bucket switch");
    } else {
      auto gate = kj::newPromiseAndFulfiller<void>();
      o.publishing = &gate.promise;
      auto pending = api.create(request);
      check(!pending.poll(wait) && !o.publishing && !o.data.contains(obsoleteHint), "early registration receipt");
      auto original = o.revision(1);
      auto later = api.publish("a", update).wait(wait);
      gate.fulfiller->fulfill();
      auto result = std::get<PublishedTenant>(pending.wait(wait));
      check(result.manifest == original && result.change == ChangeKey{original.writer, 1} &&
          later.change && later.change->writer != original.writer && later.manifest.revision == 2,
          "registration returned a later edit");
    }
  }
}

void refusedRegistration(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[markerName] = encodeBucket(o.marker);
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  auto before = o.data;
  TenantRegistrationRequest request;
  request.identity.id = "default";
  check(std::get<CreatedTenant>(api.create(request).wait(wait)).result == Creation::INVALID_ID,
      "created system tenant");
  request.identity.id = "a";
  for (auto hosts: std::vector<std::vector<std::string>>{
      {"bad host"}, {"entry.test"}, {"shop.test", "shop.test"}, {"one.test", "two.test"}}) {
    request.hostnames = hosts;
    request.quotas.hostnames = hosts.front() == "one.test" ? 1 : 2;
    failed(wait, api.create(request));
    check(before == o.data, "invalid hostname or quota reserved a tenant");
  }
}

void defaultRoute(kj::WaitScope& wait) {
  Rig r;
  auto& o = r.o;
  auto config = options(o);
  for (auto host: {"", "*.test", "bad host"}) {
    config.defaultHost = host;
    check(kj::runCatchingExceptions([&] { Writer invalid(o, o.marker, o.local, config); }) != kj::none &&
        kj::runCatchingExceptions([&] { BucketClaims invalid(r.storage, host); }) != kj::none,
        "noncanonical default host");
  }
  config.defaultHost = "*";
  BucketClaims claims(r.storage, config.defaultHost);
  check(claims.isDefaultHostname("*") && !claims.isDefaultHostname("entry.test") &&
      !resolveHostname(claims, "*").wait(wait) && o.events.empty(), "sentinel entered claim resolution");

  o.data[markerName] = encodeBucket(o.marker);
  Writer api(o, o.marker, o.local, config);
  api.check().wait(wait);
  TenantRegistrationRequest request;
  request.identity.id = "a";
  request.hostnames = {"*"};
  auto before = o.data;
  failed(wait, api.create(request));
  check(before == o.data && api.defaultHostname() == "*", "reserved the default route");
  request.hostnames = {"entry.test"};
  auto result = std::get<PublishedTenant>(api.create(request).wait(wait));
  check(result.manifest.hostnames.contains("entry.test") && o.data.contains(key(HostnameKey{"entry.test", 1})),
      "reserved a concrete DNS name for the default route");
}

void policy(kj::WaitScope& wait) {
  for (int fault: {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    seed(o, "provider");
    auto manifest = key(ManifestKey{"provider", 1});
    auto provider = decodeManifest(o.data.at(manifest), "provider", 1);
    auto add = [&](std::string version, bool collision) {
      VersionDefinition target;
      target.versionId = fault == 8 ? "different" : version;
      target.compatibilityDate = "2025-01-01";
      target.mainModule = "main.js";
      target.contentHash = std::string(64, 'b');
      if (collision) target.secrets.push_back("zone");
      auto code = definition("provider", fault == 4 ? "other" : "inspect", target);
      auto& w = provider.workers["inspect"];
      w.versions[version] = {code.key.hash, provider.revision};
      w.active = ManifestPointer{version, code.key.hash};
      o.seed(provider);
      auto name = key(code.key);
      o.data[name] = code.bytes;
      return name;
    };
    auto first = add("one", fault == 1 || fault == 5);
    if (fault == 2) o.data.erase(first);
    if (fault == 3) o.data.at(first).push_back(' ');
    unsigned rotations = 0;
    auto watched = first;
    if (fault == 5 || fault == 6 || fault == 7 || fault == 9) {
      o.beforeRead = [&](auto name) {
        if (name != watched) return;
        ++provider.revision;
        if (fault == 9) {
          provider.workers.at("inspect").active.reset();
          o.data.erase(watched);
          o.seed(provider);
        } else if (fault == 7) {
          check(++rotations <= 8, "unbounded provider retries");
          watched = add("v" + std::to_string(rotations), false);
        } else {
          add("two", fault == 6);
        }
      };
    }
    Writer api(o, o.marker, o.local, options(o));
    api.check().wait(wait);
    TenantRegistrationRequest request;
    request.identity.id = "a";
    request.outbound = TenantOutbound{"provider/inspect", "Policy", R"({"zone":1})"};
    if (fault == 0 || fault == 5 || fault == 9) {
      auto done = std::get<PublishedTenant>(api.create(request).wait(wait));
      check(done.change && done.manifest.outbound == request.outbound && o.count("get " + first) == 1,
          "failed to use the selected policy");
    } else {
      auto error = failed(wait, api.create(request));
      check(!o.data.contains(key(TenantIdKey{"a", false})) &&
          (fault == 1 || fault == 6 || fault == 7 ? isWriteConflict(error) : isStorageFailure(error)) &&
          (fault != 7 || rotations == 8),
          "reserved before validating the current policy");
    }
  }
}

void startTime(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[markerName] = encodeBucket(o.marker);
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  uint64_t clock = 1000;
  o.beforeRead = [&](const auto& name) {
    if (name == key(TenantIdKey{"p", false})) clock = 6000;
  };
  auto answer = registerTenant(api, Caller{true}, R"({"id":"a","outbound":{"worker":"p/policy"}})", clock).wait(wait);
  check(answer.status == 200 && clock == 6000 &&
      decodeTenantRegistration(o.data.at(key(TenantIdKey{"a", false})))->createdUnixMs == 1000 &&
      o.revision(1).createdAtUnixMs == 1000, "reservation used time after policy read");
}

void post(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  o.data[markerName] = encodeBucket(o.marker);
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  auto before = o.events;
  auto create = [&](std::string body) {
    return registerTenant(api, Caller{true}, std::move(body)).wait(wait);
  };
  auto forbidden = registerTenant(api, Caller{false, "a", "key"}, "{").wait(wait);
  check(forbidden.status == 403 && forbidden.code == "FORBIDDEN", "parsed before checking administrator");
  for (auto body: {R"([])", R"({"id":"a","name":"b"})", R"({"name":"default"})",
      R"({"note":"east","note":"west"})", R"({"note":"east","unknown":true})",
      R"({"hostnames":["bad host"]})", R"({"hostnames":["one.test","one.test"]})",
      R"({"hostnames":["entry.test"]})", R"({"hostnames":["one.test\u0000two"]})",
      R"({"hostnames":[0]})", R"({"hostnames":false})", R"({"egress":{"privateNetwork":"no"}})",
      R"({"quotas":{},"quotas":{}})", R"({"quotas":{"workers":18446744073709551616}})",
      R"({"note":"},","quotas":{"secrets":29.999999999999999}})"}) {
    auto result = create(body);
    check(result.status == 400 && result.code == "INVALID_REQUEST", "accepted malformed tenant POST");
  }
  for (auto body: {R"({"quotas":{"hostnames":1},"hostnames":["one.test","two.test"]})",
      R"({"defaultLimits":{"cpuMs":90},"quotas":{"maxWorkerCpuMs":80}})",
      R"({"defaultLimits":{"memoryMiB":90},"quotas":{"maxWorkerMemoryMiB":80}})"}) {
    auto result = create(body);
    check(result.status == 422 && result.code == "QUOTA_EXCEEDED", "missed tenant POST quota");
  }
  check(o.events == before, "refusal touched the bucket");
  auto body = R"({"name":"a","id":"a","note":"a\",}:[{","hostnames":["post.test"],
      "outbound":{"worker":"p/policy","params":{"quotas":{"workers":4}}},
      "qu\u006ftas":{"workers":9007199254740993,"secretBytes":18446744073709551615},
      "defaultLimits":{"cpuMs":10},"egress":{"privateNetwork":true}})";
  auto answer = create(body);
  check(answer.status == 200, "valid tenant POST failed");
  auto m = o.revision(1);
  check(m.privateNetwork && m.outbound && m.outbound->worker == "p/policy" &&
      m.note == "a\",}:[{" && m.defaultLimits.cpuMs == 10 && m.hostnames.contains("post.test") &&
      m.quotas.workers == 9007199254740993ull && m.quotas.secretBytes == UINT64_MAX,
      "changed exact tenant POST fields");
  auto record = tenantApiJson(m, InventoryAdmin{});
  record.pop_back();
  check(answer.body == R"({"tenant":)" + record + R"(,"deletion":null},"revision":"1","change":{"writer":")" +
      m.writer + R"(","sequence":"1"}})", "wrong administrator registration reply");
  check(create(body).status == 409, "repeated POST adopted the live tenant");
  o.data[dead] = encodeDeletion(TenantDeletion{"a", 10});
  auto gone = create(body);
  check(gone.status == 409 && gone.reason.find("deleted") != std::string::npos, "reused a deleted tenant id");
}

void refusedPost(kj::WaitScope& wait) {
  for (bool tooLarge: {false, true}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    o.data[markerName] = encodeBucket(o.marker);
    auto config = options(o);
    if (tooLarge) config.limits.encodedBytes = 1;
    Writer api(o, o.marker, o.local, std::move(config));
    api.check().wait(wait);
    o.writerAllowed = tooLarge;
    auto result = registerTenant(api, Caller{true}, R"({"id":"a"})").wait(wait);
    check(result.status == (tooLarge ? 413 : 503) &&
        result.code == (tooLarge ? "MANIFEST_TOO_LARGE" : "STORAGE_UNAVAILABLE") &&
        result.body.empty() && !o.data.contains(key(ManifestKey{"a", 1})),
        "misclassified failure before first revision");
  }
}

void competingPost(kj::WaitScope& wait) {
  for (bool existing: {false, true}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    seed(o, "other");
    Writer api(o, o.marker, o.local, options(o));
    api.check().wait(wait);
    const auto host = key(HostnameKey{"shop.test", 1});
    const auto first = key(ManifestKey{"a", 1});
    auto win = [&] {
      const auto name = key(ManifestKey{"other", 1});
      auto owner = decodeManifest(o.data.at(name), "other", 1);
      owner.hostnames["shop.test"] = {"winner", 1};
      o.seed(owner);
      o.data[host] = encodeClaim({"shop.test", "other", "winner", 1});
    };
    if (existing) win();
    else o.afterCreate = [&](auto k) { if (k == first) win(); };
    auto answer = registerTenant(api, Caller{true}, R"({"id":"a","hostnames":["shop.test"]})").wait(wait);
    check(answer.status == 409 && answer.code == "CONFLICT" && answer.body.empty() &&
        o.data.contains(first) != existing && o.data.at(host) == encodeClaim({"shop.test", "other", "winner", 1}),
        existing ? "misclassified existing hostname" : "misclassified competing hostname");
    if (!existing) check(o.revision(2).hostnames.empty(), "losing claim still listed");
  }
}

void lostPost(kj::WaitScope& wait) {
  for (bool reserved: {false, true}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    o.data[markerName] = encodeBucket(o.marker);
    Writer api(o, o.marker, o.local, options(o));
    api.check().wait(wait);
    std::string id;
    unsigned registrations = 0;
    o.afterCreate = [&](const auto& k) {
      if (k.starts_with(tenantIdsPrefix())) {
        id = std::get<TenantIdKey>(*parseKey(k)).tenantId;
        ++registrations;
        if (reserved) return;
      } else if (!k.starts_with(changesPrefix())) return;
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost POST"));
      markWriteOutcomeUnknown(error);
      kj::throwFatalException(kj::mv(error));
    };
    o.beforeRead = [](auto k) { if (k.starts_with(changesPrefix())) failStorage("read unavailable"); };
    auto answer = registerTenant(api, Caller{true}, "{}").wait(wait);
    check(registrations == 1 && !id.empty() && answer.status == 503 && answer.code == "DEPLOYMENT_OUTCOME_UNKNOWN" &&
        answer.body.find(R"("tenantId":")" + id + "\"") != std::string::npos &&
        (answer.body.find(R"("attemptedRevision":"1")") != std::string::npos) == reserved &&
        answer.body.find("\"change\"") == std::string::npos &&
        o.data.contains(key(ManifestKey{id, 1})) == reserved, "ambiguous POST returned a receipt or lost its id");
  }
}

void summary(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  seed(o, "aa");
  auto view = o.revision(1);
  view.note = "East";
  view.privateNetwork = true;
  view.outbound = TenantOutbound{"provider/inspect", "Policy", R"({"zone":"private"})"};
  view.workers["one"].versions["v1"] = {std::string(64, 'c'), 1};
  view.workers["one"].versions["v2"] = {std::string(64, 'd'), 1};
  view.workers["one"].versions["v3"] = {std::string(64, 'e'), 1};
  view.workers["two"].secrets["NAME"] = {std::string(12, 'a'),
      {json::base64(std::string(12, 'n')), json::base64(std::string(16, 't')), 1}};
  view.workers["empty"] = {};
  o.seed(view);
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  o.events.clear();
  Caller admin{true}, tenant{false, "a", "key"};
  unsigned calls = 0;
  auto usage = [&](std::string id) -> kj::Promise<ApiAnswer> {
    check(id == "a", "foreign usage lookup");
    if (++calls == 1) co_return ApiAnswer::ok(R"({"bytes":9007199254740993})");
    if (calls == 2) failStorage("usage offline");
    api.stop();
    co_return ApiAnswer::ok("{}");
  };
  check(getTenant(api, tenant, "aa", usage).wait(wait).status == 403 &&
      getTenant(api, {false, "default", "key"}, "default", usage).wait(wait).status == 403 &&
      getTenant(api, admin, "bad/id", usage).wait(wait).status == 400 && o.events.empty(),
      "tenant lookup before scope check");
  auto own = getTenant(api, tenant, "a", usage).wait(wait);
  check(own.status == 200 && own.body.find(R"("outbound":{"attached":true})") != std::string::npos &&
      own.body.find("provider/inspect") == std::string::npos && own.body.find("zone") == std::string::npos &&
      own.body.find(R"("privateNetwork":true)") != std::string::npos &&
      own.body.find(R"("counts":{"workers":3,"versions":3,"secrets":1})") != std::string::npos &&
      own.body.ends_with(R"("usageLast24h":{"bytes":9007199254740993}})"), "wrong scoped summary");
  auto ownAdmin = getTenant(api, admin, "a", usage).wait(wait);
  check(ownAdmin.status == 200 && ownAdmin.body.find("provider/inspect") != std::string::npos &&
      ownAdmin.body.ends_with(R"("usageLast24h":null})") && calls == 2 &&
      !o.count("list " + tenantIdsPrefix()) && !o.count("list " + manifestsPrefix("aa")),
      "administrator projection or accounting outage");
  o.data[dead] = encodeDeletion(TenantDeletion{"a", 1});
  check(getTenant(api, admin, "a", usage).wait(wait).status == 404 && calls == 2, "served marked tenant");
  o.data.erase(dead);
  auto config = options(o);
  config.readBudget = o.data.at(key(ManifestKey{"a", 1})).size() - 1;
  config.limits.encodedBytes = config.readBudget;
  Writer small(o, o.marker, o.local, std::move(config));
  small.check().wait(wait);
  auto large = getTenant(small, admin, "a", usage).wait(wait);
  check(large.status == 503 && large.reason.find("read budget") != std::string::npos && calls == 2,
      "oversized tenant hidden as absent");
  o.beforeRead = [&](auto k) { if (k == dead) failStorage("mark unavailable"); };
  auto offline = getTenant(api, admin, "a", usage).wait(wait);
  check(offline.status == 503 && offline.body.empty() && calls == 2, "failed mark read answered as missing");
  o.beforeRead = {};
  auto stopped = getTenant(api, admin, "a", usage).wait(wait);
  check(stopped.status == 503 && stopped.body.empty() && calls == 3, "summary survived control shutdown");
}

void sequence(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  seed(o, "aa");
  Writer api(o, o.marker, o.local, options(o));
  failed(wait, api.read("a"));
  failed(wait, api.publish("a", update));
  check(o.events.empty(), "used bucket before admission");
  api.check().wait(wait);
  check(api.read("a").wait(wait)->revision == 1 && !api.read("absent").wait(wait),
      "wrong initial tenant");
  o.events.clear();
  auto first = api.publish("a", update).wait(wait);
  check(first.change && first.change->sequence == 1 && first.change->writer == first.manifest.writer &&
      first.manifest == o.revision(2) && first.manifest.note == "updated" &&
      !o.data.contains(obsoleteHint), "wrong revision or position");
  auto second = api.publish("aa", update).wait(wait);
  check(second.change == ChangeKey{first.change->writer, 2} && second.manifest.tenantId == "aa" &&
      second.manifest.revision == 2 && !o.count("list " + changesPrefix()) && o.changes.empty(),
      "failed to reuse serial publisher or listed changes on request");
  // Read back from a separate node-side store with no publisher state.
  BucketChanges<Objects> source(o);
  PagedChangeStore changes(source, 1000);
  auto batch = advance(changes, {}, 8).wait(wait);
  check(batch.entryKeys == std::vector<ChangeKey>{*first.change, *second.change} &&
      batch.entries.size() == 2 && batch.entries[0].revisions == Cursor{{"a", 2}} &&
      batch.entries[1].revisions == Cursor{{"aa", 2}}, "reader missed the publication");
  check(api.read("aa").wait(wait) == second.manifest, "reader returned a different tenant");
  Writer restarted(o, o.marker, o.local, options(o));
  restarted.check().wait(wait);
  auto next = restarted.publish("a", update).wait(wait);
  check(next.change && next.change->sequence == 1 && next.change->writer != first.change->writer &&
      next.manifest.revision == 3, "restarted writer reused a position");
}

void claim(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  auto result = api.publish("a", [](const Manifest& base) {
    auto edit = update(base);
    auto number = freshClaimNumber();
    edit.manifest.hostnames["shop.test"] = {number, 0};
    edit.claims.push_back({"shop.test", "a", number, 0});
    return edit;
  }).wait(wait);
  check(result.change && o.data.contains(key(HostnameKey{"shop.test", 1})), "claim did not commit");
  auto full = decodeChange(o.data.at(key(*result.change)));
  check(full && full->revisions == Cursor{{"a", 2}} &&
      full->claimedHostnames == std::vector<std::string>{"shop.test"}, "receipt named only the claim");
  unsigned notices = 0;
  for (const auto& [name, bytes]: o.data) {
    if (!name.starts_with(changesPrefix()) || name == key(*result.change)) continue;
    auto notice = decodeChange(bytes);
    check(notice && notice->revisions.empty() && notice->claimedHostnames == full->claimedHostnames &&
        std::get<ChangeKey>(*parseKey(name)).writer != result.change->writer, "unbound claim publisher");
    ++notices;
  }
  check(notices == 1, "missing independent first-claim invalidation");
}

void overlap(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  seed(o, "b");
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  auto gate = kj::newPromiseAndFulfiller<void>();
  o.publishing = &gate.promise;
  auto head = api.publish("a", update);
  check(!head.poll(wait) && !o.publishing && !o.data.contains(obsoleteHint), "early deployment receipt");
  auto other = api.publish("b", update);
  check(other.poll(wait), "blocked unrelated tenant");
  auto b = other.wait(wait);
  gate.fulfiller->fulfill();
  auto a = head.wait(wait);
  check(a.change && b.change && a.change->writer != b.change->writer &&
      a.change->sequence == 1 && b.change->sequence == 1, "overlapping publications shared a stream");

  auto lost = kj::newPromiseAndFulfiller<void>();
  o.publishing = &lost.promise;
  {
    auto abandoned = api.publish("a", update);
    check(!abandoned.poll(wait) && !o.publishing, "missing cancellation barrier");
  }
  auto cancelled = o.revision(3).writer;
  auto next = api.publish("a", update).wait(wait);
  check(next.change && next.change->writer != cancelled && next.manifest.revision == 4 &&
      o.count("write " + key(ChangeKey{cancelled, 2})) == 1, "resumed cancelled publication");
}

void boundedWriters(kj::WaitScope& wait) {
  for (bool cancel: {false, true}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    kj::TimerImpl clock{kj::origin<kj::TimePoint>()};
    auto config = options(o);
    config.timer = &clock;
    Writer api(o, o.marker, o.local, std::move(config));
    std::ostringstream log;
    auto sink = std::cerr.rdbuf(log.rdbuf());
    KJ_DEFER(std::cerr.rdbuf(sink));
    auto id = [](size_t i) { return "tenant" + std::to_string(i); };
    constexpr auto limit = Writer::MAX_STREAMS;
    for (size_t i = 0; i <= limit; ++i) seed(o, id(i));
    api.check().wait(wait);
    std::vector<kj::Own<kj::PromiseFulfiller<void>>> gates;
    std::vector<kj::Promise<PublishedTenant>> operations;
    for (size_t i = 0; i < limit; ++i) {
      auto gate = kj::newPromiseAndFulfiller<void>();
      o.publishing = &gate.promise;
      operations.push_back(api.publish(id(i), update));
      check(!operations.back().poll(wait) && !o.publishing, "publication did not reach its own slot");
      gates.push_back(kj::mv(gate.fulfiller));
    }
    auto before = o.events;
    {
      auto abandoned = api.publish(id(limit), update);
      check(!abandoned.poll(wait), "extra publication bypassed the bound");
    }
    auto next = api.publish(id(limit), update);
    check(!next.poll(wait) && o.events == before, "queued request touched the store");
    clock.advanceTo(clock.now() + 9999 * kj::MILLISECONDS);
    check(!next.poll(wait) && log.str().empty(), "early stream warning");
    clock.advanceTo(clock.now() + kj::MILLISECONDS);
    check(!next.poll(wait) && log.str() ==
        R"([control] {"event":"write-stream-wait","afterMs":10000,"operation":"write","busy":8,"removals":0})" "\n",
        "missing or unsafe stream warning");
    auto once = log.str();
    clock.advanceTo(clock.now() + 20 * kj::SECONDS);
    check(!next.poll(wait) && log.str() == once, "repeated stream warning");
    auto previous = decodeManifest(o.data.at(key(ManifestKey{id(limit - 1), 2})), id(limit - 1), 2).writer;
    if (cancel) {
      operations.pop_back();
    } else {
      gates.back()->fulfill();
      operations.back().wait(wait);
      operations.pop_back();
    }
    auto result = next.wait(wait);
    check(result.change && (cancel ? result.change->writer != previous && result.change->sequence == 1
        : *result.change == ChangeKey{previous, 2}), "reused an uncertain id or wasted a settled one");
    auto last = kj::newPromiseAndFulfiller<void>();
    o.publishing = &last.promise;
    auto held = api.publish(id(limit), update);
    check(!held.poll(wait) && !o.publishing, "missing final barrier");
    auto waiting = api.publish(id(limit), update);
    check(!waiting.poll(wait), "waiter got an occupied slot");
    api.stop();
    failed(wait, kj::mv(waiting));
    clock.advanceTo(clock.now() + 11 * kj::SECONDS);
    check(!held.poll(wait) && log.str() == once, "stopped waiter logged");
  }
}

void pruneChanges(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  auto live = *api.publish("a", update).wait(wait).change;
  auto old = key(ChangeKey{writer, 1});
  auto young = key(ChangeKey{writer, 2});
  auto tail = key(ChangeKey{writer, 3});
  auto retired = key(ChangeKey{notices, 1});
  for (auto name: {old, young, tail, retired}) o.data[name] = o.data.at(key(live));
  auto committed = pendingPrefix() + key(ManifestKey{"a", 2});
  auto unresolved = pendingPrefix() + key(ManifestKey{"a", 3});
  check(!o.data.contains(committed), "confirmed intent left behind");
  o.data[committed] = o.data[unresolved] = "1";
  o.listing = [&](std::string p, uint32_t, std::string) -> std::optional<ObjectListingPage> {
    if (p != changesPrefix() && p != pendingPrefix()) return std::nullopt;
    ObjectListingPage page;
    page.dateUnixMs = 3601000;
    for (const auto& [k, value]: o.data) if (k.starts_with(p)) {
      uint64_t modified = k == young ? 1001 : k == key(live) ? 0 : 1000;
      page.objects.push_back({k, modified});
    }
    return page;
  };
  o.writerAllowed = false;
  failed(wait, api.pruneChanges());
  check(o.data.contains(old) && o.data.contains(retired), "inactive writer pruned changes");
  o.writerAllowed = true;
  const auto first = key(ManifestKey{"a", 1});
  const auto malformed = pendingPrefix() + "broken";
  o.data[malformed] = o.data[pendingPrefix() + first] = "1";
  o.beforeHead = [&](const auto& name) {
    if (name == first) failStorage("unreadable first fact");
  };
  check(isStorageFailure(failed(wait, api.pruneChanges())) && o.data.contains(pendingPrefix() + first),
      "lost a failed fact or hid its read failure");
  check(!o.data.contains(committed) && o.data.contains(unresolved), "removed an unsettled intent");
  check(o.data.erase(malformed) == 1, "discarded an unknown intent");
  size_t repairs = 0;
  for (const auto& [k, v]: o.data) {
    if (!k.starts_with(changesPrefix()) || pendingChange(k) || k == young || k == tail || k == key(live)) continue;
    auto repair = decodeChange(v);
    check(repair && repair->revisions == Cursor{{"a", 2}}, "incorrect recovery notice");
    ++repairs;
  }
  check(repairs == 1, "confirmed fact did not receive one recovery notice");
  check(!o.data.contains(old) && !o.data.contains(retired) && o.data.contains(young) &&
      o.data.contains(tail) && o.data.contains(key(live)), "wrong expired change prefix");
  o.beforeHead = {};
  api.pruneChanges().wait(wait);
  check(!o.data.contains(pendingPrefix() + first) && o.data.contains(unresolved),
      "failed fact was not retried independently");

  // An empty, non-terminal page cannot establish absence of a successor.
  o.listing = [&](std::string prefix, uint32_t, std::string token) -> std::optional<ObjectListingPage> {
    check(prefix == manifestsPrefix("gone"), "unexpected successor listing");
    ObjectListingPage page;
    if (token.empty()) page.nextToken = "next";
    else page.objects.push_back({key(ManifestKey{"gone", 4})});
    return page;
  };
  check(confirmedChange(o, key(ManifestKey{"gone", 2})).wait(wait), "missed successor after empty page");
}

void fencing(kj::WaitScope& wait) {
  for (int fault: {0, 1, 2, 3, 4}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    seed(o, "a");
    Writer api(o, o.marker, o.local, options(o));
    api.check().wait(wait);
    o.afterCreate = [&](auto k) {
      if (k != key(ManifestKey{"a", 2})) return;
      if (fault == 0) o.writerAllowed = false;
      if (fault == 1) o.data[markerName] = encodeBucket(newBucket(integration::FORMAT));
      if (fault == 2) api.stop();
      if (fault >= 3) {
        Feature feature{"extra", fault == 3 ? Feature::MAY_IGNORE : Feature::MUST_UNDERSTAND, integration::FORMAT};
        o.data[key(FeatureKey{feature.name})] = encodeFeature(feature);
      }
    };
    failed(wait, api.publish("a", update));
    auto head = o.revision(2);
    check(!o.data.contains(key(ChangeKey{head.writer, 1})) && !o.data.contains(obsoleteHint),
        "notice escaped the final writer check");
    if (fault == 1 || fault == 2 || fault == 4) {
      check(api.isStopped(), "writer accepted a terminal mismatch");
      failed(wait, api.check());
      o.data[markerName] = encodeBucket(o.marker);
      failed(wait, api.check());
      failed(wait, api.read("a"));
    } else {
      check(!api.isStopped(), "transient write refusal stopped reads");
      api.check().wait(wait);
      check(api.read("a").wait(wait) == head, "read required rewrite authority");
      failed(wait, api.publish("a", update));
    }
    check(!o.data.contains(key(ManifestKey{"a", 3})), "replayed a fenced revision");
  }
}

void interruptions(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "a");
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  o.afterCreate = [&](auto name) {
    if (!name.starts_with(changesPrefix())) return;
    auto e = storageFailure(kj::Exception::Type::FAILED, kj::str("lost notice"));
    markWriteOutcomeUnknown(e);
    kj::throwFatalException(kj::mv(e));
  };
  auto done = api.publish("a", update).wait(wait);
  check(done.change && o.count("write " + key(*done.change)) == 1 && o.count("get " + key(*done.change)) == 1,
      "lost reply did not use exact notice");
  o.beforeRead = [&](auto name) {
    if (name.starts_with(changesPrefix())) failStorage("cannot read back");
  };
  failed(wait, api.publish("a", update));
  o.afterCreate = o.beforeRead = {};
  auto next = api.publish("a", update).wait(wait);
  check(next.change && next.change->writer != done.change->writer && next.manifest.revision == 4 &&
      o.count("write " + key(ChangeKey{done.change->writer, 2})) == 1, "recycled an uncertain stream");
  o.beforeRead = [&](auto name) { if (name == dead) api.stop(); };
  failed(wait, api.read("a"));
}

void recheck(kj::WaitScope& wait) {
  for (int fault: {0, 1, 2}) {
    Objects o(MemberFeatures::CONTROL_PLANE);
    seed(o, "a");
    Writer api(o, o.marker, o.local, options(o));
    api.check().wait(wait);
    if (fault == 0) o.data[markerName] = "{";
    if (fault == 1) o.data[markerName] = encodeBucket(newBucket(integration::FORMAT));
    if (fault == 2) o.beforeRead = [&](auto k) { if (k == markerName) failStorage("offline"); };
    if (fault == 1) {
      auto reads = o.count("get " + dead);
      failed(wait, api.read("a"));
      check(o.count("get " + dead) == reads, "read tenant in different cluster");
    } else {
      failed(wait, api.check());
    }
    o.data[markerName] = encodeBucket(o.marker);
    o.beforeRead = {};
    if (fault == 2) {
      api.check().wait(wait);
      check(api.read("a").wait(wait)->revision == 1, "transport error stopped the writer");
    } else {
      failed(wait, api.check());
      failed(wait, api.publish("a", update));
      check(!o.data.contains(key(ManifestKey{"a", 2})), "resumed an incompatible writer");
    }
  }
}

void systemSetup(kj::WaitScope& wait) {
  struct Reservation final: integration::SetupExclusion<Objects> {
    explicit Reservation(Objects& owner): owner(owner) {}
    Objects& owner;
    bool heldFor(const Objects& target) const override { return &owner == &target; }
  };
  const auto id = key(TenantIdKey{"default", false});
  const auto first = key(ManifestKey{"default", 1});
  const std::string hint = "tenants/default/current";
  for (const std::string mode: {"fresh", "resume", "lost", "absent", "unreadable", "api", "marker",
      "fence", "taken", "marked", "registration-refused", "manifest-refused", "confirmed", "interrupt", "postcheck"}) {
    Objects o(MemberFeatures::TOOL);
    Reservation reserved(o);
    integration::SetupStore<Objects> setup(o, reserved);
    check(!integration::setup(setup, o.local).wait(wait) && o.data.size() == 1 && o.data.contains(markerName),
        "setup must write only the marker");
    auto member = o.local;
    if (mode == "api") member.role = MemberFeatures::CONTROL_PLANE;
    Writer init(o, o.marker, member, options(o));
    init.check().wait(wait);
    // A resumed setup already has its reservation. Refusing revision one
    // must leave that reservation and the bucket marker untouched.
    if (mode == "resume" || mode == "manifest-refused")
      o.data[id] = encodeRegistration(TenantRegistration{"default", 37});
    if (mode == "marked") o.data[key(TenantIdKey{"default", true})] =
        encodeDeletion(TenantDeletion{"default", 50});
    if (mode == "marker") o.data[markerName] = encodeBucket(newBucket(integration::FORMAT));
    o.afterCreate = [&](auto k) {
      if (k == id) {
        if (mode == "fence") o.writerAllowed = false;
        if (mode == "absent") o.data.erase(k);
        if (mode == "unreadable") o.beforeRead = [](auto) { failStorage("cannot inspect reservation"); };
        if (mode == "lost" || mode == "absent" || mode == "unreadable") {
          auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("reservation failed"));
          markWriteOutcomeUnknown(error);
          kj::throwFatalException(kj::mv(error));
        }
      }
      if (k == first && (mode == "confirmed" || mode == "interrupt")) {
        if (mode == "interrupt") o.beforeRead = [](auto) { failStorage("interrupted confirmation"); };
        auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost after first manifest"));
        markWriteOutcomeUnknown(error);
        kj::throwFatalException(kj::mv(error));
      }
      if (k.starts_with(changesPrefix()) && mode == "postcheck")
        o.data[markerName] = encodeBucket(newBucket(integration::FORMAT));
    };
    const auto before = o.data;
    o.beforeCreate = [&](auto k) {
      if (mode == "taken" && k == first) seed(o, "default");
      if ((mode == "registration-refused" && k == id) || (mode == "manifest-refused" && k == first))
        failStorage("create refused");
    };
    if (mode == "fresh" || mode == "resume" || mode == "lost" || mode == "confirmed") {
      init.initializeSystemTenant().wait(wait);
      auto head = catalog::BucketReader<Objects>(o, ManifestLimits{}.encodedBytes).read("default").wait(wait);
      auto registration = decodeTenantRegistration(o.data.at(id));
      check(head && registration && head->revision == 1 && head->status == "active" &&
          head->createdAtUnixMs == registration->createdUnixMs && head->updatedAtUnixMs &&
          head->deletion == "null" && head->workers.empty() && head->hostnames.empty() &&
          !head->outbound && !head->privateNetwork && head->databases.empty(), "invalid system tenant");
      auto notice = key(ChangeKey{head->writer, 1});
      auto published = decodeChange(o.data.at(notice));
      check(o.data.size() == 4 && o.data.contains(first) && !o.data.contains(hint) &&
          published && published->revisions == Cursor{{"default", 1}}, "missing system publication");
      check(o.count("write " + id) == (mode == "resume" ? 0 : 1) && o.count("write " + first) == 1,
          "repeated reservation or first manifest");
      auto edit = init.publish("default", update).wait(wait);
      auto saved = o.data;
      Writer restart(o, o.marker, member, options(o));
      restart.check().wait(wait);
      restart.initializeSystemTenant().wait(wait);
      check(o.data == saved && edit.manifest.note == "updated" && o.count("write " + id) <= 1,
          "setup changed a deployed system tenant");
      continue;
    }
    auto failure = kj::runCatchingExceptions([&] { init.initializeSystemTenant().wait(wait); });
    KJ_REQUIRE(failure != kj::none, "expected system setup failure", mode.c_str());
    auto& error = KJ_REQUIRE_NONNULL(failure);
    if (mode == "registration-refused" || mode == "manifest-refused") {
      check(isStorageFailure(error) && !isWriteOutcomeUnknown(error) && !tenantWriteAttempt(error),
          "known setup refusal became an uncertain write");
      auto expected = before;
      if (mode == "manifest-refused") expected[pendingPrefix() + first] = "1";
      check(o.data == expected && o.count("write " + id) == (mode == "registration-refused") &&
          o.count("write " + first) == (mode == "manifest-refused"), "refused setup wrote or retried");
    }
    if (mode == "interrupt") {
      auto attempt = tenantWriteAttempt(error);
      check(attempt && attempt->tenantId == "default" && attempt->revision == 1 && isWriteOutcomeUnknown(error),
          "lost first revision identity");
    }
    if (mode == "absent" || mode == "unreadable")
      check(isWriteOutcomeUnknown(error), "lost reservation uncertainty");
    if (mode == "taken" || mode == "interrupt" || mode == "postcheck") {
      check(o.data.contains(first) && o.count("write " + first) == 1 &&
          !o.data.contains(key(ManifestKey{"default", 2})), "rewrote the winner");
      if (mode != "postcheck") check(!o.data.contains(hint), "announced unconfirmed initialization");
    } else {
      check(!o.data.contains(first), "unverified system tenant");
      if (mode == "api" || mode == "marker" || mode == "marked") check(!o.data.contains(id), "unauthorized reservation");
    }
  }
}

void admission(kj::WaitScope& wait) {
  Objects o(MemberFeatures::CONTROL_PLANE);
  seed(o, "default");
  for (int fault: {0, 1, 2, 3, 4, 5, 6}) {
    auto local = o.local;
    auto config = options(o);
    if (fault == 0) local.role = MemberFeatures::NODE;
    if (fault == 1) local.memberId.clear();
    if (fault == 2) local.clusterId = newBucket(integration::FORMAT).clusterId;
    if (fault == 3) config.canWrite = {};
    if (fault == 4) config.stopNamespace = {};
    if (fault == 5) config.readBudget = 2048;
    if (fault == 6) ++config.limits.encodedBytes;
    auto error = kj::runCatchingExceptions([&] { Writer invalid(o, o.marker, local, config); });
    check(error != kj::none, "invalid writer configuration");
  }
  check(o.events.empty(), "invalid configuration reached the bucket");
  Writer api(o, o.marker, o.local, options(o));
  api.check().wait(wait);
  failed(wait, api.publish("default", update));
  auto toolId = o.local;
  toolId.role = MemberFeatures::TOOL;
  Writer tool(o, o.marker, toolId, options(o));
  tool.check().wait(wait);
  auto result = tool.publish("default", update).wait(wait);
  check(result.change && result.manifest.tenantId == "default" && result.manifest.revision == 2,
      "failed system deployment");
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  registration(wait);
  registrationRace(wait);
  refusedRegistration(wait);
  defaultRoute(wait);
  policy(wait);
  startTime(wait);
  post(wait);
  refusedPost(wait);
  competingPost(wait);
  lostPost(wait);
  summary(wait);
  sequence(wait);
  claim(wait);
  overlap(wait);
  boundedWriters(wait);
  pruneChanges(wait);
  fencing(wait);
  interruptions(wait);
  recheck(wait);
  admission(wait);
  systemSetup(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
