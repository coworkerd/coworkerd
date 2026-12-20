#include "credential-requests.h"
#include "bucket-test-support.h"

template class coworkerd::control::CredentialRequests<coworkerd::ObjectStore>;

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using namespace coworkerd::control;
using namespace coworkerd::control::fixture;

const Caller admin{true}, owner{false, "a", {}}, neighbor{false, "aa", {}};
const std::string prefixA = credentialsPrefix("a");
const auto markerName = key(Marker::BUCKET);

struct Service {
  Objects objects{MemberFeatures::CONTROL_PLANE};
  BucketWriter<Objects> writer{objects, objects.marker, objects.local,
      {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes, [this] { return objects.writerAllowed; },
          [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }}};
  CredentialRequests<Objects> api{writer};
  kj::HttpHeaderTable headers;
  const std::string administrator = freshClaimNumber();

  explicit Service(kj::WaitScope& wait) {
    objects.data[markerName] = encodeBucket(objects.marker);
    writer.check().wait(wait);
    for (auto id: {"a", "aa"}) {
      TenantRegistrationRequest request;
      request.identity.id = id;
      check(std::holds_alternative<PublishedTenant>(writer.create(request).wait(wait)), "missing test tenant");
    }
    objects.events.clear();
  }

  Token create(kj::WaitScope& wait, std::string body = {}, std::string id = "a") {
    auto result = api.create(admin, id, std::move(body), 10).wait(wait);
    check(result.status == 200, "issuance failed");
    capnp::MallocMessageBuilder message;
    auto root = message.initRoot<json::Json>();
    capnp::JsonCodec().decodeRaw(kj::arrayPtr(result.body.data(), result.body.size()), root);
    auto token = decodeToken(json::text(root, "credential"));
    check(token && token->tenantId == id && token->keyId == json::text(root, "keyId") &&
        json::text(root, "scope") == "tenant:" + id, "issued wrong identity");
    return *token;
  }

  Authenticated authenticate(kj::WaitScope& wait, const std::string& value, uint64_t now) {
    kj::HttpHeaders request(headers);
    request.addPtr("Authorization", kj::str("Bearer ", value.c_str()));
    return api.authenticate(request, administrator, now).wait(wait);
  }
};

void roundTrip(kj::WaitScope& wait) {
  Service r(wait);
  auto& o = r.objects;
  auto local = r.authenticate(wait, r.administrator, 10);
  check(local.caller && local.caller->admin && o.events.empty(), "administrator depended on storage");
  kj::HttpHeaders empty(r.headers);
  auto missing = r.api.authenticate(empty, r.administrator, 10).wait(wait);
  check(!missing.caller && missing.refusal.status == 401 && o.events.empty(), "missing credentials");
  auto token = r.create(wait, R"({"description":"test","expiresAtUnixMs":9007199254740991})");
  auto name = key(CredentialKey{"a", token.keyId, false});
  auto mark = key(CredentialKey{"a", token.keyId, true});
  auto stored = o.data.at(name);
  auto record = decodeCredential(stored);
  check(record && record->description == "test" && record->createdUnixMs == 10 &&
      record->expiresUnixMs == 9007199254740991ull && stored.find(token.secret) == std::string::npos,
      "credential record or timestamp changed");
  o.events.clear();
  auto presented = encodeToken(token);
  auto accepted = r.authenticate(wait, presented, 9007199254740990ull);
  check(accepted.caller && !accepted.caller->admin && accepted.caller->tenant == "a" &&
      accepted.caller->keyId == token.keyId && o.count("get " + name) == 1 && o.count("get " + mark) == 1 &&
      o.count("list " + manifestsPrefix("a")) && !o.count("list " + prefixA) &&
      !o.count("list " + credentialsPrefix("aa")) && !o.count("list " + tenantIdsPrefix()),
      "wrong authentication reads or caller");
  auto expired = r.authenticate(wait, presented, 9007199254740991ull);
  check(!expired.caller && expired.refusal.status == 401 && expired.refusal.reason == missing.refusal.reason,
      "expiry boundary");
  auto removed = r.api.revoke(*accepted.caller, "a", token.keyId, 11).wait(wait);
  check(removed.status == 200 && removed.body == R"({"keyId":)" + json::quote(token.keyId) +
      R"(,"revoked":true,"revokedAtUnixMs":11})", "wrong revocation reply");
  auto again = r.api.revoke(admin, "a", token.keyId, 12).wait(wait);
  check(again.status == 200 && again.body.ends_with(R"("revokedAtUnixMs":11,"unchanged":true})") &&
      o.data.at(name) == stored && o.count("write " + mark) == 1, "changed first revocation");
  auto revoked = r.authenticate(wait, presented, 13);
  check(!revoked.caller && revoked.refusal.status == 401 && revoked.refusal.reason == missing.refusal.reason,
      "revocation not applied");
  auto page = r.api.list(admin, "a", "limit=10").wait(wait);
  check(page.status == 200 && page.body == R"({"tenant":"a","credentials":[{"keyId":)" + json::quote(token.keyId) +
      R"(,"scope":"tenant:a","description":"test","createdAtUnixMs":10,"expiresAtUnixMs":9007199254740991,)"
      R"("revokedAtUnixMs":11}],"cursor":""})", "wrong public credential fields");
}

void scope(kj::WaitScope& wait) {
  Service r(wait);
  auto& o = r.objects;
  auto token = r.create(wait);
  auto before = o.data;
  o.events.clear();
  check(r.api.create(owner, "a", "", 10).wait(wait).status == 403 &&
      r.api.list(owner, "a", "limit=1").wait(wait).status == 403 &&
      r.api.revoke(neighbor, "a", token.keyId, 11).wait(wait).status == 403 &&
      r.api.create(admin, "default", "", 10).wait(wait).status == 403 &&
      r.api.list(admin, "default", "limit=1").wait(wait).status == 403 &&
      r.api.revoke(admin, "default", token.keyId, 11).wait(wait).status == 403, "credential scope");
  for (auto body: {"[]", "{", R"({"other":1})", R"({"description":1})", R"({"expiresAtUnixMs":10})",
      R"({"description":"a","description":"b"})", R"({"expiresAtUnixMs":11,"expiresAtUnixMs":12})",
      R"({"expiresAtUnixMs":9007199254740992})", R"({"expiresAtUnixMs":9007199254740993})",
      R"({"expiresAtUnixMs":11.00000000000000001})", R"({"expiresAtUnixMs":18446744073709551616})"})
    check(r.api.create(admin, "a", body, 10).wait(wait).status == 400, "accepted invalid fields");
  check(r.api.create(admin, "a", "{\"description\":\"" + std::string(201, 'a') + "\"}", 10).wait(wait).status == 400 &&
      r.api.create(admin, "a/b", "", 10).wait(wait).status == 400 &&
      r.api.list(admin, "a", "limit=0").wait(wait).status == 400 &&
      r.api.list(admin, "a", "limit=1001").wait(wait).status == 400 &&
      r.api.revoke(admin, "a", "x", 11).wait(wait).status == 400 && o.events.empty(), "late input validation");
  check(r.api.create(admin, "absent", "", 10).wait(wait).status == 404 &&
      r.api.revoke(admin, "aa", token.keyId, 11).wait(wait).status == 404 &&
      o.data == before, "unknown tenant or key changed storage");
  auto local = o.local;
  local.role = MemberFeatures::TOOL;
  BucketWriter<Objects> tool(o, o.marker, local,
      {"entry.test", {}, 60000, ManifestLimits{}.encodedBytes, [] { return true; },
          [](Record) -> kj::Promise<void> { KJ_UNREACHABLE; }});
  auto error = kj::runCatchingExceptions([&] { CredentialRequests<Objects> invalid(tool); });
  check(error != kj::none, "tool accepted control credential access");
}

void pages(kj::WaitScope& wait) {
  Service r(wait);
  auto& o = r.objects;
  auto token = r.create(wait, "{\"description\":\"" + std::string(200, 'a') + "\"}");
  auto name = key(CredentialKey{"a", token.keyId, false});
  o.events.clear();
  o.listing = [&](std::string prefix, uint32_t limit, std::string cursor) -> std::optional<ObjectListingPage> {
    if (prefix != prefixA) return std::nullopt;
    check(limit == 1, "credential page size");
    ObjectListingPage page;
    if (cursor.empty()) page.nextToken = "a +/";
    else {
      check(cursor == "a +/" || cursor == "again", "wrong credential cursor");
      page.objects.push_back(ListedObject{name});
      if (cursor == "again") page.nextToken = cursor;
    }
    return page;
  };
  check(r.api.list(admin, "a", "cursor=&cursor=x").wait(wait).status == 400 && o.events.empty(),
      "duplicate credential cursor");
  auto start = r.api.list(admin, "a", "limit=1").wait(wait);
  check(start.status == 200 && start.body == R"({"tenant":"a","credentials":[],"cursor":"a +/"})" &&
      !o.count("get " + name), "dropped empty intermediate page");
  auto bad = r.api.list(admin, "a", "limit=1&cursor=again").wait(wait);
  check(bad.status == 503 && bad.body.empty() && !o.count("get " + name), "used repeated credential page");
  auto end = r.api.list(admin, "a", "limit=1&cursor=a+%2B%2F").wait(wait);
  check(end.status == 200 && end.body.find(token.keyId) != std::string::npos && end.body.ends_with(R"(,"cursor":""})") &&
      o.count("get " + name) == 1, "lost resumed credential page");
}

void controlState(kj::WaitScope& wait) {
  for (auto fault: {0, 1, 2, 3, 4, 5, 6}) {
    Service r(wait);
    auto& o = r.objects;
    auto token = r.create(wait);
    auto mark = key(CredentialKey{"a", token.keyId, true});
    if (fault == 0) {
      o.data[markerName] = encodeBucket(newBucket(integration::FORMAT));
      o.events.clear();
      auto answer = r.authenticate(wait, encodeToken(token), 11);
      check(!answer.caller && answer.refusal.status == 503 && r.writer.isStopped() &&
          !o.count("get " + mark), "read credentials in a different cluster");
      check(!r.authenticate(wait, r.administrator, 11).caller, "admitted after stop");
    } else if (fault == 1) {
      o.writerAllowed = false;
      check(r.api.revoke(admin, "a", token.keyId, 12).wait(wait).status == 503 &&
          !o.data.contains(mark) && r.authenticate(wait, encodeToken(token), 13).caller.has_value(),
          "lost writer authority changed a credential");
    } else if (fault == 2) {
      auto current = o.revision(1);
      current.status = "deleting";
      o.seed(current);
      check(r.api.create(admin, "a", "", 12).wait(wait).status == 409 &&
          r.api.list(admin, "a", "limit=1").wait(wait).status == 409 &&
          r.api.revoke(admin, "a", token.keyId, 12).wait(wait).status == 409,
          "credential management accepted a closing tenant");
    } else {
      if (fault == 3) o.afterCreate = [&](auto k) { if (k == mark) o.data.erase(mark); };
      if (fault == 4) o.afterCreate = [&](auto k) { if (k == mark) r.writer.stop(); };
      if (fault == 5) o.beforeRead = [&](auto k) {
        if (k.starts_with(prefixA)) failStorage("storage unavailable");
      };
      if (fault == 6) o.data[mark] = encodeRevocation({"aa", token.keyId, 11});
      auto answer = r.api.revoke(admin, "a", token.keyId, 12).wait(wait);
      check(answer.status == 503 && answer.body.empty(), "unconfirmed revocation answered as known");
    }
  }
}

void interruptions(kj::WaitScope& wait) {
  for (auto fault: {0, 1, 2, 3, 4, 5, 6, 7, 8}) {
    Service r(wait);
    auto& o = r.objects;
    auto token = r.create(wait);
    auto mark = key(CredentialKey{"a", token.keyId, true});
    auto close = [&] { o.data[dead] = encodeDeletion(TenantDeletion{"a", 12}); };
    if (fault <= 2) {
      o.beforeRead = [&](auto k) {
        if (k != mark) return;
        if (fault == 0) failStorage("unavailable");
        if (fault == 1) close();
        if (fault == 2) r.writer.stop();
      };
      auto answer = r.authenticate(wait, encodeToken(token), 15);
      check(!answer.caller && answer.refusal.status == (fault == 1 ? 401 : 503), "unknown caller state");
    } else if (fault <= 4) {
      o.afterCreate = [&](auto k) {
        if (!k.starts_with(prefixA)) return;
        if (fault == 3) close();
        else r.writer.stop();
      };
      auto answer = r.api.create(admin, "a", "{}", 12).wait(wait);
      check(answer.status == 503 && answer.body.empty(), "issued after closure");
    } else if (fault <= 6) {
      o.beforeRead = [&](auto k) {
        if (k != mark) return;
        if (fault == 5) close();
        else r.writer.stop();
      };
      auto answer = r.api.list(admin, "a", "limit=10").wait(wait);
      check(answer.status == (fault == 5 ? 409 : 503) && answer.body.empty(), "listed after closure");
    } else if (fault == 7) {
      o.beforeCreate = [&](auto k) {
        if (k == mark) o.data[mark] = encodeRevocation({"a", token.keyId, 11});
      };
      auto answer = r.api.revoke(owner, "a", token.keyId, 12).wait(wait);
      check(answer.status == 200 && answer.body.ends_with(R"("revokedAtUnixMs":11,"unchanged":true})"),
          "returned losing timestamp");
    } else {
      o.afterCreate = [&](auto k) { if (k == mark) close(); };
      auto answer = r.api.revoke(owner, "a", token.keyId, 12).wait(wait);
      check(answer.status == 503 && answer.body.empty(), "confirmed after closure");
    }
  }
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  roundTrip(wait);
  scope(wait);
  pages(wait);
  controlState(wait);
  interruptions(wait);
  return 0;
} catch (const kj::Exception&) {
  std::cerr << "credential request failed\n";
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
