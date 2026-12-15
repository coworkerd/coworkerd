#include "credentials.h"

#include "support.h"

#include <algorithm>
#include <array>
#include <cstdio>
#include <functional>
#include <map>
#include <stdexcept>
#include <vector>

namespace {
using namespace coworkerd;
using namespace coworkerd::control;

const std::string TENANT = "unit-1", SCOPE = "tenant:" + TENANT;

void check(bool ok, const char* context) {
  if (!ok) throw std::runtime_error(context);
}

Token synthetic(char id, std::string tenant = TENANT) {
  return {std::move(tenant), std::string(16, id), std::string(64, id == 'a' ? '1' : '2')};
}

std::string name(const Token& token, bool mark = false) {
  return state::key(state::CredentialKey{token.tenantId, token.keyId, mark});
}

Credential record(const Token& token, uint64_t expires = 10) {
  return {token.tenantId, token.keyId, "tenant:" + token.tenantId, sha256Hex(token.secret), "unit", 1, expires};
}

Revocation mark(const Token& token, uint64_t time = 3) {
  return {token.tenantId, token.keyId, time};
}

template <typename F>
std::string rejected(F operation) {
  try {
    operation();
  } catch (const kj::Exception& error) {
    return error.getDescription().cStr();
  }
  throw std::runtime_error("expected a refusal");
}

void privateText(const std::string& text, const Token& token) {
  check(!text.contains(token.secret) && !text.contains(encodeToken(token)), "disclosed credential");
}

struct Objects {
  std::map<std::string, std::string> bytes;
  std::vector<std::string> reads, writes, lists, removed;
  std::string unavailable;
  bool loseReply = false, inFlight = false;
  std::string badLastKey, missingOnDelete;
  // A GET of this key answers 404 with notFoundBody, whether or not the key exists.
  std::string notFound, notFoundBody;
  std::optional<kj::Promise<void>> delay;
  std::function<void()> afterCreate;
  std::function<void()> onGet;
  std::function<void(const std::string&)> afterGet;

  kj::Promise<CreateResult> create(std::string key, std::string body) {
    writes.push_back(key);
    if (delay) {
      auto paused = kj::mv(*delay);
      delay.reset();
      co_await paused;
    }
    if (inFlight) co_return CreateResult{false, 409};
    if (unavailable == key) failStorage("create unavailable");
    bool created = bytes.emplace(key, std::move(body)).second;
    if (afterCreate) afterCreate();
    if (loseReply) failStorage("lost reply");
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<ObjectResponse> get(std::string key) {
    reads.push_back(key);
    if (onGet) onGet();
    if (key == unavailable) return ObjectResponse{503, {}};
    if (key == notFound) return ObjectResponse{404, notFoundBody};
    auto it = bytes.find(key);
    auto result = it == bytes.end() ? ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"}
                                    : ObjectResponse{200, it->second};
    if (afterGet) afterGet(key);
    return result;
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string continuation) {
    lists.push_back(prefix);
    if (unavailable == prefix) failStorage("listing unavailable");
    ObjectListingPage page;
    auto it = continuation.empty() ? bytes.lower_bound(prefix) : bytes.upper_bound(continuation);
    while (it != bytes.end() && it->first.starts_with(prefix)) {
      if (page.objects.size() == limit) {
        page.nextToken = page.objects.back().key;
        break;
      }
      page.objects.push_back(ListedObject{it++->first});
    }
    if (!badLastKey.empty()) {
      check(page.objects.size() == 2, "expected a valid first entry before the bad key");
      page.objects.back().key = badLastKey;
    }
    return page;
  }
  kj::Promise<ObjectResponse> remove(std::string key) {
    removed.push_back(key);
    if (key == unavailable) return ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"};
    if (key == missingOnDelete) {
      bytes.erase(key);  // Concurrent cleanup.
      return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    }
    if (!bytes.erase(key)) failStorage("unexpected unlisted delete");
    return ObjectResponse{204, {}};
  }
};

struct Store: BucketCredentials<Objects> {
  explicit Store(Objects& objects): BucketCredentials(objects) {}
  Token next = synthetic('a');
  bool live = true, deleted = false, uncertain = false;
  std::vector<std::string> status;
  Token generate(std::string) override { return next; }
  kj::Promise<bool> active(std::string id) override {
    status.push_back(id);
    if (uncertain) failStorage("tenant unavailable");
    return live && !deleted && id == TENANT;
  }
};

std::string replace(std::string bytes, std::string_view from, std::string_view to) {
  auto pos = bytes.find(from);
  check(pos != std::string::npos, "unexpected encoded field");
  return bytes.replace(pos, from.size(), to);
}

void codecs() {
  auto token = synthetic('a');
  auto encoded = encodeToken(token);
  check(encoded == "cwk_" + TENANT + "_" + token.keyId + "_" + token.secret, "token spelling");
  auto parsed = decodeToken(encoded);
  check(parsed && encodeToken(*parsed) == encoded, "token round trip");
  auto longest = synthetic('b', std::string(63, 'x'));
  check(decodeToken(encodeToken(longest)).has_value(), "maximum tenant id");

  auto key = record(token, UINT64_MAX);
  key.createdUnixMs = UINT64_MAX - 1;
  key.description = std::string("a\0b", 3) + "\n\t\"\\☃";
  auto bytes = encodeCredential(key);
  privateText(bytes, token);
  auto read = decodeCredential(bytes);
  check(read && read->description == key.description && read->createdUnixMs == key.createdUnixMs &&
      read->expiresUnixMs == UINT64_MAX && encodeCredential(*read) == bytes, "key round trip");
  check(decodeCredential(replace(bytes, "{", "{\"extra\":[1],")).has_value(), "optional field");
  check(!decodeCredential(replace(bytes, "\"format\":1", "\"format\":2")), "unknown credential format");
  // Both orders matter. A first-field reader would accept the valid scope first.
  check(!decodeCredential(replace(bytes, "}", ",\"scope\":\"admin\"}")), "duplicate scope after valid scope");
  for (auto bad : {replace(bytes, "{", "{\"scope\":\"ignored\","), replace(bytes, SCOPE, "admin"),
          replace(bytes, "secretHash", "absent"), replace(bytes, key.secretHash, "bad"),
          replace(bytes, "description", "absent"), replace(bytes, "createdUnixMs", "other"),
          replace(bytes, "expiresUnixMs", "other"), replace(bytes, token.keyId, token.keyId + "\\u0000"),
          replace(bytes, std::to_string(UINT64_MAX), std::to_string(UINT64_MAX - 1)),
          replace(bytes, std::to_string(UINT64_MAX), std::to_string(UINT64_MAX) + "0"),
          replace(bytes, std::to_string(UINT64_MAX), "0.0"), bytes + "x", std::string("[]")}) {
    check(!decodeCredential(bad), "bad credential decoded");
  }
  // Section 10: the version token before rounding. Unknown fields may
  // repeat, a defined field may not, even with an equal value.
  auto format = [](std::string_view record, std::string spelling) {
    return replace(std::string(record), R"("format":1)", R"("format":)" + spelling);
  };
  for (auto one : {"1.0", "1e0", "10e-1"}) {
    auto spelled = decodeCredential(format(bytes, one));
    check(spelled && encodeCredential(*spelled) == bytes, "format 1 in another spelling");
  }
  for (auto other : {"1.00000000000000001", "1."}) check(!decodeCredential(format(bytes, other)), "rounded format");
  auto extended = decodeCredential(replace(bytes, "{", R"({"extra":1,"extra":[2],)"));
  check(extended && encodeCredential(*extended) == bytes, "repeated unknown field");
  // Each defined field, repeated with an equal value before or after the
  // record's own fields. A member ends where the next defined name starts.
  auto repeats = [](const std::string& record, std::vector<std::string> names) {
    std::vector<std::string> result;
    for (size_t i = 0; i < names.size(); ++i) {
      auto from = record.find('"' + names[i] + "\":");
      auto to = i + 1 < names.size() ? record.find(",\"" + names[i + 1] + "\":", from) : record.size() - 1;
      check(from != record.npos && to != record.npos, "unexpected encoded field");
      auto member = record.substr(from, to - from);
      result.push_back("{" + member + "," + record.substr(1));
      result.push_back(record.substr(0, record.size() - 1) + "," + member + "}");
    }
    return result;
  };
  for (auto& twice : repeats(bytes, {"format", "tenantId", "keyId", "scope", "secretHash", "description",
           "createdUnixMs", "expiresUnixMs"})) {
    check(!decodeCredential(twice), "second defined field with an equal value");
  }
  // A skipped field is still JSON: the decoder alone would accept "1.".
  check(!decodeCredential(replace(bytes, "{", R"({"extra":1.,"extra":2,)")), "malformed number in a skipped field");
  auto revoked = encodeRevocation(mark(token, UINT64_MAX));
  for (auto one : {"1.0", "1e0"}) {
    auto spelled = decodeRevocation(format(revoked, one));
    check(spelled && encodeRevocation(*spelled) == revoked, "revocation format 1 in another spelling");
  }
  check(!decodeRevocation(format(revoked, "1.00000000000000001")), "rounded revocation format");
  auto repeated = decodeRevocation(replace(revoked, "{", R"({"extra":1,"extra":2,)"));
  check(repeated && encodeRevocation(*repeated) == revoked, "repeated unknown revocation field");
  check(!decodeRevocation(replace(revoked, "}", ",\"revokedUnixMs\":\"1\"}")), "duplicate revocation time");
  for (auto& twice : repeats(revoked, {"format", "tenantId", "keyId", "revokedUnixMs"})) {
    check(!decodeRevocation(twice), "second revocation field with an equal value");
  }
  check(!decodeRevocation(replace(revoked, "{", R"({"extra":1.,"extra":2,)")), "malformed number in a skipped mark field");
  auto decoded = decodeRevocation(revoked);
  check(decoded && decoded->revokedUnixMs == UINT64_MAX && encodeRevocation(*decoded) == revoked,
      "mark round trip");
  check(!decodeRevocation(replace(revoked, "\"format\":1", "\"format\":2")) && !decodeRevocation(bytes) &&
      !decodeCredential(revoked) && !decodeRevocation(replace(revoked, TENANT, "A")) &&
      !decodeRevocation(replace(revoked, token.keyId, "bad")), "bad revocation decoded");
  key.secretHash = encoded;
  privateText(rejected([&] { encodeCredential(key); }), token);
  privateText(rejected([&] { encodeRevocation({TENANT, encoded, 2}); }), token);
}

void tokens(kj::WaitScope& wait) {
  Objects objects;
  Store store(objects);
  auto a = synthetic('a');
  auto bearer = encodeToken(a);
  auto admin = std::string(24, '!');
  auto authenticate = [&](const std::string& presented, std::string config, std::string scope = SCOPE) {
    return authenticateCredential(store, presented, config, scope, 1).wait(wait);
  };
  auto caller = authenticate(admin, admin, "admin");
  check(caller && caller->administrator && caller->tenantId.empty() && caller->keyId.empty(), "configured admin");
  check(!authenticate("", "") && !authenticate(admin, "") && !authenticate(admin + "!", admin), "wrong admin");
  caller = authenticate(bearer, bearer);
  check(caller && caller->administrator, "configured value has precedence");
  for (auto bad : {bearer.substr(1), "x" + bearer, bearer + "a", bearer.substr(0, bearer.size() - 1),
          replace(bearer, "cwk_", "CWK_"), replace(bearer, TENANT, ""), replace(bearer, TENANT, "a_b"),
          replace(bearer, TENANT, "default"), replace(bearer, TENANT, std::string(64, 'a')),
          replace(bearer, TENANT, "-a"), replace(bearer, TENANT, "a-"), replace(bearer, TENANT, "a/b"),
          replace(bearer, a.keyId, std::string(16, 'A')), replace(bearer, a.keyId, std::string(15, '1')),
          replace(bearer, a.keyId, std::string(17, '1')), replace(bearer, a.secret, std::string(64, 'g')),
          replace(bearer, a.secret, std::string(64, 'A')), replace(bearer, a.secret, std::string(64, '\0')),
          replace(bearer, "_" + a.secret, "-" + a.secret)}) {
    check(!decodeToken(bad) && !authenticate(bad, admin), "malformed token accepted");
  }
  for (auto bad : {Token{"UPPER", a.keyId, a.secret}, Token{TENANT, "wrong", a.secret}, Token{TENANT, a.keyId, ""},
          Token{TENANT, a.keyId, std::string(64, 'F')}, Token{TENANT, a.keyId, bearer}}) {
    privateText(rejected([&] { encodeToken(bad); }), a);
    check(!verify(store, bad, "tenant:" + bad.tenantId, 1).wait(wait), "malformed parsed token");
  }
  check(objects.reads.empty() && store.status.empty() && objects.lists.empty() && objects.writes.empty(),
      "admin or malformed input reached storage");

  auto random = store.CredentialStore::generate(TENANT);
  auto another = store.CredentialStore::generate(TENANT);
  check(random.tenantId == TENANT && decodeToken(encodeToken(random)) && random.keyId != another.keyId &&
      random.secret != another.secret, "fresh random generation");
  auto issued = issue(store, TENANT, SCOPE, "unit", 1, 10).wait(wait);
  check(encodeToken(issued) == bearer && objects.bytes.size() == 1 &&
      objects.bytes.at(name(a)) == encodeCredential(record(a)), "issued bytes or token");
  privateText(objects.bytes.at(name(a)), a);
  check(!objects.bytes.at(name(a)).contains(admin), "stored administrator");
  objects.reads.clear();
  store.status.clear();
  caller = authenticate(bearer, admin);
  check(caller && !caller->administrator && caller->tenantId == TENANT && caller->keyId == a.keyId,
      "tenant identity");
  check(objects.reads == std::vector{name(a), name(a, true)} && store.status == std::vector{TENANT} &&
      objects.lists.empty(), "verification must use only the named facts");
  check(!authenticate(bearer, admin, "admin") && !authenticate(bearer, admin, "tenant:other"), "required scope");
  check(!verify(store, Token{TENANT, a.keyId, synthetic('b').secret}, SCOPE, 1).wait(wait), "wrong secret");
  check(verify(store, a, SCOPE, 9).wait(wait) && !verify(store, a, SCOPE, 10).wait(wait) &&
      !verify(store, a, SCOPE, 11).wait(wait), "expiry boundary");
}

void missingHint(kj::WaitScope& wait) {
  // The live reader is supplied by the control plane. Model its §5 read
  // with no current hint, one revision and a final permanent-mark lookup.
  struct Reader: BucketCredentials<Objects> {
    Objects& bucket;
    bool closeDuringRead = false;
    explicit Reader(Objects& bucket): BucketCredentials(bucket), bucket(bucket) {}
    kj::Promise<bool> active(std::string id) override {
      auto registered = co_await bucket.get(state::key(state::TenantIdKey{id, false}));
      auto hint = co_await bucket.get(state::key(state::ManifestKey{id, std::nullopt}));
      check(registered.status == 200 && hint.status == 404, "expected registered tenant with no hint");
      auto prefix = state::manifestsPrefix(id);
      auto page = co_await bucket.listPage(prefix, 2, {});
      check(page.objects.size() == 1 && page.nextToken.empty(), "expected a single revision");
      auto revision = page.objects.front().key;
      auto manifest = co_await bucket.get(revision);
      auto after = co_await bucket.listPage(prefix, 2, revision);
      check(after.objects.empty() && after.nextToken.empty(), "expected latest revision");
      auto deleted = state::key(state::TenantIdKey{id, true});
      if (closeDuringRead) bucket.bytes[deleted] = id;
      auto mark = co_await bucket.get(deleted);
      co_return manifest.bytes == "active" && mark.status == 404;
    }
  };

  Objects objects;
  Reader store(objects);
  auto a = synthetic('a');
  auto registration = state::key(state::TenantIdKey{TENANT, false});
  auto deleted = state::key(state::TenantIdKey{TENANT, true});
  auto hint = state::key(state::ManifestKey{TENANT, std::nullopt});
  auto revision = state::key(state::ManifestKey{TENANT, 7});
  auto prefix = state::manifestsPrefix(TENANT);
  objects.bytes[name(a)] = encodeCredential(record(a));
  objects.bytes[registration] = TENANT;
  objects.bytes[revision] = "active";
  for (bool closing : {false, true}) {
    store.closeDuringRead = closing;
    objects.reads.clear();
    objects.lists.clear();
    auto verified = verify(store, a, SCOPE, 2).wait(wait);
    check(objects.lists == std::vector{prefix, prefix} &&
        objects.reads == std::vector{name(a), name(a, true), registration, hint, revision, deleted},
        "missing hint must list only tenant manifests after named credential reads");
    check(verified.has_value() == !closing, "permanent mark during manifest lookup");
  }
}

void evidence(kj::WaitScope& wait) {
  Objects objects;
  Store store(objects);
  auto a = synthetic('a');
  auto create = [&] { return issue(store, TENANT, SCOPE, "unit", 1, 0).wait(wait); };
  auto verifyA = [&] { return verify(store, a, SCOPE, UINT64_MAX).wait(wait).has_value(); };
  rejected([&] { issue(store, TENANT, "admin", "unit", 1, 0).wait(wait); });
  rejected([&] { issue(store, TENANT, SCOPE, "unit", 1, 1).wait(wait); });
  rejected([&] { issue(store, "default", "tenant:default", "unit", 1, 0).wait(wait); });
  store.next.tenantId = "other";
  rejected(create);
  store.next = a;
  store.live = false;
  rejected(create);
  store.live = true;
  store.uncertain = true;
  rejected(create);
  check(objects.writes.empty(), "invalid issuance attempted a write");
  store.uncertain = false;
  check(!verifyA(), "missing record");
  create();
  check(verifyA(), "non-expiring key");
  auto original = objects.bytes;
  store.next.secret = synthetic('b').secret;
  rejected(create);
  check(objects.bytes == original, "collision replaced a key");
  store.next = a;

  for (auto wrong : {synthetic('a', "other"), Token{TENANT, synthetic('b').keyId, a.secret}}) {
    objects.bytes[name(a)] = encodeCredential(record(wrong, 0));
    check(!verifyA(), "trusted the token instead of both stored ids");
    rejected([&] { revoke(store, mark(a)).wait(wait); });
    ListingProgress progress;
    rejected([&] { listCredentials(store, TENANT, 2, {}, progress).wait(wait); });
    objects.bytes = original;
    objects.bytes[name(a, true)] = encodeRevocation(mark(wrong));
    rejected(verifyA);
    rejected([&] { revoke(store, mark(a)).wait(wait); });
    objects.bytes = original;
  }
  for (auto key : {name(a), name(a, true)}) {
    objects.unavailable = key;
    rejected(verifyA);
    rejected([&] { revoke(store, mark(a)).wait(wait); });
    objects.unavailable.clear();
    objects.bytes[key] = encodeToken(a);
    privateText(rejected(verifyA), a);
    objects.bytes = original;
  }
  store.uncertain = true;
  rejected(verifyA);
  store.uncertain = false;
  store.live = false;
  check(!verifyA(), "closed tenant");
  store.live = true;
  objects.onGet = [&] { store.live = false; };
  check(!verifyA(), "tenant closed during lookup");
  objects.onGet = {};
  store.live = true;
  objects.inFlight = true;
  rejected([&] { revoke(store, mark(a)).wait(wait); });
  check(verifyA(), "unconfirmed conflict changed the record");
  objects.inFlight = false;
  objects.loseReply = true;
  privateText(rejected([&] { revoke(store, mark(a)).wait(wait); }), a);
  check(!verifyA(), "lost reply unrevoked a key");
  objects.loseReply = false;
  auto writes = objects.writes.size();
  revoke(store, mark(a, 7)).wait(wait);
  check(objects.writes.size() == writes && objects.bytes.at(name(a, true)) == encodeRevocation(mark(a)) &&
      objects.bytes.at(name(a)) == original.at(name(a)), "retry changed first revocation");
  privateText(objects.bytes.at(name(a, true)), a);
  objects.bytes.erase(name(a));
  rejected(create);
  check(!objects.bytes.contains(name(a)) && objects.writes.size() == writes, "recreated revoked id");

  objects.bytes.clear();
  objects.afterCreate = [&] { objects.bytes[name(a, true)] = encodeRevocation(mark(a)); };
  rejected(create);
  check(!verifyA(), "revoked during issue");
  objects.afterCreate = {};
  objects.bytes.clear();
  objects.loseReply = true;
  privateText(rejected(create), a);
  objects.loseReply = false;
  rejected(create);
  check(objects.bytes == original, "lost issue reply allowed id reuse");
}

void notFoundCodes(kj::WaitScope& wait) {
  // §10: only 404 NoSuchKey proves a key or its mark absent. Any other 404
  // fails the read and verification, so a revoked key is never accepted.
  Objects objects;
  Store store(objects);
  auto a = synthetic('a');
  issue(store, TENANT, SCOPE, "unit", 1, 0).wait(wait);
  revoke(store, mark(a)).wait(wait);
  auto verifyA = [&] { verify(store, a, SCOPE, 2).wait(wait); };
  auto failed = [&](auto operation) {
    auto error = kj::runCatchingExceptions(operation);
    return error != kj::none && isStorageFailure(KJ_REQUIRE_NONNULL(error));
  };
  // The last body has NoSuchKey outside <Code>. Only the parsed code counts.
  const std::array<std::string, 3> inconclusive{"<Error><Code>NoSuchBucket</Code></Error>", "",
      "<Error><Message>NoSuchKey</Message></Error>"};
  check(!verify(store, a, SCOPE, 2).wait(wait), "accepted a revoked key");
  for (bool revoked : {false, true}) {
    state::CredentialKey key{TENANT, a.keyId, revoked};
    auto found = [&] {
      return revoked ? store.readRevocation(key).wait(wait).has_value() : store.read(key).wait(wait).has_value();
    };
    objects.notFound = name(a, revoked);
    objects.notFoundBody = "<Error><Code>NoSuchKey</Code></Error>";
    check(!found(), "NoSuchKey must read as absent");
    for (auto& body : inconclusive) {
      objects.notFoundBody = body;
      check(failed(verifyA), "verification passed an inconclusive 404");
      check(failed([&] { found(); }), "an inconclusive 404 read as absent");
    }
  }
  // The tenant stays active. A listing reads the key, then its mark: a failed
  // mark read must fail the page rather than list the revoked key as live.
  objects.notFound = name(a, true);
  for (auto& body : inconclusive) {
    objects.notFoundBody = body;
    std::optional<CredentialPage> page;
    ListingProgress progress;
    check(failed([&] { page = listCredentials(store, TENANT, 2, {}, progress).wait(wait); }) && !page,
        "listed a revoked key as live over an inconclusive 404");
  }
}

void deletionDuringListing(kj::WaitScope& wait) {
  Objects objects;
  Store store(objects);
  auto a = synthetic('a');
  issue(store, TENANT, SCOPE, "unit", 1, 0).wait(wait);
  revoke(store, mark(a)).wait(wait);
  objects.afterGet = [&](const std::string& key) {
    if (key == name(a)) {
      // The record was read while revoked. Deletion removes both facts
      // before the listing can check the mark.
      store.live = false;
      objects.bytes.clear();
    }
  };
  auto error = kj::runCatchingExceptions([&] {
    ListingProgress progress;
    listCredentials(store, TENANT, 2, {}, progress).wait(wait);
  });
  check(!store.live && objects.bytes.empty() && error != kj::none && isWriteConflict(KJ_REQUIRE_NONNULL(error)),
      "listed a revoked key as live across deletion");
}

void encodedSize(kj::WaitScope& wait) {
  Objects objects;
  Store store(objects);
  auto a = synthetic('a');
  auto empty = record(a);
  empty.description.clear();
  constexpr size_t limit = 64 * 1024 * 1024;
  auto available = limit - encodeCredential(empty).size();
  // Each NUL becomes six bytes. Use single-byte padding to hit the exact edge.
  std::string description(available / 6, '\0');
  description.append(available % 6, 'x');
  rejected([&] { issue(store, TENANT, SCOPE, description + 'x', 1, 10).wait(wait); });
  check(objects.writes.empty(), "oversized credential reached storage");
  auto token = issue(store, TENANT, SCOPE, description, 1, 10).wait(wait);
  check(objects.bytes.at(name(token)).size() == limit, "encoded credential size boundary");
  auto verified = verify(store, token, SCOPE, 2).wait(wait);
  check(verified && verified->description == description, "maximum issued credential unreadable");
}

void supplementaryText(kj::WaitScope& wait) {
  Objects objects;
  Store store(objects);
  auto a = synthetic('a');
  auto bytes = encodeCredential(record(a));
  auto checkText = [&](std::string_view spelling, std::string_view expected) {
    objects.bytes[name(a)] = replace(bytes, "\"unit\"", spelling);
    auto verified = verify(store, a, SCOPE, 2).wait(wait);
    check(verified && verified->description == expected, "credential Unicode spelling");
  };
  checkText(R"("😀")", "😀");
  checkText(R"("\uD83D\uDE00")", "😀");
  checkText(R"("\ud83d\ude00\uD83D\uDE00")", "😀😀");
  checkText(R"("\\uD83D\\uDE00")", R"(\uD83D\uDE00)");
  checkText(R"("")", "");
  for (auto bad : {R"("\uD83D")", R"("\uDE00")", R"("\uDE00\uD83D")", "\"\xed\xa0\xbd\xed\xb8\x80\""}) {
    check(!decodeCredential(replace(bytes, "\"unit\"", bad)), "invalid Unicode description");
  }
}

void pages(kj::WaitScope& wait) {
  Objects objects;
  Store store(objects);
  auto a = synthetic('a'), b = synthetic('b'), other = synthetic('a', TENANT + "-suffix");
  auto prefix = state::credentialsPrefix(TENANT);
  objects.bytes[name(other)] = encodeCredential(record(other));
  objects.bytes[name(other, true)] = encodeRevocation(mark(other));
  auto foreign = objects.bytes;
  objects.bytes[prefix + "unknown"] = "unrecognised";
  for (auto key : {a, b}) objects.bytes[name(key)] = encodeCredential(record(key));
  revoke(store, mark(a)).wait(wait);
  ListingProgress progress;
  std::string cursor;
  std::vector<CredentialInfo> entries;
  do {
    auto page = listCredentials(store, TENANT, 1, cursor, progress).wait(wait);
    check(page.entries.size() <= 1 && objects.lists.back() == prefix, "wrong page");
    entries.insert(entries.end(), page.entries.begin(), page.entries.end());
    cursor = std::move(page.continuation);
  } while (!cursor.empty());
  check(objects.lists.size() == 4 && entries.size() == 2 && entries[0].keyId == a.keyId &&
      entries[0].scope == SCOPE && entries[0].description == "unit" && entries[0].createdUnixMs == 1 &&
      entries[0].expiresUnixMs == 10 && entries[0].revokedUnixMs == 3 &&
      entries[1].keyId == b.keyId && !entries[1].revokedUnixMs, "page across separate marks");
  auto purge = [&] { removeCredentials(store, TENANT, 1).wait(wait); };
  ListingProgress empty;
  rejected([&] { listCredentials(store, TENANT, 0, {}, empty).wait(wait); });
  store.live = false;
  for (auto bad : {name(other), prefix + "z/../x", prefix + "z//x", prefix + "z%25"}) {
    // The first key is legal. A bad second key must prevent even the first DELETE.
    objects.badLastKey = bad;
    auto error = kj::runCatchingExceptions([&] { removeCredentials(store, TENANT, 2).wait(wait); });
    check(error != kj::none && isStorageFailure(KJ_REQUIRE_NONNULL(error)) && objects.removed.empty(),
        "invalid credential page started deletion");
  }
  objects.badLastKey.clear();
  objects.unavailable = prefix;
  rejected(purge);
  objects.unavailable = name(a, true);
  auto failure = kj::runCatchingExceptions(purge);
  check(failure != kj::none && isStorageFailure(KJ_REQUIRE_NONNULL(failure)),
      "treated a missing bucket as successful deletion");
  check(!objects.bytes.contains(name(a)) && objects.bytes.contains(name(a, true)), "interrupted cleanup");
  objects.unavailable.clear();
  objects.missingOnDelete = name(a, true);
  purge();
  check(objects.removed == std::vector{name(a), name(a, true), name(a, true), name(b), prefix + "unknown"},
      "cleanup changed a listed name or skipped the interrupted mark");
  objects.removed.clear();
  purge();
  check(objects.removed.empty() && objects.bytes == foreign, "incomplete or cross-tenant cleanup");
}

void repeatedCursor(kj::WaitScope& wait) {
  struct Cycle: Store {
    using Store::Store;
    unsigned calls = 0;
    bool empty = false;
    kj::Promise<ObjectListingPage> listPage(std::string, uint32_t, std::string cursor) override {
      static const std::array<std::string, 4> cursors{"", "A", "B", "A"};
      check(calls < 3 && cursor == cursors[calls], "continued a cyclic listing");
      ObjectListingPage result;
      if (!empty) result.objects.push_back(ListedObject{name(synthetic('a' + calls))});
      result.nextToken = cursors[++calls];
      return result;
    }
  };
  for (bool empty : {true, false}) {
    for (bool purge : {true, false}) {
      Objects objects;
      Cycle store(objects);
      store.empty = empty;
      store.live = !purge;
      for (auto id : {'a', 'b', 'c'}) {
        auto token = synthetic(id);
        objects.bytes[name(token)] = encodeCredential(record(token));
      }
      std::string cursor;
      auto failure = kj::runCatchingExceptions([&] {
        if (purge) {
          removeCredentials(store, TENANT, 1).wait(wait);
        } else {
          ListingProgress progress;
          do {
            auto page = listCredentials(store, TENANT, 1, cursor, progress).wait(wait);
            cursor = std::move(page.continuation);
          } while (!cursor.empty());
        }
      });
      check(failure != kj::none && isStorageFailure(KJ_REQUIRE_NONNULL(failure)) && store.calls == 3,
          "repeated credential cursor must fail on page three");
      if (!purge) {
        check(cursor == "B" && store.status.size() == 2, "advanced past a repeated credential cursor");
      }
      if (empty) {
        check(objects.removed.empty() && objects.reads.empty(), "processed an empty listing page");
      } else if (purge) {
        check(objects.removed == std::vector{name(synthetic('a')), name(synthetic('b'))} &&
            objects.bytes.contains(name(synthetic('c'))), "deleted from a repeated page");
      } else {
        check(objects.reads.size() == 4, "processed a repeated credential page");
      }
    }
  }
}

void lateCreates(kj::WaitScope& wait) {
  // Hold the two creates after admission. Deliver each before or after
  // the closing revision, first purge and permanent mark, in either order.
  std::array<int, 5> steps{0, 1, 2, 3, 4};
  unsigned schedules = 0;
  do {
    auto position = [&](int n) { return std::find(steps.begin(), steps.end(), n); };
    if (position(2) > position(3) || position(3) > position(4)) continue;
    ++schedules;
    Objects objects;
    Store store(objects);
    std::array tokens{synthetic('a'), synthetic('b')};
    std::array<kj::Own<kj::PromiseFulfiller<void>>, 2> release;
    std::vector<kj::Promise<Token>> requests;
    for (int i : {0, 1}) {
      store.next = tokens[i];
      auto pair = kj::newPromiseAndFulfiller<void>();
      objects.delay = kj::mv(pair.promise);
      release[i] = kj::mv(pair.fulfiller);
      requests.push_back(issue(store, TENANT, SCOPE, "unit", 1, 10));
      check(!requests.back().poll(wait) && objects.writes.size() == requests.size(), "create did not suspend");
    }
    bool delivered[2]{};
    for (int step : steps) {
      if (step < 2) {
        release[step]->fulfill();
        auto finish = [&] { return requests[step].wait(wait); };
        if (store.live && !store.deleted) check(finish().keyId == tokens[step].keyId, "wrong delayed result");
        else rejected(finish);
        delivered[step] = true;
      } else if (step == 2) {
        store.live = false;
      } else if (step == 3) {
        removeCredentials(store, TENANT, 1).wait(wait);
      } else {
        store.deleted = true;
        store.live = true;  // A late active manifest cannot undo the permanent mark.
      }
      for (int i : {0, 1}) {
        check(verify(store, tokens[i], SCOPE, 2).wait(wait).has_value() == (store.live && !store.deleted && delivered[i]),
            "late create served a closed tenant");
      }
    }
    check(store.deleted, "missing deletion mark");
    removeCredentials(store, TENANT, 1).wait(wait);
    check(objects.bytes.empty(), "late create survived the next purge");
  } while (std::next_permutation(steps.begin(), steps.end()));
  check(schedules == 20, "late create order coverage");
}

void orders(kj::WaitScope& wait) {
  // One issue, read and revoke per key, plus tenant deletion. Recheck
  // both keys after every step, including rejected and repeated changes.
  std::array<int, 7> steps{0, 1, 2, 3, 4, 5, 6};
  unsigned schedules = 0;
  do {
    ++schedules;
    Objects objects;
    Store store(objects);
    std::array tokens{synthetic('a'), synthetic('b')};
    bool issued[2]{}, revoked[2]{}, deleted = false;
    auto read = [&](int i) {
      bool allowed = issued[i] && !revoked[i] && !deleted;
      check(verify(store, tokens[i], SCOPE, 9).wait(wait).has_value() == allowed, "wrong key state");
    };
    for (int step : steps) {
      int i = step % 2;
      if (step < 2) {
        store.next = tokens[i];
        auto create = [&] { return issue(store, TENANT, SCOPE, "unit", 1, 10).wait(wait); };
        if (deleted) rejected(create);
        else {
          check(create().keyId == tokens[i].keyId, "wrong id");
          issued[i] = true;
          rejected(create);
        }
      } else if (step < 4) {
        read(i);
      } else if (step < 6) {
        auto cancel = [&] { revoke(store, mark(tokens[i])).wait(wait); };
        if (issued[i] && !deleted) {
          cancel();
          revoked[i] = true;
          cancel();
        } else rejected(cancel);
      } else {
        store.live = false;
        deleted = true;
        removeCredentials(store, TENANT, 1).wait(wait);
        check(objects.bytes.empty(), "tenant credentials left after deletion");
      }
      for (int j : {0, 1}) {
        read(j);
        check(!verify(store, tokens[j], SCOPE, 10).wait(wait), "expiry at boundary");
        check(objects.bytes.contains(name(tokens[j])) == (issued[j] && !deleted) &&
            objects.bytes.contains(name(tokens[j], true)) == (revoked[j] && !deleted), "wrong stored facts");
      }
    }
  } while (std::next_permutation(steps.begin(), steps.end()));
  check(schedules == 5040, "two-key order coverage");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  try {
    codecs();
    missingHint(wait);
    tokens(wait);
    evidence(wait);
    notFoundCodes(wait);
    deletionDuringListing(wait);
    encodedSize(wait);
    supplementaryText(wait);
    pages(wait);
    repeatedCursor(wait);
    lateCreates(wait);
    orders(wait);
  } catch (const kj::Exception&) {
    std::fprintf(stderr, "unexpected credential exception\n");
    return 1;
  } catch (const std::exception& error) {
    std::fprintf(stderr, "%s\n", error.what());
    return 1;
  }
  return 0;
}
