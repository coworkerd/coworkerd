#include "namespaces.h"

#include "manifest.h"
#include "node/data/keys.h"
#include "object-store.h"

#include <algorithm>
#include <iostream>
#include <limits>
#include <map>
#include <set>
#include <stdexcept>
#include <vector>

namespace {
using namespace coworkerd;
using namespace coworkerd::state;
using Registration = NamespaceRegistration;
using Upload = std::pair<std::string, std::string>;
const std::string id(64, 'a'), other(64, 'b'), fresh(64, 'c');
const std::string prefix = dataPrefix(id), neighbor = dataPrefix(other);
const std::string registrationKey = key(NamespaceKey{id, false}), markKey = key(NamespaceKey{id, true});
const Registration original{id, "tenant", Registration::CLASS, 1024, 5};
const NamespaceDeletion deletion{id, 100};
constexpr uint64_t keep = 60000, retireAt = 62000;
using Published = std::optional<Registration>;
std::string termKey(const std::string& ns, uint64_t number = 1) {
  return data::key(data::EpochKey{{ns, 0}, number, data::EpochKey::TERM});
}
std::string logKey(const std::string& ns, uint64_t commit = 1) {
  return data::key(data::FileKey{{{ns, std::string(64, '0')}, 0},
      {data::File::SMALL_LOG, commit, commit, {1, 1}}});
}

void check(bool ok, const std::string& message) {
  if (!ok) throw std::runtime_error(message);
}

template <typename F>
void fails(F run, const std::string& message) {
  try {
    run();
  } catch (const kj::Exception&) {
    return;
  } catch (const std::invalid_argument&) {
    return;
  }
  throw std::runtime_error(message);
}

std::string replace(std::string text, std::string from, std::string to) {
  text.replace(text.find(from), from.size(), to);
  return text;
}

void codecs() {
  auto db = original;
  db.kind = Registration::DATABASE;
  db.createdUnixMs = UINT64_MAX;
  auto bytes = encodeRegistration(db);
  check(decodeNamespaceRegistration(bytes) == db && encodeRegistration(original).contains("\"class\""),
      "registration round trip");
  check(decodeNamespaceRegistration(replace(bytes, "{", "{\"new\":false,")) == db, "optional field");
  auto optional = std::string(300, '[') + "null" + std::string(300, ']');
  check(decodeNamespaceRegistration(replace(bytes, "{", "{\"opt\":1,\"opt\":" + optional + ",")) == db,
      "repeated or deep optional fields");
  for (auto bad: {replace(bytes, "1024", "1024.00000000000001"),
           replace(bytes, "\"format\":1", "\"format\":1.00000000000000001"),
           replace(bytes, "1024", "1"), replace(bytes, "1024", "1025"),
           replace(bytes, "{", "{\"x\":[1,],"), replace(bytes, "\"format\":1", "\"format\":2"), replace(bytes, "{", "{\"kind\":\"class\","),
           replace(bytes, "tenant\"", "Tenant\""), replace(bytes, "database", "unknown"),
           replace(bytes, id, id + "0"), replace(bytes, id, id + "\\u0000"), replace(bytes, "1024", "0"),
           replace(bytes, "1024", "4294967296"), replace(bytes, "1024", "1.5"),
           replace(bytes, "createdAtUnixMs", "missing"), replace(bytes, "18446744073709551615", "18446744073709551616")})
    check(!decodeNamespaceRegistration(bad), "accepted invalid registration: " + bad);
  auto mark = encodeDeletion({id, UINT64_MAX});
  check(decodeNamespaceDeletion(mark) == NamespaceDeletion{id, UINT64_MAX}, "deletion round trip");
  for (auto bad: {replace(mark, id, "bad"), replace(mark, "deletedAtUnixMs", "missing"),
           replace(mark, "18446744073709551615", "1x"), replace(mark, "\"format\":1", "\"format\":0"), bytes})
    check(!decodeNamespaceDeletion(bad), "accepted invalid deletion: " + bad);
  fails([] { encodeDeletion({"invalid", 0}); }, "encoded bad id");
  fails([] { encodeRegistration({id, "tenant", Registration::CLASS, 0, 5}); }, "encoded zero shards");
}

// A hook fires after the store effect and before its reply. Throwing here
// simulates process loss without rolling back durable changes.
struct Bucket {
  std::map<std::string, std::string> records{{registrationKey, encodeRegistration(original)}};
  std::set<std::string> objects;
  std::set<Upload> uploads;
  std::map<std::string, std::string> starts;
  void createStart(const std::string& name, std::string decision) {
    if (objects.insert(name).second) starts.emplace(name, std::move(decision));
  }
  uint64_t now = 1000, modified = 1000;
  std::map<std::string, ObjectResponse> faults;
  unsigned pageSize = 1;
  bool emptyCycle = false, rejectGoneCursor = false;
  std::string scanPrefix = prefix;
  unsigned sent = 0, announcements = 0;
  enum Cycle { NONE, OBJECTS, UPLOADS } cycle = NONE;
  unsigned pages = 0;
  std::string cursor(const std::string& input) {
    check(++pages <= 3, "continued past repeated cursor");
    check(input == (pages == 1 ? "" : pages == 2 ? "A" : "B"), "wrong input cursor");
    return pages == 2 ? "B" : "A";
  }
  bool conflict = false, injectNeighbor = false, emptyFirst = false, completionWins = false;
  std::vector<std::string> events;
  std::function<void(std::string)> hook;
  std::function<kj::Promise<void>()> registrationReply;
  std::function<kj::Promise<void>(const std::string&)> afterRead;
  void event(std::string name) {
    events.push_back(name);
    if (hook) hook(name);
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    auto found = records.find(name);
    ObjectResponse response{404, "<Error><Code>NoSuchKey</Code></Error>"};
    if (found != records.end()) response = {200, found->second, now, modified};
    if (faults.contains(name)) response = faults.at(name);
    event(name == markKey ? "read mark" : "read registration");
    if (afterRead) co_await afterRead(name);
    co_return response;
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    bool mark = name == markKey;
    if (mark) ++sent;
    if (conflict) co_return CreateResult{false, 409};
    bool created = records.emplace(name, bytes).second;
    if (created && mark) modified = now;
    event(mark ? "mark" : "register");
    if (!mark && registrationReply) {
      // Lose the first reply only. A replay would have its own response.
      auto firstReply = std::exchange(registrationReply, {});
      co_await firstReply();
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<void> remove(std::string name) {
    records.erase(name);
    event(name == registrationKey ? "retire registration" : "retire mark");
    co_return;
  }
  kj::Promise<MultipartPage> listMultipartPage(std::string root, std::string name, std::string uploadId) {
    check(root == scanPrefix, "wrong upload prefix");
    MultipartPage page{};
    if (rejectGoneCursor && !name.empty() && !uploads.contains({name, uploadId})) {
      event("reject continuation");
      failStorage("multipart boundary disappeared");
    }
    if (cycle == UPLOADS) {
      page.nextKey = prefix + "upload";
      page.nextUploadId = cursor(uploadId);
      if (pages == 3 && !emptyCycle) page.uploads.push_back({page.nextKey, "pending", 1});
      co_return page;
    }
    for (auto& item: uploads) {
      if (!item.first.starts_with(root) || item <= Upload{name, uploadId}) continue;
      if (!page.uploads.empty()) {
        page.nextKey = page.uploads.front().key;
        page.nextUploadId = page.uploads.front().uploadId;
        break;
      }
      page.uploads.push_back({item.first, item.second, 1});
    }
    if (injectNeighbor) page.uploads.push_back({neighbor + "x", "other", 1});
    event("list uploads");
    co_return page;
  }
  kj::Promise<bool> abortMultipart(std::string name, std::string uploadId) {
    check(uploads.erase({name, uploadId}) == 1, "wrong upload");
    if (completionWins) objects.insert(name);
    event("abort");
    co_return !completionWins;
  }
  kj::Promise<ObjectListingPage> listPage(std::string root, uint32_t limit, std::string token) {
    check(root == scanPrefix, "wrong object prefix");
    ObjectListingPage page;
    if (cycle == OBJECTS) {
      page.nextToken = cursor(token);
      if (pages == 3 && !emptyCycle) page.objects.push_back({prefix + "log"});
      co_return page;
    }
    if (emptyFirst && token.empty()) {
      page.nextToken = root;
    } else {
      for (auto& name: objects) {
        if (!name.starts_with(root) || name <= token) continue;
        if (page.objects.size() == std::min(pageSize, limit)) {
          page.nextToken = page.objects.back().key;
          break;
        }
        page.objects.push_back({name});
      }
    }
    if (injectNeighbor) page.objects.push_back({neighbor + "x"});
    event("list objects");
    co_return page;
  }
  kj::Promise<void> removeListed(std::string root, std::string name) {
    check(name.starts_with(root) && objects.erase(name) == 1, "changed listed name");
    starts.erase(name);
    event("remove");
    co_return;
  }
};

struct State {
  Bucket bucket;
  std::string mapping = id;
  Registration expected = original;
  bool deleting = false, serving = true, announced = false;
  uint64_t revision = 7;
  bool permanent = false, retained = false;
  uint64_t age = 51, elapsed = 0;
  bool empty() const {
    return std::none_of(bucket.objects.begin(), bucket.objects.end(), [&](auto& k) { return k.starts_with(bucket.scanPrefix); });
  }
};

struct Store final: NamespaceBucket<Bucket>, OrphanChecks {
  State& s;
  Bucket& b;
  std::vector<std::string> draws{fresh};
  std::function<kj::Promise<void>()> beforeMark, beforePurge;
  explicit Store(State& s): NamespaceBucket(s.bucket), s(s), b(s.bucket) {}

  std::string randomId() override {
    KJ_REQUIRE(!draws.empty(), "unexpected allocation");
    auto result = draws.back();
    draws.pop_back();
    return result;
  }
  kj::Promise<bool> permanentlyDeleted(std::string tenant) override {
    check(tenant == "tenant", "wrong tenant deletion probe");
    co_return s.permanent;
  }
  unsigned withdrawn = 0;
  kj::Promise<void> withdrawIntroduction(Registration r) override {
    ++withdrawn;
    if (!s.deleting && s.mapping == r.namespaceId) s.mapping.clear();
    co_return;
  }
  kj::Promise<void> markDeleting(Registration r) override {
    KJ_REQUIRE(!s.permanent && s.mapping == r.namespaceId, "no such mapping");
    s.deleting = true;
    b.event("deleting");
    if (beforeMark) co_await beforeMark();
  }
  kj::Promise<void> announceDeletion(Registration r) override {
    ++b.announcements;
    check(b.records.contains(key(NamespaceKey{r.namespaceId, true})) && r == s.expected, "announcement before mark");
    s.announced = true;
    b.event("announce");
    co_return;
  }
  kj::Promise<void> stopServing(Registration r) override {
    check(s.announced && r == s.expected, "stop without announcement");
    s.serving = false;
    b.event("stop");
    if (beforePurge) co_await beforePurge();
  }
  kj::Promise<void> removeFromManifest(Registration r) override {
    check(!s.permanent, "edited a permanently deleted tenant");
    if (s.mapping == r.namespaceId) s.mapping.clear();
    b.event("release");
    co_return;
  }
  kj::Promise<NamespaceBase> current(std::string tenant) override {
    check(tenant == "tenant", "wrong tenant");
    b.event("base");
    co_return NamespaceBase{s.revision, s.permanent};
  }
  uint64_t monotonicMs() const override { return s.elapsed; }
  uint64_t nowUnixMs() const override { return b.now; }
  kj::Promise<uint64_t> ageMs(std::string ns) override {
    check(ns == s.expected.namespaceId, "wrong age key");
    b.event("age");
    co_return s.age;
  }
  kj::Promise<bool> dataEmpty(std::string ns) override {
    check(ns == s.expected.namespaceId, "wrong data prefix");
    b.event("empty");
    co_return s.empty();
  }
  kj::Promise<bool> retainedReferences(std::string ns) override {
    check(ns == s.expected.namespaceId, "wrong retained id");
    b.event("references");
    co_return s.retained || s.mapping == ns;
  }
};

template <typename F>
void storageFailureOnly(F run) {
  try {
    run();
    check(false, "unproven read accepted");
  } catch (const kj::Exception& e) {
    check(isStorageFailure(e), "unclassified storage error");
  }
}

void uncertainReads(kj::WaitScope& wait) {
  State s;
  auto& b = s.bucket;
  Store store(s);
  b.objects.insert(logKey(id));
  b.now = retireAt;
  auto sweep = [&] { sweepNamespace(store, deletion, retireAt, keep).wait(wait); };
  for (auto bytes: {replace(encodeDeletion(deletion), "\"format\":1", "\"format\":2"),
           encodeDeletion({other, 100})}) {
    b.records[markKey] = bytes;
    storageFailureOnly([&] { deleteNamespace(store, original, 120).wait(wait); });
    storageFailureOnly([&] { store.markDeletedOnce(deletion).wait(wait); });
    storageFailureOnly(sweep);
  }
  b.records[markKey] = encodeDeletion(deletion);
  for (auto error: {ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"},
           ObjectResponse{404, ""}, ObjectResponse{503, ""}}) {
    for (auto name: {registrationKey, markKey}) {
      b.faults[name] = error;
      storageFailureOnly(sweep);
      storageFailureOnly([&] { namespaceActive(store, id, "tenant").wait(wait); });
      b.faults.clear();
    }
  }
  for (auto clock: {ObjectResponse{200, b.records.at(markKey), 0, 1000},
           ObjectResponse{200, b.records.at(markKey), retireAt, 0},
           ObjectResponse{200, b.records.at(markKey), 1000, 2000}}) {
    b.faults[markKey] = clock;
    storageFailureOnly(sweep);
  }
  b.faults.clear();
  // Delay the manifest edit until the caller's timestamp looks old.
  // Even an adapter without clock evidence must refuse early retirement.
  State delayed;
  Store writer(delayed);
  writer.beforeMark = [&]() -> kj::Promise<void> {
    delayed.bucket.now = retireAt;
    co_return;
  };
  deleteNamespace(writer, original, deletion.deletedUnixMs).wait(wait);
  check(delayed.bucket.modified == retireAt && !writer.oldMark(deletion, retireAt, keep).wait(wait),
      "retired a freshly written mark");
  storageFailureOnly([&] { writer.NamespaceStore::oldMark(deletion, retireAt, keep).wait(wait); });
  check(!b.announcements && b.objects.contains(logKey(id)) && s.mapping == id &&
      b.records.size() == 2, "cleaned up after uncertain read");
}

void formatTokens(kj::WaitScope& wait) {
  for (std::string token: {"1", "1.0", "1e0", "1.0000000000000001", R"("1")"}) {
    for (bool mark: {false, true}) {
      State s;
      Store store(s);
      auto& b = s.bucket;
      b.now = retireAt;
      b.objects.insert(logKey(id));
      b.records[markKey] = encodeDeletion(deletion);
      auto& bytes = b.records.at(mark ? markKey : registrationKey);
      bytes = replace(bytes, R"("format":1)", R"("format":)" + token);
      bool valid = token == "1";
      check((mark ? decodeNamespaceDeletion(bytes).has_value() : decodeNamespaceRegistration(bytes).has_value())
          == valid, "wrong format token accepted");
      auto collide = [&] {
        if (mark) store.markDeletedOnce(deletion).wait(wait);
        else check(!store.registerOnce(original).wait(wait), "reused occupied registration");
      };
      auto sweep = [&] { sweepNamespace(store, deletion, retireAt, keep).wait(wait); };
      if (valid) {
        collide();
        sweep();
        check(b.objects.empty() && b.records.empty(), "literal format failed cleanup");
      } else {
        storageFailureOnly(collide);
        storageFailureOnly(sweep);
        check(!b.announcements && s.mapping == id && b.objects.contains(logKey(id)) && b.records.size() == 2,
            "invalid format authorized cleanup");
      }
    }
  }
}

void lostRegistration(kj::WaitScope& wait) {
  enum Outcome { MATCH, RETIRED, OTHER };
  for (auto outcome: {MATCH, RETIRED, OTHER}) {
    State s;
    Store store(s);
    auto& b = s.bucket;
    b.records.clear();
    s.mapping.clear();
    store.draws = {id};
    auto reply = kj::newPromiseAndFulfiller<void>();
    b.registrationReply = [&]() -> kj::Promise<void> {
      co_await kj::mv(reply.promise);
      auto error = storageFailure(kj::Exception::Type::FAILED, kj::str("lost registration reply"));
      markWriteOutcomeUnknown(error);
      throw kj::mv(error);
    };
    auto pending = createNamespace(store, "tenant", original.kind, 1024, original.createdUnixMs);
    check(!pending.poll(wait) && b.records.at(registrationKey) == encodeRegistration(original),
        "registration was not in flight");
    if (outcome == RETIRED) {
      s.permanent = true;
      OrphanSweep orphan(id);
      check(orphan.run(store, store, 50, 10).wait(wait), "orphan not marked");
      b.now = retireAt;
      sweepNamespace(store, {id, 1000}, retireAt, keep).wait(wait);
      check(b.records.empty(), "registration not retired before reply");
    }
    if (outcome == OTHER) b.records[registrationKey] = encodeRegistration({id, "tenant", original.kind, 1024, 101});
    reply.fulfiller->fulfill();
    if (outcome == MATCH) check(pending.wait(wait) == original, "did not recover exact registration");
    else storageFailureOnly([&] { pending.wait(wait); });
    check(std::count(b.events.begin(), b.events.end(), "register") == 1 && b.events.back() == "read registration",
        "lost registration was replayed or left unverified");
  }
}

void pendingNotice(kj::WaitScope& wait) {
  for (auto announced: {id, other}) {
    State s;
    Store store(s);
    auto& b = s.bucket;
    auto gate = kj::newPromiseAndFulfiller<void>();
    unsigned reads = 0;
    b.afterRead = [&](const std::string& name) -> kj::Promise<void> {
      if (name == registrationKey && ++reads == 4) co_await kj::mv(gate.promise);
    };
    auto pending = createNamespaceTerm(store, id, "tenant", [&]() -> kj::Promise<bool> {
      co_return b.objects.insert(termKey(id)).second;
    });
    check(!pending.poll(wait) && reads == 4, "did not hold the last registration read");
    b.records[key(NamespaceKey{announced, true})] = encodeDeletion({announced, 100});
    store.noticeDeletion(announced);
    gate.fulfiller->fulfill();
    check(pending.wait(wait) == (announced != id), "deletion crossed an outstanding confirmation");
  }
}

void delayedOpen(kj::WaitScope& wait) {
  enum Event { VOID_WINS, BEFORE_REPLY, BEFORE_GRANT, AFTER_GRANT };
  for (auto when: {VOID_WINS, BEFORE_REPLY, BEFORE_GRANT, AFTER_GRANT}) {
    State s;
    auto& b = s.bucket;
    Store store(s);
    s.serving = false;
    check(createNamespaceTerm(store, id, "tenant", [&]() -> kj::Promise<bool> {
      co_return b.objects.insert(termKey(id)).second;
    }).wait(wait), "term did not win");
    auto start = data::key(data::EpochKey{{id, 0}, 1, data::EpochKey::START});
    auto delivery = kj::newPromiseAndFulfiller<void>();
    auto open = [&]() -> kj::Promise<bool> {
      co_await kj::mv(delivery.promise);
      b.createStart(start, "open");
      // Lose the reply. OPEN and VOID compete for the very same key.
      auto decision = b.starts.find(start);
      if (decision == b.starts.end() || decision->second != "open") co_return false;
      co_return co_await namespaceActive(store, id, "tenant");
    };
    auto permission = open();
    check(!permission.poll(wait), "OPEN did not wait for delivery");
    if (when == VOID_WINS) b.createStart(start, "void");
    if (when == BEFORE_REPLY) b.records[markKey] = encodeDeletion(deletion);
    unsigned reads = 0;
    auto gate = kj::newPromiseAndFulfiller<void>();
    b.afterRead = [&](const std::string& name) -> kj::Promise<void> {
      if (name == registrationKey && ++reads == 2 && when != VOID_WINS) co_await kj::mv(gate.promise);
    };
    delivery.fulfiller->fulfill();
    if (when == BEFORE_GRANT || when == AFTER_GRANT) {
      check(!permission.poll(wait) && reads == 2, "no final registration read after OPEN");
      if (when == BEFORE_GRANT) store.markDeletedOnce(deletion).wait(wait);
      gate.fulfiller->fulfill();
    }
    s.serving = permission.wait(wait);
    check(b.starts.at(start) == (when == VOID_WINS ? "void" : "open"), "overwrote an immutable start");
    check((when != VOID_WINS || reads == 0) && s.serving == (when == AFTER_GRANT), "wrong authority after OPEN");
    if (s.serving) {
      deleteNamespace(store, original, 100).wait(wait);
      check(!s.serving, "deletion left the owner serving");
    }
  }
}

void changedRegistration(kj::WaitScope& wait) {
  State s;
  Store store(s);
  auto result = createNamespaceTerm(store, id, "tenant", [&]() -> kj::Promise<bool> {
    auto changed = original;
    ++changed.createdUnixMs;
    s.bucket.records[registrationKey] = encodeRegistration(changed);
    co_return true;
  }).wait(wait);
  check(!result, "registration changed across term creation");
}

void permanentCleanup(kj::WaitScope& wait) {
  for (auto item: {"object", "upload", "mark", "empty"}) {
    State s;
    Store store(s);
    auto& b = s.bucket;
    s.mapping.clear();
    s.revision = 0;
    s.age = 1;
    if (item == std::string_view("object")) b.objects.insert(logKey(id));
    if (item == std::string_view("upload")) b.uploads.emplace(logKey(id), "young");
    if (item == std::string_view("mark")) b.records[markKey] = encodeDeletion(deletion);
    auto run = [&] { return revisitDeletedNamespace(store, "tenant", id, 100).wait(wait); };
    check(!run() && !b.sent, "missing manifest treated as permanent deletion");
    s.permanent = true;
    b.records[registrationKey] = encodeRegistration({id, "foreign", original.kind, 1024, 5});
    check(!run() && !b.sent && !b.announcements, "permanent mark reached another tenant");
    b.records[registrationKey] = encodeRegistration(original);
    if (item == std::string_view("empty")) {
      check(!run() && !b.sent, "empty orphan skipped age checks");
      continue;
    }
    check(run() && !s.serving && s.announced && b.records.contains(markKey) &&
        b.uploads.empty() && b.objects.empty(), "skipped deleted tenant residue");
    b.objects.insert(logKey(id, 2));
    b.objects.insert(logKey(other));
    b.now = retireAt;
    sweepNamespace(store, deletion, retireAt, keep).wait(wait);
    check(b.objects == std::set<std::string>{logKey(other)}, "deleted tenant final sweep");
    check(b.records.empty() && !s.deleting && std::count(b.events.begin(), b.events.end(), "release") == 0,
        "permanent tenant cleanup edited a manifest");
  }
}

void completionDuringProbe(kj::WaitScope& wait) {
  State s;
  Store store(s);
  auto& b = s.bucket;
  s.permanent = true;
  s.mapping.clear();
  s.revision = 0;
  auto name = logKey(id);
  b.uploads.emplace(name, "young");
  bool completed = false;
  b.hook = [&](auto event) {
    if (!completed && (event == "list uploads" || event == "list objects")) {
      // The first page has already been sampled. Complete before its
      // reply, so the next listing can only see the resulting object.
      check(b.uploads.erase({name, "young"}) == 1, "lost pending upload");
      b.objects.insert(name);
      completed = true;
    }
  };
  check(revisitDeletedNamespace(store, "tenant", id, 100).wait(wait) && completed &&
      b.records.contains(markKey) && b.uploads.empty() && b.objects.empty(),
      "completion slipped between residue probes");
}

void boundedWork(kj::WaitScope& wait) {
  State s;
  Store store(s);
  store.draws.assign(4, id);
  try {
    createNamespace(store, "tenant", original.kind, 1024, 100).wait(wait);
    check(false, "collision accepted");
  } catch (const kj::Exception& e) {
    check(isWriteConflict(e), "exhausted draws must be a conflict");
  }
  check(store.draws.size() == 1, "kept drawing ids after repeated collisions");
  check(std::count(s.bucket.events.begin(), s.bucket.events.end(), "register") == 1,
      "tried the same occupied id twice");
  s.permanent = true;
  s.mapping.clear();
  unsigned listings = 0;
  s.bucket.hook = [&](auto event) {
    if (event == "references") {
      check(++listings <= 2, "stuck on one slow candidate");
      s.elapsed += 11;
    }
  };
  OrphanSweep slow(id);
  check(!slow.run(store, store, 50, 10).wait(wait) && listings == 2 && !s.bucket.sent, "unbounded or stale sweep");
  s.bucket.hook = nullptr;
  s.expected.namespaceId = other;
  s.bucket.scanPrefix = neighbor;
  s.bucket.records[key(NamespaceKey{other, false})] = encodeRegistration(s.expected);
  OrphanSweep fast(other);
  check(fast.run(store, store, 50, 10).wait(wait) && !s.bucket.records.contains(markKey), "next candidate starved");
}

void publication(kj::WaitScope& wait) {
  enum Result { VALID, MISSING, FOREIGN, DIFFERENT, MARKED, UNKNOWN, REPLACED, DELETING };
  for (auto outcome: {VALID, MISSING, FOREIGN, DIFFERENT, MARKED, UNKNOWN, REPLACED, DELETING}) {
    State s;
    auto& b = s.bucket;
    Store store(s);
    store.draws = {other, fresh};
    auto publish = [&](uint64_t base, Registration proposed) -> kj::Promise<Published> {
      check(base == s.revision && proposed.namespaceId == fresh, "proposal");
      // The writer refreshes a new registration after the half-age window.
      constexpr uint64_t sweepAge = 50;
      s.elapsed += 26;
      if (s.elapsed <= sweepAge / 2) co_return proposed;
      auto replacement = co_await createNamespace(store, proposed.tenantId, proposed.kind, 1024,
          proposed.createdUnixMs + s.elapsed);
      ++s.revision;
      s.mapping = replacement.namespaceId;
      auto name = key(NamespaceKey{other, false});
      if (outcome == MISSING) b.records.erase(name);
      if (outcome == FOREIGN) b.records[name] = encodeRegistration({other, "other", original.kind, 1024, 126});
      if (outcome == DIFFERENT)
        b.records[name] = encodeRegistration({other, "tenant", Registration::DATABASE, 1024, 126});
      if (outcome == MARKED || outcome == REPLACED || outcome == DELETING)
        b.records[key(NamespaceKey{other, true})] = encodeDeletion({other, 127});
      if (outcome == REPLACED) s.mapping = id;
      if (outcome == DELETING) s.deleting = true;
      if (outcome == UNKNOWN) b.faults[name] = {503, ""};
      co_return replacement;
    };
    auto run = [&] {
      return introduceNamespace(store, store, "tenant", original.kind, 1024, 100, publish).wait(wait);
    };
    if (outcome == VALID) {
      auto result = run();
      check(result && result->namespaceId == other && !store.withdrawn, "returned superseded proposal");
    } else if (outcome == UNKNOWN) {
      storageFailureOnly(run);
      check(!store.withdrawn && s.mapping == other, "repaired uncertain registration");
    } else if (outcome == REPLACED || outcome == DELETING) {
      fails(run, "confirmed a discarded or deleting introduction");
      check(s.mapping == (outcome == REPLACED ? id : other), "withdrawal released a different or deleting mapping");
    } else {
      fails(run, "accepted invalid published registration");
      check(store.withdrawn == 1 && s.mapping.empty() && b.records.contains(registrationKey),
          "failed to withdraw just the broken introduction");
    }
  }
}

void restoreRetry(kj::WaitScope& wait) {
  State s;
  Store store(s);
  auto source = original;
  source.kind = Registration::DATABASE;
  s.bucket.records[registrationKey] = encodeRegistration(source);
  Manifest manifest{};
  manifest.tenantId = source.tenantId;
  manifest.revision = s.revision;
  auto reserve = [&](int64_t time) -> kj::Promise<std::string> {
    auto it = manifest.databases.find("copy");
    if (it != manifest.databases.end()) {
      auto& pending = it->second;
      KJ_REQUIRE(pending.status == "restoring" && pending.restore->sourceNamespaceId == id &&
          std::get<int64_t>(pending.restore->requested) == time, "conflicting restore");
      co_return pending.id;
    }
    auto publish = [&](uint64_t base, Registration target) -> kj::Promise<Published> {
      check(base == manifest.revision && target.namespaceId == fresh, "wrong restore proposal");
      auto& entry = manifest.databases["copy"];
      entry.id = target.namespaceId;
      entry.status = "restoring";
      entry.createdRevision = ++manifest.revision;
      entry.restore = RestoreIntent{"Restore-00000001", id, time,
          {databaseRootId(id), 0, 7, uint64_t{1} << 63, std::string(64, 'a')}};
      failStorage("lost reservation reply");
    };
    auto result = co_await introduceNamespace(store, store, manifest.tenantId, source.kind, 1024, 100, publish, id);
    co_return result->namespaceId;
  };
  storageFailureOnly([&] { reserve(42).wait(wait); });
  check(reserve(42).wait(wait) == fresh, "lost reservation was not resumed");
  fails([&] { reserve(43).wait(wait); }, "accepted different restore");
  check(s.bucket.records.size() == 2 && manifest.databases.at("copy").restore->resolved.through == 7,
      "replaced the original reservation");
}

void fullPage(kj::WaitScope& wait) {
  State s;
  auto& b = s.bucket;
  Store store(s);
  b.pageSize = 1000;
  for (unsigned n = 1; n <= 1001; ++n) b.objects.insert(logKey(id, n));
  deleteNamespace(store, original, 100).wait(wait);
  check(b.objects.empty() && std::count(b.events.begin(), b.events.end(), "list objects") == 2, "lost last log");
}

// The recurring sweep in #556 owns discovery and minimum age. Its fake
// receives one listed key (and upload id where applicable), with that
// page's own store time. An uncertain registration read defers the item.
bool recurring(Store& store, kj::WaitScope& wait, const std::string& ns, const std::string& name,
    uint64_t stamp, uint64_t pageTime, std::string upload = {}) {
  if (!stamp || pageTime <= stamp || pageTime - stamp <= 50 || !name.starts_with(dataPrefix(ns))) return false;
  try {
    if (store.registration(ns).wait(wait)) return false;
  } catch (const kj::Exception& error) {
    if (isStorageFailure(error)) return false;
    throw;
  }
  if (upload.empty()) store.b.removeListed(dataPrefix(ns), name).wait(wait);
  else store.b.abortMultipart(name, upload).wait(wait);
  return true;
}

void lateArrivals(kj::WaitScope& wait) {
  State s;
  Store store(s);
  auto& b = s.bucket;
  auto name = logKey(id);
  b.uploads.emplace(name, "started");
  b.objects.insert(logKey(id, 2));
  check(!recurring(store, wait, id, name, 100, 151, "started") &&
      !recurring(store, wait, id, logKey(id, 2), 100, 151), "registered prefix removed");
  deleteNamespace(store, original, 100).wait(wait);
  check(b.uploads.empty() && b.objects.empty() && !b.completionWins, "multipart abort did not succeed");
  // Two more initiations are still in flight at the last upload listing.
  // One becomes visible only after retirement. The other uploads and
  // completes after the last object listing, with no intervening abort.
  auto initiation = kj::newPromiseAndFulfiller<void>();
  auto completion = kj::newPromiseAndFulfiller<void>();
  auto delayed = [&](bool uploadOnly) -> kj::Promise<void> {
    if (uploadOnly) {
      co_await kj::mv(initiation.promise);
      b.uploads.emplace(name, "late");
    } else {
      co_await kj::mv(completion.promise);
      check(b.uploads.erase({name, "finishing"}) == 1, "late completion after abort");
      b.objects.insert(name);
    }
  };
  auto pending = delayed(true);
  auto completing = delayed(false);
  check(!pending.poll(wait) && !completing.poll(wait), "early upload delivery");
  auto write = logKey(id, 3);
  b.hook = [&](auto event) {
    if (event == "list uploads") b.uploads.emplace(name, "finishing");
    if (event == "list objects") {
      // The sole page is already sampled. Deliver a small PUT before
      // the sweeper can retire the registration.
      check(b.objects.empty() && b.records.contains(registrationKey) && b.records.contains(markKey),
          "missed the final listing before retirement");
      b.objects.insert(write);
    }
  };
  b.now = retireAt;
  sweepNamespace(store, deletion, retireAt, keep).wait(wait);
  b.hook = nullptr;
  check(b.records.empty() && b.uploads.contains({name, "finishing"}), "lost pending completion");
  check(b.objects.contains(write) && !recurring(store, wait, id, write, retireAt, retireAt + 50) &&
      recurring(store, wait, id, write, retireAt, retireAt + 51) && b.objects.empty(),
      "late PUT missed recurring cleanup after retirement");
  completion.fulfiller->fulfill();
  completing.wait(wait);
  for (bool uploadOnly: {false, true}) {
    std::string upload = uploadOnly ? "late" : "";
    if (uploadOnly) {
      initiation.fulfiller->fulfill();
      pending.wait(wait);
      check(b.objects.empty() && b.uploads.size() == 1, "prefix not upload-only");
    }
    check(!recurring(store, wait, id, name, 63000, 63050, upload), "young arrival removed");
    check(!recurring(store, wait, other, name, 63000, 63051, upload), "wrong prefix");
    b.faults[registrationKey] = {503, ""};
    check(!recurring(store, wait, id, name, 63000, 63051, upload), "uncertain registration allowed cleanup");
    b.faults.clear();
    check(recurring(store, wait, id, name, 63000, 63051, upload) && b.objects.empty() && b.uploads.empty(),
        "late item did not reach recurring cleanup");
  }
}

void concurrentRetirement(kj::WaitScope& wait) {
  for (bool loseReply: {false, true}) {
    State s;
    auto& b = s.bucket;
    Store first(s), second(s);
    deleteNamespace(first, original, 100).wait(wait);
    b.now = retireAt;
    auto gate = kj::newPromiseAndFulfiller<void>();
    bool held = false;
    b.afterRead = [&](const std::string& name) -> kj::Promise<void> {
      if (name == markKey && !held) {
        held = true;
        co_await kj::mv(gate.promise);
      }
    };
    // A has a valid old mark response in flight. B can retire the
    // registration before A issues its registration GET.
    auto pending = sweepNamespace(first, deletion, retireAt, keep);
    check(!pending.poll(wait) && held, "did not pause at old mark");
    b.hook = [&](auto event) {
      if (loseReply && event == "retire registration") failStorage("lost DELETE reply");
    };
    auto finish = [&] { sweepNamespace(second, deletion, retireAt, keep).wait(wait); };
    if (loseReply) storageFailureOnly(finish);
    else finish();
    check(!b.records.contains(registrationKey) && b.records.contains(markKey) == loseReply,
        "second sweep did not reach retirement");
    b.hook = nullptr;
    auto name = logKey(id);
    b.uploads.emplace(name, "late");
    b.objects.insert(logKey(id, 2));
    b.events.clear();
    gate.fulfiller->fulfill();
    pending.wait(wait);
    check(b.records.empty(), "did not retire the remaining mark");
    check(b.uploads.contains({name, "late"}) && b.objects.contains(logKey(id, 2)) &&
        std::count(b.events.begin(), b.events.end(), "list uploads") == 0 &&
        std::count(b.events.begin(), b.events.end(), "list objects") == 0, "re-purged after retirement");
    check(!recurring(first, wait, id, name, 63000, 63050, "late") &&
        !recurring(first, wait, id, logKey(id, 2), 63000, 63050), "removed fresh residue");
    check(recurring(first, wait, id, name, 63000, 63051, "late") &&
        recurring(first, wait, id, logKey(id, 2), 63000, 63051), "missed expired residue");
  }
}

void registration(kj::WaitScope& wait) {
  State s;
  auto& b = s.bucket;
  Store store(s);
  for (uint32_t shards: {1, 1025}) {
    store.draws = {fresh};
    fails([&] { createNamespace(store, "tenant", original.kind, shards, 100).wait(wait); }, "created unsupported shards");
    check(b.records.size() == 1, "registered a nonstandard shard count");
  }
  auto random = store.NamespaceBucket<Bucket>::randomId();
  check(!dataPrefix(random).empty() && random != store.NamespaceBucket<Bucket>::randomId(), "random namespace id");
  auto publish = [&](uint64_t base, Registration r) -> kj::Promise<Published> {
    check(store.draws.empty() && r.namespaceId == fresh && r.tenantId == "tenant" && r.shards == 1024 &&
        r.kind == Registration::DATABASE && r.createdUnixMs == 100, "wrong target");
    check(b.records.at(key(NamespaceKey{fresh, false})) == encodeRegistration(r), "published before registration");
    if (base != s.revision) co_return std::nullopt;
    co_return r;
  };
  b.records[key(NamespaceKey{other, true})] = encodeDeletion({other, 1});
  store.draws = {fresh, id, other};
  auto result = introduceNamespace(store, store, "tenant", Registration::DATABASE, 1024, 100, publish).wait(wait);
  check(result && b.events.front() == "base" && !b.records.contains(key(NamespaceKey{other, false})) &&
      b.records.at(registrationKey) == encodeRegistration(original), "reused a marked or registered id");
  auto restored = std::string(64, 'd');
  store.draws = {restored};
  auto restore = [&](std::string source) {
    return introduceNamespace(store, store, "tenant", Registration::DATABASE, 1024, 101,
        [&](uint64_t base, Registration r) -> kj::Promise<Published> {
          check(base == s.revision && r.namespaceId == restored && r.kind == Registration::DATABASE, "restore");
          co_return r;
        }, source).wait(wait);
  };
  fails([&] { restore(id); }, "restored from a class");
  auto foreign = *result;
  foreign.tenantId = "foreign";
  auto dbKey = key(NamespaceKey{fresh, false});
  b.records[dbKey] = encodeRegistration(foreign);
  fails([&] { restore(fresh); }, "restored from another tenant");
  b.records[dbKey] = encodeRegistration(*result);
  b.records[key(NamespaceKey{fresh, true})] = encodeDeletion({fresh, 9});
  fails([&] { restore(fresh); }, "restored from a marked source");
  b.records.erase(key(NamespaceKey{fresh, true}));
  check(restore(fresh).has_value(), "restore target not registered");
  s.permanent = true;
  store.draws = {fresh};
  fails([&] { introduceNamespace(store, store, "tenant", original.kind, 1024, 100, publish).wait(wait); },
      "introduced a namespace after tenant deletion");
  check(store.draws.size() == 1, "allocated an id for a deleted tenant");
  s.permanent = false;
  check(!namespaceActive(store, id, "other").wait(wait), "foreign node confirmation");
  bool sent = false;
  b.conflict = true;
  store.draws = {std::string(64, 'e'), std::string(64, 'f')};
  fails([&] {
    introduceNamespace(store, store, "tenant", original.kind, 1024, 100,
        [&](auto, auto r) -> kj::Promise<Published> { sent = true; co_return r; }).wait(wait);
  }, "accepted unconfirmed registration");
  check(!sent && store.draws.size() == 1, "retried an in-flight registration");
  b.conflict = false;
  for (bool wrongTenant: {true, false}) {
    auto old = original;
    if (wrongTenant) old.tenantId = "foreign";
    else old.kind = Registration::DATABASE;
    b.events.clear();
    fails([&] { deleteNamespace(store, old, 100).wait(wait); }, "deleted a mismatched registration");
    check(!s.deleting && b.events == std::vector<std::string>{"read registration"},
        "deletion continued past a registration mismatch");
  }
  b.records[registrationKey] = encodeRegistration(*result);
  fails([&] { namespaceActive(store, id, "tenant").wait(wait); }, "trusted id inconsistent with key");
  b.records[registrationKey] = encodeRegistration(original);
  b.hook = [&](auto event) {
    if (event == "read registration") {
      b.records.erase(registrationKey);
      b.records.erase(markKey);
    }
  };
  check(!namespaceActive(store, id, "tenant").wait(wait), "missed retirement across reads");

  for (bool marked: {false, true}) {
    State bad;
    Store adapter(bad);
    bad.bucket.hook = [&](auto event) {
      if (event != "register") return;
      if (marked) bad.bucket.records[key(NamespaceKey{fresh, true})] = encodeDeletion({fresh, 10});
      else bad.bucket.records[dbKey] = encodeRegistration(foreign);
    };
    bool committed = false;
    fails([&] {
      introduceNamespace(adapter, adapter, "tenant", Registration::DATABASE, 1024, 100,
          [&](auto, auto r) -> kj::Promise<Published> { committed = true; co_return r; }).wait(wait);
    }, "committed a mismatched registration");
    check(!committed, "invalid publication sent");
  }
}

void recreation(kj::WaitScope& wait) {
  for (auto kind: {Registration::CLASS, Registration::DATABASE}) {
    State s;
    Store store(s);
    s.expected.kind = kind;
    auto& b = s.bucket;
    b.records[registrationKey] = encodeRegistration(s.expected);
    Manifest manifest{};
    manifest.tenantId = original.tenantId;
    auto before = b.records.at(registrationKey);
    auto rename = [&](auto& names) -> ManifestNamespace& {
      ManifestNamespace& entry = names["original"];
      entry = {id, ++manifest.revision, "active", 1024};
      auto handle = names.extract("original");
      handle.key() = "renamed";
      names.insert(std::move(handle));
      ++manifest.revision;
      return names.at("renamed");
    };
    auto& renamed = kind == Registration::CLASS ? rename(manifest.workers["worker"].namespaces)
                                                 : rename(manifest.databases);
    check(renamed.createdRevision == 1 && b.records.at(registrationKey) == before &&
        namespaceActive(store, renamed.id, "tenant").wait(wait) &&
        store.registration(id).wait(wait) == s.expected, "rename lost immutable identity");
    deleteNamespace(store, s.expected, 100).wait(wait);
    check(s.mapping.empty(), "deletion held quota after purge");
    auto replacement = introduceNamespace(store, store, "tenant", kind, 1024, 101,
        [&](uint64_t base, Registration r) -> kj::Promise<Published> {
          if (s.revision != base || !s.mapping.empty()) co_return std::nullopt;
          renamed.id = s.mapping = r.namespaceId;
          co_return r;
        }).wait(wait);
    check(replacement && replacement->namespaceId == fresh, "reused deleted id");
    b.now = retireAt;
    sweepNamespace(store, deletion, retireAt, keep).wait(wait);
    check(s.mapping == fresh && namespaceActive(store, renamed.id, "tenant").wait(wait),
        "sweep removed replacement under same name");
  }
}

void populate(State& s) {
  auto& b = s.bucket;
  b.emptyFirst = b.completionWins = true;
  b.objects = {prefix + "a", prefix + "b", prefix + "future file?", neighbor + "x"};
  b.uploads = {{prefix + "a", "1"}, {prefix + "a", "2"}, {prefix + "z", "3"}, {neighbor + "x", "other"}};
}

void clean(const State& s) {
  check(s.bucket.objects == std::set<std::string>{neighbor + "x"}, "incomplete object purge or wrong prefix");
  check(s.bucket.uploads == std::set<Upload>{{neighbor + "x", "other"}}, "upload open or wrong prefix");
}

void late(State& s) {
  auto& b = s.bucket;
  b.objects.insert(logKey(id, 2));
  b.objects.insert(prefix + "z");  // a different upload completed after the purge
  b.uploads.emplace(prefix + "late", "4");
  b.now = retireAt;
}

void repeatedCursors(kj::WaitScope& wait) {
  for (auto cycle: {Bucket::OBJECTS, Bucket::UPLOADS}) {
    for (auto [finalSweep, emptyCycle]: {std::pair{false, true}, std::pair{false, false},
                                        std::pair{true, true}, std::pair{true, false}}) {
      State s;
      Store store(s);
      auto& b = s.bucket;
      if (finalSweep) deleteNamespace(store, original, 100).wait(wait);
      b.now = finalSweep ? retireAt : 1000;
      b.cycle = cycle;
      b.emptyCycle = emptyCycle;
      b.objects.insert(prefix + "log");
      if (cycle == Bucket::UPLOADS) b.uploads.emplace(prefix + "upload", "pending");
      auto run = [&] {
        if (finalSweep) sweepNamespace(store, deletion, retireAt, keep).wait(wait);
        else deleteNamespace(store, original, 100).wait(wait);
      };
      try {
        run();
        check(false, "accepted a repeated cursor");
      } catch (const kj::Exception& error) {
        check(isStorageFailure(error) && b.pages == 3, "cycle did not stop on A, B, A");
      }
      check(b.objects.contains(prefix + "log") && (cycle != Bucket::UPLOADS || b.uploads.size() == 1),
          "processed a page with a repeated cursor");
      check(s.mapping == (finalSweep ? "" : id) && b.records.contains(registrationKey) && b.records.contains(markKey),
          "released quota or retired records on a failed scan");
      b.cycle = Bucket::NONE;
      run();
      check(s.mapping.empty() && b.objects.empty() && b.uploads.empty() && b.records.empty() == finalSweep,
          "fresh scan after cursor failure did not converge");
    }
  }
}

void rejectedContinuation(kj::WaitScope& wait) {
  for (bool completed: {false, true}) {
    for (bool finalSweep: {false, true}) {
      State s;
      Store store(s);
      auto& b = s.bucket;
      if (finalSweep) deleteNamespace(store, original, 100).wait(wait);
      auto name = logKey(id);
      b.uploads = {{name, "boundary"}, {name, "survivor"}};
      b.now = finalSweep ? retireAt : 1000;
      b.rejectGoneCursor = true;
      b.completionWins = completed;
      b.events.clear();
      auto run = [&] {
        if (finalSweep) sweepNamespace(store, deletion, retireAt, keep).wait(wait);
        else deleteNamespace(store, original, 100).wait(wait);
      };
      storageFailureOnly(run);
      check(std::count(b.events.begin(), b.events.end(), "list uploads") == 1 &&
          b.events.back() == "reject continuation" && b.uploads == std::set<Upload>{{name, "survivor"}} &&
          b.objects.contains(name) == completed, "restarted or accepted an incomplete scan");
      check(s.mapping == (finalSweep ? "" : id) && b.records.contains(registrationKey) && b.records.contains(markKey),
          "released quota or records on continuation rejection");
      b.completionWins = false;
      run();  // Next scheduled pass starts before the surviving id.
      check(b.uploads.empty() && b.objects.empty() && s.mapping.empty() && b.records.empty() == finalSweep,
          "next scheduled scan missed the surviving upload");
    }
  }
}

void deletionOrder(kj::WaitScope& wait) {
  State s;
  auto& b = s.bucket;
  Store store(s);
  populate(s);
  b.hook = [&](auto event) {
    if (event == "mark") check(s.deleting && s.mapping == id, "marked before manifest");
    if (event == "list uploads") check(!s.serving && s.announced, "purge before stop");
    if (event == "release") clean(s);
    if (event == "retire registration") {
      clean(s);
      check(b.records.contains(markKey), "mark retired first");
    }
  };
  deleteNamespace(store, original, 100).wait(wait);
  clean(s);
  check(s.mapping.empty() && !s.serving && s.announced && b.records.at(markKey) == encodeDeletion(deletion) &&
      b.records.contains(registrationKey), "did not release name or keep both records");
  auto first = b.events.size();
  check(namespaceKeepMs(10000, 30000, 20000) == keep && namespaceKeepMs(UINT64_MAX, 1, 1) == UINT64_MAX &&
      namespaceKeepMs(1, 1, UINT64_MAX) == UINT64_MAX, "unsafe retention interval");
  s.mapping = fresh;
  late(s);
  b.now = 61000;
  sweepNamespace(store, deletion, UINT64_MAX, keep).wait(wait);
  check(b.records.size() == 2 && !s.empty(), "retired at retention boundary");
  b.now = retireAt;
  sweepNamespace(store, deletion, UINT64_MAX, 60500).wait(wait);
  check(b.records.size() == 2 && !s.empty(), "rounded mark age up");
  b.modified = 50000;
  sweepNamespace(store, deletion, UINT64_MAX, keep).wait(wait);
  check(b.records.size() == 2, "used sent time for delayed mark");
  b.modified = 1000;
  sweepNamespace(store, {id, 2}, retireAt, keep).wait(wait);
  check(b.records.size() == 2, "trusted stale mark");
  b.events.clear();
  sweepNamespace(store, deletion, retireAt, keep).wait(wait);
  clean(s);
  check(b.records.empty() && s.mapping == fresh, "retirement lost new mapping or kept records");
  auto last = b.events.size();

  // Lose every reply in turn, including both record DELETEs. Reconstruct
  // the controller from the bucket and manifest after each stop.
  for (size_t stop = 1; stop <= first + last; ++stop) {
    State state;
    populate(state);
    auto& bucket = state.bucket;
    bucket.hook = [&](auto) {
      if (bucket.events.size() == stop) KJ_FAIL_REQUIRE("interrupted");
    };
    auto run = [&] {
      Store process(state);
      deleteNamespace(process, original, 100).wait(wait);
      state.mapping = fresh;
      late(state);
      sweepNamespace(process, deletion, retireAt, keep).wait(wait);
    };
    fails(run, "missed interruption");
    check(bucket.events.size() == stop && (!bucket.records.contains(registrationKey) ||
        bucket.records.contains(markKey) || !state.announced), "unsafe interrupted retirement");
    bucket.hook = nullptr;
    Store restarted(state);
    if (stop <= first) {
      deleteNamespace(restarted, original, 120).wait(wait);
      clean(state);
      check(state.mapping.empty(), "retry did not release");
      state.mapping = fresh;
      late(state);
    }
    auto mark = deletion;
    if (bucket.records.contains(markKey)) mark = decodeNamespaceDeletion(bucket.records.at(markKey)).value();
    bucket.now = 70000;
    sweepNamespace(restarted, mark, 200, keep).wait(wait);
    clean(state);
    check(bucket.records.empty() && bucket.sent == 1 && state.mapping == fresh, "restart did not converge");
  }
  std::cout << first + last << " stop points\n";

  State bad;
  Store adapter(bad);
  bad.bucket.objects.insert(neighbor + "x");
  bad.bucket.uploads.emplace(neighbor + "x", "other");
  bad.bucket.injectNeighbor = true;
  fails([&] { adapter.abortUploads(id).wait(wait); }, "accepted foreign multipart entry");
  fails([&] { adapter.purgeData(id).wait(wait); }, "accepted foreign object entry");
  clean(bad);
  bad.bucket.conflict = true;
  fails([&] { deleteNamespace(adapter, original, 100).wait(wait); }, "purged on an in-flight mark");
  check(bad.bucket.announcements == 0 && bad.mapping == id, "announced unconfirmed deletion");

  // Another deleter can win between the mark lookup and conditional PUT.
  // An existing mark is final and keeps the first creator's timestamp.
  State competing;
  Store writer(competing);
  competing.bucket.hook = [&](auto event) {
    if (event == "deleting") competing.bucket.records.emplace(markKey, encodeDeletion(deletion));
  };
  deleteNamespace(writer, original, 120).wait(wait);
  check(competing.mapping.empty() && competing.bucket.records.at(markKey) == encodeDeletion(deletion),
      "did not finish with the winning deletion timestamp");
}

// Each creator has three steps (fence and dispatch, conditional store
// effect, reply and second fence). Both race for the same term. Deletion
// has four (manifest, mark and stop, purge and release, final sweep).
struct Creator {
  kj::PromiseFulfillerPair<void> deliver = kj::newPromiseAndFulfiller<void>();
  kj::PromiseFulfillerPair<void> reply = kj::newPromiseAndFulfiller<void>();
  std::optional<kj::Promise<bool>> result;
  unsigned phase = 0;
  bool dispatched = false, won = false;
  void step(Store& store, kj::WaitScope& wait) {
    auto& s = store.s;
    bool active = s.bucket.records.contains(registrationKey) && !s.bucket.records.contains(markKey);
    switch (++phase) {
      case 1:
        result.emplace(createNamespaceTerm(store, id, "tenant", [this, &s]() -> kj::Promise<bool> {
          dispatched = true;
          co_await kj::mv(deliver.promise);
          won = s.bucket.objects.insert(termKey(id)).second;
          co_await kj::mv(reply.promise);
          co_return won;
        }));
        check(result->poll(wait) != active && dispatched == active, "wrong first fence");
        break;
      case 2:
        deliver.fulfiller->fulfill();
        if (dispatched) check(!result->poll(wait), "term opened before reply");
        break;
      case 3:
        reply.fulfiller->fulfill();
        check(result->wait(wait) == (won && active), "wrong second fence or lost term opened");
        break;
    }
  }
};

// In the second family a remote candidate gets no local deletion notice.
// Its second check must discover deletion from the store. A small PUT
// and completion of an existing upload can arrive in either order.
void schedules(kj::WaitScope& wait, bool writes) {
  std::string order = writes ? "AAACDDDDW" : "AAABBBDDDD";
  unsigned total = 0, lateTerms = 0, lateWrites = 0, afterAbort = 0;
  do {
    State s;
    Store store(s), remote(s);
    Upload upload{logKey(id, 3), "waiting"};
    if (writes) {
      s.bucket.uploads.insert(upload);
      s.bucket.uploads.emplace(logKey(id, 4), "unfinished");
      s.bucket.objects.insert(logKey(other));
      s.bucket.hook = [&](auto event) {
        if (event == "release" || event == "retire registration") {
          check(s.empty() && s.bucket.uploads.empty(), "released name or retired before purge");
        }
      };
    }
    Creator a, b;
    Registration replacement{fresh, "tenant", original.kind, 1024, 101};
    auto mark = kj::newPromiseAndFulfiller<void>();
    auto purge = kj::newPromiseAndFulfiller<void>();
    store.beforeMark = [&] { return kj::mv(mark.promise); };
    store.beforePurge = [&] { return kj::mv(purge.promise); };
    unsigned phase = 0;
    std::optional<kj::Promise<void>> deleting;
    for (char action: order) {
      if (action == 'A') a.step(writes ? remote : store, wait);
      if (action == 'W') s.bucket.objects.insert(logKey(id));
      if (action == 'C') {
        bool completed = s.bucket.uploads.erase(upload);
        check(completed == (phase < 3), "completion after abort or premature abort");
        if (completed) s.bucket.objects.insert(upload.first);
        else ++afterAbort;
      }
      if (action == 'B') b.step(store, wait);
      if (action != 'D') continue;
      switch (++phase) {
        case 1:
          deleting.emplace(deleteNamespace(store, original, 100));
          check(!deleting->poll(wait) && s.deleting && s.mapping == id, "manifest fence");
          break;
        case 2:
          mark.fulfiller->fulfill();
          check(!deleting->poll(wait) && !s.serving && s.mapping == id, "mark fence");
          break;
        case 3:
          purge.fulfiller->fulfill();
          deleting->wait(wait);
          store.beforePurge = nullptr;
          check(s.mapping.empty() && s.empty(), "purge and release");
          // Force a collision with the retained id before the fresh draw.
          store.draws.push_back(id);
          check(createNamespace(store, "tenant", original.kind, 1024, 101).wait(wait) == replacement,
              "reused a deleted namespace id");
          s.mapping = fresh;  // same display name, new registered id
          check(createNamespaceTerm(store, fresh, "tenant", [&]() -> kj::Promise<bool> {
            co_return s.bucket.objects.insert(termKey(fresh)).second;
          }).wait(wait), "unregistered replacement term");
          break;
        case 4:
          if (writes) s.bucket.now = retireAt;
          else late(s);
          sweepNamespace(store, deletion, retireAt, keep).wait(wait);
          check(s.empty() && s.bucket.uploads.empty(), "missed late writes");
          break;
      }
    }
    check(s.mapping == fresh && s.bucket.records.size() == 1 &&
        store.registration(fresh).wait(wait) == replacement, "old creator affected replacement");
    check(!recurring(store, wait, fresh, termKey(fresh), 63000, 63051) &&
        s.bucket.objects.contains(termKey(fresh)), "recurring scan removed replacement");
    if (s.bucket.objects.contains(termKey(id))) {
      ++lateTerms;
      check(!recurring(store, wait, id, termKey(id), 63000, 63050) &&
          recurring(store, wait, id, termKey(id), 63000, 63051), "late term handoff failed");
    }
    if (writes) {
      check(s.bucket.objects.contains(logKey(other)), "purged adjacent namespace");
      if (s.bucket.objects.contains(logKey(id))) {
        ++lateWrites;
        check(recurring(store, wait, id, logKey(id), 63000, 63051), "late log handoff failed");
      }
    }
    check(s.empty(), "uncollected late term or log");
    ++total;
  } while (std::next_permutation(order.begin(), order.end()));
  if (writes) {
    check(total == 2520 && lateTerms == 144 && lateWrites == 504 && afterAbort == 1008,
        "incomplete late write orders");
  } else {
    check(total == 4200 && lateTerms == 444, "incomplete order enumeration");
  }
  std::cout << total << " schedules, " << lateTerms << " late terms swept";
  if (writes) std::cout << ", " << lateWrites << " late logs swept, " << afterAbort << " completions after abort";
  std::cout << '\n';
}

void orphanRules(kj::WaitScope& wait) {
  for (bool permanent: {false, true}) {
    State s;
    auto& b = s.bucket;
    Store store(s);
    s.permanent = permanent;
    s.mapping.clear();
    OrphanSweep sweep(id);
    auto run = [&] { return sweep.run(store, store, 50, 10).wait(wait); };
    if (!permanent) {
      check(!run() && !run() && !b.sent, "marked a quiet tenant");
      ++s.revision;
      OrphanSweep restarted(id);
      check(!restarted.run(store, store, 50, 10).wait(wait), "used pre-restart evidence");
    }
    s.age = 50;
    check(!run() && !b.sent, "marked fresh registration");
    s.age = 51;
    b.objects.insert(prefix + "x");
    check(!run() && !b.sent, "marked nonempty namespace");
    b.objects.clear();
    s.retained = true;
    check(!run() && !b.sent, "ignored retained revision");
    s.retained = false;
    b.events.clear();
    unsigned passes = 0;
    b.hook = [&](auto event) {
      if (event == "references" && ++passes == 1) {
        s.elapsed += 11;
        s.age = 1;
      }
    };
    check(!run() && !b.sent && b.events.back() == "age", "expired window did not restart");
    s.age = 51;
    b.events.clear();
    b.hook = [&](auto event) {
      if (event == "mark") KJ_FAIL_REQUIRE("lost mark reply");
    };
    fails([&] { run(); }, "mark uncertainty ignored");
    check(b.events == std::vector<std::string>{"read registration", "read mark", "base", "age", "empty",
        "references", "mark"} && b.sent == 1 && !s.announced, "wrong check order or replayed mark");
    b.hook = nullptr;
    check(run() && b.sent == 1 && s.announced && !s.serving, "failed to resume orphan purge");
  }
}

void pausedIntroduction(kj::WaitScope& wait) {
  for (bool wins: {false, true}) {
    State s;
    Store store(s);
    auto& b = s.bucket;
    b.records.clear();
    s.mapping.clear();
    store.draws = {fresh, id};
    auto release = kj::newPromiseAndFulfiller<void>();
    auto publish = [&](uint64_t base, Registration r) -> kj::Promise<Published> {
      if (r.namespaceId == id) co_await kj::mv(release.promise);
      if (s.revision != base) co_return std::nullopt;
      ++s.revision;
      s.mapping = r.namespaceId;
      co_return r;
    };
    auto pending = introduceNamespace(store, store, "tenant", original.kind, 1024, 5, publish);
    check(!pending.poll(wait) && b.records.contains(registrationKey), "did not hold introducing revision");
    OrphanSweep sweep(id);
    auto run = [&] { return sweep.run(store, store, 50, 10).wait(wait); };
    check(!run() && !b.sent, "marked before introducing slot settled");
    if (!wins) ++s.revision;
    release.fulfiller->fulfill();
    check(pending.wait(wait).has_value() == wins, "wrong base committed");
    if (wins) {
      check(!run() && !b.sent, "marked first reference");
      check(createNamespaceTerm(store, id, "tenant", [&]() -> kj::Promise<bool> {
        co_return b.objects.insert(termKey(id)).second;
      }).wait(wait), "failed to open live term");
      b.objects.insert(logKey(id));
      check(!run() && !b.sent && b.objects.size() == 2, "delayed mark purged live data");
    } else {
      check(s.mapping.empty(), "lost revision introduced an id");
      b.conflict = true;
      fails([&] { run(); }, "unanswered orphan mark replayed");
      check(b.announcements == 0, "announced uncertain orphan mark");
      b.conflict = false;
      s.retained = true;
      check(!run() && b.sent == 1, "retried without new checks");
      s.retained = false;
      auto next = introduceNamespace(store, store, "tenant", original.kind, 1024, 99, publish).wait(wait);
      check(next && next->namespaceId == fresh && run() && b.sent == 2 && s.mapping == fresh,
          "old proposal affected recomputation");
    }
  }
}
}  // namespace

int main() try {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  formatTokens(wait);
  codecs();
  uncertainReads(wait);
  lostRegistration(wait);
  pendingNotice(wait);
  delayedOpen(wait);
  changedRegistration(wait);
  completionDuringProbe(wait);
  permanentCleanup(wait);
  boundedWork(wait);
  publication(wait);
  restoreRetry(wait);
  fullPage(wait);
  concurrentRetirement(wait);
  lateArrivals(wait);
  registration(wait);
  recreation(wait);
  orphanRules(wait);
  pausedIntroduction(wait);
  rejectedContinuation(wait);
  repeatedCursors(wait);
  deletionOrder(wait);
  schedules(wait, false);
  schedules(wait, true);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
