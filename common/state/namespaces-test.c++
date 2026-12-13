#include "namespaces.h"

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
constexpr uint64_t keep = 60;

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
  db.shards = UINT32_MAX;
  db.createdUnixMs = UINT64_MAX;
  auto bytes = encodeRegistration(db);
  check(decodeNamespaceRegistration(bytes) == db && encodeRegistration(original).contains("\"class\""),
      "registration round trip");
  check(decodeNamespaceRegistration(replace(bytes, "{", "{\"new\":false,")) == db, "optional field");
  for (auto bad: {replace(bytes, "\"format\":1", "\"format\":2"), replace(bytes, "{", "{\"kind\":\"class\","),
           replace(bytes, "tenant\"", "Tenant\""), replace(bytes, "database", "unknown"),
           replace(bytes, id, id + "0"), replace(bytes, id, id + "\\u0000"), replace(bytes, "4294967295", "0"),
           replace(bytes, "4294967295", "4294967296"), replace(bytes, "4294967295", "1.5"),
           replace(bytes, "createdUnixMs", "missing"), replace(bytes, "18446744073709551615", "18446744073709551616")})
    check(!decodeNamespaceRegistration(bad), "accepted invalid registration: " + bad);
  auto mark = encodeDeletion({id, UINT64_MAX});
  check(decodeNamespaceDeletion(mark) == NamespaceDeletion{id, UINT64_MAX}, "deletion round trip");
  for (auto bad: {replace(mark, id, "bad"), replace(mark, "deletedUnixMs", "missing"),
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
  uint64_t now = 100, modified = 100;
  unsigned sent = 0, announcements = 0;
  bool conflict = false, injectNeighbor = false, emptyFirst = false, completionWins = false;
  std::vector<std::string> events;
  std::function<void(std::string)> hook;
  void event(std::string name) {
    events.push_back(name);
    if (hook) hook(name);
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    auto found = records.find(name);
    ObjectResponse response{404, ""};
    if (found != records.end()) response = {200, found->second, now, modified};
    event(name == markKey ? "read mark" : "read registration");
    co_return response;
  }
  kj::Promise<bool> exists(std::string name) {
    auto present = records.contains(name);
    event("check mark");
    co_return present;
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    bool mark = name == markKey;
    if (mark) ++sent;
    if (conflict) co_return CreateResult{false, 409};
    bool created = records.emplace(name, bytes).second;
    if (created && mark) modified = now;
    event(mark ? "mark" : "register");
    co_return CreateResult{created, created ? 200u : 412u};
  }
  kj::Promise<void> remove(std::string name) {
    records.erase(name);
    event(name == registrationKey ? "retire registration" : "retire mark");
    co_return;
  }
  kj::Promise<MultipartPage> listMultipartPage(std::string root, std::string name, std::string uploadId) {
    check(root == prefix, "wrong upload prefix");
    MultipartPage page{};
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
  kj::Promise<ObjectListingPage> listPage(std::string root, uint32_t, std::string token) {
    check(root == prefix, "wrong object prefix");
    ObjectListingPage page;
    if (emptyFirst && token.empty()) {
      page.nextToken = root;
    } else {
      for (auto& name: objects) {
        if (!name.starts_with(root) || name <= token) continue;
        if (!page.objects.empty()) {
          page.nextToken = page.objects.front().key;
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
    check(root == prefix && objects.erase(name) == 1, "changed listed name");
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
    return std::none_of(bucket.objects.begin(), bucket.objects.end(), [](auto& k) { return k.starts_with(prefix); });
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
  kj::Promise<void> markDeleting(Registration r) override {
    KJ_REQUIRE(s.mapping == r.namespaceId, "no such mapping");
    s.deleting = true;
    b.event("deleting");
    if (beforeMark) co_await beforeMark();
  }
  kj::Promise<void> announceDeletion(Registration r) override {
    ++b.announcements;
    check(b.records.contains(markKey) && r == s.expected, "announcement before mark");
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
    check(ns == id, "wrong age key");
    b.event("age");
    co_return s.age;
  }
  kj::Promise<bool> dataEmpty(std::string ns) override {
    check(ns == id, "wrong data prefix");
    b.event("empty");
    co_return s.empty();
  }
  kj::Promise<bool> retainedReferences(std::string ns) override {
    check(ns == id, "wrong retained id");
    b.event("references");
    co_return s.retained || s.mapping == ns;
  }
};

void registration(kj::WaitScope& wait) {
  State s;
  auto& b = s.bucket;
  Store store(s);
  auto random = store.NamespaceBucket<Bucket>::randomId();
  check(!dataPrefix(random).empty() && random != store.NamespaceBucket<Bucket>::randomId(), "random namespace id");
  auto publish = [&](uint64_t base, Registration r) -> kj::Promise<bool> {
    check(store.draws.empty() && r.namespaceId == fresh && r.tenantId == "tenant" && r.shards == 1024 &&
        r.kind == Registration::DATABASE && r.createdUnixMs == 100, "wrong target");
    check(b.records.at(key(NamespaceKey{fresh, false})) == encodeRegistration(r), "published before registration");
    co_return base == s.revision;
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
        [&](uint64_t base, Registration r) -> kj::Promise<bool> {
          co_return base == s.revision && r.namespaceId == restored && r.kind == Registration::DATABASE;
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
        [&](auto, auto) -> kj::Promise<bool> { sent = true; co_return true; }).wait(wait);
  }, "accepted unconfirmed registration");
  check(!sent && store.draws.size() == 1, "retried an in-flight registration");
  b.conflict = false;
  auto old = original;
  old.tenantId = "foreign";
  fails([&] { deleteNamespace(store, old, 100).wait(wait); }, "deleted foreign registration");
  check(!s.deleting, "foreign deletion altered manifest");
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
          [&](auto, auto) -> kj::Promise<bool> { committed = true; co_return true; }).wait(wait);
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
    std::map<std::string, std::string> names{{"original", id}};
    auto handle = names.extract("original");
    handle.key() = "renamed";
    names.insert(std::move(handle));
    check(namespaceActive(store, names.at("renamed"), "tenant").wait(wait) &&
        store.registration(id).wait(wait) == s.expected, "rename lost immutable identity");
    deleteNamespace(store, s.expected, 100).wait(wait);
    check(s.mapping.empty(), "deletion held quota after purge");
    auto replacement = introduceNamespace(store, store, "tenant", kind, 1024, 101,
        [&](uint64_t base, Registration r) -> kj::Promise<bool> {
          if (s.revision != base || !s.mapping.empty()) co_return false;
          names["renamed"] = s.mapping = r.namespaceId;
          co_return true;
        }).wait(wait);
    check(replacement && replacement->namespaceId == fresh, "reused deleted id");
    b.now = 161;
    sweepNamespace(store, deletion, 161, keep).wait(wait);
    check(s.mapping == fresh && namespaceActive(store, names.at("renamed"), "tenant").wait(wait),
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
  b.objects.insert(prefix + "delayed log");
  b.objects.insert(prefix + "z");  // completion delivered after abort
  b.uploads.emplace(prefix + "late", "4");
  b.now = 161;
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
  check(namespaceKeepMs(10, 30, 20) == keep && namespaceKeepMs(UINT64_MAX, 1, 1) == UINT64_MAX &&
      namespaceKeepMs(1, 1, UINT64_MAX) == UINT64_MAX, "unsafe retention interval");
  s.mapping = fresh;
  late(s);
  b.now = 160;
  sweepNamespace(store, deletion, UINT64_MAX, keep).wait(wait);
  check(b.records.size() == 2 && !s.empty(), "retired at retention boundary");
  b.now = 161;
  b.modified = 150;
  sweepNamespace(store, deletion, UINT64_MAX, keep).wait(wait);
  check(b.records.size() == 2, "used sent time for delayed mark");
  b.modified = 100;
  sweepNamespace(store, {id, 2}, 161, keep).wait(wait);
  check(b.records.size() == 2, "trusted stale mark");
  b.events.clear();
  sweepNamespace(store, deletion, 161, keep).wait(wait);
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
      sweepNamespace(process, deletion, 161, keep).wait(wait);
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
    bucket.now = 200;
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
          won = s.bucket.objects.insert(prefix + "term").second;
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

void schedules(kj::WaitScope& wait) {
  std::string order = "AAABBBDDDD";
  unsigned total = 0;
  do {
    State s;
    Store store(s);
    Creator a, b;
    auto mark = kj::newPromiseAndFulfiller<void>();
    auto purge = kj::newPromiseAndFulfiller<void>();
    store.beforeMark = [&] { return kj::mv(mark.promise); };
    store.beforePurge = [&] { return kj::mv(purge.promise); };
    unsigned phase = 0;
    std::optional<kj::Promise<void>> deleting;
    for (char action: order) {
      if (action == 'A') a.step(store, wait);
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
          s.mapping = fresh;  // same display name
          s.bucket.objects.insert(dataPrefix(fresh) + "term");
          break;
        case 4:
          late(s);
          sweepNamespace(store, deletion, 161, keep).wait(wait);
          check(s.empty() && s.bucket.uploads.empty(), "missed late writes");
          break;
      }
    }
    check(s.mapping == fresh && s.bucket.objects.contains(dataPrefix(fresh) + "term") &&
        s.bucket.records.empty(), "old creator affected replacement");
    ++total;
  } while (std::next_permutation(order.begin(), order.end()));
  check(total == 4200, "incomplete order enumeration");
  std::cout << total << " schedules\n";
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
    check(b.events == std::vector<std::string>{"read registration", "check mark", "base", "age", "empty",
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
    auto publish = [&](uint64_t base, Registration r) -> kj::Promise<bool> {
      if (r.namespaceId == id) co_await kj::mv(release.promise);
      if (s.revision != base) co_return false;
      ++s.revision;
      s.mapping = r.namespaceId;
      co_return true;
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
        co_return b.objects.insert(prefix + "term").second;
      }).wait(wait), "failed to open live term");
      b.objects.insert(prefix + "confirmed log");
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
  codecs();
  registration(wait);
  recreation(wait);
  orphanRules(wait);
  pausedIntroduction(wait);
  deletionOrder(wait);
  schedules(wait);
  return 0;
} catch (const kj::Exception& e) {
  std::cerr << e.getDescription().cStr() << '\n';
  return 1;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
