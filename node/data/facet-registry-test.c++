#include "facet-registry.h"
#include "test-listing-progress.h"

#include <stdexcept>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Object object{std::string(64, 'a'), std::string(64, 'b')};
constexpr uint64_t format = 37;
const FacetName room{0, "room"};
constexpr auto lookup = FacetAccess::LOOKUP, create = FacetAccess::CREATE;

void expect(bool ok, const char* why) {
  if (!ok) throw std::runtime_error(why);
}
void reject(kj::Promise<std::optional<Database>> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (const kj::Exception&) {
    return;
  }
  throw std::runtime_error("accepted uncertain facet identity");
}

void codec() {
  expect(encodeFacet(room, format) == R"({"format":37,"parent":0,"name":"room"})", "entry fields");
  const uint64_t large = (uint64_t{1} << 53) + 1;
  FacetName child{UINT32_MAX - 1, std::string("a\0b", 3) + " /\\\"\n房间"};
  auto encoded = encodeFacet(child, large);
  expect(decodeFacet(encoded, large) == child, "lost parent, format or exact name");
  expect(!decodeFacet(encoded, large - 1), "rounded format");
  expect(decodeFacet(R"({"name":"room","extra":[{"a:b":2}], "parent" : 0, "format" : 37})", format) == room,
      "changed field order or optional field");
  for (auto bad: {"{", "[]", "{}", R"({"parent":0,"name":"room"})",
           R"({"format":37,"name":"room"})", R"({"format":37,"parent":0})",
           R"({"format":37,"parent":0,"name":5})", R"({"format":37,"parent":"0","name":"room"})",
           R"({"format":37,"format":37,"parent":0,"name":"room"})",
           R"({"format":37,"parent":0,"name":"a","name":"b"})",
           R"({"format":37,"parent":-1,"name":"room"})", R"({"format":37,"parent":4294967296,"name":"room"})",
           R"({"format":37,"parent":1.00000000000000001,"name":"room"})"}) {
    if (decodeFacet(bad, format)) throw std::runtime_error(std::string("accepted entry ") + bad);
  }
}

std::string path(uint32_t n, bool deleted = false) {
  return key(FacetKey{{object, n}, deleted});
}

struct Store {
  enum Mode { NORMAL, LOST, PRESENT, CONFLICT, PENDING, FAILED } mode = NORMAL;
  std::map<std::string, std::string> bucket;
  std::vector<std::string> writes, reads, probes;
  unsigned pages = 0, readStatus = 200, cycle = 0;
  bool live = true, failedList = false, stalled = false, grouped = false, foreign = false, unordered = false;
  std::function<void()> afterList, afterRead, afterWrite, afterProbe;
  std::string unavailable;
  ObjectResponse failure{404, ""};

  void entry(uint32_t n, FacetName name) { bucket[path(n)] = encodeFacet(name, format); }
  void mark(uint32_t n) { bucket[path(n, true)] = "presence alone"; }
  FacetRegistry<Store, TestListingProgress> registry() {
    return {*this, object, {format, std::string(32, 'a')}, [this] { return live; }};
  }

  // Return one key per page, including across an entry and its mark.
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t, std::string cursor) {
    ++pages;
    if (failedList) failStorage("failed listing");
    expect(prefix == facetsPrefix(object), "wrong registry prefix");
    ObjectListingPage page;
    if (cycle) {
      if (cycle <= 3) page.nextToken = cycle == 2 ? "B" : "A";
      ++cycle;
      co_return page;
    }
    auto it = cursor.empty() ? bucket.lower_bound(prefix) : bucket.upper_bound(cursor);
    if (it != bucket.end() && it->first.starts_with(prefix)) {
      page.objects.push_back({it->first});
      auto next = std::next(it);
      if (next != bucket.end() && next->first.starts_with(prefix)) {
        page.nextToken = it->first;
      }
    }
    if (stalled && !cursor.empty()) {
      stalled = false;
      page.objects.clear();
      page.nextToken = cursor;
    }
    if (unordered && !cursor.empty()) page.objects.push_back({path(1)});
    if (grouped) page.commonPrefixes.push_back(prefix + "partial/");
    if (foreign) page.objects.push_back({facetsPrefix({object.namespaceId, std::string(64, 'e')}) + "00000001"});
    if (afterList) afterList();
    co_return page;
  }
  kj::Promise<ObjectResponse> get(std::string name) {
    if (name.ends_with(".deleted")) {
      probes.push_back(name);
      if (afterProbe) afterProbe();
      if (name == unavailable) co_return failure;
      if (bucket.contains(name)) co_return ObjectResponse{200, bucket.at(name)};
      co_return ObjectResponse{404, "<Error><Code>NoSuchKey</Code></Error>"};
    }
    reads.push_back(name);
    if (afterRead) afterRead();
    if (!bucket.contains(name)) co_return ObjectResponse{404, ""};
    co_return ObjectResponse{readStatus, bucket.at(name)};
  }
  kj::Promise<CreateResult> createOnce(std::string name, std::string bytes) {
    writes.push_back(name);
    if (mode == FAILED) failStorage("not sent");
    if (mode == PENDING) co_return CreateResult{false, 409};
    if (mode == PRESENT) bucket[name] = bytes;
    if (mode == CONFLICT) bucket[name] = encodeFacet({0, "other"}, format);
    auto created = bucket.emplace(name, std::move(bytes)).second;
    if (afterWrite) afterWrite();
    if (mode == LOST) {
      auto e = KJ_EXCEPTION(DISCONNECTED, "lost create");
      markWriteOutcomeUnknown(e);
      kj::throwFatalException(kj::mv(e));
    }
    co_return CreateResult{created, created ? 200u : 412u};
  }
};

void allocation(kj::WaitScope& wait) {
  Store store;
  auto registry = store.registry();
  expect(!registry.resolve(room, lookup).wait(wait) && store.writes.empty(), "lookup allocated a slot");
  expect(TestListingProgress::calls == 1, "missed the last registry page");
  auto first = registry.resolve(room, create).wait(wait);
  expect(first == Database{object, 1} && store.bucket.size() == 1 && store.bucket.at(path(1)) == encodeFacet(room, format),
      "first number or entry");
  expect(registry.resolve(room, create).wait(wait) == first && store.writes.size() == 1, "live facet renumbered");
  expect(registry.resolve({1, "room"}, create).wait(wait) == Database{object, 2}, "ignored parent");
  expect(registry.resolve({0, "Room"}, create).wait(wait) == Database{object, 3}, "ignored exact name");
  // A term's request is not a permanent mark. Keep the name occupied
  // until the separate first-open or deletion protocol settles it.
  store.bucket[path(1) + ".delete-00000008"] = "pending";
  expect(registry.resolve(room, create).wait(wait) == first && store.writes.size() == 3,
      "reused name on a deletion request");
  // One walk for all of them. A second lookup asks for nothing.
  auto pages = store.pages, reads = unsigned(store.reads.size()), probes = unsigned(store.probes.size());
  expect(registry.resolve({1, "room"}, lookup).wait(wait) == Database{object, 2} && store.pages == pages &&
      store.reads.size() == reads && store.probes.size() == probes, "looked a known name up again");
  registry.deleted({object, 3});
  expect(!registry.resolve({0, "Room"}, lookup).wait(wait) && store.pages == pages, "kept a deleted name");
  // The next owner reads what an earlier one has left.
  auto next = store.registry();
  store.mark(1);
  store.entry(10, {0, "old"});
  store.mark(10);
  store.bucket[path(10)] = "unreadable marked entry";
  store.bucket[facetsPrefix(object) + "ffffffff.future"] = "unknown";
  store.bucket[key(FileKey{{object, 1}, {File::SMALL_LOG, 1, 1, 2}})] = "late";
  store.reads.clear();
  reject(next.resolve({1, "room"}, create), wait);
  reject(next.resolve({1, "new"}, create), wait);
  expect(!next.resolve(room, lookup).wait(wait), "marked facet returned");
  expect(next.resolve(room, create).wait(wait) == Database{object, 11}, "recycled a marked number");
  expect(next.resolve({11, "room"}, create).wait(wait) == Database{object, 12}, "child followed parent name");
  expect(store.bucket.contains(path(1, true)) && store.bucket.contains(path(10, true)), "removed marks");
  for (auto& read: store.reads) expect(read != path(1) && read != path(10), "read a marked entry");
  store.entry(13, {0, "late"});
  expect(!next.resolve({0, "late"}, lookup).wait(wait), "listed for a known name");
  next.refresh();
  expect(next.resolve({0, "late"}, lookup).wait(wait) == Database{object, 13}, "missed a late name");
  store.mark(UINT32_MAX);
  auto last = store.registry();
  reject(last.resolve({0, "full"}, create), wait);
  expect(store.writes.size() == 5, "allocated on a missing parent or exhausted registry");
}

void missingBucket(kj::WaitScope& wait) {
  Store store;
  store.entry(1, room);
  store.entry(2, {1, "child"});
  auto registry = store.registry();
  for (auto number: {1u, 2u}) {
    store.unavailable = path(number, true);
    for (auto response: {ObjectResponse{404, ""}, ObjectResponse{404, "<Error><Code>NoSuchBucket</Code></Error>"},
                        ObjectResponse{503, "<Error><Code>NoSuchKey</Code></Error>"}}) {
      store.failure = response;
      reject(registry.resolve({1, "child"}, lookup), wait);
      reject(registry.resolve({2, "new"}, create), wait);
      expect(store.writes.empty(), "allocated before proving the parent live");
    }
  }
  store.unavailable.clear();
  expect(registry.resolve({1, "child"}, lookup).wait(wait) == Database{object, 2}, "lost live binding");
}

void races(kj::WaitScope& wait) {
  for (auto mode: {Store::LOST, Store::PRESENT, Store::CONFLICT, Store::PENDING, Store::FAILED}) {
    Store store;
    auto registry = store.registry();
    store.mode = mode;
    if (mode == Store::LOST || mode == Store::PRESENT) {
      expect(registry.resolve(room, create).wait(wait) == Database{object, 1}, "lost exact winner");
    } else {
      reject(registry.resolve(room, create), wait);
    }
    expect(store.writes == std::vector{path(1)}, "replayed create or tried a second number");
    expect(store.reads.size() == (mode == Store::FAILED ? 0 : 1), "wrong read-back count");
    if (mode == Store::CONFLICT) {
      store.mode = Store::NORMAL;
      expect(registry.resolve(room, create).wait(wait) == Database{object, 2}, "ignored winning entry on retry");
    }
  }
  Store changed;
  auto changedRegistry = changed.registry();
  changed.mode = Store::LOST;
  changed.afterRead = [&] { changed.bucket[path(1)] = encodeFacet({0, "another"}, format); };
  reject(changedRegistry.resolve(room, create), wait);
  expect(changed.writes.size() == 1, "allocated again after losing a create");

  Store store;
  auto registry = store.registry();
  store.mode = Store::LOST;
  store.afterRead = [&] { store.mark(1); };
  reject(registry.resolve(room, create), wait);
  store.afterRead = {};
  store.mode = Store::NORMAL;
  store.entry(2, room);
  store.entry(3, {2, "parent"});
  store.afterWrite = [&] { store.mark(2); };
  reject(registry.resolve({3, "child"}, create), wait);
  expect(store.writes.back() == path(4), "failed before parent was marked");
  store.afterWrite = {};
  store.entry(5, {0, "late"});
  store.afterRead = [&] { store.mark(5); };
  reject(registry.resolve({0, "late"}, lookup), wait);
}

void failures(kj::WaitScope& wait) {
  Store store;
  auto registry = store.registry();
  store.cycle = 1;
  reject(registry.resolve(room, lookup), wait);
  expect(store.cycle == 4, "passed a repeated facet cursor");
  store.cycle = 0;
  store.failedList = true;
  reject(registry.resolve(room, create), wait);
  store.failedList = false;
  store.grouped = true;
  reject(registry.resolve(room, lookup), wait);
  store.grouped = false;
  store.foreign = true;
  reject(registry.resolve(room, lookup), wait);
  store.foreign = false;
  expect(store.reads.empty(), "read outside registry");
  store.entry(1, room);
  store.entry(2, room);
  reject(registry.resolve(room, create), wait);
  store.entry(2, {2, "cycle"});
  reject(registry.resolve(room, create), wait);
  store.bucket[path(2)] = "corrupt";
  reject(registry.resolve(room, create), wait);
  store.entry(2, {0, "other"});
  store.entry(3, {1, "child"});
  store.stalled = true;
  reject(registry.resolve(room, lookup), wait);
  store.stalled = false;
  store.unordered = true;
  reject(registry.resolve(room, lookup), wait);
  store.unordered = false;
  store.readStatus = 503;
  reject(registry.resolve(room, lookup), wait);
  store.readStatus = 200;
  expect(store.writes.empty(), "treated corrupt evidence as a missing facet");

  for (auto hook: {&Store::afterList, &Store::afterRead, &Store::afterProbe, &Store::afterWrite}) {
    Store delayed;
    auto open = delayed.registry();
    delayed.entry(1, room);
    delayed.*hook = [&] { delayed.live = false; };
    reject(open.resolve({1, "new"}, create), wait);
    expect(delayed.writes.size() == (hook == &Store::afterWrite ? 1 : 0), "published after lease loss");
    expect(delayed.reads.size() == (hook == &Store::afterList ? 0 : 1), "read after lease loss");
    expect(delayed.probes.size() == ((hook == &Store::afterList || hook == &Store::afterRead) ? 0 : 1),
        "probed after lease loss");
  }
  store.live = false;
  auto before = store.pages;
  reject(registry.resolve(room, create), wait);
  expect(store.pages == before, "listed with a stale owner");
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  codec();
  allocation(wait);
  missingBucket(wait);
  races(wait);
  failures(wait);
}
