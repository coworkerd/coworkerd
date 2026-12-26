#include "restore-source.h"
#include "temporary-file.h"
#include "restore-point.h"
#include "restore-destination.h"
#include "ltx.h"

#include <kj/debug.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <map>
#include <random>
#include <semaphore>
#include <thread>

namespace {
using namespace coworkerd;
using namespace coworkerd::data;
const auto ns = std::string(64, 'a');
const Database db{{ns, state::databaseRootId(ns)}, 0};
constexpr uint32_t WIDTH = 4096, PAGES = 70;

struct Store {
  struct Object {
    std::string bytes;
    unsigned heads = 0, reads = 0, changes = 0, revision = 1;
    std::string etag() const { return "v" + std::to_string(revision); }
  };
  std::map<std::string, Object> objects;
  std::string image;
  uint64_t post = 0;
  unsigned scans = 0;
  int64_t clock = 500;
  bool missing = false, forbidden = false, weak = false, shortRead = false, cancelled = false;
  enum Evidence { COMPLETE, NO_TAG, NO_SIZE, WRONG_SIZE, REPLAY_SIZE } evidence = COMPLETE;
  bool changeHead = false, driftReplay = false;
  std::function<void()> afterRange = [] {};

  Database database = db;
  explicit Store(uint32_t pages = PAGES) {
    image.resize(WIDTH * pages);
    std::mt19937 gen(4);
    for (auto& b : image) b = char(gen());
    add(1, pages);
  }

  void add(uint64_t through, uint32_t count, bool corrupt = false) {
    image.resize(WIDTH * count);
    if (count) image.front() ^= 1;
    auto pages = [&](const ltx::Page& visit) {
      for (uint32_t n = 1; n <= count; ++n) visit(n, std::string_view(image).substr((n - 1) * WIDTH, WIDTH));
    };
    auto sum = ltx::databaseChecksum(WIDTH, ltx::buildSidecar(WIDTH, count, pages).checksums);
    auto format = ltx::codec().outputFormat();
    auto& item = objects[key(FileKey{db, {File::SMALL_LOG, through, through, 2}})];
    ltx::codec().write({format.version, format.flags, WIDTH, count, through, through, post,
          int64_t(through * 100)}, sum ^ corrupt, [&](const ltx::Page& visit) {
      if (through == 1) pages(visit);
      else if (count) visit(1, std::string_view(image).substr(0, WIDTH));
    }, [&](auto bytes) { item.bytes.append(bytes); });
    post = sum ^ corrupt;
  }
  kj::Promise<ObjectListingPage> listPage(std::string prefix, uint32_t limit, std::string cursor) {
    KJ_REQUIRE(prefix == databasePrefix(database) && limit == 1000);
    ObjectListingPage p;
    p.dateUnixMs = clock;
    if (cursor.empty()) {
      ++scans;
      for (int i = 0; i < 1000; ++i)
        p.objects.push_back({prefix + "!other" + std::to_string(1000 + i), 5, "other"});
      p.nextToken = "next";
    } else {
      KJ_REQUIRE(cursor == "next");
      for (auto& [name, item] : objects) {
        auto& row = p.objects.emplace_back(ListedObject{name, 300, item.etag(), item.bytes.size()});
        if (evidence == NO_TAG) row.etag.clear();
        if (evidence == NO_SIZE) row.size = 0;
        if (evidence == WRONG_SIZE) ++row.size;
      }
    }
    return p;
  }
  kj::Promise<std::optional<ListedObject>> headObject(std::string name) {
    auto& o = objects.at(name);
    ++o.heads;
    if (missing) co_return std::nullopt;
    if (std::exchange(changeHead, false)) ++o.revision;
    auto size = o.bytes.size();
    if (evidence == REPLAY_SIZE && o.heads == 2) ++size;
    co_return ListedObject{name, 300, weak ? "bad" : "\"" + o.etag() + "\"", size};
  }
  kj::Promise<ObjectResponse> getRange(std::string name, uint64_t at, uint64_t n, std::string tag) {
    auto& o = objects.at(name);
    KJ_REQUIRE(tag == "\"" + o.etag() + "\"" && n && n <= 256 * 1024 && at + n <= o.bytes.size());
    ++o.reads;
    co_await kj::evalLater([] {});
    afterRange();
    if (forbidden) co_return ObjectResponse{403, {}};
    if (o.changes && (!driftReplay || o.heads == (name == objects.begin()->first ? 2u : 3u)) && at + n == o.bytes.size()) {
      --o.changes;
      ++o.revision;
      co_return ObjectResponse{412, {}};
    }
    co_return ObjectResponse{206, o.bytes.substr(at, n - shortRead), 500, 300, tag};
  }
  kj::Promise<RestoreSelection> lookup(const kj::Directory& dir,
      std::variant<int64_t, Bookmark> point = int64_t{300}) {
    return lookupRestore(RestoreBucket::from(*this), dir, db, point, 1000, [this] { return !cancelled; });
  }
};

struct Sink final: RestorePages {
  RestoreImage image{};
  std::string bytes;
  kj::Promise<void> begin(const RestoreImage& value) override {
    KJ_REQUIRE(!image.pageSize && value.pageSize == WIDTH);
    image = value;
    return kj::READY_NOW;
  }
  kj::Promise<void> page(uint32_t n, std::string_view page) override {
    co_await kj::evalLater([] {});
    KJ_REQUIRE(page.size() == WIDTH && n == bytes.size() / WIDTH + 1 && n <= image.pageCount);
    bytes += page;
  }
};

template <class T>
void refused(kj::Promise<T> promise, kj::WaitScope& wait) {
  KJ_REQUIRE(kj::runCatchingExceptions([&] { promise.wait(wait); }) != kj::none);
}

void workerJobs(kj::WaitScope& wait, const RestoreSelection& selected, const std::string& expected) {
  using namespace std::chrono_literals;
  auto caller = std::this_thread::get_id();
  auto point = selected->request.resolved;
  auto entered = kj::newPromiseAndCrossThreadFulfiller<void>();
  auto second = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::binary_semaphore releaseFirst(0), releaseSecond(0), checked(0);
  std::atomic<bool> cancelled = false;
  ScheduleRestore schedule;
  RestoreWindow read;
  {
    RestoreWorkers workers(2, {2, 2, 2 << 20, 2 << 20}, [&](Database source, RestoreAddress address,
        std::function<bool()> current, RestoreSize) {
      KJ_REQUIRE(caller != std::this_thread::get_id() && source == db && current());
      if (address == RestoreAddress(int64_t{10})) {
        entered.fulfiller->fulfill();
        KJ_REQUIRE(releaseFirst.try_acquire_for(5s));
        cancelled = !current();
        checked.release();
      } else if (address == RestoreAddress(int64_t{20})) {
        second.fulfiller->fulfill();
        KJ_REQUIRE(releaseSecond.try_acquire_for(5s));
      } else {
        KJ_REQUIRE(address == RestoreAddress(point), "unexpected restore address");
      }
      return selected;
    });
    schedule = workers.schedule("blue");
    read = workers.window();
    {
      auto pending = schedule(db, int64_t{10});
      entered.promise.wait(wait);
      refused(schedule(db, int64_t{30}), wait);
      refused(read({}, 1), wait);
      refused(read(selected, 0), wait);
      Sink sink;
      KJ_REQUIRE(readRestoreSource(schedule, read, point, sink).wait(wait) &&
          sink.bytes == expected && !pending.poll(wait));
    }
    // Cancellation does not hand out the first worker's slot before
    // its last I/O settles. Both kinds of work share the same bound.
    auto other = schedule(db, int64_t{20});
    second.promise.wait(wait);
    auto check = [&](auto job) {
      auto error = kj::runCatchingExceptions([&] { job.wait(wait); });
      KJ_REQUIRE(KJ_ASSERT_NONNULL(error).getType() == kj::Exception::Type::OVERLOADED);
    };
    check(schedule(db, point));
    check(read(selected, 1));
    releaseFirst.release();
    // Observe loss of the caller independently of pool shutdown.
    bool observed = checked.try_acquire_for(5s);
    releaseSecond.release();
    KJ_REQUIRE(observed && cancelled.load());
    auto got = other.wait(wait);
    KJ_REQUIRE(got->unixMs == selected->unixMs && got->request.resolved == selected->request.resolved &&
        got->request.requested == selected->request.requested &&
        got->request.sourceNamespaceId == selected->request.sourceNamespaceId && got->image == selected->image);
    for (uint32_t page = 1; page <= got->image.pageCount; page += 64)
      KJ_REQUIRE(got->read(page) == expected.substr((page - 1) * WIDTH, 64 * WIDTH));
  }
  refused(schedule(db, point), wait);
  refused(read(selected, 1), wait);

  // With a single worker, the loser can reserve its sole image slot
  // but cannot dispatch. It needs that exact slot on its next attempt.
  auto busy = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::binary_semaphore release(0);
  RestoreWorkers single(1, {2, 1, 2 << 20, 2 << 20}, [&](Database, RestoreAddress address,
      std::function<bool()>, RestoreSize) {
    if (address == RestoreAddress(int64_t{10})) {
      busy.fulfiller->fulfill();
      KJ_REQUIRE(release.try_acquire_for(5s));
    }
    return selected;
  });
  auto a = single.schedule("blue")(db, int64_t{10});
  busy.promise.wait(wait);
  auto red = single.schedule("red");
  auto rejected = red(db, point);
  release.release();
  auto x = a.wait(wait);
  auto error = kj::runCatchingExceptions([&] { rejected.wait(wait); });
  KJ_REQUIRE(KJ_ASSERT_NONNULL(error).getType() == kj::Exception::Type::OVERLOADED);
  KJ_REQUIRE(bool(red(db, point).wait(wait)), "busy dispatch leaked its reservation");
}

void selectHistory(kj::WaitScope& wait, const kj::Directory& dir) {
  Store store;
  store.add(2, PAGES - 1);
  auto saved = store.image;
  auto checksum = store.post;
  store.add(3, 0);
  store.driftReplay = true;
  // Only the first two files are selected. Change both in separate
  // attempts and keep the third, later endpoint intact.
  store.objects.begin()->second.changes = 1;
  std::next(store.objects.begin())->second.changes = 1;
  auto selected = store.lookup(dir, int64_t{250}).wait(wait);
  KJ_REQUIRE(bool(selected) && selected->unixMs == 200 && store.scans == 6 && selected->image.through == 2 &&
      selected->image.checksum == checksum && selected->image.pageCount == PAGES - 1, store.scans);
  auto point = selected->request.resolved;
  auto bookmark = "\"through\":\"2\",\"checksum\":\"" + std::to_string(checksum) +
      "\",\"imageSha256\":\"" + point.imageSha256 + "\"";
  KJ_REQUIRE(restoreOperation("/restore/copy-operation-123", "") == "copy-operation-123");
  KJ_REQUIRE(!restoreOperation("/restore/copy-operation-123", "{}") &&
      !restoreOperation("/restore/bad", "") && !restoreOperation("/restore/copy-operation-123/x", ""));
  KJ_REQUIRE(restoreAddress(db, "{" + bookmark + "}") == RestoreAddress(point));
  KJ_REQUIRE(restoreAddress(db, R"({"timestamp":"9223372036854775807"})") == RestoreAddress(INT64_MAX));
  KJ_REQUIRE(beforeFirstFile(int64_t{199}, 200) && !beforeFirstFile(int64_t{200}, 200) &&
      !beforeFirstFile(int64_t{199}, std::nullopt) && !beforeFirstFile(point, 200));
  KJ_REQUIRE(restorePointJson(*selected) == "{\"namespaceId\":\"" + ns + "\"," + bookmark +
      ",\"writtenAtUnixMs\":\"200\"}");
  KJ_REQUIRE(kj::runCatchingExceptions([&] { restoreAddress(db, R"({"timestamp":250})"); }) != kj::none);
  KJ_REQUIRE(kj::runCatchingExceptions([&] {
    restoreAddress(db, "{\"timestamp\":\"250\"," + bookmark + "}");
  }) != kj::none);
  auto run = [&](Database source, RestoreAddress requested) {
    KJ_REQUIRE(source == db);
    return store.lookup(dir, requested);
  };
  auto request = bucketRestoreSelector(run)(db, int64_t{200}).wait(wait);
  KJ_REQUIRE(request.has_value() && request->resolved == point &&
      request->requested == RestoreAddress(int64_t{200}));
  auto stale = [selected](Database, RestoreAddress) -> kj::Promise<RestoreSelection> { return selected; };
  refused(bucketRestoreSelector(stale)(db, int64_t{199}), wait);

  auto other = point;
  other.imageSha256[0] = other.imageSha256[0] == '0' ? '1' : '0';
  KJ_REQUIRE(!store.lookup(dir, other).wait(wait));
  selected = store.lookup(dir, point).wait(wait);
  KJ_REQUIRE(bool(selected) && selected->unixMs == 200);
  workerJobs(wait, selected, saved);
  unsigned reads = 0;
  auto read = [&](RestoreSelection s, uint32_t first) -> kj::Promise<std::string> {
    ++reads;
    co_await kj::evalLater([] {});
    co_return s->read(first);
  };
  Sink sink;
  KJ_REQUIRE(!streamRestore(selected, other, sink, read).wait(wait) && !sink.image.pageSize && !reads);
  KJ_REQUIRE(streamRestore(selected, point, sink, read).wait(wait) && sink.bytes == saved &&
      reads == 2 && sink.image == selected->image);
  Sink copy;
  refused(readRestoreSource(stale, read, point, copy), wait);
  KJ_REQUIRE(!readRestoreSource(run, read, other, copy).wait(wait) && !copy.image.pageSize);
  KJ_REQUIRE(readRestoreSource(run, read, point, copy).wait(wait) && copy.bytes == saved && reads == 4);
  Sink shortWindow;
  refused(streamRestore(selected, point, shortWindow,
      [](RestoreSelection s, uint32_t n) -> kj::Promise<std::string> {
    auto bytes = s->read(n);
    bytes.pop_back();
    return bytes;
  }), wait);
  KJ_REQUIRE(shortWindow.bytes.empty());

  auto cleared = store.lookup(dir).wait(wait);
  Sink empty;
  KJ_REQUIRE(bool(cleared) && cleared->image.pageCount == 0 && cleared->image.through == 3 &&
      cleared->image.checksum == (uint64_t{1} << 63));
  KJ_REQUIRE(streamRestore(cleared, cleared->request.resolved, empty, read).wait(wait) &&
      empty.image == cleared->image && empty.bytes.empty() && reads == 4);
}

// Read the reserved bookmark through the worker adapter, then reopen the
// target with a new port. Never select the original timestamp on a retry.
// Only the first snapshot exists at the destination. The regular
// retention reader below independently decodes the uploaded LTX bytes.
struct TargetStore final: UploadStore {
  Store& store;
  FileKey file;
  std::string parts;
  TargetStore(Store& store, FileKey file): store(store), file(std::move(file)) {}
  kj::Promise<std::optional<ListedObject>> probe(FileKey k) override {
    KJ_REQUIRE(k == file);
    if (!store.objects.contains(key(k))) co_return std::nullopt;
    co_return co_await store.headObject(key(k));
  }
  kj::Promise<std::string> begin(FileKey k) override {
    KJ_REQUIRE(k == file && store.objects.empty());
    co_return "id";
  }
  kj::Promise<std::string> part(FileKey k, std::string id, uint32_t n, std::string bytes) override {
    KJ_REQUIRE(k == file && id == "id" && n == 1 && parts.empty());
    parts = std::move(bytes);
    co_return "tag";
  }
  kj::Promise<void> complete(FileKey k, std::string id, std::vector<std::string> tags) override {
    KJ_REQUIRE(k == file && id == "id" && tags == std::vector<std::string>{"tag"} && store.objects.empty());
    store.objects[key(k)].bytes = std::move(parts);
    return kj::READY_NOW;
  }
  kj::Promise<ObjectListingPage> list(Database, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<std::optional<ListedObject>> replacement(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<std::string> range(FileKey, uint64_t, uint64_t, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> createSmallLog(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<bool> abort(FileKey, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<MultipartCandidates> multipart(Database, std::string, std::string) override { KJ_UNREACHABLE; }
  kj::Promise<void> remove(FileKey) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> markFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetIntentPresent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetIntent(FacetIntentKey) override { KJ_UNREACHABLE; }
  kj::Promise<CreateResult> markFacetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<bool> facetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<void> removeFacetObject(Database, std::string) override { KJ_UNREACHABLE; }
};

void firstDestination(kj::WaitScope& wait, const kj::Directory& dir) {
  Store source, target;
  auto point = source.lookup(dir).wait(wait)->request.resolved;
  auto id = std::string(64, 'd');
  target.database = {{id, state::databaseRootId(id)}, 0};
  target.objects.clear();
  Term term{7};
  FileKey file{target.database, {File::SNAPSHOT, 1, point.through, term}};
  RestoreCall call{"tenant", "copy", std::string(16, 'b'), db, int64_t{300}};
  RestoreIO::Reservation reservation{target.database, point};
  state::RestoreIntent intent{call.operationId, ns, int64_t{300},
      {db.object.objectId, 0, point.through, point.checksum, point.imageSha256}};
  state::Manifest m{};
  m.tenantId = call.tenantId;
  m.status = "active";
  m.databases["source"] = {{ns, 1, "active", 1024}, {}, {}, {}};
  m.databases[call.name] = {{id, 2, "restoring", 1024}, intent, {}, {}};
  struct Names final: state::NamespaceReader {
    kj::Promise<std::optional<state::NamespaceRegistration>> registration(std::string id) override {
      return std::optional<state::NamespaceRegistration>{{id, "tenant", state::NamespaceRegistration::DATABASE, 1024, 1}};
    }
    kj::Promise<bool> deleted(std::string) override { return false; }
  } names;
  RestoreWorkers workers(1, {1, 1, 1 << 20, 1 << 20}, [&](Database database, RestoreAddress address,
      auto current, RestoreSize reserve) {
    auto& bucket = database == db ? source : target;
    KJ_REQUIRE(database == bucket.database);
    kj::EventLoop loop;
    kj::WaitScope scope(loop);
    return lookupRestore(RestoreBucket::from(bucket), dir, database, address, 1000, current, reserve).wait(scope);
  });
  unsigned samples = 0;
  bool unavailable = true;
  auto confirm = [&]() -> kj::Promise<void> {
    KJ_REQUIRE(!unavailable || !samples, "term lookup unavailable");
    return kj::READY_NOW;
  };
  auto copy = [&](RestoreDestination& local, LocalPosition original) {
    auto open = [&](RestoreCall c, RestoreIO::Reservation r) {
      return local.open(c, r, workers, {original, [] { return true; }, confirm, confirm});
    };
    return copyReservedDatabase(names, [&](auto) -> kj::Promise<state::Manifest> { return m; },
        call.tenantId, call.name, id, call.operationId, open,
        [&] { return local.firstFileTime([&] { return 700 + samples++; }); }).wait(wait);
  };
  // Without a term confirmation the owner can neither publish nor release.
  // A fresh grant under the same term must use the original header time.
  RestoreDestination owner(call, reservation, term, 5, std::make_unique<TargetStore>(target, file));
  auto refused = kj::runCatchingExceptions([&] { copy(owner, {}); });
  KJ_REQUIRE(refused != kj::none && samples == 1 && target.objects.empty());
  unavailable = false;
  KJ_REQUIRE(copy(owner, {}) == 700 && samples == 1 && target.objects.size() == 1 &&
      target.objects.at(key(file)).reads);
  auto before = source.scans;
  source.objects.clear();
  RestoreDestination successor(call, reservation, 8, 6,
      std::make_unique<TargetStore>(target, file));
  KJ_REQUIRE(copy(successor, {term, point.through, point.checksum}) == 700 &&
      samples == 1 && source.scans == before && target.objects.size() == 1);
  auto error = kj::runCatchingExceptions([&] {
    RestoreDestination later(call, reservation, 9, 7,
        std::make_unique<TargetStore>(target, file));
    copy(later, {term, point.through, point.checksum ^ 1});
  });
  KJ_REQUIRE(error != kj::none);
}

void boundCopy(kj::WaitScope& wait, const kj::Directory& dir, bool expired) {
  Store store;
  auto point = store.lookup(dir, int64_t{100}).wait(wait)->request.resolved;
  auto id = std::string(64, 'b');
  Database target{{id, state::databaseRootId(id)}, 0};
  RestoreCall call{"tenant", "copy", std::string(16, 'c'), db, int64_t{100}};
  RestoreIO::Reservation reserved{target, point};
  struct State {
    RestoreTarget::Head head;
    std::string image;
  } saved;
  struct Owner final: RestoreTarget::Attempt {
    State& state;
    explicit Owner(State& state): Attempt(state.head, 73), state(state) {}
    kj::Promise<std::optional<RestoreTarget::Head>> publish(RestoreTarget::Head expected,
        RestoreTarget::Head next, FileKey first) override {
      KJ_REQUIRE(expected == acquired && first.file.term == term && next.firstTerm == term);
      if (expected != state.head) return std::optional<RestoreTarget::Head>{};
      state.head = next;
      return std::optional<RestoreTarget::Head>(next);
    }
    kj::Promise<void> release() override { return kj::READY_NOW; }
  };
  struct Port final: RestoreTarget {
    State& state;
    explicit Port(State& state): state(state) {}
    kj::Promise<Head> load() override { return state.head; }
    kj::Promise<std::unique_ptr<Attempt>> acquireForRestore(Head expected) override {
      if (state.head != expected || expected.firstFileMs) co_return nullptr;
      state.head.ownerEpoch = 51;
      co_return std::make_unique<Owner>(state);
    }
    kj::Promise<std::optional<Head>> replace(Head expected, Head next, std::string bytes) override {
      if (expected != state.head) return std::optional<Head>{};
      state.image += bytes;
      state.head = next;
      return std::optional<Head>(state.head);
    }
    kj::Promise<std::string> read(Head h, uint32_t n) override {
      KJ_REQUIRE(h == state.head);
      return state.image.substr((n - 1) * WIDTH, WIDTH);
    }
  };
  unsigned lookups = 0;
  auto open = bucketRestoreCopy([&](Database source, RestoreAddress pointOrTime) {
    ++lookups;
    KJ_REQUIRE(source == db && pointOrTime == RestoreAddress(point), "source reselected");
    return store.lookup(dir, pointOrTime);
  }, [](RestoreSelection s, uint32_t n) -> kj::Promise<std::string> {
    co_await kj::evalLater([] {});
    co_return s->read(n);
  }, [&](RestoreCall c, RestoreIO::Reservation r) {
    KJ_REQUIRE(c == call && r == reserved);
    return std::make_unique<Port>(saved);
  });
  auto copy = open(call, reserved);
  auto grant = copy->fence(target).wait(wait);
  RestoreImage original{};
  auto stage = [&](const Sink& input, uint32_t n) {
    return copy->stage(target, grant, input.image, n,
        std::string_view(input.bytes).substr((n - 1) * WIDTH, WIDTH)).wait(wait);
  };
  {
    Sink first;
    auto other = point;
    ++other.through;
    KJ_REQUIRE(kj::runCatchingExceptions([&] { copy->readSource(other, first).wait(wait); }) != kj::none &&
        lookups == 0, "another bookmark reached the worker");
    KJ_REQUIRE(copy->readSource(point, first).wait(wait) && lookups == 1 && first.bytes == store.image);
    original = first.image;
    for (uint32_t n = 1; n <= 64; ++n) KJ_REQUIRE(stage(first, n));
  }
  copy.reset();
  // Leave the original log visible while the owner publishes a newer
  // snapshot. The same request still succeeds just inside retention.
  if (expired) {
    auto& snapshot = store.objects[key(FileKey{db, {File::SNAPSHOT, 1, 2, 2}})];
    auto format = ltx::codec().outputFormat();
    ltx::codec().write({format.version, format.flags, WIDTH, PAGES, 1, 2, 0, 200}, store.post,
        [&](const ltx::Page& visit) {
          for (uint32_t n = 1; n <= PAGES; ++n)
            visit(n, std::string_view(store.image).substr((n - 1) * WIDTH, WIDTH));
        }, [&](auto bytes) { snapshot.bytes.append(bytes); });
    store.clock = 1299;
    KJ_REQUIRE(bool(store.lookup(dir, point).wait(wait)), "lost an unexpired log");
    store.clock = 1301;
  }
  copy = open(call, reserved);
  grant = copy->fence(target).wait(wait);
  auto state = copy->progress(target).wait(wait);
  KJ_REQUIRE(state.next == 65 && !state.complete && state.image == original, "wrong resume offset");
  Sink prefix;
  copy->readTarget(target, state.next, prefix).wait(wait);
  KJ_REQUIRE(prefix.bytes == store.image.substr(0, 64 * WIDTH), "wrong stored prefix");
  Sink input;
  bool found = copy->readSource(point, input).wait(wait);
  KJ_REQUIRE(lookups == 2, "did not re-read reserved bookmark");
  if (expired) {
    KJ_REQUIRE(store.objects.size() == 2 &&
        !store.objects.at(key(FileKey{db, {File::SMALL_LOG, 1, 1, 2}})).bytes.empty(),
        "lost the expired log before pruning");
    Sink unserved;
    refused(copy->readTarget(target, UINT32_MAX, unserved), wait);
    auto after = copy->progress(target).wait(wait);
    KJ_REQUIRE(!found && !input.image.pageSize && !unserved.image.pageSize && !after.complete && after.next == 65 &&
        !saved.head.firstFileMs && saved.image == prefix.bytes, "served an expired prefix");
    return;
  }
  KJ_REQUIRE(found && state.image == input.image && input.bytes == store.image, "wrong retry source");
  for (uint32_t n = state.next; n <= PAGES; ++n) KJ_REQUIRE(stage(input, n));
  KJ_REQUIRE(copy->finish(target, grant, input.image, [] { return 700; }).wait(wait));
  copy->fence(target).wait(wait);
  state = copy->progress(target).wait(wait);
  KJ_REQUIRE(state.complete && state.timestampMs == 700, "missing upload time");
  Sink output;
  copy->readTarget(target, UINT32_MAX, output).wait(wait);
  KJ_REQUIRE(output.image == input.image && output.bytes == store.image && lookups == 2);
}

// Use sparse files for the stalled consumers and independent accounting
// checks. The competing copy reads a real, incompressible LTX snapshot.
void retainedCopies(kj::WaitScope& wait, const kj::Directory& dir) {
  constexpr uint64_t MiB = 1024 * 1024;
  constexpr uint32_t count = 224 * MiB / WIDTH;
  auto point = Store().lookup(dir, int64_t{100}).wait(wait)->request.resolved;
  Store remote;
  remote.objects.clear();
  auto& object = remote.objects[key(FileKey{db, {File::SNAPSHOT, 1, 2, 2}})];
  auto pages = [](const ltx::Page& visit) {
    std::mt19937 gen(42);
    std::string page(WIDTH, 0);
    for (uint32_t n = 1; n <= count; ++n) {
      for (size_t i = 0; i < WIDTH; i += 4) {
        uint32_t word = gen();
        std::memcpy(page.data() + i, &word, sizeof(word));
      }
      visit(n, page);
    }
  };
  RestoreImageDigest digest;
  digest.begin(WIDTH, count);
  auto sum = ltx::databaseChecksum(WIDTH, ltx::buildSidecar(WIDTH, count, pages).checksums);
  auto format = ltx::codec().outputFormat();
  object.bytes.reserve(226 * MiB);
  ltx::codec().write({format.version, format.flags, WIDTH, count, 1, 2, 0, 200}, sum,
      [&](const ltx::Page& visit) {
        pages([&](uint32_t n, std::string_view bytes) {
          digest.page(n, bytes);
          visit(n, bytes);
        });
      }, [&](auto bytes) { object.bytes.append(bytes); });
  KJ_REQUIRE(object.bytes.size() >= 224 * MiB, "test input compressed");
  Bookmark second{db, 2, sum, digest.finish()};
  bool progressive = false;
  auto lookup = [&](Database source, RestoreAddress address, std::function<bool()> live, RestoreSize reserve) {
    auto bookmark = std::get<Bookmark>(address);
    if (bookmark == second) {
      kj::EventLoop loop;
      kj::WaitScope workerWait(loop);
      auto start = object.reads;
      return lookupRestore(RestoreBucket::from(remote), dir, source, address, 1000, live, [&](uint64_t size) {
        // On the second pass, output must begin before the last input
        // range arrives. Spooling the entire object fails this check.
        if (size == WIDTH && uint64_t(object.reads - start) * 262144 < 2 * object.bytes.size())
          progressive = true;
        reserve(size);
      }).wait(workerWait);
    }
    uint64_t size = 100 * MiB;
    reserve(size);
    auto file = temporaryFile(dir);
    file->truncate(size);
    auto fd = std::make_shared<const kj::OwnFd>(
        KJ_SYSCALL_FD(fcntl(KJ_ASSERT_NONNULL(file->getFd()), F_DUPFD_CLOEXEC, 0)));
    return std::make_shared<const RestoreSnapshot>(RestoreSnapshot{
        {source.object.namespaceId, address, bookmark},
        {WIDTH, uint32_t(size / WIDTH), bookmark.through, bookmark.checksum}, std::move(fd), 100});
  };
  struct Destination final: RestorePages {
    uint32_t count = 0;
    kj::PromiseFulfiller<void>* stall = nullptr;
    kj::Promise<void> begin(const RestoreImage&) override { return kj::READY_NOW; }
    kj::Promise<void> page(uint32_t n, std::string_view bytes) override {
      KJ_REQUIRE(n == ++count && bytes.size() == WIDTH);
      if (stall != nullptr) {
        stall->fulfill();
        return kj::NEVER_DONE;
      }
      return kj::READY_NOW;
    }
  };
  auto overloaded = [&](kj::Promise<RestoreSelection> job) {
    auto error = kj::runCatchingExceptions([&] { job.wait(wait); });
    return error != kj::none && KJ_ASSERT_NONNULL(error).getType() == kj::Exception::Type::OVERLOADED;
  };
  RestoreWorkers workers(1, {4, 2, 512 * MiB, 256 * MiB}, lookup);
  auto blue = workers.schedule("blue");
  auto red = workers.schedule("red");
  {
    Destination first, next, other;
    auto one = kj::newPromiseAndFulfiller<void>();
    auto two = kj::newPromiseAndFulfiller<void>();
    first.stall = one.fulfiller.get();
    next.stall = two.fulfiller.get();
    auto a = readRestoreSource(blue, workers.window(), point, first).eagerlyEvaluate(nullptr);
    one.promise.wait(wait);
    auto b = readRestoreSource(blue, workers.window(), point, next).eagerlyEvaluate(nullptr);
    two.promise.wait(wait);
    {
      auto active = red(db, point).wait(wait);
      auto denied = blue(db, point);
      auto admitted = workers.window()(active, 65);
      KJ_REQUIRE(overloaded(kj::mv(denied)), "third stalled copy admitted");
      KJ_REQUIRE(admitted.wait(wait).size() == 64 * WIDTH, "inadmissible tenant took a worker");
    }
    KJ_REQUIRE(readRestoreSource(red, workers.window(), second, other).wait(wait) &&
        other.count == count && progressive && !a.poll(wait) && !b.poll(wait),
        "stalled copies blocked unrelated tenant");
  }
  KJ_REQUIRE(bool(blue(db, point).wait(wait)), "cancellation leaked restore charge");

  // Isolate each bound, including file copies that outlive the snapshot.
  RestoreWorkers counts(1, {2, 1, 512 * MiB, 512 * MiB}, lookup);
  auto x = counts.schedule("x")(db, point).wait(wait)->file;
  KJ_REQUIRE(overloaded(counts.schedule("x")(db, point)), "lost per-tenant slot");
  auto y = counts.schedule("y")(db, point).wait(wait);
  KJ_REQUIRE(overloaded(counts.schedule("z")(db, point)), "lost global slot");
  x.reset();
  KJ_REQUIRE(bool(counts.schedule("z")(db, point).wait(wait)), "released slot unavailable");

  RestoreWorkers bytes(1, {4, 4, 300 * MiB, 200 * MiB}, lookup);
  auto held = bytes.schedule("x")(db, point).wait(wait);
  KJ_REQUIRE(overloaded(bytes.schedule("x")(db, point)), "ignored tenant window bytes");
  auto sibling = bytes.schedule("y")(db, point).wait(wait);
  KJ_REQUIRE(overloaded(bytes.schedule("z")(db, point)), "ignored aggregate window bytes");
  held.reset();
  KJ_REQUIRE(bool(bytes.schedule("z")(db, point).wait(wait)), "failed lookup leaked bytes");
}

void failClosed(kj::WaitScope& wait, const kj::Directory& dir) {
  for (auto field : {&Store::missing, &Store::weak, &Store::forbidden, &Store::shortRead}) {
    Store s;
    s.*field = true;
    refused(s.lookup(dir), wait);
    KJ_REQUIRE(s.scans == 2 && s.objects.begin()->second.heads == 1);
  }
  for (auto evidence : {Store::NO_TAG, Store::NO_SIZE, Store::WRONG_SIZE, Store::REPLAY_SIZE}) {
    Store store;
    store.evidence = evidence;
    auto error = kj::runCatchingExceptions([&] { store.lookup(dir).wait(wait); });
    KJ_REQUIRE(isStorageFailure(KJ_ASSERT_NONNULL(error)) && store.scans == 2);
    auto& file = store.objects.begin()->second;
    if (evidence == Store::REPLAY_SIZE) {
      // Only the original inspection's two ranges are allowed.
      KJ_REQUIRE(file.heads == 2 && file.reads == 2);
    } else {
      KJ_REQUIRE(file.heads == (evidence == Store::WRONG_SIZE ? 1 : 0) && !file.reads);
    }
  }
  Store changed;
  changed.changeHead = true;
  KJ_REQUIRE(bool(changed.lookup(dir).wait(wait)) && changed.scans == 4);
  Store drift;
  drift.objects.begin()->second.changes = 2;
  refused(drift.lookup(dir), wait);
  KJ_REQUIRE(drift.scans == 4);
  // A missing second input window must not strand a waiting codec.
  Store paused;
  auto reached = kj::newPromiseAndFulfiller<void>();
  auto ranges = RestoreBucket::from(paused);
  ranges.range = [&](auto name, auto at, auto n, auto tag) -> kj::Promise<ObjectResponse> {
    if (at) {
      reached.fulfiller->fulfill();
      return kj::NEVER_DONE;
    }
    return paused.getRange(name, at, n, tag);
  };
  {
    auto pending = lookupRestore(ranges, dir, db, int64_t{100}, 1000, [] { return true; }).eagerlyEvaluate(nullptr);
    reached.promise.wait(wait);
    KJ_REQUIRE(!pending.poll(wait));
  }
  KJ_REQUIRE(bool(paused.lookup(dir).wait(wait)), "cancelled range blocked a fresh decode");
  Store interrupted;
  interrupted.afterRange = [&] { interrupted.cancelled = true; };
  refused(interrupted.lookup(dir), wait);
  KJ_REQUIRE(interrupted.objects.begin()->second.reads == 1);
  Store bad;
  bad.add(2, PAGES - 1, true);
  bad.add(3, 0);  // A valid final checksum cannot hide a corrupt intermediate image.
  refused(bad.lookup(dir), wait);
  // File 3 was inspected but must not be replayed. Its predecessor
  // check would otherwise hide a missing per-file checksum check.
  KJ_REQUIRE(bad.objects.rbegin()->second.heads == 1 &&
      std::next(bad.objects.begin())->second.heads == 2);
  Store renamed;
  renamed.objects.emplace(key(FileKey{db, {File::SMALL_LOG, 2, 2, 2}}),
      renamed.objects.begin()->second);
  refused(renamed.lookup(dir), wait);
}
}  // namespace

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  auto dir = kj::newDiskDirectory(KJ_SYSCALL_FD(open(std::filesystem::temp_directory_path().c_str(),
      O_DIRECTORY | O_RDONLY | O_CLOEXEC)));
  // The codec can ask for more than the restore worker holds. The
  // store enforces the window limit on every GET, including replay.
  {
    Store large(256);
    auto restored = large.lookup(*dir).wait(wait);
    KJ_REQUIRE(bool(restored) && restored->image.checksum == large.post && restored->image.pageCount == 256);
  }
  firstDestination(wait, *dir);
  selectHistory(wait, *dir);
  failClosed(wait, *dir);
  boundCopy(wait, *dir, false);
  boundCopy(wait, *dir, true);
  retainedCopies(wait, *dir);
}
