#include "lazy-open.h"
#include "cache-preview.h"
#include "upload-pruning.h"

#include <kj/debug.h>

#include <array>
#include <charconv>
#include <chrono>
#include <future>
#include <thread>
#include <format>
#include <map>
#include <stdexcept>
#include <sys/resource.h>

// Only ordering, scoped identities and round trips are needed here.
// The production key codec is not linked into this test.
namespace coworkerd::data {
std::string databasePrefix(const Database& db) {
  return db.object.namespaceId + "/" + db.object.objectId + "/" + std::format("{:08x}/", db.number);
}

std::string fileName(const File& f) {
  auto prior = f.previousCut.value_or(Term{});
  // cut-, log0-, log1-, snapshot-. Keep every numeric field fixed-width.
  constexpr std::array kinds{'s', 'm', 'l', 'c'};
  return std::format("{}{:016x}{:016x}{:08x}{:08x}", kinds.at(f.kind),
      f.start, f.end, f.term, prior);
}

std::string key(const FileKey& k) { return databasePrefix(k.database) + fileName(k.file); }

std::optional<File> parseFileName(std::string_view name) {
  if (name.size() != 49) return {};
  auto kind = std::string_view("smlc").find(name.front());
  if (kind == std::string_view::npos) return {};
  name.remove_prefix(1);
  auto take = [&](auto& n) {
    auto end = name.data() + 2 * sizeof(n);
    auto result = std::from_chars(name.data(), end, n, 16);
    name.remove_prefix(2 * sizeof(n));
    return result.ptr == end && result.ec == std::errc{};
  };
  File f{};
  f.kind = File::Kind(kind);
  uint32_t term, prior;
  if (!take(f.start) || !take(f.end) || !take(term) || !take(prior)) return {};
  f.term = term;
  if (prior) f.previousCut = prior;
  return f;
}
}  // namespace coworkerd::data

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database root{{std::string(64, 'a'), std::string(64, 'b')}, 0};
constexpr Term t1{1}, t2{2}, t3{3};
constexpr uint64_t empty = uint64_t{1} << 63;
constexpr File first{File::SMALL_LOG, 1, 1, t1};

void expect(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

template <typename T>
kj::Exception rejected(kj::Promise<T> promise, kj::WaitScope& wait) {
  try {
    promise.wait(wait);
  } catch (kj::Exception& error) {
    return kj::mv(error);
  }
  throw std::runtime_error("expected a failed open");
}

// Small fixture model: follow explicit links, then advance by covering
// ranges. The production resolver, codec and kernel are not linked here.
struct Planner final: ReadPlanner {
  std::function<void(const std::vector<File>&)> observe;
  std::vector<File> files;
  void add(std::span<const std::string_view> names) override {
    for (auto name : names) if (auto file = parseFileName(name)) files.push_back(*file);
  }
  std::variant<ReadPlan, ReadFailure> finish() override {
    if (observe) observe(files);
    ReadPlan plan{};
    std::ranges::sort(files, std::greater<>{}, &File::term);
    std::vector<File> logs;
    std::optional<File> line;
    uint64_t end = 0;
    for (auto group = files.begin(); group != files.end();) {
      auto next = std::find_if(group, files.end(), [&](auto& f) { return f.term != group->term; });
      auto below = line;
      bool cutSeen = false;
      for (auto i = group; i != next; ++i) {
        auto& f = *i;
        if (f.kind == File::CUT && std::exchange(cutSeen, true))
          return ReadFailure{ReadFailure::DUPLICATE_CUT, 0, f};
        auto limit = [](const File& file) { return file.end - (file.kind == File::CUT); };
        if (line && f.end > limit(*line)) {
          if (f.kind == File::CUT) plan.outsideChain.push_back(f);
          else plan.excluded.push_back({f, *line});
          continue;
        }
        if (f.kind == File::CUT) {
          if (!plan.cutChain.empty() && plan.cutChain.back().previousCut != f.term) {
            plan.outsideChain.push_back(f);
            continue;
          }
          plan.cutChain.push_back(f);
        } else {
          end = std::max(end, f.end);
          if (f.kind != File::SNAPSHOT) {
            logs.push_back(f);
            continue;
          }
          if (!plan.snapshot || std::tie(f.end, f.term) > std::tie(plan.snapshot->end, plan.snapshot->term)) {
            plan.snapshot = f;
            plan.through = f.end;
          }
        }
        if (!below || limit(f) < limit(*below)) below = f;
      }
      line = below;
      group = next;
    }
    while (plan.through < end) {
      std::optional<File> best;
      for (auto& log : logs) {
        if (log.start <= plan.through + 1 && log.end > plan.through &&
            (!best || std::tuple(log.term, log.end, log.start, log.kind == File::MERGED_LOG) >
                std::tuple(best->term, best->end, best->start, best->kind == File::MERGED_LOG))) best = log;
      }
      if (!best) return ReadFailure{ReadFailure::GAP, plan.through, logs.back()};
      plan.logs.push_back(*best);
      plan.through = best->end;
    }
    if (!plan.cutChain.empty() && plan.cutChain.front().start - 1 > plan.through)
      return ReadFailure{ReadFailure::GAP, plan.through, plan.cutChain.front()};
    return plan;
  }
};

struct Fakes: ReadRules, ltx::Codec, ltx::Checksums {
  std::unique_ptr<ReadPlanner> newPlanner() const override { return std::make_unique<Planner>(); }
  std::optional<ReadFailure> verify(const ReadPlan&,
      const std::function<Verification(const File&)>&) const override { KJ_UNREACHABLE; }
  std::vector<Covered> coveredFiles(std::span<const ListedFile>, Term, CoverageState&) const override {
    KJ_UNREACHABLE;
  }
  ltx::Format outputFormat() const override { KJ_UNREACHABLE; }
  ltx::Metadata read(uint64_t, const ltx::ReadRange&, const ltx::Page&) const override { KJ_UNREACHABLE; }
  ltx::Trailer write(const ltx::Header&, uint64_t, const ltx::Pages&, const ltx::Chunk&) const override {
    KJ_UNREACHABLE;
  }
  uint64_t pageChecksum(uint32_t n, std::string_view bytes) const override {
    return (uint64_t(n) << 32) ^ uint8_t(bytes.front());
  }
  uint64_t databaseChecksum(uint32_t, std::span<const uint64_t> slots) const override {
    uint64_t value = empty;
    for (auto slot : slots) value ^= slot;
    return value;
  }
  uint64_t replacePage(uint64_t sum, uint64_t before, uint64_t after) const override {
    return sum ^ before ^ after;
  }
  uint64_t sum(std::string_view image) const {
    uint64_t value = empty;
    for (size_t i = 0; i < image.size(); ++i) value ^= pageChecksum(i + 1, image.substr(i));
    return value;
  }
} fake;

struct Input {
  uint32_t width, count;
  uint64_t pre, post;
  std::map<uint32_t, char> pages;
};

struct Fixture: OpenStore, LocalDatabase {
  OpenScratch* scratch = nullptr;
  std::string tenant = "test";
  ListingSpace listingSpace() const override {
    static OpenScratch shared(4ull << 30, 2ull << 30);
    return {scratch ? *scratch : shared, tenant};
  }
  Database db = root;
  const ReadRules* rules = &fake;
  Term term = t3;
  using Bucket = std::map<std::string, Input>;
  Bucket ownBucket;
  Bucket& bucket;
  explicit Fixture(Bucket* shared = nullptr): bucket(shared ? *shared : ownBucket) {}
  std::vector<Database> touched;
  std::string etag = "etag";
  unsigned batches = 0;
  bool wrongRange = false;
  std::function<kj::Promise<void>()> batch = [] { return kj::READY_NOW; };
  std::optional<File> pending, answer;
  std::vector<File> creates, reads;
  unsigned lists = 0, scans = 0, resets = 0, installs = 0, serves = 0;
  bool live = true, current = true, lost = false, land = true, unavailable = false;
  std::string image;
  std::optional<LocalCheckpoint> position;
  ltx::Sidecar installed{};
  std::string stable;
  uint32_t width = 0, missing = 0;
  unsigned lookups = 0, repairs = 0, checkpoints = 0, evictions = 0;
  bool flushed = false, cannotRepair = false, excluded = false;
  std::function<kj::Promise<void>()> flush = [] { return kj::READY_NOW; };
  std::function<void()> afterPin, afterRead;
  std::function<void(ObjectListingPage&)> onList;
  unsigned status = 200;
  bool invalidFile = false;
  std::vector<ListedObject> window;
  ReadPlan plan;
  std::function<kj::Promise<void>()> reply = [] { return kj::READY_NOW; };
  void put(File file, Input input = {}) { bucket[key(FileKey{db, file})] = std::move(input); }
  void seed() { put(first, {512, 2, 0, fake.sum("ab"), {{1, 'a'}, {2, 'b'}}}); }

  kj::Promise<ObjectListingPage> list(Database scope, std::string token) override {
    touched.push_back(scope);
    ++lists;
    scans += token.empty();
    if (unavailable) failStorage("unavailable listing");
    ObjectListingPage page;
    page.dateUnixMs = 100 + lists;
    auto prefix = databasePrefix(scope);
    auto it = token.empty() ? bucket.lower_bound(prefix) : bucket.upper_bound(token);
    if (it != bucket.end() && it->first.starts_with(prefix)) {
      page.objects.push_back({it->first, 10, etag, 20});
      auto next = std::next(it);
      if (next != bucket.end() && next->first.starts_with(prefix)) page.nextToken = it->first;
    }
    if (onList) onList(page);
    co_return page;
  }
  kj::Promise<bool> facetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<FacetOpening> beforeFirstCut() override { KJ_UNREACHABLE; }
  kj::Promise<bool> latest(Term owner) override { return current && term == owner; }
  kj::Promise<CreateResult> createCutOnce(FileKey id) override {
    expect(id.database == db && pending == id.file && live, "cut not recorded before dispatch");
    touched.push_back(id.database);
    creates.push_back(id.file);
    if (land) put(id.file);
    co_await reply();
    if (lost) failStorage("lost cut reply");
    co_return CreateResult{status == 200, status};
  }
  kj::Promise<std::optional<ltx::Metadata>> read(FileKey id, ListedObject item, const ltx::Codec& codec,
      ltx::Page page) override {
    touched.push_back(id.database);
    expect(item.key == key(id) && item.etag == etag && &codec == &fake, "wrong input evidence");
    reads.push_back(id.file);
    auto& in = bucket.at(item.key);
    std::string data;
    for (auto& [n, c] : in.pages) {
      if (data.empty() || data.front() != c) data.assign(in.width, c);
      page(n, data);
    }
    if (invalidFile) failStorage("failed pinned file read");
    if (afterRead) afterRead();
    co_return ltx::Metadata{{1, 0, in.width, in.count, id.file.start, id.file.end + wrongRange, in.pre, 0},
        {}, {in.post, 0}};
  }
  bool openAndLeased(Term t) const override { return live && t == term; }
  std::optional<File> sentCut(Term t) const override {
    return openAndLeased(t) ? pending : std::nullopt;
  }
  void rememberCut(File f) override { pending = f; }
  void acknowledgeCut(File f) override {
    expect(live && pending == f, "unrelated cut answer");
    answer = f;
    pending.reset();
  }
  std::optional<File> answeredCut() const override { return answer; }
  std::optional<LocalCheckpoint> recorded() override {
    ++lookups;
    return excluded ? std::nullopt : position;
  }
  kj::Promise<std::optional<PinnedImage>> truncateAndVerify(LocalPosition at) override {
    ++repairs;
    expect(position && at == position->position, "wrong repair position");
    if (cannotRepair) co_return std::nullopt;
    image = stable;
    co_return PinnedImage{width, uint32_t(stable.size()), [this, pinned = stable](
        uint32_t first, uint32_t count, ltx::Page page) -> kj::Promise<void> {
      ++batches;
      co_await batch();
      if (afterPin) afterPin();
      for (size_t n = first - 1; n < first - 1 + count; ++n) {
        if (n + 1 != missing) page(n + 1, std::string(width, pinned.at(n)));
      }
    }};
  }
  void reset() override { ++resets; image.clear(); width = 0; }
  void stagePage(uint32_t n, std::string_view bytes) override {
    if (image.size() < n) image.resize(n);
    image[n - 1] = bytes.front();
  }
  void finishFile(uint32_t size, uint32_t count) override { image.resize(count); width = size; }
  kj::Promise<void> checkpoint() override {
    ++checkpoints;
    co_await flush();
    flushed = true;
  }
  void save(LocalCheckpoint p, ltx::Sidecar slots) override {
    expect(flushed && live, "saved position before durable checkpoint");
    flushed = false;
    stable = image;
    position = std::move(p);
    installed = std::move(slots);
  }
  void evict() override {
    ++evictions;
    image.clear();
    stable.clear();
    position.reset();
  }
  void restart(Term next) {
    pending.reset();
    answer.reset();
    term = next;
    reads.clear();
    resets = lookups = repairs = lists = scans = 0;
    creates.clear();
    image = stable;
  }
  void cached() {
    seed();
    stable = image = "ab";
    width = 512;
    position = LocalCheckpoint{{t1, 1, fake.sum("ab")},
        VerifiedEndpoint{{db, first}, "etag", 20, fake.sum("ab"), 512, 2}};
  }
  void serve() override {
    expect(live && installs > serves && position && answer, "early service");
    ++serves;
  }
  kj::Promise<LocalPosition> open(Handoff how = Handoff::TAKEOVER) {
    return openDatabase(*this, *this, db, term, how, *rules, fake,
        [&](auto logs, auto& selected) {
      expect(answer && live && position, "early uploader or cleanup");
      ++installs;
      window.assign(logs.begin(), logs.end());
      plan = selected;
    }, fake);
  }
  kj::Promise<OpenedDatabase> measure(Handoff how = Handoff::TAKEOVER) {
    return measureDatabase(*this, *this, db, term, how, *rules, fake, fake);
  }
};

// Generate each page as requested. Neither the store nor the planner
// keeps the ten million original names. Compact the consecutive range.
struct Consecutive final: ReadPlanner {
  uint64_t through = 0, repeated = 0;
  bool again = false;
  static constexpr unsigned RENEW_AT = 4095;
  std::shared_ptr<bool> renewed = std::make_shared<bool>(false);
  std::optional<File> cut, snapshot;
  void add(std::span<const std::string_view> names) override {
    for (auto name : names) {
      auto f = parseFileName(name).value();
      if (f.kind == File::CUT) cut = f;
      else if (f.kind == File::SNAPSHOT) snapshot = f;
      else {
        auto& count = again ? repeated : through;
        expect(f.start == ++count && f.end == count, "incomplete or reordered capture");
        // Including the initial cut, the 4096th record is inside a
        // page. No network wait can give this renewal a turn.
        if (cut && !again && count == RENEW_AT)
          kj::evalLater([flag = renewed] { *flag = true; }).detach([](kj::Exception&&) { KJ_UNREACHABLE; });
        if (cut && !again && count == RENEW_AT + 1) expect(*renewed, "starved renewal during listing");
      }
    }
  }
  bool repeat() override {
    if (again || !snapshot) return false;
    again = true;
    return true;
  }
  std::variant<ReadPlan, ReadFailure> finish() override {
    if (!snapshot && through > MAX_PLANNING_RECORDS)
      return ReadFailure{ReadFailure::LIMIT, MAX_PLANNING_RECORDS, {}};
    expect(again && through == repeated && cut && snapshot && snapshot->end == through,
        "missing pass over the original listing");
    ReadPlan plan{};
    plan.cutChain.push_back(*cut);
    plan.snapshot = snapshot;
    plan.through = through;
    return plan;
  }
};

struct UniformRules final: Fakes {
  std::unique_ptr<ReadPlanner> newPlanner() const override { return std::make_unique<Consecutive>(); }
};

uint64_t peakBytes() {
  rusage usage{};
  expect(getrusage(RUSAGE_SELF, &usage) == 0, "cannot check capture memory");
#ifdef __APPLE__
  return usage.ru_maxrss;
#else
  return uint64_t(usage.ru_maxrss) * 1024;
#endif
}

struct Generated final: Fixture {
  UniformRules uniform;
  uint64_t logs, next = 1, budget = peakBytes() + 128 * 1024 * 1024;
  bool covered;
  std::string prefix = databasePrefix(db);
  File snapshot{File::SNAPSHOT, 1, logs, t2};
  std::function<kj::Promise<void>()> nextPage;
  explicit Generated(uint64_t logs, bool covered, char space = 'a'): logs(logs), covered(covered) {
    db.object.namespaceId.front() = space;
    prefix = databasePrefix(db);
    rules = &uniform;
    if (covered) put(snapshot, {512, 1, 0, fake.sum("s"), {{1, 's'}}});
  }
  kj::Promise<ObjectListingPage> list(Database scope, std::string token) override {
    expect(scope == db && token == (lists ? std::to_string(next) : ""), "unexpected rescan");
    ++lists;
    if (lists == 8 && nextPage) co_await nextPage();
    if (lists % 64 == 0) expect(peakBytes() < budget, "unbounded listing capture");
    ObjectListingPage page;
    page.dateUnixMs = 100 + lists;
    if (covered && lists == 1) {
      page.objects.push_back({key(FileKey{db, {File::CUT, logs + 1, logs + 1, term}}), 1, etag, 0});
    }
    // Increment the two fixed-width fields without allocating a
    // second copy of each key or retaining names in a global fixture.
    auto name = key(FileKey{db, {File::SMALL_LOG, next, next, t1}});
    while (next <= logs && page.objects.size() < 1000) {
      page.objects.push_back({name, 10, etag, 20});
      ++next;
      auto value = next;
      for (size_t i = 16; value; --i, value >>= 4) {
        name[prefix.size() + i] = name[prefix.size() + i + 16] = "0123456789abcdef"[value & 15];
      }
    }
    if (next <= logs || (covered && page.objects.size() == 1000)) {
      page.nextToken = std::to_string(next);
    } else if (covered) page.objects.push_back({key(FileKey{db, snapshot}), 10, etag, 20});
    co_return page;
  }
};

void sharedScratch(kj::WaitScope& wait) {
  // One 512 KiB block plus framing rounds up to nine allocation units.
  constexpr uint64_t slot = 9 * 65536;
  auto loop = std::this_thread::get_id();
  auto entered = kj::newPromiseAndCrossThreadFulfiller<void>();
  std::promise<void> release;
  auto resume = release.get_future();
  OpenScratch pool(2 * slot, slot, [&](std::string_view tenant) {
    expect(std::this_thread::get_id() != loop, "spill ran on the holder");
    if (tenant == "A") {
      entered.fulfiller->fulfill();
      expect(resume.wait_for(std::chrono::seconds(15)) == std::future_status::ready, "blocked holder");
    }
    return std::tmpfile();
  });
  // Seven pages of compact log names cross the first spill threshold.
  constexpr size_t count = 7000;
  Generated a(count, true, 'a'), same(count, true, 'b'), b(count, true, 'c'), c(count, true, 'd');
  for (auto f : {&a, &same, &b, &c}) f->scratch = &pool;
  a.tenant = same.tenant = "A";
  b.tenant = "B";
  c.tenant = "C";
  auto slow = a.open().fork();
  entered.promise.exclusiveJoin(slow.addBranch().then([](LocalPosition) {
    KJ_FAIL_REQUIRE("spill not held");
  })).wait(wait);
  expect(pool.reserved() == slot && !slow.addBranch().poll(wait), "unreserved spill");
  expect(rejected(same.open(), wait).getType() == kj::Exception::Type::OVERLOADED &&
      !same.serves && pool.reserved() == slot, "other namespace bypassed tenant budget");

  // Hold B after its first write, before the next page. A third tenant
  // must see the node bound even though it has no outstanding work.
  auto next = kj::newPromiseAndFulfiller<void>();
  auto held = kj::newPromiseAndFulfiller<void>();
  b.nextPage = [&] {
    next.fulfiller->fulfill();
    return kj::mv(held.promise);
  };
  auto second = b.open().fork();
  next.promise.exclusiveJoin(second.addBranch().then([](LocalPosition) {
    KJ_FAIL_REQUIRE("did not pause between pages");
  })).wait(wait);
  expect(pool.reserved() == 2 * slot &&
      rejected(c.measure(), wait).getType() == kj::Exception::Type::OVERLOADED &&
      !c.installs && c.reads.empty(), "exceeded shared scratch budget");
  auto renewal = kj::evalLater([] { return true; });
  held.fulfiller->fulfill();
  expect(renewal.wait(wait) && second.addBranch().wait(wait).through == b.logs &&
      b.serves && !a.serves && !slow.addBranch().poll(wait) && pool.reserved() == slot,
      "spill stalled unrelated work");
  slow = nullptr;
  expect(!a.openingNow() && pool.reserved() == slot, "cancel released in-flight storage");
  release.set_value();
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (pool.reserved() && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
  expect(!pool.reserved() && !a.serves, "cancelled capture leaked space");

  Generated tooBig(2 * count, true);
  tooBig.scratch = &pool;
  expect(rejected(tooBig.open(), wait).getType() == kj::Exception::Type::OVERLOADED &&
      !tooBig.installs && !tooBig.serves, "accepted an over-budget second block");
}

void capacityErrors(kj::WaitScope& wait) {
  for (bool measure : {false, true}) {
    Generated f(MAX_PLANNING_RECORDS + 1, false);
    auto e = measure ? rejected(f.measure(), wait) : rejected(f.open(), wait);
    expect(e.getType() == kj::Exception::Type::OVERLOADED && f.lists == (f.logs + 999) / 1000 &&
        f.creates.empty() && !f.installs && !f.serves && !f.resets, "resource limit reported as damage");
  }
}

void largeDirectory(kj::WaitScope& wait) {
  Generated big(10000000, true);
  Fixture other;
  other.db.object.namespaceId.front() = 'd';
  other.seed();
  auto large = big.open();
  auto small = other.open();
  expect(small.wait(wait).through == 1 && other.serves && big.lists && big.next < big.logs,
      "large scan blocked another tenant");
  expect(large.wait(wait).through == big.logs && big.image == "s" && big.lists == 10001 &&
      big.creates.empty() && big.reads == std::vector{big.snapshot} && peakBytes() < big.budget,
      "large listing exceeded budget or reread the bucket");
}

void idleInventory() {
  Fixture local;
  LocalPosition last{t1, 1, 42};
  std::vector<CachedDatabase> inventory(1000000, {local, 0, 99, last, last});
  auto before = peakBytes();
  expect(!evictDatabases(inventory, 100, 10, 1) && !local.evictions &&
      peakBytes() < before + 6 * 1024 * 1024, "sorted a million unexpired empty entries");
}

void demand(kj::WaitScope& wait) {
  Fixture f;
  f.seed();
  Database cold = f.db;
  cold.object.objectId.back() = 'f';
  const auto untouched = key(FileKey{cold, first});
  f.bucket.emplace(untouched, Input{});
  auto held = kj::newPromiseAndFulfiller<void>();
  f.reply = [&] { return kj::mv(held.promise); };
  auto request = f.open(), alarm = f.open();
  expect(!alarm.poll(wait) && f.creates.size() == 1 && !f.installs && !f.serves && !f.answer,
      "opened before cut answer");
  held.fulfiller->fulfill();
  auto pos = request.wait(wait);
  expect(alarm.wait(wait) == pos && pos.through == 1 && pos.checksum == fake.sum("ab"), "wrong position");
  expect(f.image == "ab" && f.serves == 1 && f.installs == 1 && f.reads.size() == 1 &&
      f.scans == 2 && f.lists == 3 && f.window.size() == 1 && f.window.front().pageDateUnixMs == 103,
      "duplicate first open or lost listing evidence");
  expect(f.bucket.contains(untouched) && f.touched.size() == f.lists + f.reads.size() + f.creates.size() &&
      std::ranges::all_of(f.touched, [&](auto& db) { return db == f.db; }), "touched a cold database");
}

void cutRetry(kj::WaitScope& wait) {
  Fixture f;
  f.seed();
  f.put({File::CUT, 1, 1, t1});
  f.put({File::CUT, 2, 2, t2, t1});
  f.land = false;
  f.lost = true;
  rejected(f.open(), wait);
  expect(f.pending == File{File::CUT, 2, 2, t3, t1} && !f.installs, "wrong predecessor");
  f.put({File::SMALL_LOG, 2, 2, t2}, {512, 2, fake.sum("ab"), fake.sum("ac"), {{2, 'c'}}});
  f.land = true;
  f.lost = false;
  f.open().wait(wait);
  expect(f.creates.size() == 2 && f.creates[0] == f.creates[1] && f.image == "ab" &&
      f.window.size() == 1 && f.plan.outsideChain.size() == 1, "changed cut or served late log");
}

void coldBoundary(kj::WaitScope& wait) {
  Fixture f;
  auto held = kj::newPromiseAndFulfiller<void>();
  f.reply = [&] { return kj::mv(held.promise); };
  auto size = f.measure();
  expect(!size.poll(wait) && f.creates.size() == 1 && !f.answer, "published provisional size");
  f.seed();
  auto request = f.open();
  held.fulfiller->fulfill();
  auto measured = size.wait(wait);
  expect(!measured.pageCount && measured.cut.start == 1 && !f.resets, "wrote cold image");
  expect(!request.wait(wait).through && f.creates.size() == 1 && f.reads.empty(), "second boundary");
}

void failures(kj::WaitScope& wait) {
  Fixture f;
  f.unavailable = true;
  expect(isStorageFailure(rejected(f.open(), wait)) && !f.serves, "lost storage failure");
  f.unavailable = false;
  f.put({File::SMALL_LOG, 2, 2, t1});
  expect(!isStorageFailure(rejected(f.open(), wait)) && f.scans == 3 && f.creates.empty(),
      "gap was not rescanned");
  Fixture g;
  g.seed();
  g.put({File::SMALL_LOG, 2, 2, t1}, {1024, 2, fake.sum("ab"), fake.sum("cb"), {{1, 'c'}}});
  rejected(g.measure(), wait);
  expect(!g.resets && g.reads.size() == 2, "unchecked size change");
}

// A #582 double. Only the holder owns the decision. Deletion can outlive
// an adapter, and a delayed PUT retains the number selected at dispatch.
struct Facets final: Fixture {
  Term acquired = term;
  std::optional<FacetIntentKey> choice;
  std::vector<FacetIntentKey> requests;
  std::vector<FacetKey> ownMarks;
  std::vector<FacetKey>& marks;
  std::vector<std::string> events;
  unsigned gates = 0, probes = 0;
  bool stall = false, conflict = false;
  bool createMark(FacetKey mark) {
    if (std::ranges::find(marks, mark) != marks.end()) return false;
    marks.push_back(mark);
    return true;
  }
  std::function<void()> onProbe;

  explicit Facets(std::vector<FacetKey>* shared = nullptr): marks(shared ? *shared : ownMarks) {
    db.number = 4;
  }
  kj::Promise<void> oldDelete(kj::Promise<void> put, kj::Promise<void> answer) {
    auto original = db;
    auto owner = term;
    request(owner);
    expect(requests.back() == FacetIntentKey{original, owner} && (co_await latest(owner)),
        "old request did not precede its authority check");
    co_await put;
    conflict = !createMark({original, true});
    co_await answer;
  }
  void request(Term t) { requests.push_back({db, t}); }
  void cleanup() {
    if (std::ranges::find(marks, FacetKey{db, true}) == marks.end()) return;
    std::erase_if(requests, [&](auto& r) { return r.database == db && r.term <= term; });
  }
  kj::Promise<bool> facetDeleted(FacetKey mark) override {
    expect(mark == FacetKey{db, true}, "wrong permanent lookup");
    ++probes;
    events.push_back("mark");
    if (onProbe) onProbe();
    return std::ranges::find(marks, mark) != marks.end();
  }
  kj::Promise<FacetOpening> beforeFirstCut() override {
    ++gates;
    FacetOwnership ownership{acquired, choice};
    auto& slot = ownership.deletion;
    if (slot && slot->term < ownership.firstTerm) slot.reset();
    std::optional<Term> highest;
    if (!slot) {
      events.push_back("requests");
      for (const auto& r : requests)
        if (r.database == db && (!highest || r.term > *highest)) highest = r.term;
    }
    if (co_await facetDeleted({db, true})) co_return FacetOpening::DELETED;
    if (!slot && highest) {
      events.push_back("boundary");
      for (const auto& [name, input] : bucket) {
        auto prefix = databasePrefix(db);
        if (!name.starts_with(prefix)) continue;
        auto f = parseFileName(std::string_view(name).substr(prefix.size()));
        if (f && f->term > *highest && (f->kind == File::CUT || f->kind == File::SNAPSHOT))
          co_return FacetOpening::MAY_CHOOSE_CUT;
      }
      slot = FacetIntentKey{db, term};
    }
    if (!slot) co_return FacetOpening::MAY_CHOOSE_CUT;
    events.push_back("intent");
    if (stall) failStorage("lost deletion request");
    request(term);
    KJ_REQUIRE(co_await latest(term));
    events.push_back("seal");
    createMark({db, true});
    co_return FacetOpening::DELETED;
  }
};

void deletionFirst(kj::WaitScope& wait) {
  for (bool cold : {false, true}) {
    Facets f;
    f.seed();
    const auto old = f.db;
    auto put = kj::newPromiseAndFulfiller<void>();
    auto reply = kj::newPromiseAndFulfiller<void>();
    f.term = t2;
    auto delayed = f.oldDelete(kj::mv(put.promise), kj::mv(reply.promise));
    expect(!delayed.poll(wait) && f.requests.size() == 1 && f.marks.empty(), "old PUT did not stall");
    f.term = t3;
    f.cleanup();
    if (cold) rejected(f.measure(), wait);
    else rejected(f.open(), wait);
    expect(f.events == std::vector<std::string>{"requests", "mark", "boundary", "intent", "seal"} &&
        f.requests.back() == FacetIntentKey{old, t3} && f.marks == std::vector{FacetKey{old, true}},
        "skipped request or permanent mark");
    expect(!f.serves && !f.installs && !f.lists && !f.resets && f.creates.empty(), "cut before deletion");
    f.cleanup();
    expect(f.requests.empty(), "confirmed requests not cleaned");
    f.choice.reset();
    rejected(f.open(), wait);
    expect(f.creates.empty() && !f.serves, "reopened after cleanup");

    // The registry gives the same name a new number. Delay both the old
    // owner's permanent write and its answer until this open has finished.
    Facets replacement(&f.marks);
    replacement.db.number = old.number + 1;
    auto next = replacement.open().wait(wait);
    expect(!next.through && replacement.serves == 1 && replacement.image.empty(), "reused old number");
    replacement.put({File::SMALL_LOG, 1, 1, t3}, {512, 1, 0, fake.sum("n"), {{1, 'n'}}});
    put.fulfiller->fulfill();
    expect(!delayed.poll(wait) && f.conflict && f.marks == std::vector{FacetKey{old, true}}, "old reply did not stall");
    rejected(f.open(), wait);
    replacement.open(Handoff::SAME_PROCESS).wait(wait);
    expect(replacement.image == "n", "late PUT damaged replacement");
    reply.fulfiller->fulfill();
    delayed.wait(wait);
    f.cleanup();
    rejected(f.measure(), wait);
    replacement.open(Handoff::SAME_PROCESS).wait(wait);
    expect(!f.serves && !f.installs && f.creates.empty() && replacement.image == "n" &&
        replacement.answer->start == 1, "late permanent reply reopened old number");
  }
}

void cutFirst(kj::WaitScope& wait) {
  Facets f;
  f.land = false;
  f.lost = true;
  rejected(f.open(), wait);
  f.request(t2);
  f.cleanup();
  expect(f.pending && f.requests.size() == 1 && !f.answer, "lost intent or early cleanup");
  f.land = true;
  f.lost = false;
  f.open().wait(wait);
  expect(f.creates.size() == 2 && f.creates[0] == f.creates[1] && f.gates == 1 &&
      f.marks.empty(), "redetermined deletion after sending cut");
  f.bucket.clear();
  f.put({File::SNAPSHOT, 1, 1, t3}, {512, 1, 0, fake.sum("x"), {{1, 'x'}}});
  f.open(Handoff::SAME_PROCESS).wait(wait);
  expect(f.image == "x" && f.creates.size() == 2, "lost compacted answer");
  f.term = f.acquired = Term{4};
  f.answer.reset();
  f.cleanup();
  f.open(Handoff::RELEASED).wait(wait);
  expect(f.image == "x" && f.requests.size() == 1 && f.gates == 2 && f.marks.empty(),
      "snapshot lost confirmed write or authorized cleanup");
  f.marks.push_back({f.db, true});
  rejected(f.open(Handoff::SAME_PROCESS), wait);
  expect(f.serves == 3, "answer overrode permanent mark");
}

void reacquisition(kj::WaitScope& wait) {
  for (bool continuous : {false, true}) {
    Facets f;
    f.request(t1);
    f.stall = true;
    rejected(f.open(), wait);
    expect(f.choice == FacetIntentKey{f.db, t3} && f.creates.empty(), "lost deletion choice");
    f.stall = false;
    f.put({File::CUT, 1, 1, t2});
    if (!continuous) {
      Term other{4};
      f.put({File::CUT, 1, 1, other});
      f.put({File::SMALL_LOG, 1, 1, other}, {512, 1, 0, fake.sum("b"), {{1, 'b'}}});
      f.request(t3);
    }
    f.term = 5;
    if (continuous) {
      rejected(f.open(Handoff::SAME_PROCESS), wait);
      expect(!f.serves && f.creates.empty() && f.requests.back().term == f.term,
          "partner change forgot deletion");
    } else {
      f.acquired = f.term;
      f.open(Handoff::RELEASED).wait(wait);
      expect(f.gates == 2 && !f.choice && f.marks.empty() && f.image == "b",
          "stale deletion erased intervening write");
    }
  }
}

void permanentDuringOpen(kj::WaitScope& wait) {
  for (unsigned stop : {2u, 3u, 4u}) {
    Facets f;
    f.onProbe = [&] { if (f.probes == stop) f.marks.push_back({f.db, true}); };
    rejected(f.open(), wait);
    expect(f.probes == stop && f.creates.size() == (stop == 2 ? 0 : 1) &&
        !f.serves && !f.installs, "missed late permanent mark");
  }
}

void restartImages(kj::WaitScope& wait) {
  const File second{File::SMALL_LOG, 2, 2, t2};
  for (bool suffix : {false, true}) {
    Fixture f;
    f.cached();
    f.image = "unrecorded tail";
    if (suffix) f.put(second, {512, 2, fake.sum("ab"), fake.sum("cb"), {{1, 'c'}}});
    auto result = f.open(Handoff::PROCESS_RESTART).wait(wait);
    expect(f.repairs == 1 && !f.resets && f.image == (suffix ? "cb" : "ab") &&
        f.reads == (suffix ? std::vector{second} : std::vector<File>{}) &&
        f.window.size() == 1 + suffix && result.checksum == fake.sum(f.image),
        "lost verified prefix, kept WAL tail or downloaded extra bytes");
    Fixture full;
    full.bucket = f.bucket;
    auto expected = full.open().wait(wait);
    expect(full.image == f.image && result == expected, "suffix differs from full replay");
  }
}

void damagedCache(kj::WaitScope& wait) {
  enum Fault { TERM, COMMIT, CHECKSUM, CORRUPTION, LOST_POSITION, NO_PROOF, VALIDATOR, LENGTH,
    OTHER_DB, OTHER_FILE, BAD_SIZE, BAD_COUNT, LOST_PAGE, REPAIR, EXCLUSION, POWER_LOSS };
  for (auto fault : {TERM, COMMIT, CHECKSUM, CORRUPTION, LOST_POSITION, NO_PROOF, VALIDATOR,
           LENGTH, OTHER_DB, OTHER_FILE, BAD_SIZE, BAD_COUNT, LOST_PAGE, REPAIR, EXCLUSION, POWER_LOSS}) {
    Fixture f;
    f.cached();
    auto& saved = f.position->position;
    auto& evidence = *f.position->endpoint;
    switch (fault) {
      case TERM: saved.term = t2; break;
      case COMMIT: ++saved.through; break;
      case CHECKSUM: saved.checksum = fake.sum("ax"); f.stable = "ax"; break;
      case CORRUPTION: f.stable = "xb"; break;
      case LOST_POSITION: f.position.reset(); break;
      case NO_PROOF: f.position->endpoint.reset(); break;
      case VALIDATOR: evidence.etag = "different"; break;
      case LENGTH: ++evidence.bytes; break;
      case OTHER_DB: ++evidence.key.database.number; break;
      case OTHER_FILE:
        // Same database, term, number and bytes. Even the other name
        // exists in the listing, but it is not on the selected chain.
        f.put({File::MERGED_LOG, 1, 1, t1}, f.bucket.at(key(FileKey{f.db, first})));
        break;
      case BAD_SIZE: evidence.pageSize = 1024; break;
      case BAD_COUNT: ++evidence.pageCount; break;
      case LOST_PAGE: f.missing = 2; break;
      case REPAIR: f.cannotRepair = true; break;
      case EXCLUSION: f.excluded = true; break;
      case POWER_LOSS: break;
    }
    auto how = fault == POWER_LOSS ? Handoff::MACHINE_RESTART : Handoff::PROCESS_RESTART;
    f.open(how).wait(wait);
    auto selected = first;
    if (fault == OTHER_FILE) selected.kind = File::MERGED_LOG;
    expect(f.resets == 1 && f.image == "ab" && f.reads == std::vector{selected},
        "reused an unproved local image");
    if (fault == POWER_LOSS) expect(!f.lookups && !f.repairs, "consulted cache after power loss");
  }
}

void endpointTerm(kj::WaitScope& wait) {
  Fixture f;
  f.term = t2;
  f.seed();
  auto position = f.open().wait(wait);
  expect(position == LocalPosition{t1, 1, fake.sum("ab")} && position == f.position->position,
      "saved the opener instead of the selected endpoint");
  f.restart(t3);
  f.bucket.clear();
  const File replacement{File::SNAPSHOT, 1, 1, t2};
  f.put(replacement, {512, 2, 0, fake.sum("ab"), {{1, 'a'}, {2, 'b'}}});
  auto next = f.open(Handoff::PROCESS_RESTART).wait(wait);
  expect(next.term == t2 && f.position->position == next && !f.repairs && f.resets == 1 &&
      f.reads == std::vector{replacement}, "different-term snapshot reused old proof");
}

void pendingPartnerChange(kj::WaitScope& wait) {
  for (bool landedBefore : {false, true}) {
    for (bool landedAfter : {false, true}) {
      Facets f;
      f.term = f.acquired = t2;
      f.land = landedBefore;
      f.lost = true;
      rejected(f.open(), wait);
      auto intent = File{File::CUT, 1, 1, t2};
      expect(f.pending == intent && f.creates == std::vector{intent}, "missing first intent");
      f.request(t1);
      f.term = t3;
      f.evict();
      f.land = landedAfter;
      if (!landedBefore) {
        rejected(f.measure(Handoff::SAME_PROCESS), wait);
        expect(f.pending == intent && f.creates == std::vector{intent, intent} &&
            !f.answer && !f.installs && !f.serves, "lost retry granted access or changed term");
      }
      f.lost = false;
      f.land = true;
      auto result = f.measure(Handoff::SAME_PROCESS).wait(wait);
      f.open(Handoff::SAME_PROCESS).wait(wait);
      auto expected = landedBefore ? 1 : landedAfter ? 2 : 3;
      expect(f.creates == std::vector<File>(expected, intent) && result.cut == intent &&
          f.answer == intent && f.plan.cutChain == std::vector{intent} && f.gates == 1 &&
          f.requests.size() == 1 && f.marks.empty() && f.serves == 1 && f.installs == 1,
          "changed pending cut or reopened deletion after partner change");
    }
  }

  for (auto how : {Handoff::PROCESS_RESTART, Handoff::RELEASED}) {
    for (bool landed : {false, true}) {
      Facets f;
      f.term = f.acquired = t2;
      f.lost = true;
      f.land = landed;
      rejected(f.open(), wait);
      f.request(t1);
      f.restart(t3);
      f.acquired = t3;
      f.lost = false;
      f.land = true;
      if (landed) {
        f.open(how).wait(wait);
        expect(f.creates == std::vector{File{File::CUT, 1, 1, t3}} && f.marks.empty() &&
            f.requests.size() == 1 && f.serves == 1, "old cut did not exclude request on restart");
      } else {
        rejected(f.open(how), wait);
        expect(f.creates.empty() && f.marks == std::vector{FacetKey{f.db, true}} &&
            f.requests.back().term == t3 && !f.serves, "absent old cut excluded request on restart");
      }
      expect(f.gates == 2, "new acquisition skipped deletion resolution");
    }
  }
}

void emptyPositions(kj::WaitScope& wait) {
  Fixture f;
  auto zero = f.open().wait(wait);
  expect(zero == LocalPosition{} && f.position->position == zero && !f.position->endpoint,
      "nonzero position before the first commit");
  f.restart(4);
  f.position->position.checksum = empty;
  expect(!f.open(Handoff::PROCESS_RESTART).wait(wait).checksum && f.resets == 1,
      "accepted committed-empty sum at zero");
  f.restart(5);
  f.open(Handoff::PROCESS_RESTART).wait(wait);
  expect(!f.repairs && f.resets == 1, "reused position zero without a proving file");
  Fixture g;
  g.seed();
  g.put({File::SMALL_LOG, 2, 2, t1}, {512, 0, fake.sum("ab"), empty, {}});
  auto pos = g.open().wait(wait);
  expect(pos.checksum == empty && pos.through == 2 && g.image.empty(), "lost truncation position");
  g.restart(4);
  g.open(Handoff::PROCESS_RESTART).wait(wait);
  expect(!g.resets && g.reads.empty() && g.width == 512, "lost cleared image size");
  g.restart(5);
  g.position->position.checksum = g.position->endpoint->checksum = 0;
  expect(g.open(Handoff::PROCESS_RESTART).wait(wait).checksum == empty && g.resets == 1,
      "accepted initial checksum after truncation");
}

void staleSlots(kj::WaitScope& wait) {
  for (bool before : {false, true}) {
    Fixture f;
    f.cached();
    f.stable = "ba";
    expect(fake.sum("ab") == fake.sum("ba"), "fixture must collide");
    auto delayed = [&] {
      f.installed = {512, {fake.pageChecksum(1, "a"), fake.pageChecksum(2, "b")}};
    };
    if (before) delayed();
    else f.afterPin = delayed;
    f.bucket.at(key(FileKey{f.db, first})).pages = {{1, 'b'}, {2, 'a'}};
    f.put({File::SMALL_LOG, 2, 2, t2}, {512, 2, fake.sum("ba"), fake.sum("ca"), {{1, 'c'}}});
    f.open(Handoff::PROCESS_RESTART).wait(wait);
    Fixture full;
    full.bucket = f.bucket;
    full.open().wait(wait);
    expect(f.image == "ca" && f.image == full.image && f.reads.size() == 1 &&
        f.installed.checksums == full.installed.checksums, "reused stale checksum slots");
  }
}

void checkpointOrder(kj::WaitScope& wait) {
  for (bool stop : {false, true}) {
    Fixture f;
    f.cached();
    f.put({File::SMALL_LOG, 2, 2, t2}, {512, 1, fake.sum("ab"), fake.sum("a"), {}});
    auto hold = kj::newPromiseAndFulfiller<void>();
    f.flush = [&] { return kj::mv(hold.promise); };
    auto open = f.open(Handoff::PROCESS_RESTART);
    expect(!open.poll(wait) && f.checkpoints == 1 && f.stable == "ab" &&
        f.position->position.through == 1 && !f.serves, "published position too soon");
    f.live = !stop;
    hold.fulfiller->fulfill();
    if (stop) rejected(kj::mv(open), wait);
    else open.wait(wait);
    expect(f.position->position.through == (stop ? 1 : 2), "checkpoint crossed authority change");
    f.flush = [] { return kj::READY_NOW; };
    f.live = true;
    f.restart(4);
    f.open(Handoff::PROCESS_RESTART).wait(wait);
    expect(f.image == "a" && f.reads.size() == unsigned(stop), "wrong checkpoint restored");
  }
}

void evictionPreview() {
  CacheInventory inventory{
    {"do/a.sqlite", {"newer", 3, 7, 100}}, {"do/b.sqlite", {"older", 4, 8, 90}},
    {"do/changed.sqlite", {"changed", 2, 1, 0}}, {"do/open.sqlite", {"open", 2, 1, 0}},
    {"do/wal.sqlite", {"pending", 2, 1, 0}}, {"do/link.sqlite", {"link", 2, 1, 0}},
    {"do/future.sqlite", {"future", 2, 1, 400000}}};
  CacheSample sample(inventory);
  for (auto& [path, _]: inventory) sample.observe(path, 10, true);
  sample.observe("do/b.sqlite-wal", 6, true);
  sample.observe("do/b.sqlite-shm", 2, true);
  sample.observe("do/b.sqlite-journal", 1, true);
  sample.observe("do/b.sqlite.tmp", 50, true);
  sample.observe("do/untracked.sqlite", 100, true);
  sample.observe("do/wal.sqlite-wal-pending", 0, true);
  sample.observe("do/link.sqlite-wal", 0, false);
  inventory.erase("do/open.sqlite");
  ++inventory.at("do/changed.sqlite").term;
  auto preview = [&](uint64_t now, uint64_t used, uint64_t limit = 100) {
    std::string result;
    CacheInventory reported;
    sample.preview(inventory, now, used, limit, reported, [&](const auto& path, const IdleImage& image,
        uint64_t age, uint64_t bytes, const char* why) {
      expect(inventory.at(path) == image && age == now - image.sinceMs, "wrong eviction identity");
      result += image.database + ":" + why + ":" + std::to_string(bytes) + " ";
    });
    return result;
  };
  expect(preview(101, 100, 0).empty(), "disabled pressure limit");
  expect(preview(300089, 99).empty(), "early expiry");
  expect(preview(300090, 99) == "older:idle:19 ", "idle boundary");
  expect(preview(101, 100) == "older:pressure:19 ", "FULL includes equality");
  expect(preview(101, 118) == "older:pressure:19 ", "pressure overshoot");
  expect(preview(300090, 119) == "older:idle:19 newer:pressure:10 ", "still full after expiry");
  expect(preview(101, 500) == "older:pressure:19 newer:pressure:10 ", "unsafe pressure candidate");
  CacheInventory reported;
  auto pass = [&](uint64_t used) {
    std::string rows;
    sample.preview(inventory, 101, used, 100, reported, [&](auto&, const auto& image, auto...) {
      rows += image.database;
    });
    return rows;
  };
  expect(pass(100) == "older" && pass(100).empty(), "repeat pressure report");
  expect(pass(99).empty() && pass(100).empty(), "pressure cutoff reset the report");
  auto absent = inventory.extract("do/b.sqlite");
  expect(pass(100) == "newer", "missing older image blocked a new report");
  inventory.insert(std::move(absent));
  expect(pass(119).empty(), "temporary absence reset the report");
  ++inventory.at("do/b.sqlite").term;
  ++sample.files.at("do/b.sqlite").image.term;
  expect(pass(100) == "older", "changed image suppressed");
  reported.erase("do/b.sqlite");
  expect(pass(100) == "older", "reinstalled image suppressed");
}

void eviction(kj::WaitScope& wait) {
  LocalPosition last{t1, 4, 10};
  Fixture older, newer, active, dirty, wrong, unknown, opening;
  opening.land = false;
  opening.reply = [] { return kj::NEVER_DONE; };
  auto pending = opening.open();
  expect(!pending.poll(wait), "expected stalled open");
  std::vector<CachedDatabase> entries{
    {newer, 16, 91, last, last}, {older, 16, 90, last, last},
    {active, 16, {}, last, last}, {dirty, 16, 0, last, LocalPosition{t1, 3, 10}},
    {wrong, 16, 0, last, LocalPosition{t2, 4, 10}}, {unknown, 16, 0, last, {}},
    {opening, 16, 0, last, last}};
  expect(evictDatabases(entries, 99, 10, 112) == 112, "evicted before idle bound");
  expect(evictDatabases(entries, 100, 10, 112) == 96 && older.evictions == 1 && !newer.evictions,
      "missed idle boundary");
  entries[1].bytes = 0;
  entries[1].idleSinceMs.reset();
  expect(evictDatabases(entries, 100, 10, 0) == 80 && newer.evictions == 1 && !active.evictions &&
      !dirty.evictions && !wrong.evictions && !unknown.evictions && !opening.evictions,
      "dropped busy or unpublished changes under pressure");
  Fixture a, b, c;
  constexpr uint64_t size = 512ull << 20;
  std::vector<CachedDatabase> large;
  large.push_back({a, size, 8, last, last});
  expect(evictDatabases(large, 9, 60, 2 * size) == size && !a.evictions, "evicted a single image");
  large.push_back({b, size, 9, last, last});
  expect(evictDatabases(large, 10, 60, 2 * size) == 2 * size && !a.evictions && !b.evictions,
      "evicted at budget equality");
  large.front().idleSinceMs = 11;  // first database reopened before the third arrived
  large.push_back({c, size, 12, last, last});
  expect(evictDatabases(large, 12, 60, 2 * size) == 2 * size && !a.evictions && b.evictions && !c.evictions,
      "size eviction skipped oldest image");
}

void changedPages(kj::WaitScope& wait) {
  for (bool overlap : {false, true}) {
    for (bool cold : {false, true}) {
      for (auto width : {512u, 1024u}) {
        for (bool complete : {false, true}) {
          Fixture f;
          f.cached();
          File second{File::SMALL_LOG, 2, 2, t2};
          if (overlap) {
            // The next log starts at 2, overlapping an image through 2.
            // Its declared input is not the image being advanced.
            f.bucket.clear();
            auto prefix = File{File::SNAPSHOT, 1, 2, t2};
            f.put(prefix, {512, 2, 0, fake.sum("ab"), {{1, 'a'}, {2, 'b'}}});
            f.position->position = {t2, 2, fake.sum("ab")};
            f.position->endpoint->key.file = prefix;
            second = {File::MERGED_LOG, 2, 3, t2};
          }
          Input data{width, 2, overlap ? 999 : fake.sum("ab"), fake.sum("cb"), {{1, 'c'}}};
          auto expected = complete ? "cd" : "cb";
          if (complete) {
            data.pages[2] = 'd';
            data.post = fake.sum(expected);
          }
          f.put(second, data);
          bool valid = complete || width == 512;
          if (cold) {
            if (valid) {
              auto result = f.measure().wait(wait);
              expect(result.pageSize == width && result.pageCount == 2 &&
                  result.position.checksum == fake.sum(expected), "wrong cold shape");
            } else rejected(f.measure(), wait);
            expect(!f.resets && !f.lookups && !f.serves && !f.installs && f.reads.size() == 2,
                "measured from listing or started SQLite");
          } else {
            auto held = kj::newPromiseAndFulfiller<void>();
            f.reply = [&] { return kj::mv(held.promise); };
            auto request = f.open(Handoff::PROCESS_RESTART), alarm = f.open(Handoff::PROCESS_RESTART);
            expect(!request.poll(wait), "early page replacement");
            auto next = second.end + 1;
            f.put({File::SMALL_LOG, next, next, t1});  // arrives beyond the line
            held.fulfiller->fulfill();
            if (valid) {
              auto pos = request.wait(wait);
              expect(alarm.wait(wait) == pos && f.image == expected && f.width == width &&
                  f.serves == 1 && f.installs == 1 && f.reads == std::vector{second}, "bad replacement");
            } else {
              rejected(kj::mv(request), wait);
              rejected(kj::mv(alarm), wait);
              expect(!f.serves && !f.installs && f.reads == std::vector{second}, "inherited missing page");
            }
          }
        }
      }
    }
  }
  // With an absent slot read as zero even the recomputed total agrees.
  // The transition still needs all pages independently of the checksum.
  Fixture absent;
  absent.seed();
  absent.put({File::SMALL_LOG, 2, 2, t1}, {1024, 2, fake.sum("ab"), fake.sum("c"), {{1, 'c'}}});
  rejected(absent.open(), wait);
  Fixture missingFirst;
  missingFirst.seed();
  missingFirst.put({File::SMALL_LOG, 2, 2, t1}, {1024, 2, fake.sum("ab"), fake.sum("ac"), {{2, 'c'}}});
  rejected(missingFirst.open(), wait);
  Fixture lock;
  // 64 KiB gives a lock page at 16,385. The final image ends on it.
  Input input{65536, 16385, 0, empty, {}};
  for (uint32_t n = 1; n <= 16384; ++n) {
    input.pages[n] = 'x';
    input.post ^= fake.pageChecksum(n, "x");
  }
  lock.put(first, std::move(input));
  expect(lock.measure().wait(wait).pageCount == 16385, "required SQLite lock page");
}

void listingRaces(kj::WaitScope& wait) {
  Fixture f;
  File middle{File::SMALL_LOG, 1, 2, t1};
  File last{File::SMALL_LOG, 3, 3, t1};
  // Return a real continuation. Both partner uploads happen in order
  // between pages, the first behind the cursor, the second ahead of it.
  auto between = key(FileKey{root, middle}) + ".ignored";
  f.bucket[between] = {};
  f.bucket[databasePrefix(root) + "z"] = {};
  f.onList = [&](auto& page) {
    if (f.lists == 1) {
      expect(page.nextToken == between && key(FileKey{root, last}) > between, "wrong cursor");
      f.put(middle, {512, 1, 0, fake.sum("b"), {{1, 'b'}}});
      f.put(last, {512, 1, fake.sum("b"), fake.sum("c"), {{1, 'c'}}});
    }
    if (f.lists == 2) expect(page.objects.at(0).key == key(FileKey{root, last}), "missed later upload");
  };
  f.open().wait(wait);
  expect(f.scans == 3 && f.lists == 12 && f.reads == std::vector{middle, last} && f.image == "c",
      "missed partner upload after relist");
  Fixture cycle;
  cycle.onList = [&](auto& page) {
    if (cycle.lists <= 3) page.nextToken = cycle.lists == 2 ? "b" : "a";
  };
  expect(isStorageFailure(rejected(cycle.open(), wait)) && cycle.lists == 3 && cycle.creates.empty(),
      "cursor cycle admitted");
  for (bool group : {false, true}) {
    Fixture bad;
    bad.onList = [&](auto& page) {
      if (group) page.commonPrefixes.push_back("other");
      else page.objects.push_back({"wrong", 0, {}});
    };
    expect(isStorageFailure(rejected(bad.open(), wait)) && bad.creates.empty(), "partial listing admitted");
  }
  Fixture future;
  future.put({File::CUT, 1, 1, 100});
  rejected(future.open(), wait);
  expect(future.creates.empty(), "ignored later term");
  Fixture unknown;
  unknown.bucket[databasePrefix(root) + "future"] = {};
  expect(!unknown.open().wait(wait).through && unknown.window.empty(), "counted unknown file");
}

void successiveGaps(kj::WaitScope& wait) {
  struct Walks final: Fakes {
    mutable std::vector<std::vector<File>> inputs;
    std::unique_ptr<ReadPlanner> newPlanner() const override {
      auto planner = std::make_unique<Planner>();
      planner->observe = [this](const auto& files) { inputs.push_back(files); };
      return planner;
    }
  };
  for (bool cold : {false, true}) {
    const File two{File::SMALL_LOG, 1, 2, t1}, three{File::SMALL_LOG, 3, 3, t1};
    const File four{File::SMALL_LOG, 4, 4, t1}, five{File::SMALL_LOG, 5, 5, t1};
    const File six{File::SMALL_LOG, 6, 6, t1}, seven{File::SMALL_LOG, 7, 7, t1};
    const auto behindTwo = key(FileKey{root, two}) + ".ignored";
    const auto behindFour = key(FileKey{root, four}) + ".ignored";
    const auto behindSix = key(FileKey{root, six}) + ".ignored";
    enum ThirdWalk { RESOLVES, SAME_STOP, MOVES_AGAIN };
    for (auto third : {RESOLVES, SAME_STOP, MOVES_AGAIN}) {
      Walks walks;
      Fixture f;
      f.rules = &walks;
      f.bucket[behindTwo] = {};
      f.bucket[behindFour] = {};
      f.bucket[behindSix] = {};
      f.bucket[databasePrefix(root) + "z"] = {};
      f.onList = [&](auto& page) {
        expect(third != SAME_STOP || f.scans <= 3, "retried after stops at 0, 3, 3");
        if (f.scans == 1 && page.nextToken == behindTwo) {
          f.put(two, {512, 1, 0, fake.sum("b"), {{1, 'b'}}});
          f.put(three, {512, 1, fake.sum("b"), fake.sum("c"), {{1, 'c'}}});
        }
        if (f.scans == 2 && page.nextToken == behindFour) {
          if (third != SAME_STOP) f.put(four, {512, 1, fake.sum("c"), fake.sum("d"), {{1, 'd'}}});
          f.put(five, {512, 1, fake.sum("d"), fake.sum("e"), {{1, 'e'}}});
        }
        if (third == MOVES_AGAIN && f.scans == 3 && page.nextToken == behindSix) {
          f.put(six, {512, 1, fake.sum("e"), fake.sum("f"), {{1, 'f'}}});
          f.put(seven, {512, 1, fake.sum("f"), fake.sum("g"), {{1, 'g'}}});
        }
      };
      // Compare with the immediately preceding stop, even after it moves.
      if (third == SAME_STOP) {
        auto error = cold ? rejected(f.measure(), wait) : rejected(f.open(), wait);
        expect(error.getDescription().contains("broken database history") && f.scans == 3 &&
            walks.inputs == std::vector<std::vector<File>>{{three}, {two, three, five}, {two, three, five}} &&
            f.creates.empty() && f.reads.empty() && !f.serves && !f.resets,
            "failed to confirm a repeated stop after a moving gap");
        continue;
      }
      auto result = cold ? f.measure().wait(wait).position : f.open().wait(wait);
      std::vector<std::vector<File>> expected{{three}, {two, three, five}};
      std::vector<File> logs{two, three, four, five};
      if (third == MOVES_AGAIN) {
        expected.push_back({two, three, four, five, seven});  // stops at 0, 3, 5
        logs.insert(logs.end(), {six, seven});
      }
      uint64_t end = third == MOVES_AGAIN ? 7 : 5;
      std::string bytes = third == MOVES_AGAIN ? "g" : "e";
      File cut{File::CUT, end + 1, end + 1, t3};
      expected.push_back(logs);
      expected.push_back({cut});
      expected.back().insert(expected.back().end(), logs.begin(), logs.end());
      expect(walks.inputs == expected, "carried names between walks");
      expect(result == LocalPosition{t1, end, fake.sum(bytes)} && f.scans == expected.size() &&
          f.creates == std::vector{cut} && f.reads == logs && f.serves == !cold &&
          (cold ? f.image.empty() : f.image == bytes), "combined walks or rejected a moving gap");
    }

    // A different witness of the same missing first commit is still
    // a confirmed gap. The second walk must not silently start a third.
    Walks witnesses;
    Fixture broken;
    broken.rules = &witnesses;
    broken.put(three);
    broken.onList = [&](auto&) {
      if (broken.scans == 1) {
        broken.bucket.clear();
        broken.put(five);
      }
      expect(broken.scans <= 2, "retried a confirmed gap");
    };
    auto error = cold ? rejected(broken.measure(), wait) : rejected(broken.open(), wait);
    // A sorted union of the walks would still give the same stop at zero.
    expect(witnesses.inputs == std::vector<std::vector<File>>{{three}, {five}},
        "retained a removed witness in the fresh planner");
    expect(!isStorageFailure(error) && error.getDescription().contains("broken database history") &&
        broken.scans == 2 && broken.creates.empty() && !broken.serves && !broken.resets,
        "gap comparison used the witness instead of the stop position");

    Fixture failed;
    failed.put(three);
    failed.onList = [&](auto&) { failed.unavailable = true; };
    auto unavailable = cold ? rejected(failed.measure(), wait) : rejected(failed.open(), wait);
    expect(isStorageFailure(unavailable) && failed.scans == 2 && failed.creates.empty(),
        "failed listing confirmed a gap");
  }
}

void interruptedGap(kj::WaitScope& wait) {
  struct HeldRetry final: Fixture {
    kj::Promise<void>* hold = nullptr;
    bool waiting = false;
    kj::Promise<ObjectListingPage> list(Database scope, std::string token) override {
      if (scans == 1 && token.empty() && hold) {
        waiting = true;
        KJ_DEFER(waiting = false);
        co_await kj::mv(*std::exchange(hold, nullptr));
      }
      co_return co_await Fixture::list(scope, std::move(token));
    }
  };
  for (bool expire : {false, true}) {
    HeldRetry f;
    f.put({File::SMALL_LOG, 2, 2, t1}, {512, 1, fake.sum("ab"), fake.sum("a"), {}});
    auto resume = kj::newPromiseAndFulfiller<void>();
    f.hold = &resume.promise;
    auto request = f.open(), alarm = f.open();
    expect(!request.poll(wait) && f.waiting && f.creates.empty(), "did not wait for the fresh walk");
    request = nullptr;
    expect(f.waiting && !alarm.poll(wait), "one disconnection cancelled both waiters");
    if (expire) {
      f.live = false;
      resume.fulfiller->fulfill();
      auto error = rejected(kj::mv(alarm), wait);
      expect(error.getDescription().contains("lost its grant"), "expired grant became broken history");
    } else {
      alarm = nullptr;
    }
    expect(!f.waiting && !f.openingNow() && f.creates.empty() && !f.installs && !f.serves,
        "unowned fresh walk escaped");
    f.live = true;
    f.seed();
    expect(f.open().wait(wait).through == 2 && f.image == "a", "aborted walk poisoned later opening");
  }
}

void badInput(kj::WaitScope& wait) {
  for (unsigned fault = 0; fault != 5; ++fault) {
    Fixture f;
    f.seed();
    f.put({File::SMALL_LOG, 2, 2, t1}, {512, 1, fake.sum("ab"), fake.sum("c"), {{1, 'c'}}});
    switch (fault) {
      case 0: f.bucket.begin()->second.pre = 1; break;
      case 1: f.bucket.rbegin()->second.pre = 1; break;
      case 2: f.bucket.begin()->second.post = f.bucket.rbegin()->second.pre = fake.sum("zz"); break;
      case 3: f.invalidFile = true; break;
      case 4: f.bucket.rbegin()->second.post = fake.sum("x"); break;
    }
    rejected(f.open(), wait);
    expect(!f.checkpoints && !f.serves && !f.installs, "served broken input");
  }
}

void handoffs(kj::WaitScope& wait) {
  for (auto how : {Handoff::RELEASED, Handoff::PROCESS_RESTART, Handoff::SAME_PROCESS,
                   Handoff::MACHINE_RESTART, Handoff::TAKEOVER}) {
    Fixture f;
    f.seed();
    f.answer = File{File::CUT, 1, 1, t1};
    f.put(*f.answer);
    f.open(how).wait(wait);
    expect(f.creates.size() == (how == Handoff::SAME_PROCESS ? 0 : 1), "wrong inherited answer");
  }
  for (unsigned status : {409u, 412u}) {
    Fixture f;
    f.status = status;
    f.land = false;
    rejected(f.open(), wait);
    expect(!f.answer && !f.serves && f.pending, "conflict counted as an answer");
    f.put(*f.pending);
    f.open().wait(wait);
    expect(f.creates.size() == 1 && f.serves, "resent an already listed cut");
  }
  Fixture duplicate;
  duplicate.put({File::CUT, 1, 1, t1});
  duplicate.put({File::CUT, 2, 2, t1});
  duplicate.put({File::CUT, 1, 1, t2});
  rejected(duplicate.open(), wait);
  expect(duplicate.scans == 1 && duplicate.creates.empty(), "ignored duplicate outside cut");
  Fixture unrelated;
  unrelated.put({File::CUT, 1, 1, t1});
  unrelated.put({File::CUT, 2, 2, t2});
  unrelated.seed();
  unrelated.open().wait(wait);
  expect(!unrelated.creates.front().previousCut, "named off-chain cut");

  Fixture cancelled;
  cancelled.land = false;
  cancelled.reply = [] { return kj::NEVER_DONE; };
  {
    auto attempt = cancelled.open();
    expect(!attempt.poll(wait) && cancelled.pending, "no pending cut");
  }
  cancelled.evict();
  cancelled.put({File::SMALL_LOG, 3, 3, t2});  // a gap hidden by the pending cut
  cancelled.put({File::CUT, 1, 1, t1});
  cancelled.land = true;
  cancelled.reply = [] { return kj::READY_NOW; };
  cancelled.open().wait(wait);
  expect(cancelled.creates.size() == 2 && cancelled.creates[0] == cancelled.creates[1] &&
      !cancelled.position->position.through, "lost exact cut across cancellation");
}

void delayedAuthority(kj::WaitScope& wait) {
  for (unsigned when = 0; when != 6; ++when) {
    Fixture f;
    f.seed();
    switch (when) {
      case 0: f.current = false; break;
      case 1: f.onList = [&](auto&) { f.live = false; }; break;
      case 2: f.reply = [&] { f.live = false; return kj::READY_NOW; }; break;
      case 3: f.afterRead = [&] { f.live = false; }; break;
      case 4: f.afterRead = [&] { f.current = false; }; break;
      case 5: f.live = false; break;
    }
    rejected(f.open(), wait);
    expect(!f.serves && !f.installs && !f.position && (when >= 2 || f.creates.empty()) &&
        (when != 2 || !f.answer) && (when != 5 || !f.lists), "stale grant served or wrote");
  }
}

void slowPin(kj::WaitScope& wait) {
  Fixture f, other;
  f.cached();
  other.db.object.namespaceId[0] = 'f';
  other.seed();
  f.stable.assign(1025, 'a');
  f.position->position.checksum = f.position->endpoint->checksum = fake.sum(f.stable);
  f.position->endpoint->pageCount = f.stable.size();
  auto hold = kj::newPromiseAndFulfiller<void>();
  bool renewed = false;
  kj::Promise<void> renewal = nullptr;
  f.batch = [&]() -> kj::Promise<void> {
    if (f.batches == 1) co_await kj::mv(hold.promise);
    if (f.batches == 2) expect(renewed, "starved lease renewal between batches");
  };
  f.afterPin = [&] {
    if (f.batches == 1) renewal = kj::evalLater([&] { renewed = true; }).eagerlyEvaluate(nullptr);
  };
  auto restart = f.open(Handoff::PROCESS_RESTART);
  expect(!restart.poll(wait) && f.batches == 1, "did not hold the first pin read");
  expect(other.open().wait(wait).through == 1 && other.serves && !f.serves, "blocked another tenant");
  hold.fulfiller->fulfill();
  expect(restart.wait(wait).through == 1 && renewed && f.batches == 3 && f.reads.empty() &&
      f.installed.checksums.size() == 1025, "did not verify in bounded batches");
  f.restart(4);
  f.batch = [] { return kj::READY_NOW; };
  f.afterPin = [&] { f.live = false; };
  rejected(f.open(Handoff::PROCESS_RESTART), wait);
  expect(f.batches == 4 && f.serves == 1, "continued checking after losing the grant");
}

void selection(kj::WaitScope& wait) {
  File snapshot{File::SNAPSHOT, 1, 2, t2};
  File old{File::SMALL_LOG, 2, 3, t1};
  Fixture f;
  f.put(snapshot, {512, 2, 0, fake.sum("ab"), {{1, 'a'}, {2, 'b'}}});
  f.put(old, {512, 2, 1, fake.sum("cb"), {{1, 'c'}}});
  f.put({File::SNAPSHOT, 1, 2, t1});
  f.put({File::CUT, 4, 4, t1});
  expect(f.open().wait(wait) == LocalPosition{t2, 2, fake.sum("ab")} &&
      f.image == "ab" && f.reads == std::vector{snapshot} &&
      f.creates == std::vector{File{File::CUT, 3, 3, t3}}, "ignored a counting snapshot line or tie");

  for (bool corrupt : {false, true}) {
    Fixture tied;
    const File latest{File::SMALL_LOG, 2, 3, t2};
    tied.put(snapshot, {512, 1, 0, fake.sum("a"), {{1, 'a'}}});
    tied.put({File::MERGED_LOG, 1, 3, t2}, {512, 1, 0, fake.sum("b"), {{1, 'b'}}});
    tied.put(latest, {512, 1, 55, fake.sum("b") + corrupt, {{1, 'b'}}});
    if (corrupt) rejected(tied.open(), wait);
    else expect(tied.open().wait(wait).through == 3 && tied.image == "b", "lost latest-start tie");
    expect(tied.reads == std::vector{snapshot, latest} && tied.serves == !corrupt,
        "fell back to a wider merge");
  }
  expect(databasePrefix({root.object, 2}) < databasePrefix({root.object, 10}),
      "lexical database order diverged from numeric order");
  expect(fileName({File::SMALL_LOG, 1, 1, t2}) < fileName({File::SMALL_LOG, 1, 1, 10}),
      "lexical term order diverged from numeric order");

  Fixture linked;
  linked.seed();
  linked.put({File::CUT, 1, 1, t1});
  linked.put({File::CUT, 2, 2, t2, t1});
  linked.put({File::SMALL_LOG, 2, 2, t2}, {512, 2, fake.sum("ab"), fake.sum("ac"), {{2, 'c'}}});
  linked.open().wait(wait);
  expect(linked.creates == std::vector{File{File::CUT, 3, 3, t3, t2}}, "skipped highest linked predecessor");
  linked.bucket.erase(key(FileKey{linked.db, *linked.answer}));
  rejected(linked.measure(Handoff::SAME_PROCESS), wait);
  linked.put({File::SNAPSHOT, 1, 1, t3}, {512, 2, 0, fake.sum("ab"), {{1, 'a'}, {2, 'b'}}});
  rejected(linked.open(Handoff::SAME_PROCESS), wait);
  expect(linked.serves == 1 && linked.creates.size() == 1, "lost cut without a covering snapshot");
  linked.put({File::SNAPSHOT, 1, 2, t3}, {512, 2, 0, fake.sum("ac"), {{1, 'a'}, {2, 'c'}}});
  expect(linked.open(Handoff::SAME_PROCESS).wait(wait) == LocalPosition{t3, 2, fake.sum("ac")} &&
      linked.serves == 2 && linked.creates.size() == 1, "snapshot did not cover the inherited prefix");
}

// Two small logs each span two shorter aged merges. The fake encoding
// has a 16-byte header, one 512-byte page and a trailer. A replacement
// changes the bytes and validator while preserving the committed image.
struct Ranges final: Fixture {
  const File left{File::SMALL_LOG, 1, 2, t1}, right{File::SMALL_LOG, 3, 4, t1};
  struct Range {
    File file;
    std::string tag;
    uint64_t offset, length;
    bool operator==(const Range&) const = default;
  };
  std::vector<Range> requests;
  std::map<std::string, std::string> versions;
  bool unstable;
  explicit Ranges(bool unstable): unstable(unstable) {
    for (auto f : {left, right}) {
      put(f);
      versions.emplace(key(FileKey{db, f}), "v");
      for (auto n : {f.start, f.end}) put({File::MERGED_LOG, n, n, t1});
    }
  }

  kj::Promise<ObjectListingPage> list(Database db, std::string token) override {
    auto page = co_await Fixture::list(db, std::move(token));
    for (auto& item : page.objects) {
      if (auto i = versions.find(item.key); i != versions.end()) {
        item.etag = i->second;
        item.size = 536;
      }
    }
    co_return page;
  }
  kj::Promise<std::optional<ltx::Metadata>> read(FileKey id, ListedObject item, const ltx::Codec&,
      ltx::Page page) override {
    auto& tag = versions.at(key(id));
    const auto& f = id.file;
    expect(item.key == key(id) && item.etag == tag && item.size == 536, "stale LIST evidence");
    if (f == left) expect(image.empty(), "retained staging on restart");
    reads.push_back(f);
    auto bytes = [&] {
      return std::string(16, char(tag.size())) + std::string(512, f == left ? 'a' : 'b') + "trailer!";
    };
    auto encoded = bytes();
    struct Changed {};
    ltx::ReadRange get = [&](uint64_t offset, uint64_t count) {
      requests.push_back({f, item.etag, offset, count});
      if (tag != item.etag) throw Changed{};
      return encoded.substr(offset, count);
    };
    try {
      auto header = get(0, 16);
      auto data = get(header.size(), 512);
      page(1, data);
      if (tag == "v" || (unstable && f == right && tag == "vx")) {
        tag += "x";
        encoded = bytes();
      }
      expect(get(header.size() + data.size(), 8) == "trailer!", "bad trailer");
      co_return ltx::Metadata{{1, 0, 512, 1, f.start, f.end, f == left ? 0 : fake.sum("a"), 0},
          {}, {fake.sum(data.substr(0, 1)), 0}};
    } catch (Changed&) {
      co_return std::nullopt;
    }
  }
};

void changedValidator(kj::WaitScope& wait) {
  for (bool cold : {false, true}) {
    for (bool unstable : {false, true}) {
      Ranges f(unstable);
      if (unstable) {
        if (cold) rejected(f.measure(), wait);
        else rejected(f.open(), wait);
        expect(!f.installs && !f.serves && !f.position && f.image.empty() && !f.width,
            "left staging after repeated validator change");
      } else if (cold) {
        expect(f.measure().wait(wait).position.through == 4 && !f.resets, "retried cold input on disk");
      } else {
        expect(f.open().wait(wait).through == 4 && f.image == "b" && f.serves == 1 &&
            f.position->endpoint->etag == "vx", "wrong replacement version");
      }
      std::vector<Ranges::Range> expected;
      auto read = [&](File file, std::string tag) {
        expected.push_back({file, tag, 0, 16});
        expected.push_back({file, tag, 16, 512});
        expected.push_back({file, tag, 528, 8});
      };
      read(f.left, "v");
      read(f.left, "vx");
      read(f.right, "v");
      read(f.left, "vx");
      read(f.right, "vx");
      expect(f.creates.size() == 1 && f.requests == expected, "did not restart each file at byte zero");
    }
  }
  Fixture bad;
  bad.seed();
  bad.wrongRange = true;
  rejected(bad.open(), wait);
  expect(!bad.installs && !bad.checkpoints && bad.reads.size() == 1, "accepted mismatched file range");
  Fixture partial;
  partial.seed();
  partial.bucket[databasePrefix(root) + "z"] = {};
  partial.onList = [&](auto&) { partial.unavailable = true; };
  expect(isStorageFailure(rejected(partial.open(), wait)) && partial.lists == 2 &&
      !partial.resets && partial.creates.empty(), "continued after a failed continuation");
}

void shortPages(kj::WaitScope& wait) {
  for (unsigned count : {100000u, 100001u}) {
    Fixture f;
    f.onList = [&](auto& page) {
      if (f.lists <= count)
        page.objects.push_back({databasePrefix(root) + std::format("unknown-{:06}", f.lists), 0, {}});
      if (f.lists < count) page.nextToken = std::to_string(f.lists);
    };
    if (count == 100000) {
      expect(!f.open().wait(wait).through && f.lists == count + 1 && f.serves, "short listing rejected");
    } else {
      expect(isStorageFailure(rejected(f.measure(), wait)) && f.lists == 100000 &&
          f.creates.empty(), "listing passed S1 page limit");
    }
  }
}

void handover(kj::WaitScope& wait) {
  Fixture old, next(&old.bucket);
  old.term = t2;
  old.seed();
  auto gate = kj::newPromiseAndFulfiller<void>();
  old.flush = [&] { return kj::mv(gate.promise); };
  auto firstOpen = old.open();
  expect(!firstOpen.poll(wait) && old.checkpoints == 1 && old.answer, "wrong delayed open boundary");
  old.live = false;  // the original process and its waiter are still alive
  auto request = next.open(), alarm = next.open();
  expect(request.wait(wait) == alarm.wait(wait) && next.serves == 1 &&
      next.creates.size() == 1 && next.creates.front().term == t3 &&
      !next.lookups && next.image == "ab", "wrong holder after transfer");
  gate.fulfiller->fulfill();
  rejected(kj::mv(firstOpen), wait);
  expect(!old.installs && !old.serves && !old.position && next.serves == 1,
      "old reply published over its successor");

  for (bool cancel : {false, true}) {
    Facets f;
    f.term = f.acquired = t2;
    f.land = false;
    auto prior = kj::newPromiseAndFulfiller<void>();
    auto current = kj::newPromiseAndFulfiller<void>();
    f.reply = [&] { return kj::mv(prior.promise); };
    auto original = f.open();
    File intent{File::CUT, 1, 1, t2};
    expect(!original.poll(wait) && f.pending == intent, "no outstanding first grant");
    f.term = t3;
    f.request(t1);
    f.land = true;
    f.reply = [&] { return kj::mv(current.promise); };
    auto retry = f.open(Handoff::SAME_PROCESS);
    expect(!retry.poll(wait) && f.creates == std::vector{intent, intent} && f.gates == 1,
        "new alarm rejected or changed the outstanding cut");
    if (cancel) original = nullptr;
    else {
      prior.fulfiller->fulfill();
      rejected(kj::mv(original), wait);
    }
    expect(f.openingNow() && !f.answer && !f.serves, "old waiter cleared or answered the new join");
    auto joined = f.open(Handoff::SAME_PROCESS);
    expect(!joined.poll(wait) && !f.installs, "third caller escaped held reply");
    current.fulfiller->fulfill();
    expect(retry.wait(wait) == joined.wait(wait) && f.serves == 1 && f.answer == intent &&
        f.requests.size() == 1 && f.marks.empty() && f.creates.size() == 2, "lost continuous holder");
  }
}

void schedules(kj::WaitScope& wait) {
  enum Event { REQUEST, ALARM, CHECKPOINT, STOP, TRANSFER, OLD_CUT, UPLOAD };
  std::array order{REQUEST, ALARM, CHECKPOINT, STOP, TRANSFER, OLD_CUT, UPLOAD};
  // Each process owns its own waiters and flush. A stop cancels both.
  // A transfer keeps the old process until its actual reply arrives.
  struct Process {
    Fixture local;
    Handoff how;
    kj::PromiseFulfillerPair<void> checkpoint = kj::newPromiseAndFulfiller<void>();
    kj::ForkedPromise<void> gate = checkpoint.promise.fork();
    std::vector<kj::Promise<LocalPosition>> waiters;
    bool delayed = false;
    Process(Fixture::Bucket& bucket, Term term, Handoff how, bool flushed)
        : local(&bucket), how(how) {
      local.term = term;
      if (flushed) checkpoint.fulfiller->fulfill();
      local.flush = [this] { return gate.addBranch(); };
    }
  };
  unsigned runs = 0;
  do {
    Fixture::Bucket bucket;
    bool flushed = false, uploaded = false;
    std::optional<bool> includesSecond;
    auto active = std::make_unique<Process>(bucket, t3, Handoff::PROCESS_RESTART, false);
    active->local.cached();
    std::unique_ptr<Process> retired;
    auto start = [&] {
      if (!includesSecond) includesSecond = uploaded;
      auto& waiters = active->waiters;
      waiters.push_back(active->local.open(active->how));
      expect(waiters.back().poll(wait) == flushed, "checkpoint gate");
    };
    for (auto event : order) {
      auto& f = active->local;
      auto next = Term{f.term + 1};
      switch (event) {
        case REQUEST: case ALARM: start(); break;
        case CHECKPOINT:
          flushed = true;
          active->checkpoint.fulfiller->fulfill();
          if (retired) retired->checkpoint.fulfiller->fulfill();
          for (auto& waiter : active->waiters) expect(waiter.poll(wait), "waiter stalled");
          break;
        case STOP: {
          auto restart = std::make_unique<Process>(bucket, next, Handoff::PROCESS_RESTART, flushed);
          restart->local.position = f.position;
          restart->local.stable = f.stable;
          restart->local.width = f.width;
          active = std::move(restart);
          break;
        }
        case TRANSFER:
          f.live = false;
          active->delayed = !flushed && !active->waiters.empty();
          retired = std::move(active);
          active = std::make_unique<Process>(bucket, next, Handoff::TAKEOVER, flushed);
          break;
        case OLD_CUT: f.put({File::CUT, 2, 2, t2}); break;
        case UPLOAD:
          uploaded = true;
          f.put({File::SMALL_LOG, 2, 2, t2}, {512, 2, fake.sum("ab"), fake.sum("ac"), {{2, 'c'}}});
          break;
      }
    }
    if (active->waiters.empty()) start();
    if (retired->delayed) {
      for (auto& waiter : retired->waiters) rejected(kj::mv(waiter), wait);
      expect(!retired->local.serves && !retired->local.installs, "checkpoint outlived transfer");
    }
    auto& f = active->local;
    const auto expected = *includesSecond ? "ac" : "ab";
    for (auto& waiter : active->waiters) {
      auto p = waiter.wait(wait);
      expect(p.through == (*includesSecond ? 2 : 1) && p.checksum == fake.sum(expected) &&
          f.image == expected, "late upload crossed a settled cut");
    }
    bool restarted = std::ranges::find(order, STOP) > std::ranges::find(order, TRANSFER);
    expect(f.creates.size() == 1 && bool(f.lookups) == restarted,
        "competing names or wrong local reuse after handoff");
    Fixture full;
    full.bucket = bucket;
    full.term = f.term;
    auto replay = full.open().wait(wait);
    expect(full.image == f.image && replay.checksum == f.position->position.checksum &&
        replay.through == f.position->position.through && full.installed.checksums == f.installed.checksums,
        "restart differed from complete replay");
    ++runs;
  } while (std::next_permutation(order.begin(), order.end()));
  expect(runs == 5040, "incomplete schedule enumeration");
}

}  // namespace

int main(int argc, char** argv) {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
  if (argc == 2 && std::string_view(argv[1]) == "--large") {
    largeDirectory(wait);
    idleInventory();
    return 0;
  }
  slowPin(wait);
  selection(wait);
  changedValidator(wait);
  shortPages(wait);
  handover(wait);
  sharedScratch(wait);
  capacityErrors(wait);
  demand(wait);
  cutRetry(wait);
  coldBoundary(wait);
  failures(wait);
  deletionFirst(wait);
  cutFirst(wait);
  reacquisition(wait);
  permanentDuringOpen(wait);
  restartImages(wait);
  damagedCache(wait);
  emptyPositions(wait);
  endpointTerm(wait);
  pendingPartnerChange(wait);
  staleSlots(wait);
  checkpointOrder(wait);
  evictionPreview();
  eviction(wait);
  changedPages(wait);
  listingRaces(wait);
  successiveGaps(wait);
  interruptedGap(wait);
  badInput(wait);
  handoffs(wait);
  delayedAuthority(wait);
  schedules(wait);
}
