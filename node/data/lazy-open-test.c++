#include "lazy-open.h"
#include "upload-pruning.h"

#include <kj/debug.h>

#include <array>
#include <format>
#include <map>
#include <stdexcept>

// Only ordering, scoped identities and round trips are needed here.
// The production key codec is not linked into this test.
namespace coworkerd::data {
namespace {
std::map<std::string, File, std::less<>> names;
}

std::string databasePrefix(const Database& db) {
  return db.object.namespaceId + "/" + db.object.objectId + "/" + std::to_string(db.number) + "/";
}

std::string key(const FileKey& k) {
  auto& f = k.file;
  auto prior = f.previousCut.value_or(Term{});
  constexpr std::array kinds{"snapshot", "log1", "log0", "cut"};
  auto name = std::format("{}-{:020}-{:020}-{}-{}-{}-{}", kinds.at(f.kind),
      f.start, f.end, f.term.generation, f.term.number, prior.generation, prior.number);
  names.try_emplace(name, f);
  return databasePrefix(k.database) + name;
}

std::optional<File> parseFileName(std::string_view name) {
  auto found = names.find(name);
  if (found == names.end()) return {};
  return found->second;
}
}  // namespace coworkerd::data

namespace {
using namespace coworkerd;
using namespace coworkerd::data;

const Database root{{std::string(64, 'a'), std::string(64, 'b')}, 0};
constexpr Term t1{1, 1}, t2{1, 2}, t3{1, 3};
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
  std::vector<File> files;
  void add(std::span<const std::string_view> names) override {
    for (auto name : names) if (auto file = parseFileName(name)) files.push_back(*file);
  }
  std::variant<ReadPlan, ReadFailure> finish() override {
    ReadPlan plan{};
    std::map<Term, File, std::greater<>> cuts;
    for (auto& f : files) {
      if (f.kind == File::CUT && !cuts.emplace(f.term, f).second)
        return ReadFailure{ReadFailure::DUPLICATE_CUT, 0, f};
    }
    for (auto& [term, cut] : cuts) {
      if (plan.cutChain.empty() || plan.cutChain.back().previousCut == term)
        plan.cutChain.push_back(cut);
      else plan.outsideChain.push_back(cut);
    }
    std::vector<File> logs;
    uint64_t end = 0;
    for (auto& f : files) {
      if (f.kind == File::CUT) continue;
      auto line = std::ranges::find_if(plan.cutChain,
          [&](auto& cut) { return cut.term > f.term && cut.start <= f.end; });
      if (line != plan.cutChain.end()) {
        plan.excluded.push_back({f, *line});
        continue;
      }
      end = std::max(end, f.end);
      if (f.kind == File::SNAPSHOT) {
        if (f.end > plan.through) { plan.snapshot = f; plan.through = f.end; }
      } else logs.push_back(f);
    }
    while (plan.through < end) {
      std::optional<File> best;
      for (auto& log : logs) {
        if (log.start <= plan.through + 1 && log.end > plan.through &&
            (!best || std::tuple(log.term, log.end, log.kind == File::MERGED_LOG) >
                std::tuple(best->term, best->end, best->kind == File::MERGED_LOG))) best = log;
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

struct Fakes final: ReadRules, ltx::Codec, ltx::Checksums {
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
  Database db = root;
  Term term = t3;
  std::map<std::string, Input> bucket;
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
    expect(scope == db, "wrong database");
    ++lists;
    scans += token.empty();
    if (unavailable) failStorage("unavailable listing");
    ObjectListingPage page;
    page.dateUnixMs = 100 + lists;
    auto it = bucket.upper_bound(token);
    if (it != bucket.end()) {
      page.objects.push_back({it->first, 10, "etag", 20});
      if (std::next(it) != bucket.end()) page.nextToken = it->first;
    }
    if (onList) onList(page);
    co_return page;
  }
  kj::Promise<bool> facetDeleted(FacetKey) override { KJ_UNREACHABLE; }
  kj::Promise<FacetOpening> beforeFirstCut() override { KJ_UNREACHABLE; }
  kj::Promise<bool> latest(Term owner) override { return current && term == owner; }
  kj::Promise<CreateResult> createCutOnce(FileKey id) override {
    expect(id.database == db && pending == id.file && live, "cut not recorded before dispatch");
    creates.push_back(id.file);
    if (land) put(id.file);
    co_await reply();
    if (lost) failStorage("lost cut reply");
    co_return CreateResult{status == 200, status};
  }
  kj::Promise<ltx::Metadata> read(FileKey id, ListedObject item, const ltx::Codec& codec,
      ltx::Page page) override {
    expect(item.key == key(id) && item.etag == "etag" && &codec == &fake, "wrong input evidence");
    reads.push_back(id.file);
    auto& in = bucket.at(item.key);
    std::string data;
    for (auto& [n, c] : in.pages) {
      if (data.empty() || data.front() != c) data.assign(in.width, c);
      page(n, data);
    }
    if (invalidFile) failStorage("failed pinned file read");
    if (afterRead) afterRead();
    co_return ltx::Metadata{{1, 0, in.width, in.count, id.file.start, id.file.end, in.pre, 0},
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
  std::optional<PinnedImage> truncateAndVerify(LocalPosition at) override {
    ++repairs;
    expect(position && at == position->position, "wrong repair position");
    if (cannotRepair) return {};
    image = stable;
    return PinnedImage{width, uint32_t(stable.size()), [this, pinned = stable](const ltx::Page& page) {
      if (afterPin) afterPin();
      for (size_t n = 0; n < pinned.size(); ++n) {
        if (n + 1 != missing) page(n + 1, std::string(width, pinned[n]));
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
    return openDatabase(*this, *this, db, term, how, fake, fake,
        [&](auto logs, auto& selected) {
      expect(answer && live && position, "early uploader or cleanup");
      ++installs;
      window.assign(logs.begin(), logs.end());
      plan = selected;
    }, fake);
  }
  kj::Promise<OpenedDatabase> measure(Handoff how = Handoff::TAKEOVER) {
    return measureDatabase(*this, *this, db, term, how, fake, fake, fake);
  }
};

void demand(kj::WaitScope& wait) {
  Fixture f, cold;
  f.seed();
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
  expect(cold.lists == 0 && cold.reads.empty(), "eager open");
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
  bool stall = false;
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
    marks.push_back({original, true});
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
    marks.push_back({db, true});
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
    expect(!delayed.poll(wait) && f.marks.size() == 2, "old reply did not stall");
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
  f.term = f.acquired = Term{1, 4};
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
      Term other{1, 4};
      f.put({File::CUT, 1, 1, other});
      f.put({File::SMALL_LOG, 1, 1, other}, {512, 1, 0, fake.sum("b"), {{1, 'b'}}});
      f.request(t3);
    }
    f.term = {1, 5};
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
  f.restart({1, 4});
  f.position->position.checksum = empty;
  expect(!f.open(Handoff::PROCESS_RESTART).wait(wait).checksum && f.resets == 1,
      "accepted committed-empty sum at zero");
  f.restart({1, 5});
  f.open(Handoff::PROCESS_RESTART).wait(wait);
  expect(!f.repairs && f.resets == 1, "reused position zero without a proving file");
  Fixture g;
  g.seed();
  g.put({File::SMALL_LOG, 2, 2, t1}, {512, 0, fake.sum("ab"), empty, {}});
  auto pos = g.open().wait(wait);
  expect(pos.checksum == empty && pos.through == 2 && g.image.empty(), "lost truncation position");
  g.restart({1, 4});
  g.open(Handoff::PROCESS_RESTART).wait(wait);
  expect(!g.resets && g.reads.empty() && g.width == 512, "lost cleared image size");
  g.restart({1, 5});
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
    f.restart({1, 4});
    f.open(Handoff::PROCESS_RESTART).wait(wait);
    expect(f.image == "a" && f.reads.size() == unsigned(stop), "wrong checkpoint restored");
  }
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
  std::vector<CachedDatabase> large{{a, 64, 8, last, last}, {b, 64, 2, last, last}, {c, 64, 5, last, last}};
  expect(evictDatabases(large, 10, 60, 128) == 128 && !a.evictions && b.evictions && !c.evictions,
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
            second = {File::SMALL_LOG, 2, 3, t1};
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
  f.put(first, {512, 1, 0, fake.sum("a"), {{1, 'a'}}});
  f.put(last, {512, 1, fake.sum("b"), fake.sum("c"), {{1, 'c'}}});
  // Insert a partner's missing log behind the cursor on the final page.
  f.onList = [&](auto&) {
    if (f.lists == 2) f.put(middle, {512, 1, 0, fake.sum("b"), {{1, 'b'}}});
  };
  f.open().wait(wait);
  expect(f.scans == 3 && f.lists == 9 && f.reads == std::vector{middle, last} && f.image == "c",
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
  future.put({File::CUT, 1, 1, {2, 1}});
  rejected(future.open(), wait);
  expect(future.creates.empty(), "ignored later generation");
  Fixture unknown;
  unknown.bucket[databasePrefix(root) + "future"] = {};
  expect(!unknown.open().wait(wait).through && unknown.window.empty(), "counted unknown file");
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

void schedules(kj::WaitScope& wait) {
  enum Event { REQUEST, ALARM, CHECKPOINT, STOP, TRANSFER, OLD_CUT, UPLOAD };
  std::array order{REQUEST, ALARM, CHECKPOINT, STOP, TRANSFER, OLD_CUT, UPLOAD};
  unsigned runs = 0;
  do {
    Fixture f;
    f.cached();
    bool flushed = false, uploaded = false;
    std::optional<bool> includesSecond;
    auto checkpoint = kj::newPromiseAndFulfiller<void>();
    auto gate = checkpoint.promise.fork();
    f.flush = [&] { return gate.addBranch(); };
    std::vector<kj::Promise<LocalPosition>> waiters;
    auto start = [&] {
      if (!includesSecond) includesSecond = uploaded;
      waiters.push_back(f.open(Handoff::PROCESS_RESTART));
      expect(waiters.back().poll(wait) == flushed, "checkpoint gate");
    };
    for (auto event : order) {
      switch (event) {
        case REQUEST: case ALARM: start(); break;
        case CHECKPOINT:
          flushed = true;
          checkpoint.fulfiller->fulfill();
          for (auto& waiter : waiters) expect(waiter.poll(wait), "waiter stalled");
          break;
        case STOP: case TRANSFER:
          waiters.clear();
          f.restart({1, f.term.number + 1});
          break;
        case OLD_CUT: f.put({File::CUT, 2, 2, t2}); break;
        case UPLOAD:
          uploaded = true;
          f.put({File::SMALL_LOG, 2, 2, t2}, {512, 2, fake.sum("ab"), fake.sum("ac"), {{2, 'c'}}});
          break;
      }
    }
    if (waiters.empty()) start();
    const auto expected = *includesSecond ? "ac" : "ab";
    for (auto& waiter : waiters) {
      auto p = waiter.wait(wait);
      expect(p.through == (*includesSecond ? 2 : 1) && p.checksum == fake.sum(expected) &&
          f.image == expected, "late upload crossed a settled cut");
    }
    expect(f.creates.size() == 1, "competing names in one term");
    Fixture full;
    full.bucket = f.bucket;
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

int main() {
  kj::EventLoop loop;
  kj::WaitScope wait(loop);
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
  eviction(wait);
  changedPages(wait);
  listingRaces(wait);
  badInput(wait);
  handoffs(wait);
  delayedAuthority(wait);
  schedules(wait);
}
