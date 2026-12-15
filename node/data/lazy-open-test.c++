#include "lazy-open.h"
#include "upload-pruning.h"

#include <kj/debug.h>

#include <map>
#include <stdexcept>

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
            (!best || std::tie(log.term, log.end) > std::tie(best->term, best->end))) best = log;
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
  std::optional<LocalPosition> position;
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
    co_return CreateResult{true, 200};
  }
  kj::Promise<ltx::Metadata> read(FileKey id, ListedObject item, const ltx::Codec& codec,
      ltx::Page page) override {
    expect(item.key == key(id) && item.etag == "etag" && &codec == &fake, "wrong input evidence");
    reads.push_back(id.file);
    auto& in = bucket.at(item.key);
    for (auto& [n, c] : in.pages) page(n, std::string(in.width, c));
    co_return ltx::Metadata{{1, 0, in.width, in.count, id.file.start, id.file.end, in.pre, 0},
        {}, {in.post, 0}};
  }
  bool openAndLeased(Term t) const override { return live && t == term; }
  std::optional<File> sentCut(Term t) const override {
    return pending && pending->term == t ? pending : std::nullopt;
  }
  void rememberCut(File f) override { pending = f; }
  void acknowledgeCut(File f) override {
    expect(live && pending == f, "unrelated cut answer");
    answer = f;
    pending.reset();
  }
  std::optional<File> answeredCut() const override { return answer; }
  std::optional<LocalPosition> recorded() override { return position; }
  bool truncateAndVerify(LocalPosition) override { return false; }
  void reset() override { ++resets; image.clear(); }
  void stagePage(uint32_t n, std::string_view bytes) override {
    if (image.size() < n) image.resize(n);
    image[n - 1] = bytes.front();
  }
  void finishFile(uint32_t, uint32_t count) override { image.resize(count); }
  void save(LocalPosition p) override { position = p; }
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
  kj::Promise<OpenedDatabase> measure() {
    return measureDatabase(*this, *this, db, term, Handoff::TAKEOVER, fake, fake, fake);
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
  std::vector<FacetKey> marks;
  std::vector<std::string> events;
  unsigned gates = 0, probes = 0;
  bool stall = false;
  std::function<void()> onProbe;

  Facets() { db.number = 4; }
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
        auto k = parseKey(name);
        auto f = k ? std::get_if<FileKey>(&*k) : nullptr;
        if (f && f->database == db && f->file.term > *highest &&
            (f->file.kind == File::CUT || f->file.kind == File::SNAPSHOT))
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
    f.request(t2);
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
    Facets replacement;
    replacement.db.number = old.number + 1;
    replacement.marks = f.marks;
    auto next = replacement.open().wait(wait);
    expect(!next.through && replacement.serves == 1 && replacement.image.empty(), "reused old number");
    f.marks.push_back({old, true});
    rejected(f.open(), wait);
    f.cleanup();
    rejected(f.measure(), wait);
    expect(!f.serves && !f.installs && f.creates.empty() && replacement.serves == 1 &&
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
}
